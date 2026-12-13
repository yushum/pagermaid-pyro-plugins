import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pyrogram import ContinuePropagation
from pyrogram.enums import ChatType
from pyrogram.types import Chat, Message, MessageOriginUser, User
from sqlitedict import SqliteDict

from plugin_support import bot, load_plugin, sqlite
from pagermaid.common.ignore import ignore_groups_manager
from pagermaid.static import read_context


module = load_plugin("autodelplus")


class AutoDeleteTests(unittest.TestCase):
    def setUp(self):
        self.assertIsInstance(sqlite, SqliteDict)
        sqlite.clear()
        module._name_cache.clear()
        self.scheduler = module.AutoDeleteScheduler()
        scheduler_patch = patch.object(module, "scheduler", self.scheduler)
        scheduler_patch.start()
        self.addCleanup(scheduler_patch.stop)

    def add_job(self, mid=1, source="chat"):
        job = module.DeleteJob(1, -1001234567890, mid, source)
        self.scheduler.add_job(job)
        return job

    def test_remote_zero_cannot_change_global_rule(self):
        module._set_timer(0, 60)
        for args in ("30 s -c 0", "cancel -c -01,00", "-c -0 exclude", "5 m -c +0"):
            with self.subTest(args=args), self.assertRaises(ValueError):
                module._extract_chat_target(args)
        self.assertEqual(module.resolve_timer(-123), (60, "global"))
        self.assertEqual(module._extract_chat_target("5 m -c -123,-123,456"), ("5 m", [-123, 456]))

    def test_network_failure_requeues_without_fanout(self):
        jobs = [self.add_job(mid) for mid in range(1, 101)]
        client = SimpleNamespace(delete_messages=AsyncMock(side_effect=TimeoutError()))
        asyncio.run(self.scheduler._dispatch(client, self.scheduler._pop_expired(1)))
        client.delete_messages.assert_awaited_once()
        self.assertEqual(len(self.scheduler.job_heap), len(jobs))
        self.assertTrue(all(job.retry_count == 1 and job.due_at > time.time() for job in jobs))

    def test_db_error_keeps_later_batches_and_does_not_repeat_completed_rpc(self):
        for mid in range(1, 102):
            self.add_job(mid)
        client = SimpleNamespace(delete_messages=AsyncMock(return_value=100))
        with patch.object(self.scheduler, "_db_del", side_effect=OSError("locked")):
            with self.assertRaises(OSError):
                asyncio.run(self.scheduler._dispatch(client, self.scheduler._pop_expired(1)))
        self.assertEqual(len(self.scheduler.job_heap), 101)
        asyncio.run(self.scheduler._dispatch(client, self.scheduler._pop_expired(1)))
        sent = [mid for call in client.delete_messages.await_args_list for mid in call.args[1]]
        self.assertCountEqual(sent, range(1, 102))
        self.assertFalse(self.scheduler.live)
        self.assertFalse(list(sqlite.keys()))

    def test_batched_restore_yields_and_does_not_duplicate_new_jobs(self):
        for mid in range(1, 6):
            self.add_job(mid)
        restored = module.AutoDeleteScheduler()

        async def check():
            task = asyncio.create_task(restored.init())
            await asyncio.sleep(0)
            self.assertFalse(restored.ready.is_set())
            self.assertEqual(len(restored.live), 2)
            job = module.DeleteJob(99, -1001234567890, 5, "global")
            restored.add_job(job)
            await task
            self.assertTrue(restored.ready.is_set())
            self.assertIs(restored.live[job.key], job)
            self.assertEqual(len(restored.job_heap), 5)

        with patch.object(module, "_RESTORE_BATCH_SIZE", 2):
            asyncio.run(check())

    def test_bulk_cancel_compacts_only_queued_jobs(self):
        inflight = self.add_job(1)
        self.scheduler._pop_expired(1)
        for mid in range(2, 150):
            self.add_job(mid, "global")
        asyncio.run(self.scheduler.remove_jobs(source="global"))
        self.assertFalse(self.scheduler.job_heap)
        self.assertIs(self.scheduler.live[inflight.key], inflight)
        self.scheduler._retry_job(inflight, 5)
        self.assertEqual(len(self.scheduler.job_heap), 1)

    def test_expired_jobs_remain_cancellable(self):
        jobs = [self.add_job(mid) for mid in range(1, 202)]
        self.assertEqual(len(self.scheduler._pop_expired(2)), 201)
        self.assertEqual(asyncio.run(self.scheduler.remove_jobs(source="chat")), 201)
        for job in jobs:
            self.scheduler._retry_job(job, 10)
        self.assertFalse(self.scheduler.live)
        self.assertFalse(self.scheduler.job_heap)
        self.assertFalse(list(sqlite.keys()))

    def test_reset_prevents_inflight_retry(self):
        job = self.add_job()
        self.scheduler._pop_expired(2)
        sqlite[module._timer_key(0)] = 60
        result = asyncio.run(module._handle_reset("reset confirm"))
        self.assertIn("已清除", result)
        self.scheduler._retry_job(job, 10)
        self.assertFalse(self.scheduler.live)
        self.assertNotIn(module._job_key(job.chat_id, job.message_id), sqlite)

    def test_failed_reset_is_retried_before_restoring_jobs(self):
        job = self.add_job()
        key = module._job_key(*job.key)
        sqlite[module._timer_key(0)] = 60
        sqlite["another_plugin"] = True
        with patch.object(self.scheduler, "_db_del", side_effect=OSError("locked")):
            result = asyncio.run(module._handle_reset("reset confirm"))
        self.assertIn("重置未完成", result)
        self.assertTrue(sqlite[module._RESET_KEY])
        self.assertIn(key, sqlite)
        self.assertFalse(self.scheduler.live)
        restored = module.AutoDeleteScheduler()
        asyncio.run(restored.init())
        self.assertFalse(restored.live)
        self.assertFalse(restored.reset_pending)
        self.assertEqual(list(sqlite.keys()), ["another_plugin"])

    def test_interrupted_reset_clears_orphaned_and_legacy_jobs_on_restart(self):
        async def check():
            self.add_job()
            sqlite["autodel.job.123.-321.42"] = True
            sqlite["autodel.idx.-321"] = True
            module._set_excluded(-321, True)
            task = asyncio.create_task(self.scheduler.reset())
            await asyncio.sleep(0)
            self.assertTrue(sqlite[module._RESET_KEY])
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            restored = module.AutoDeleteScheduler()
            await restored.init()
            self.assertTrue(restored.ready.is_set())
            self.assertFalse(restored.live)
            self.assertFalse(list(sqlite.keys()))

        asyncio.run(check())

    def test_bulk_cancel_yields_and_protects_replacement(self):
        async def check():
            first, second, third = (self.add_job(mid) for mid in (1, 2, 3))
            task = asyncio.create_task(self.scheduler.remove_jobs())
            await asyncio.sleep(0)
            self.assertNotIn(first.key, self.scheduler.live)
            self.assertTrue(second.finished)
            replacement = self.add_job(3)
            client = SimpleNamespace(delete_messages=AsyncMock())
            await self.scheduler._dispatch(client, [second, third])
            client.delete_messages.assert_not_awaited()
            await task
            self.assertIs(self.scheduler.live[third.key], replacement)
            self.assertIn(module._job_key(*third.key), sqlite)

        with patch.object(module, "_CLEANUP_BATCH_SIZE", 1):
            asyncio.run(check())

    def test_bulk_sqlite_delete_and_recovery_are_scoped(self):
        sqlite["other.plugin"] = 123
        for mid in range(1, 9):
            self.add_job(mid, 'global' if mid % 2 else 'chat')
        self.assertIsNotNone(module._job_table())
        restored = module.AutoDeleteScheduler()
        with patch.object(module, '_RESTORE_BATCH_SIZE', 2), patch.object(sqlite, 'get', wraps=sqlite.get) as get:
            asyncio.run(restored.init())
            self.assertEqual(get.call_count, 1)  # 只读重置标记，任务按页读取。
        self.assertEqual(len(restored.live), 8)
        with patch.object(sqlite.conn, 'execute', wraps=sqlite.conn.execute) as execute:
            asyncio.run(restored.remove_jobs(source='global'))
            deletes = [c for c in execute.call_args_list if str(c.args[0]).startswith('DELETE')]
            self.assertEqual(len(deletes), 1)
        self.assertEqual(sqlite['other.plugin'], 123)
        again = module.AutoDeleteScheduler()
        with patch.object(module, '_job_table', return_value=None):
            asyncio.run(again.init())
        self.assertEqual(sorted(j.message_id for j in again.live.values()), [2, 4, 6, 8])

    def test_name_cache_expires_and_does_not_store_failures(self):
        client = SimpleNamespace(get_chat=AsyncMock(side_effect=[OSError(), SimpleNamespace(title='甲'), SimpleNamespace(title='乙')]))
        async def check():
            self.assertIn('未知', await module._fetch_chat_name(client, 1))
            self.assertIn('甲', await module._fetch_chat_name(client, 1))
            self.assertIn('甲', await module._fetch_chat_name(client, 1))
            module._name_cache[1] = (0, 'expired')
            self.assertIn('乙', await module._fetch_chat_name(client, 1))
            self.assertEqual(client.get_chat.await_count, 3)
        asyncio.run(check())

    def test_panel_limits_utf16_length_even_with_long_titles(self):
        for i in range(1, 41):
            cid = -1000000000000 - i
            if i <= 20:
                module._set_timer(cid, 60)
            else:
                module._set_excluded(cid, True)
        client = SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(title="😀" * 100)))
        text = asyncio.run(module._build_status_text(client, -1001234567890))
        self.assertLessEqual(len(text.encode("utf-16-le")) // 2, 4096)
        self.assertIn("当前聊天", text)
        self.assertIn("未显示", text)

    def test_completion_does_not_remove_replacement(self):
        old = self.add_job()
        self.scheduler._pop_expired(2)
        current = self.add_job()
        self.scheduler._finish_job(old)
        self.scheduler._retry_job(old, 10)
        self.assertIs(self.scheduler.live[current.key], current)
        self.assertEqual(sqlite[module._job_key(*current.key)], current.to_dict())
        self.assertEqual(self.scheduler.chat_counts[current.chat_id], 1)

    def test_retry_and_completion_update_persistent_state(self):
        job = self.add_job()
        self.scheduler._pop_expired(2)
        self.scheduler._retry_job(job, 20)
        self.assertGreaterEqual(job.due_at, int(time.time()) + 19)
        self.assertEqual(self.scheduler.chat_counts[job.chat_id], 1)
        self.assertEqual(sqlite[module._job_key(*job.key)], job.to_dict())
        self.scheduler._finish_job(job)
        self.assertFalse(self.scheduler.live)
        self.assertFalse(self.scheduler.chat_counts)
        self.assertNotIn(module._job_key(*job.key), sqlite)

    def test_exclusion_only_cancels_global_jobs(self):
        global_job = self.add_job(1, "global")
        chat_job = self.add_job(2, "chat")
        self.scheduler._pop_expired(2)
        asyncio.run(module._handle_exclude([global_job.chat_id], True))
        self.scheduler._retry_job(global_job, 10)
        self.assertNotIn(global_job.key, self.scheduler.live)
        self.assertIs(self.scheduler.live[chat_job.key], chat_job)

    def test_recovery_uses_real_sqlite(self):
        job = self.add_job()
        restored = module.AutoDeleteScheduler()
        asyncio.run(restored.init())
        self.assertEqual(restored.live[job.key].to_dict(), job.to_dict())
        self.assertEqual(restored.chat_counts[job.chat_id], 1)

    def test_invalid_persisted_job_is_removed(self):
        key = module._job_key(-1001234567890, 42)
        sqlite[key] = {"due_at": "bad", "source": "chat"}
        self.assertEqual(self.scheduler._load_jobs_from_db(), [])
        self.assertNotIn(key, sqlite)

    def test_inline_and_forwarded_filters_use_real_pyrogram(self):
        async def check():
            own = User(id=123, first_name="测试", is_self=True)
            message = Message(
                id=1,
                chat=Chat(id=-1001234567890, type=ChatType.SUPERGROUP),
                from_user=own,
                via_bot=User(id=456, first_name="机器人", is_bot=True),
                outgoing=True,
            )
            self.assertTrue(await module._AUTO_DELETE_FILTER(bot, message))
            message.forward_origin = MessageOriginUser(
                sender_user=User(id=789, first_name="转发来源")
            )
            self.assertTrue(await module._AUTO_DELETE_FILTER(bot, message))
            message.from_user = User(id=789, first_name="其他用户", is_self=False)
            message.outgoing = False
            self.assertFalse(await module._AUTO_DELETE_FILTER(bot, message))
        asyncio.run(check())

    def test_time_validation(self):
        self.assertEqual(module.parse_time("1 h 30 m"), 5400)
        for value in ("0 s", "-1 m", "31 d", "1 m 2 minutes"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                module.parse_time(value)

    def test_auto_delete_allows_later_command_handler(self):
        async def check():
            own = User(id=123, first_name="测试", is_self=True)
            message = Message(
                id=99, chat=Chat(id=123, type=ChatType.PRIVATE),
                from_user=own, outgoing=False, text=",help", client=bot,
            )
            read_context.clear()
            sqlite[module._timer_key(123)] = 60
            callback = AsyncMock()
            from pagermaid.listener import listener
            async def handle_command(message: Message):
                await callback(message)
            command = listener(command="autodel_regression_probe")(handle_command)
            registered = next(
                handler for handler in bot.dispatcher.groups[2]
                if getattr(handler, "user_callback", handler.callback) is module._auto_del_handler
            )
            try:
                # 按真实分发顺序先执行自动删除，再执行普通命令包装器。
                with patch.object(module.scheduler, "ensure_worker"):
                    self.assertTrue(await registered.check(bot, message))
                    with self.assertRaises(ContinuePropagation):
                        await registered.callback(bot, message)
                self.assertNotIn((123, 99), read_context)
                self.assertIn((123, 99), module.scheduler.live)
                message.arguments = ""
                with self.assertRaises(ContinuePropagation):
                    await command.get_handler()(bot, message)
                callback.assert_awaited_once_with(message)
                self.assertNotIn((123, 99), read_context)
            finally:
                read_context.clear()
        asyncio.run(check())

    def test_auto_delete_respects_ignored_chats(self):
        async def check():
            message = Message(id=99, chat=Chat(id=123, type=ChatType.PRIVATE), client=bot)
            sqlite[module._timer_key(123)] = 60
            ignore_groups_manager.add_id(123)
            with patch.object(module.scheduler, "ensure_worker") as worker:
                with self.assertRaises(ContinuePropagation):
                    await module._auto_del_handler(bot, message)
            worker.assert_not_called()
            self.assertNotIn((123, 99), module.scheduler.live)
        asyncio.run(check())

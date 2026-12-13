import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from pyrogram.parser import Parser
from pyrogram.enums import ChatType, ParseMode
from pyrogram.types import Chat, Message, User

from plugin_support import bot, load_plugin, sqlite


module = load_plugin("summarize_user")


class SummarizeUserTests(unittest.TestCase):
    def setUp(self):
        sqlite.clear()
        self.user = User(id=42, first_name="本人", is_self=True)
        self.saved = Chat(id=42, type=ChatType.PRIVATE)
        self.group = Chat(id=-1001234567890, type=ChatType.SUPERGROUP)

    def command(self, args, chat=None):
        return SimpleNamespace(chat=chat or self.saved, from_user=self.user, outgoing=False,
                               parameter=args, edit=AsyncMock(), reply=AsyncMock(), delete=AsyncMock())

    def test_setapi_only_in_saved_messages_and_truthful_deletion_status(self):
        async def check():
            for chat in (self.group, Chat(id=9, type=ChatType.PRIVATE)):
                cmd = self.command(["setapi", "dummy"], chat)
                await module.summarize_user(bot, cmd)
                self.assertNotIn(module.API_KEY_KEY, sqlite)
                self.assertIn("收藏夹", cmd.edit.call_args.args[0])
                self.assertNotIn("dummy", cmd.edit.call_args.args[0])
            for result in (True, False, OSError()):
                cmd = self.command(["setapi", "dummy"])
                cmd.delete.side_effect = [result]
                await module.summarize_user(bot, cmd)
                self.assertEqual(sqlite[module.API_KEY_KEY], "dummy")
                self.assertEqual("无法确认" in cmd.reply.call_args.args[0], result is not True)
        asyncio.run(check())

    def test_foreign_message_or_private_link_is_not_analyzed(self):
        async def check():
            sqlite[module.API_KEY_KEY] = "dummy"
            for chat in (self.saved, self.group):
                client = SimpleNamespace(get_chat=AsyncMock(return_value=chat),
                    get_messages=AsyncMock(return_value=Message(id=12, chat=self.saved, from_user=self.user)),
                    search_messages=AsyncMock())
                cmd = self.command(["-l", "https://t.me/example/12"])
                await module.summarize_user(client, cmd)
                client.search_messages.assert_not_called()
                if chat is self.saved:
                    client.get_messages.assert_not_called()
        asyncio.run(check())

    def test_scanning_is_bounded_and_filters_chat_and_sender(self):
        async def search(chat_id, from_user, limit):
            self.assertEqual(limit, 4)
            yield Message(id=4, text="ok", chat=self.group, from_user=self.user)
            yield Message(id=3, text="other chat", chat=self.saved, from_user=self.user)
            yield Message(id=2, text="other sender", chat=self.group, from_user=User(id=9, first_name="other"))
            yield Message(id=1, chat=self.group, from_user=self.user)
            self.fail("read beyond scan limit")
        with patch.object(module, "MAX_SCAN_MESSAGES", 4):
            texts, limited = asyncio.run(module._fetch_messages(
                SimpleNamespace(search_messages=search), self.group.id, 42, 100))
        self.assertEqual(texts, ["[] ok"])
        self.assertTrue(limited)

    def test_cancel_interrupts_active_analysis_and_releases_slot(self):
        async def check():
            started = asyncio.Event()
            async def analyze(*args):
                started.set()
                await asyncio.Event().wait()
            with patch.object(module, "_analyze", analyze):
                first = self.command([])
                task = asyncio.create_task(module.summarize_user(bot, first))
                await asyncio.wait_for(started.wait(), 2)
                second = self.command([])
                await module.summarize_user(bot, second)
                self.assertIn("已有", second.edit.call_args.args[0])
                await module.summarize_user(bot, self.command(["cancel"]))
                await asyncio.wait_for(task, 2)
                self.assertIn("停止", first.edit.call_args.args[0])
                self.assertFalse(module._active_tasks)
        asyncio.run(check())

    def test_token_budget_and_output_limit(self):
        self.assertEqual(len(module._chunk_texts(["中" * 4000] * 2)), 2)
        self.assertEqual(len(module._chunk_texts(["a" * 4000] * 2)), 1)
        async def check():
            response = httpx.Response(200, request=httpx.Request("POST", "https://example.invalid"),
                json={"choices": [{"message": {"content": "ok"}, "finish_reason": "length"}]})
            with patch.object(module._http_client, "post", AsyncMock(return_value=response)) as post:
                result = await module._call_llm("text", "prompt", "dummy", "https://example.invalid", "model")
                self.assertIn("上限", result)
                self.assertEqual(post.call_args.kwargs["json"]["max_tokens"], module.MAX_OUTPUT_TOKENS)
                with self.assertRaisesRegex(ValueError, "预算"):
                    await module._call_llm("中" * 20000, "prompt", "dummy", "https://example.invalid", "model")
                post.assert_awaited_once()
        asyncio.run(check())

    def test_endpoint_and_link_parsing(self):
        self.assertEqual(
            module._build_chat_completions_url("https://example.com/v1/"),
            "https://example.com/v1/chat/completions",
        )
        self.assertEqual(
            module._parse_message_link("https://t.me/c/1234567890/25/42"),
            (-1001234567890, 42),
        )
        self.assertEqual(module._normalize_peer_identifier("12345"), 12345)
        self.assertEqual(module._parse_message_link("https://t.me/c/123456789/42"), (-1000123456789, 42))
        self.assertEqual(module._parse_message_link("https://t.me/c/12345678901/42"), (-1012345678901, 42))
        self.assertEqual(module._parse_message_link("https://t.me/example/4?comment=9"), (None, None))
        for flags in (["-g"], ["-l", "url", "-g", "id"], ["-g", "0"]):
            with self.assertRaises(ValueError):
                module._extract_flags(flags)

    def test_response_extraction_and_redaction(self):
        self.assertEqual(
            module._extract_content({"choices": [{"message": {"content": "报告"}}]}),
            "报告",
        )
        self.assertIsNone(module._extract_content({"choices": []}))
        self.assertNotIn(
            "secret-value", module._response_preview({"error": "secret-value"}, "secret-value")
        )

    def test_url_validation(self):
        self.assertTrue(module._valid_api_url("https://example.com/v1"))
        self.assertTrue(module._valid_api_url("http://127.0.0.1:1/v1"))
        self.assertFalse(module._valid_api_url("http://example.com/v1"))

    def test_long_report_with_real_telegram_parser(self):
        async def check():
            parts = module._build_result_messages(
                "<blockquote>报告</blockquote>\n",
                "💬 测试内容",
                ("**内容** `代码` & <文字> 😀\n" * 1000),
            )
            self.assertGreater(len(parts), 1)
            parser = Parser(bot)
            for part in parts:
                parsed = await parser.parse(part, ParseMode.HTML)
                self.assertLessEqual(module._telegram_length(part), 4096)
                self.assertTrue(parsed["message"])
            local = module._build_local_result_message("报告\n", "", "内容" * 5000)
            self.assertIn("已截断", local)
            self.assertLessEqual(module._telegram_length(local), 4096)
        asyncio.run(check())

    def test_map_failure_stops_later_batches_with_real_httpx(self):
        async def check():
            self.assertIsInstance(module._http_client, httpx.AsyncClient)
            requests = []

            async def record_request(request):
                requests.append(request.url)

            module._http_client.event_hooks["request"].append(record_request)
            try:
                # 独立断网容器的端口 1 没有监听服务，触发真实连接失败。
                with self.assertRaisesRegex(Exception, "API 请求失败"):
                    await module._map_reduce_summary(
                        ["文字" * 2000] * 8,
                        "",
                        "http://127.0.0.1:1/v1",
                        "test",
                    )
                self.assertEqual(len(requests), module.MAX_CONCURRENT_REQUESTS)
            finally:
                module._http_client.event_hooks["request"].remove(record_request)
                await module._http_client.aclose()
        asyncio.run(check())

    def test_reduce_bounds_long_partials_and_reports_truncation(self):
        llm = AsyncMock(side_effect=["字" * 10000, "文" * 10000, "综合"])
        with patch.object(module, "_call_llm", llm):
            report = asyncio.run(module._map_reduce_summary(["中" * 4000] * 2, "key", "url", "model"))
        combined = llm.call_args.args[0]
        self.assertIn("截断", report)
        self.assertIn("第 2 段", combined)
        self.assertLessEqual(module._estimated_tokens(combined), module.CHUNK_TOKEN_BUDGET)

    def test_analysis_chunk_limit(self):
        async def check():
            with self.assertRaisesRegex(Exception, "单次最多允许"):
                await module._map_reduce_summary(
                    ["文字" * 2000] * 21, "", "http://127.0.0.1:1/v1", "test"
                )
        asyncio.run(check())

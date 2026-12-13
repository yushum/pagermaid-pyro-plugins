import unittest
from io import BytesIO
from unittest.mock import AsyncMock, patch

import test_linkcopy
from plugin_support import AsyncPluginTestCase
from pyrogram import errors, raw
from pyrogram.enums import ChatType, MessageEntityType
from pyrogram.types import Chat, Message

module = test_linkcopy.module


class LinkCopyCommentTests(AsyncPluginTestCase):
    photo = test_linkcopy.LinkCopyTests.photo
    set_source = test_linkcopy.LinkCopyTests.set_source

    def setUp(self):
        test_linkcopy.LinkCopyTests.setUp(self)
        self.enterContext(patch.object(module, "BATCH_DELAY", 0))
        self.channel = Chat(id=-1001234567890, type=ChatType.CHANNEL)
        self.command.arguments = "https://t.me/xiaochen23333/15925 --comments"
        self.post = Message(id=15925, chat=self.channel, text="原帖")
        self.set_source(self.post)

    def tearDown(self):
        self.assertFalse(module._batches)
        self.assertFalse(module._active)

    def pages(self, *pages):
        peer = raw.types.InputPeerChannel(channel_id=3905000521, access_hash=1)
        for page in pages:
            for item in page:
                item.chat = Chat(id=-1003905000521, type=ChatType.SUPERGROUP)
                if not item.reply_to_message_id:
                    item.reply_to_message_id = 100
        thread = self.enterContext(patch.object(module, "_comment_thread", return_value=(peer, 100)))
        self.enterContext(patch.object(module, "_comment_page", side_effect=[*pages, []]))
        return thread

    async def test_channel_and_linked_group_across_sparse_pages_and_nested_replies(self):
        group_id, channel_id, other_id = 1111111111, 1234567890, 2222222222
        group = raw.types.PeerChannel(channel_id=group_id)
        channel = raw.types.PeerChannel(channel_id=channel_id)
        peers = [raw.types.InputPeerChannel(channel_id=mid, access_hash=1)
                 for mid in (channel_id, group_id)]
        self.client.resolve_peer = AsyncMock(side_effect=peers)
        self.client.message_cache = AsyncMock()
        chats = [
            raw.types.Channel(
                id=mid, title="同名", photo=raw.types.ChatPhotoEmpty(), date=1,
                megagroup=mid == group_id, broadcast=mid != group_id, access_hash=1,
            ) for mid in (group_id, channel_id, other_id)
        ]
        root = raw.types.Message(id=100, peer_id=group, date=1, message="自动转发", from_id=channel)

        def reply(mid, sender, text, parent=100):
            return raw.types.Message(
                id=mid, peer_id=group, from_id=sender, date=mid, message=text,
                reply_to=raw.types.MessageReplyHeader(
                    reply_to_msg_id=parent, reply_to_top_id=100 if parent != 100 else None,
                ),
            )

        def page(*items):
            return raw.types.messages.Messages(
                messages=list(items), chats=chats, topics=[],
                users=[raw.types.User(id=1, first_name="同名")],
            )

        nested = reply(9000, channel, "楼中楼", parent=8888)
        nested.entities = [raw.types.MessageEntityBold(offset=0, length=2)]
        responses = [
            raw.types.messages.DiscussionMessage(messages=[root], unread_count=0, chats=chats, users=[]),
            page(nested, reply(8888, raw.types.PeerUser(user_id=1), "普通用户")),
            page(reply(3200, raw.types.PeerChannel(channel_id=other_id), "其他频道"),
                 reply(3100, group, "匿名管理员")),
            page(reply(200, channel, "第一条"), root),
        ]
        self.client.invoke = AsyncMock(side_effect=[
            raw.core.TLObject.read(BytesIO(response.write())) for response in responses
        ])
        self.command.message_thread_id = 7
        self.command.reply_to_message_id = 6
        await module.linkcopy(self.client, self.command)

        requests = [call.args[0] for call in self.client.invoke.await_args_list]
        self.assertEqual(requests[0].msg_id, 15925)
        self.assertEqual([req.offset_id for req in requests[1:]], [0, 8888, 3100])
        for request in requests[1:]:
            self.assertIsInstance(request, raw.functions.messages.GetReplies)
            self.assertIs(request.peer, peers[1])
            self.assertEqual((request.msg_id, request.add_offset), (100, 0))
        sends = [call.kwargs for call in self.client.send_message.await_args_list]
        self.assertEqual(
            [item["text"] for item in sends], ["原帖", "第一条", "匿名管理员", "楼中楼"],
        )
        self.assertEqual(sends[-1]["entities"][0].type, MessageEntityType.BOLD)
        for item in sends:
            self.assertEqual((item["message_thread_id"], item["reply_to_message_id"]), (7, 6))
        self.client.delete_messages.assert_awaited_once()

    async def test_short_flag_copies_linked_group_albums_but_not_other_groups(self):
        self.command.arguments = "https://t.me/xiaochen23333/15925 -c"
        group = Chat(id=-1003905000521, type=ChatType.SUPERGROUP)
        other = Chat(id=-1003905000522, type=ChatType.SUPERGROUP)
        # 复现 143 条媒体跨越 100 条分页边界，第二页接续同一相册。
        items = [
            self.photo(mid, album=str((mid - 69457) // 10), sender_chat=group)
            for mid in range(69599, 69456, -1)
        ]
        for item in items:
            item.chat = group
        self.pages(items[:100], items[100:] + [
            Message(id=69456, text="其他群组", chat=group, sender_chat=other),
            Message(id=69455, text="自动转发", chat=group, sender_chat=group, automatic_forward=True),
        ])
        await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_awaited_once()
        self.assertEqual(self.client.send_message.call_args.kwargs["text"], "原帖")
        albums = [call.kwargs["media"] for call in self.client.send_media_group.await_args_list]
        self.assertEqual([len(album) for album in albums], [10] * 14 + [3])
        self.assertEqual(
            [item.media for album in albums for item in album],
            [f"photo-{mid}" for mid in range(69457, 69600)],
        )
        self.client.delete_messages.assert_awaited_once()

    async def test_album_members_are_filtered_and_grouped_across_pages(self):
        items = [self.photo(mid, album="group", sender_chat=self.channel) for mid in (101, 102, 103)]
        items[1].sender_chat = None
        self.pages([items[2]], [items[2], items[1], items[0]])
        await module.linkcopy(self.client, self.command)
        self.client.get_media_group.assert_not_called()
        self.client.send_media_group.assert_awaited_once()
        media = self.client.send_media_group.call_args.kwargs["media"]
        self.assertEqual([item.media for item in media], ["photo-101", "photo-103"])
        self.client.delete_messages.assert_awaited_once()

    async def test_reply_input_single_uses_first_album_member_for_discussion_only(self):
        self.command.arguments = "-c -s"
        self.command.reply_to_message = Message(id=5, text="https://t.me/example/42")
        self.command.reply_to_message_id = 5
        post = [self.photo(mid, album="post") for mid in (42, 41)]
        self.set_source(post[0])
        self.client.get_media_group = AsyncMock(return_value=post)
        thread = self.pages([self.photo(mid, album="group", sender_chat=self.channel) for mid in (104, 103)])
        await module.linkcopy(self.client, self.command)
        self.assertEqual(thread.call_args.args[1].message_id, 41)
        sends = [call.kwargs for call in self.client.send_photo.await_args_list]
        self.assertEqual([item["photo"] for item in sends], ["photo-42", "photo-103", "photo-104"])
        self.assertTrue(all("reply_to_message_id" not in item for item in sends))
        self.client.send_media_group.assert_not_called()

    async def test_comment_limit_stops_before_any_send(self):
        self.pages([Message(id=103, text="评论"), Message(id=102, text="评论")])
        with patch.object(module, "COMMENT_SCAN_LIMIT", 1):
            await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_not_called()
        self.assertIn("扫描超过", self.client.edit_message_text.call_args.args[2])

    async def test_no_matching_comments_copies_only_post(self):
        self.pages([
            Message(id=102, text="自动转发", sender_chat=self.channel, automatic_forward=True),
            Message(id=101, text="普通评论"),
        ])
        await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_awaited_once()
        self.assertEqual(self.client.send_message.call_args.kwargs["text"], "原帖")
        self.client.delete_messages.assert_awaited_once()

    async def test_no_discussion_copies_only_post(self):
        with patch.object(module, "_comment_thread", side_effect=errors.MsgIdInvalid()):
            await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_awaited_once()
        self.client.delete_messages.assert_awaited_once()

    async def test_inaccessible_discussion_does_not_send_partial_results(self):
        with patch.object(module, "_comment_thread", side_effect=errors.ChannelPrivate()):
            await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_not_called()
        self.client.delete_messages.assert_not_called()
        self.assertIn("无法访问来源", self.client.edit_message_text.call_args.args[2])

    async def test_cancel_after_post_never_starts_comments(self):
        self.pages([Message(id=101, text="评论", sender_chat=self.channel)])

        async def stop(**kwargs):
            module._batches[self.command.chat.id].stop.set()
            return Message(id=123)

        self.client.send_message.side_effect = stop
        await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_awaited_once()
        self.client.delete_messages.assert_not_called()
        self.assertIn("已停止", self.client.edit_message_text.call_args.args[2])

    async def test_rejects_comment_range_and_non_channel_sources(self):
        for flag in ("-c", "--comments"):
            for args in ("t.me/example/42?comment=66", "t.me/example/42 t.me/example/43"):
                self.command.arguments = f"{args} {flag}"
                with self.assertRaisesRegex(module.LinkCopyError, "单个频道帖子"):
                    module._request(self.command)
        self.command.arguments = f"t.me/example/{self.post.id} --comments"
        self.post.chat = Chat(id=self.origin.id, type=ChatType.SUPERGROUP)
        await module.linkcopy(self.client, self.command)
        self.client.send_message.assert_not_called()
        self.assertIn("频道帖子", self.client.edit_message_text.call_args.args[2])

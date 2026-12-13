import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from pyrogram.enums import ChatType
from pyrogram.types import Chat, User

from plugin_support import bot, load_plugin, sqlite


su = load_plugin('summarize_user')


class ProfileTests(unittest.TestCase):
    def setUp(self):
        sqlite.clear()
        su._pending_deletes.clear()
        self.user = User(id=42, first_name='本人', is_self=True)
        self.saved = Chat(id=42, type=ChatType.PRIVATE)
        self.group = Chat(id=-1001234567890, type=ChatType.SUPERGROUP)

    def message(self, raw, chat=None):
        return SimpleNamespace(chat=chat or self.saved, from_user=self.user, outgoing=True,
                               arguments=raw, parameter=raw.split(' '), reply_to_message=None,
                               edit=AsyncMock(), delete=AsyncMock(return_value=True), reply=AsyncMock())

    def manage(self, raw):
        return su._manage(su._settings(), raw)

    def test_migrate_once_and_delete_last(self):
        sqlite[su.API_KEY_KEY] = 'secret'
        sqlite[su.MODEL_KEY] = 'model'
        sqlite[su.DISPLAY_MODEL_KEY] = 'Example'
        sqlite[su.BASE_URL_KEY] = 'https://example.invalid/v1'
        sqlite[su.PROMPT_KEY] = 'global'
        sqlite[su._context_key('model')] = 32768
        sqlite[su._price_key('model')] = ('1', '2')
        state = su._settings()
        self.assertEqual(state['prompt'], 'global')
        self.assertEqual(su._select(state), ('default', dict(key='secret', model='model', display='Example',
                         url='https://example.invalid/v1', context=32768, price=('1', '2'))))
        self.assertNotIn(su.API_KEY_KEY, sqlite)
        self.assertNotIn('secret', self.manage('show'))
        self.manage('del default')
        self.manage('del default confirm')
        self.assertFalse(su._settings()['profiles'])
        self.assertIsNone(su._settings()['default'])
        with self.assertRaises(su.AnalysisError):
            su._select(su._settings())

    def test_multiline_add_and_prompt_scope(self):
        cmd = self.message('api add alpha\nmodel=example\nurl=https://example.invalid/v1\nkey=secret=123456\n'
                           'display=My Model\ncontext=32768\nprice=0.25,1.5\nprompt=local prompt')
        client = SimpleNamespace(send_message=AsyncMock())
        asyncio.run(su.summarize_user(client, cmd))
        cmd.delete.assert_awaited_once()
        self.assertEqual(client.send_message.call_args.args[0], self.saved.id)
        self.assertNotIn('secret=123456', client.send_message.call_args.args[1])
        self.assertIn('My Model', self.manage('list'))
        name, profile = su._select(su._settings())
        self.assertEqual(name, 'alpha')
        self.assertEqual(profile['key'], 'secret=123456')
        self.assertEqual(profile['price'], ('0.25', '1.5'))
        self.assertEqual(profile['context'], 32768)
        self.manage('prompt global prompt')
        self.assertEqual(su._plan_analysis(['x'], profile, su._settings()['prompt']).prompt, 'local prompt')
        self.manage('edit alpha prompt clear')
        state = su._settings()
        self.assertEqual(su._plan_analysis(['x'], su._select(state)[1], state['prompt']).prompt, 'global prompt')

    def test_validation_is_atomic_and_key_does_not_follow_url(self):
        self.manage('add one m https://example.invalid/v1 old-key')
        for invalid in ('add one x https://other.invalid key', 'add all x https://other.invalid key',
                        'add 9 x https://other.invalid key', 'add b m http://example.invalid key',
                        'add b\nkey=secret\nmodel=m\nurl=https://example.invalid\nmodel=m2',
                        'edit one url https://other.invalid', 'edit one url https://user@other.invalid key',
                        'edit one url https://other.invalid?token=secret key', 'edit one key two values',
                        'edit one invalid secret', 'copy one one', 'use unknown'):
            with self.subTest(invalid=invalid), self.assertRaises(su.AnalysisError):
                self.manage(invalid)
        self.assertEqual(su._select(su._settings())[1]['key'], 'old-key')
        self.manage('edit one url https://other.invalid new-key')
        self.assertEqual(su._select(su._settings())[1]['key'], 'new-key')
        self.assertIn('other.invalid', self.manage('show'))
        self.assertNotIn('new-key', self.manage('show'))

    def test_copy_rename_switch_and_delete_confirmation(self):
        self.manage('add one model https://example.invalid key')
        self.manage('copy one two')
        self.manage('rename one primary')
        self.assertEqual(su._settings()['default'], 'primary')
        with self.assertRaises(su.AnalysisError):
            self.manage('del primary')
        self.manage('use 2')
        self.assertEqual(su._settings()['default'], 'two')
        with self.assertRaises(su.AnalysisError):
            self.manage('del primary confirm')
        with patch.object(su.time, 'monotonic', return_value=100):
            self.manage('del primary')
        with patch.object(su.time, 'monotonic', return_value=161), self.assertRaises(su.AnalysisError):
            self.manage('del primary confirm')
        self.manage('del primary')
        self.manage('edit primary display New Name')
        with self.assertRaises(su.AnalysisError):
            self.manage('del primary confirm')
        self.manage('del primary')
        self.manage('del primary confirm')
        self.assertEqual(list(su._settings()['profiles']), ['two'])

    def test_temporary_selection_and_inflight_default_switch(self):
        self.manage('add a modelA https://first.invalid keyA')
        self.manage('add b modelB https://second.invalid keyB')
        self.manage('edit b display Public Name')
        client = SimpleNamespace(get_users=AsyncMock(return_value=self.user))
        for raw, expected, after in [('-a b @user', 'modelB', 'a'), ('@user', 'modelA', 'b')]:
            async def fetch(*args):
                if raw == '@user':
                    self.manage('use b')
                return ['text'], False
            cmd = self.message(raw, self.group)
            with patch.object(su, '_fetch_messages', side_effect=fetch), \
                    patch.object(su, '_call_llm', return_value=su.Completion('done')) as call:
                asyncio.run(su.summarize_user(client, cmd))
            self.assertEqual(call.await_args.args[4], expected)
            self.assertEqual(su._settings()['default'], after)
            report = cmd.edit.call_args.args[0]
            self.assertIn('Public Name' if expected == 'modelB' else expected, report)
            self.assertNotIn('invalid', report)
            self.assertNotIn('keyB', report)

    def test_invalid_or_ambiguous_selection_never_falls_back(self):
        self.manage('add a modelA https://first.invalid keyA')
        for raw in ('-a', '-a a -a a', '-a unknown', '-a 0', '-a -g @group', '-l -a a', '--api=b'):
            with patch.object(su, '_fetch_messages') as fetch:
                cmd = self.message(raw, self.group)
                asyncio.run(su.summarize_user(bot, cmd))
                fetch.assert_not_awaited()
                self.assertIn('❌', cmd.edit.call_args.args[0])
        self.assertEqual(su._extract_flags('-g -100123 -a a 100 @user'.split()),
                         (['100', '@user'], -100123, None, 'a'))
        self.assertEqual(su._extract_flags('-a b -l link 500'.split()), (['500'], None, 'link', 'b'))

    def test_diagnostics_no_history_no_gateway_error_echo(self):
        self.manage('add a m https://first.invalid/v1 keyA')
        self.manage('add b n https://second.invalid/v1/chat/completions keyB')
        self.manage('prompt PRIVATE')
        async def respond(url, *, json, headers):
            self.assertNotIn('PRIVATE', str(json))
            self.assertEqual(json['messages'][-1]['content'], 'ping')
            request = httpx.Request('POST', url)
            if 'first' in url:
                self.assertEqual(headers['Authorization'], 'Bearer keyA')
                return httpx.Response(200, request=request, json={'choices': [{'message': {'content': 'ok'}}]})
            return httpx.Response(401, request=request, json={'error': {'message': 'PRIVATE'}})
        cmd = self.message('api test all')
        with patch.object(su._http_client, 'post', side_effect=respond) as post:
            asyncio.run(su.summarize_user(bot, cmd))
        self.assertEqual(post.await_count, 2)
        text = cmd.edit.call_args.args[0]
        self.assertIn('HTTP 200', text)
        self.assertIn('HTTP 401', text)
        self.assertNotIn('PRIVATE', text)
        cmd = self.message('api models b')
        response = httpx.Response(200, request=httpx.Request('GET', 'https://second.invalid'),
                                  json={'data': [{'id': 'model-x'}, {'id': 'keyB'}, {'id': '<tag>'}]})
        with patch.object(su._http_client, 'get', return_value=response) as get:
            asyncio.run(su.summarize_user(bot, cmd))
        get.assert_awaited_once_with('https://second.invalid/v1/models', headers={'Authorization': 'Bearer keyB'})
        self.assertEqual(cmd.edit.call_args.args[0], 'b：1 个模型\nmodel-x')

    def test_diagnostics_and_management_only_in_saved_messages(self):
        self.manage('add a m https://first.invalid/v1 keyA')
        with patch.object(su, '_diagnose') as diagnose:
            for raw in ('api test all', 'api models', 'api edit a key keyB', 'api show', 'api list'):
                cmd = self.message(raw, self.group)
                asyncio.run(su.summarize_user(bot, cmd))
                self.assertIn('收藏夹', cmd.edit.call_args.args[0])
                self.assertNotIn('key', cmd.edit.call_args.args[0])
            diagnose.assert_not_awaited()
        self.assertEqual(su._select(su._settings())[1]['key'], 'keyA')

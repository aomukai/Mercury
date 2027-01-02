import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from mercury.gateway import dispatch_mercury_input, _thread_key
from mercury.local_tasks import MercuryTaskService
from tests.test_mercury_stage_c import FakeClient, FakeCores, QueueRunner, QueueAdapter


class SharedTasks(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.config = dict(state_db=root.name + '/tasks', local_workspace_id='w1',
                           personal_root=root.name, personal_port=8877, local_workspace_path=root.name)
        self.client = FakeClient()
        self.service = MercuryTaskService(self.config, self.client, FakeCores())
        self.service.ensure_watcher = Mock()
        self.runner = QueueRunner(QueueAdapter(), self.service)
        self.source = SimpleNamespace(platform='discord', user_id='u', chat_id='c', thread_id=None, message_id='m')
        self.key = _thread_key(self.source)
        self.first, self.second = [dict(conversationId=x*32, turnId=x, workspaceId='w1',
                                        states=['running'], live=True) for x in 'ab']
        self.client.active_tasks = Mock(return_value=dict(tasks=[self.first, self.second]))

    async def send(self, text):
        event = SimpleNamespace(text=text, media_urls=[], message_id='m')
        return await dispatch_mercury_input(self.runner, event, self.source, {})

    async def test_independent_host_starts_do_not_capture_chat(self):
        for objective in ['one', 'two']:
            self.assertIn('started', await self.send('/task ' + objective))
        self.assertEqual(len(self.service.store.subscriptions()), 2)
        self.assertIsNone(self.service.store.active_task(self.key))
        for _, path, body in self.client.calls:
            self.assertTrue(path.endswith('/native/start'))
            self.assertEqual(body['continuationOwner'], 'host')
            self.assertNotIn('conversationId', body)
        with patch('mercury.gateway.handle_mercury_event', AsyncMock(return_value='chat')):
            self.assertEqual(await self.send('hello'), 'chat')
        self.client.active_tasks.assert_not_called()

    async def test_join_follows_rollover_and_decision_then_detaches(self):
        self.assertIn('aaaaaaaa', await self.send('/tasks'))
        await self.send('/join aaaaaaaa')
        self.client.conversation = Mock(return_value=dict(turns=[
            dict(id='a', continuation=dict(sessionId='successor'))]))
        self.first['turnId'] = 'successor'
        await self.send('keep going')
        self.assertTrue(self.client.calls[-1][1].endswith('/successor/steer'))
        self.first.update(live=False, decisionId='d', states=['decision'])
        await self.send('yes')
        self.assertEqual(self.client.calls[-1][2], dict(decisionId='d', answer='yes'))
        self.assertTrue(self.client.calls[-1][1].endswith('/successor/answer'))
        await self.send('/join bbbbbbbb')
        await self.send('/cancel')
        self.assertTrue(self.client.calls[-1][1].endswith('/b/cancel'))
        self.assertFalse(self.service.focus)
        self.assertEqual(len(self.client.calls), 3)

    async def test_join_is_scoped_and_stale_input_is_not_replayed(self):
        self.first['workspaceId'] = 'another'
        self.assertNotIn('aaaaaaaa', await self.send('/tasks'))
        await self.send('/join aaaaaaaa')
        self.assertFalse(self.service.focus)
        await self.send('/join bbbbbbbb')
        self.source.user_id = 'other'
        with patch('mercury.gateway.handle_mercury_event', AsyncMock(return_value='chat')):
            self.assertEqual(await self.send('hello'), 'chat')
        self.source.user_id = 'u'
        self.client.active_tasks.return_value = dict(tasks=[])
        self.assertIn('not forwarded', await self.send('answer'))
        self.assertFalse(self.service.focus)
        self.assertFalse(self.client.calls)

    async def test_restart_observer_follows_host_without_resubmitting(self):
        await self.send('/task one')
        row, = self.service.store.subscriptions()
        restarted = MercuryTaskService(self.config, self.client, FakeCores())
        restarted._send = AsyncMock(return_value=True)
        self.client.turn = Mock(side_effect=[
            dict(state='complete', continuation=dict(state='started', sessionId='new')),
            dict(state='complete', pendingDecision=dict(question='Which file?')),
            dict(state='complete', continuation=dict(state='failed', message='Capture failed'),
                 answer='[MYCELIUM_CHECKPOINT]\nprivate')])
        with patch('mercury.local_tasks.asyncio.sleep', AsyncMock()):
            await restarted._observe(self.runner, self.source, row['task_id'])
        self.assertEqual(restarted.store.subscriptions(), [])
        self.assertEqual(len(self.client.calls), 1)
        self.assertIn('Which file?', restarted._send.await_args_list[0].args[2])
        self.assertIn('Capture failed', restarted._send.await_args.args[2])
        self.assertNotIn('MYCELIUM', str(restarted._send.await_args_list))

    async def test_reused_ide_conversation_is_not_a_successor(self):
        await self.send('/join aaaaaaaa')
        self.client.conversation = Mock(return_value=dict(turns=[dict(id='a', terminal=True)]))
        self.first['turnId'] = 'unrelated'
        self.assertIn('not sent', await self.send('do it'))
        self.assertFalse(self.client.calls)
        self.assertFalse(self.service.focus)

    async def test_back_to_chat_leaves_both_tasks_alone(self):
        await self.send('/join aaaaaaaa')
        await self.send('/chat')
        with patch('mercury.gateway.handle_mercury_event', AsyncMock(return_value='chat')):
            self.assertEqual(await self.send('hello'), 'chat')
        self.assertFalse(self.client.calls)
        self.assertFalse(self.service.focus)

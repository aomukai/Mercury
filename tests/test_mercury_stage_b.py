import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mercury import proxy
from mercury.gateway import _attachment_entries, _thread_key, handle_mercury_event


class MercuryHelperTests(unittest.TestCase):
    def test_skill_list_and_view_are_path_safe(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            skill_dir = root / "research" / "demo"
            skill_dir.mkdir(parents=True)
            (skill_dir / "SKILL.md").write_text("---\nname: demo\ndescription: A demo skill.\n---\n# Demo\n", encoding="utf-8")
            (skill_dir / "references").mkdir()
            (skill_dir / "references" / "notes.md").write_text("detail", encoding="utf-8")
            with mock.patch.object(proxy, "SKILLS_DIR", root):
                listing = proxy.skills_list()
                self.assertEqual(listing["count"], 1)
                self.assertEqual(listing["skills"][0]["name"], "demo")
                viewed = proxy.skill_view("demo", "references/notes.md")
                self.assertEqual(viewed["text"], "detail")
                escaped = proxy.skill_view("demo", "../../outside.md")
                self.assertIn("error", escaped)

    def test_thread_key_is_per_user_and_thread(self):
        a = SimpleNamespace(platform="discord", chat_id="c", thread_id=None, user_id="u1")
        b = SimpleNamespace(platform="discord", chat_id="c", thread_id=None, user_id="u2")
        c = SimpleNamespace(platform="discord", chat_id="c", thread_id="t1", user_id="u1")
        self.assertEqual(_thread_key(a), "discord|c||u1")
        self.assertNotEqual(_thread_key(a), _thread_key(b))
        self.assertNotEqual(_thread_key(a), _thread_key(c))

    def test_attachment_entries_text_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "note.md"
            path.write_text("hello memory", encoding="utf-8")
            event = SimpleNamespace(media_urls=[str(path)], media_types=["text/markdown"], media_filenames=["note.md"])
            entries = _attachment_entries(event)
            self.assertEqual(entries[0]["name"], "note.md")
            self.assertEqual(entries[0]["text"], "hello memory")

    def test_dispatch_conversation_mapping(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = proxy.Dispatches(Path(tmp) / "state.sqlite3")
            self.assertIsNone(store.conversation("discord|c||u1"))
            store.set_conversation("discord|c||u1", "conv-1")
            self.assertEqual(store.conversation("discord|c||u1"), "conv-1")
            store.set_conversation("discord|c||u1", "conv-2")
            self.assertEqual(store.conversation("discord|c||u1"), "conv-2")
            self.assertIsNone(store.conversation_for("discord|c||u1", "core-a"))
            store.set_conversation_for("discord|c||u1", "core-a", "card-conv-a")
            store.set_conversation_for("discord|c||u1", "core-b", "card-conv-b")
            self.assertEqual(store.conversation_for("discord|c||u1", "core-a"), "card-conv-a")
            self.assertEqual(store.conversation_for("discord|c||u1", "core-b"), "card-conv-b")
            store.set_conversation_for("discord|c||u1", "core-a", "card-conv-a2")
            self.assertEqual(store.conversation_for("discord|c||u1", "core-a"), "card-conv-a2")
            self.assertEqual(store.conversation_for("discord|c||u1", "core-b"), "card-conv-b")
            self.assertIsNone(store.thread_uid("discord|c||u1"))
            store.set_thread_uid("discord|c||u1", "stable-uid")
            self.assertEqual(store.thread_uid("discord|c||u1"), "stable-uid")


class ProxyLoopTests(unittest.TestCase):
    def setUp(self):
        with proxy.STATE.lock:
            proxy.STATE.pending.clear()
            proxy.STATE.turns.clear()

    def test_internal_tool_loop_returns_final_response(self):
        requests = []
        responses = [
            {"choices": [{"message": {"role": "assistant", "content": None, "tool_calls": [
                {"id": "call-1", "type": "function", "function": {"name": "skills_list", "arguments": "{}"}},
            ]}, "finish_reason": "tool_calls"}]},
            {"choices": [{"message": {"role": "assistant", "content": "final answer"}}]},
        ]

        def fake_upstream(payload):
            requests.append(payload)
            return responses.pop(0)

        with mock.patch.object(proxy, "_upstream", side_effect=fake_upstream), \
             mock.patch.object(proxy, "_run_internal_tool", return_value='{"count": 1}') as run:
            result = proxy.run_chat({"model": "m", "messages": [
                {"role": "system", "content": "base"}, {"role": "user", "content": "hi"},
            ], "tools": [{"type": "function", "function": {"name": "recall_memories", "parameters": {"type": "object", "properties": {}}}}]})
        self.assertEqual(result["choices"][0]["message"]["content"], "final answer")
        self.assertEqual(len(requests), 2)
        self.assertIn(proxy.MERCURY_PROMPT, requests[0]["messages"][0]["content"])
        self.assertTrue(any(t["function"]["name"] == "skills_list" for t in requests[0]["tools"]))
        self.assertEqual(requests[1]["messages"][-1]["role"], "tool")
        self.assertEqual(requests[1]["messages"][-1]["content"], '{"count": 1}')
        run.assert_called_once_with("skills_list", {})

    def test_auxiliary_completion_passes_through_without_mercury_tools(self):
        # Control Room's memory writer is a tool-free one-shot system+user request; it must
        # reach the upstream model untouched. A chat turn with the same message shape but no
        # auxiliary prompt keeps Mercury's tools (see test_mercury_dispatches.py).
        writer_system = ("Extract durable memory claims supported by the supplied conversation. "
                         "Return only a JSON object.")
        captured = {}
        def fake_upstream(payload):
            captured.update(payload)
            return {"choices": [{"message": {"role": "assistant", "content": "plain"}}]}
        with mock.patch.object(proxy, "_upstream", side_effect=fake_upstream):
            result = proxy.run_chat({"model": "m", "messages": [
                {"role": "system", "content": writer_system}, {"role": "user", "content": "json"},
            ]})
        self.assertEqual(result["choices"][0]["message"]["content"], "plain")
        self.assertNotIn("tools", captured)
        self.assertEqual(captured["messages"][0]["content"], writer_system)

    def test_passthrough_recall_preserves_control_room_recall(self):
        recall_call = {"id": "r-1", "type": "function", "function": {"name": "recall_memories", "arguments": "{}"}}
        requests = []
        responses = [
            {"choices": [{"message": {"role": "assistant", "content": None, "tool_calls": [recall_call]}, "finish_reason": "tool_calls"}]},
            {"choices": [{"message": {"role": "assistant", "content": "found it"}}]},
        ]

        def fake_upstream(payload):
            requests.append(payload)
            return responses.pop(0)

        with mock.patch.object(proxy, "_upstream", side_effect=fake_upstream):
            first = proxy.run_chat({"model": "m", "messages": [
                {"role": "system", "content": "base"}, {"role": "user", "content": "hi"},
            ], "tools": [{"type": "function", "function": {"name": "recall_memories", "parameters": {"type": "object", "properties": {}}}}]})
            self.assertEqual(first["choices"][0]["message"]["tool_calls"][0]["function"]["name"], "recall_memories")
            second = proxy.run_chat({"model": "m", "messages": [
                {"role": "system", "content": "base"}, {"role": "user", "content": "hi"},
                {"role": "assistant", "content": None, "tool_calls": [recall_call]},
                {"role": "tool", "tool_call_id": "r-1", "content": "{\"receipts\": []}"},
            ], "tools": []})
        self.assertEqual(second["choices"][0]["message"]["content"], "found it")
        self.assertEqual(len(requests), 2)
        self.assertTrue(any(t["function"]["name"] == "recall_memories" for t in requests[0]["tools"]))
        self.assertTrue(any(t["function"]["name"] == "skills_list" for t in requests[0]["tools"]))


class GatewayErrorTests(unittest.TestCase):
    def test_handle_mercury_event_surfaces_memory_failure(self):
        class Adapter:
            def __init__(self): self.sent = []
            async def send(self, chat_id, content, reply_to=None, metadata=None):
                self.sent.append(content)

        class Runner:
            def __init__(self): self.adapter = Adapter()
            def _delivery_adapter_for(self, source): return self.adapter
            def _event_thread_metadata(self, event, source): return None
            def _reply_anchor_for_event(self, event): return event.message_id

        source = SimpleNamespace(platform="discord", chat_id="c", thread_id=None, user_id="u")
        event = SimpleNamespace(text="hi", media_urls=[], media_types=[], media_filenames=[], message_id="m")
        runner = Runner()
        with mock.patch("mercury.gateway.MercuryChat", side_effect=proxy.ControlRoomError(503, "down")):
            result = asyncio.run(handle_mercury_event(runner, event, source))
        self.assertIsInstance(result, str)
        self.assertIn("unavailable", result)
        self.assertIn("Nothing was saved", result)


if __name__ == "__main__":
    unittest.main()

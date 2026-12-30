import asyncio
import sqlite3
from unittest.mock import patch
import pytest
from mercury.bridges import Bridges, Refused
from mercury.host import MercuryHost
from mercury.mcp_tools import TOOLS, history


def test_policy_and_routing(tmp_path, monkeypatch):
    monkeypatch.setenv("DISCORD_BOT_TOKEN", "private-credential")
    host = MercuryHost(
        {
            "personal_root": str(tmp_path),
            "personal_port": 8877,
            "platforms": {"discord": {"allowed_users": ["1"]}},
        }
    )
    gateway = Bridges(host, tmp_path)

    async def run():
        async def call(tool, **args):
            return await gateway.mcp.handle(dict(action="mcp_call", name=tool, arguments=args))

        assert [x["name"] for x in (await gateway.mcp.handle({"action": "mcp_list"}))["tools"]] == ["recall"]
        with pytest.raises(Refused):
            await call("remember", text="no")
        with pytest.raises(Refused):
            await call("recall", mind="other")
        with pytest.raises(Refused):
            await call("mercury_activity")
        with pytest.raises(Refused):
            await call("consult_mercury", message="hello")
        with patch("mercury.mcp_tools.ControlRoomClient") as client:
            personal = client.return_value
            personal.personal_ai.return_value = {"id": "personal"}
            personal.worker_memory.return_value = {
                "memories": [{"text": "private-credential", "token": "bad"}]
            }
            result = await call("recall", query="project")
            assert "private-credential" not in str(result) and "bad" not in str(result)
            personal.worker_memory.assert_called_with("personal", "project", limit=12)
            await gateway.change(
                dict(action="mcp_configure", settings={"permissions": gateway.mcp.summary()["groups"]})
            )
            assert Bridges(host, tmp_path).mcp.permissions == gateway.mcp.permissions
            personal.active_tasks.return_value = {"tasks": [{"turnId": "a", "conversationId": "c",
                                                             "states": ["approval"]}]}
            personal.conversation.return_value = {"turns": [{"id": "a", "pendingDecision": {"question": "Proceed?"}}]}
            personal.recent_worker_turns.return_value = []
            report = await call("mercury_activity")
            personal.active_tasks.assert_called_once_with("personal")
            assert report["tasks"][0]["decision_question"] == "Proceed?"
            with pytest.raises(Refused):
                await call("mercury_activity", mind="worker")
            personal.request.return_value = {"id": "record"}
            assert (await call("remember", text="lesson"))["saved"]
            personal.request.assert_called_with("POST", "/api/mycelia/personal/memories", {"text": "lesson"})
        assert len((await gateway.mcp.handle({"action": "mcp_list"}))["tools"]) == len(TOOLS)
        for name, function, args in [
            ("dispatch", "lantern_start", dict(message="build", surface="ide", workspace="project")),
            ("steer", "lantern_steer", dict(dispatch_id="a" * 32, message="change")),
            ("status", "lantern_status", dict(dispatch_id="a" * 32)),
            ("cancel", "lantern_cancel", dict(dispatch_id="a" * 32)),
            ("list_skills", "skills_list", {}),
            ("read_skill", "skill_view", dict(name="example")),
        ]:
            with patch("mercury.proxy." + function, return_value={"ok": True}) as fn:
                assert (await call(name, **args))["ok"]
                fn.assert_called_once_with(**args)
        with patch("mercury.gateway.MercuryChat") as chat:
            chat.return_value.send.return_value = {"reply": "hi"}
            assert (await call("ask_mercury", message="hello", thread="test"))["reply"] == "hi"
            chat.return_value.send.assert_called_once_with("mcp|test||operator", "hello")
            result = await call("consult_mercury", message="preferences?", thread="test")
            assert result == {"thread": "test", "reply": "hi"}
            chat.return_value.send.assert_called_with("consult|test||operator",
                                                      "[Lantern Line consultation] preferences?")
        gateway.mcp.configure({"permissions": []})
        with pytest.raises(Refused):
            await call("recall")

    asyncio.run(run())


def test_history_is_personal(tmp_path):
    with sqlite3.connect(tmp_path / "simple-chat.sqlite3") as db:
        db.execute("CREATE TABLE simple_chat_turns(scope,preset,seq,role,body,created)")
        db.executemany(
            "INSERT INTO simple_chat_turns VALUES (?, 'thread:id',1,'user',?,1)",
            [("a", "project"), ("b", "secret")],
        )
    assert history(tmp_path, "a", {"query": "Project"})["conversations"][0]["conversation_id"] == "thread:id"
    assert "secret" not in str(history(tmp_path, "a", {"conversation_id": "thread:id"}))


def test_stdio(tmp_path):
    pytest.importorskip("mcp")
    import sys
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    async def run():
        gateway = Bridges(MercuryHost(), tmp_path)
        async with await gateway.start():
            params = StdioServerParameters(
                command=sys.executable,
                args=["-m", "mercury.mcp_server", str(tmp_path)],
                env={"PYTHONPATH": ":".join(sys.path)},
            )
            async with stdio_client(params) as streams, ClientSession(*streams) as session:
                await session.initialize()
                assert [x.name for x in (await session.list_tools()).tools] == ["recall"]
                with patch("mercury.mcp_tools.execute", return_value={"memories": [{"text": "hello"}]}):
                    answer = await session.call_tool("recall", {"query": "test"})
                    assert not answer.isError and "hello" in answer.content[0].text
                    gateway.mcp.configure({"permissions": []})
                    assert (await session.call_tool("recall", {})).isError

    asyncio.run(run())

"""Windows-compatible control channel and atomic config writes."""

import asyncio
import json
import os
import socket
from unittest.mock import patch

import pytest

from mercury import bridges
from mercury.bridges import Bridges
from mercury.host import MercuryHost


class _Writer:
    def __init__(self):
        self.data = b""
        self.closed = False

    def write(self, data):
        self.data += data

    async def drain(self):
        pass

    def close(self):
        self.closed = True


class _WinOS:
    """Only mercury.bridges sees os.name == 'nt'; pathlib keeps the real OS."""

    name = "nt"

    def __getattr__(self, item):
        return getattr(os, item)


async def _send(manager, body):
    reader = asyncio.StreamReader()
    reader.feed_data(json.dumps(body).encode() + b"\n")
    reader.feed_eof()
    writer = _Writer()
    await manager.handle(reader, writer)
    assert writer.closed
    return json.loads(writer.data)


async def _close(server):
    server.close()
    await server.wait_closed()


def test_control_token_is_required_when_set(tmp_path):
    manager = Bridges(MercuryHost(), tmp_path)
    manager.control_token = "s3cret"

    async def run():
        missing = await _send(manager, {"action": "mcp_list"})
        assert missing == {"error": "Control token mismatch."}
        wrong = await _send(manager, {"action": "mcp_list", "_control_token": "nope"})
        assert wrong == {"error": "Control token mismatch."}
        good = await _send(manager, {"action": "mcp_list", "_control_token": "s3cret"})
        assert [tool["name"] for tool in good["tools"]] == ["recall"]

    asyncio.run(run())


def test_windows_control_channel_real_tcp_lifecycle(tmp_path):
    """Endpoint discovery, real TCP request, restart, and stale control.json."""
    async def run():
        with patch.object(bridges, "os", _WinOS()):
            manager = Bridges(MercuryHost(), tmp_path)
            server = await manager.start()
            try:
                discovered = json.loads((tmp_path / "control.json").read_text(encoding="utf-8"))
                assert discovered["token"] == manager.control_token
                assert 0 < discovered["port"] < 65536
                assert manager.control_token

                summary = await asyncio.to_thread(
                    bridges.request, {"action": "list"}, root=tmp_path, timeout=5
                )
                assert summary["mcp"]["permissions"] == ["recall"]
                tools = await asyncio.to_thread(
                    bridges.request, {"action": "mcp_list"}, root=tmp_path, timeout=5
                )
                assert [tool["name"] for tool in tools["tools"]] == ["recall"]

                reader, writer = await asyncio.open_connection("127.0.0.1", discovered["port"])
                writer.write(
                    json.dumps({"action": "mcp_list", "_control_token": "wrong"}).encode() + b"\n"
                )
                await writer.drain()
                assert json.loads(await reader.readline()) == {"error": "Control token mismatch."}
                writer.close()
                await writer.wait_closed()
            finally:
                await _close(server)

            # After shutdown the published endpoint is stale and must fail, not hang.
            with pytest.raises(OSError):
                await asyncio.to_thread(
                    bridges.request, {"action": "list"}, root=tmp_path, timeout=2
                )

            # A restarted gateway overwrites control.json with a fresh port/token.
            restarted = Bridges(MercuryHost(), tmp_path)
            server = await restarted.start()
            try:
                new = json.loads((tmp_path / "control.json").read_text(encoding="utf-8"))
                assert new["token"] == restarted.control_token != manager.control_token
                listing = await asyncio.to_thread(
                    bridges.request, {"action": "list"}, root=tmp_path, timeout=5
                )
                assert listing["mcp"]["permissions"] == ["recall"]
            finally:
                await _close(server)

    asyncio.run(run())


def test_windows_control_missing_stale_and_malformed_endpoint(tmp_path):
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    closed_port = probe.getsockname()[1]
    probe.close()

    with patch.object(bridges, "os", _WinOS()):
        # No gateway has published control.json yet.
        with pytest.raises(OSError):
            bridges.request({"action": "list"}, root=tmp_path, timeout=2)
        # A control.json left behind by a stopped gateway points at a closed port.
        (tmp_path / "control.json").write_text(
            json.dumps({"port": closed_port, "token": "stale"}), encoding="utf-8"
        )
        with pytest.raises(OSError):
            bridges.request({"action": "list"}, root=tmp_path, timeout=2)
        # Malformed discovery data fails clearly instead of hanging.
        (tmp_path / "control.json").write_text("not json", encoding="utf-8")
        with pytest.raises(ValueError):
            bridges.request({"action": "list"}, root=tmp_path, timeout=2)
        (tmp_path / "control.json").write_text(json.dumps({"port": 0, "token": ""}), encoding="utf-8")
        with pytest.raises(ValueError):
            bridges.request({"action": "list"}, root=tmp_path, timeout=2)


def test_config_writes_leave_no_temp_files(tmp_path):
    manager = Bridges(MercuryHost(), tmp_path)
    manager.write({"discord": {"allowed_users": ["1"], "allow_dms": True, "enabled": False}})
    manager.mcp.configure({"permissions": ["recall", "remember"]})

    assert json.loads((tmp_path / "bridges.json").read_text())["discord"]["allowed_users"] == ["1"]
    assert json.loads((tmp_path / "mcp.json").read_text()) == {"permissions": ["recall", "remember"]}
    assert Bridges(MercuryHost(), tmp_path).mcp.permissions == ["recall", "remember"]
    assert sorted(path.name for path in tmp_path.iterdir()) == ["bridges.json", "mcp.json"]


def test_write_failure_cleans_up_temp_file(tmp_path):
    manager = Bridges(MercuryHost(), tmp_path)
    with pytest.raises(TypeError):
        manager.write({"bad": object()})
    assert list(tmp_path.iterdir()) == []


def test_mcp_configure_failure_cleans_up_temp_file(tmp_path):
    manager = Bridges(MercuryHost(), tmp_path)
    with patch("mercury.mcp_tools.os.fsync", side_effect=OSError("disk full")):
        with pytest.raises(OSError):
            manager.mcp.configure({"permissions": ["remember"]})
    assert manager.mcp.permissions == ["recall"]
    assert list(tmp_path.iterdir()) == []

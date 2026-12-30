"""No network or operator data. Each test owns its fake gateway and private store."""

import asyncio
import json
import stat
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import pytest

from mercury import bridges
from mercury.host import MercuryHost
from mercury.platforms import build_adapter
from mercury.platforms.messaging import Messaging

TOKEN = "private.example-token"
SETTINGS = dict(token=TOKEN, allowed_users=["12"], channels=["34"])


@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    for k in ("DISCORD_HOME_CHANNEL", "DISCORD_HOME_CHANNEL_THREAD_ID", "DISCORD_BOT_TOKEN"):
        monkeypatch.setenv(k, "")


def test_lifecycle(tmp_path, monkeypatch):
    async def connect(self):
        self._connected = True
        return True

    monkeypatch.setattr("mercury.platforms.discord.DiscordAdapter.connect", connect)
    monkeypatch.setattr(Messaging, "connect", connect)
    probe = AsyncMock(return_value="123")
    monkeypatch.setattr("mercury.platforms.messaging.probe", probe)

    async def run():
        host = MercuryHost()
        manager = bridges.Bridges(host, tmp_path)
        assert manager.summary()["bridges"] == {}

        async def change(action, platform="discord", **settings):
            result = await manager.change(dict(action=action, platform=platform, settings=settings))
            assert TOKEN not in json.dumps(result)
            return result

        assert await change("test", **SETTINGS) == {"account": "123"}
        assert not manager.path.exists() and not host.adapters()
        await change("save", **SETTINGS)
        assert not host.adapters()
        assert stat.S_IMODE(manager.path.stat().st_mode) == 0o600
        assert stat.S_IMODE(tmp_path.stat().st_mode) == 0o700
        await change("enable")
        (first,) = host.adapters()
        await change("save", allowed_users=["45"], token="")
        (second,) = host.adapters()
        assert second.token == TOKEN and second._allowed_users == {"45"}
        assert not first.connected
        await change("reconnect")
        assert not second.connected
        await change("save", token="replacement.token")
        await change("save", "telegram", **dict(SETTINGS, token="123:fakeTelegram"))
        await change("enable", "telegram")
        assert len(host.adapters()) == 2 and all(a._runner is host for a in host.adapters())
        await change("disable")
        assert len(host.adapters()) == 1
        await host.stop()
        host = MercuryHost()
        manager = bridges.Bridges(host, tmp_path)
        async with await manager.start():
            assert list(map(str, (a.platform for a in host.adapters()))) == ["telegram"]
            await change("enable")
            assert host.adapter_for_platform("discord").token == "replacement.token"
            await change("remove")
            assert "replacement.token" not in manager.path.read_text()
            assert "discord" not in bridges.Bridges(host, tmp_path).entries
            await change("remove", "telegram")
            assert host.adapters() == ()

    asyncio.run(run())


def test_import_once(tmp_path, monkeypatch):
    monkeypatch.setenv("DISCORD_BOT_TOKEN", TOKEN)
    monkeypatch.setenv("DISCORD_HOME_CHANNEL", "234")
    host = MercuryHost({"platforms": {"discord": {"allowed_users": ["123"]}}})
    manager = bridges.Bridges(host, tmp_path)
    row = manager.summary()["bridges"]["discord"]
    assert row["credential"] and row["enabled"] and row["home_channel"] == "234"
    assert TOKEN not in repr(row)
    asyncio.run(manager.change(dict(action="remove", platform="discord")))
    assert bridges.Bridges(host, tmp_path).entries == {}


def test_refused(tmp_path):
    manager = bridges.Bridges(MercuryHost(), tmp_path)
    for draft in (
        {},
        dict(SETTINGS, allowed_users=["*"]),
        dict(SETTINGS, channels=[]),
        dict(SETTINGS, extra=TOKEN),
        dict(SETTINGS, allow_dms="false"),
    ):
        with pytest.raises(bridges.Refused) as error:
            asyncio.run(manager.change(dict(action="save", platform="discord", settings=draft)))
        assert TOKEN not in str(error.value)
    assert not manager.path.exists()


def test_discord_filters():
    def allowed(guild, channel, user="12", **filters):
        adapter = build_adapter("discord", allowed_users=["12"], **filters)
        return adapter._authorized(NS(guild=NS(id=guild) if guild else None, channel=NS(id=channel)), user)

    assert allowed(1, 2, servers=["1"], channels=["2"])
    assert not allowed(3, 2, servers=["1"], channels=["2"])
    assert not allowed(1, 3, servers=["1"], channels=["2"])
    assert not allowed(None, 2, allow_dms=False)
    assert not allowed(1, 2, all_servers=False, allow_dms=True)
    assert not allowed(1, 2, user="13")


@pytest.mark.parametrize(
    "platform,event,method,response",
    [
        (
            "telegram",
            {"from": {"id": 12}, "chat": {"id": 34}, "message_id": 42, "text": "hi"},
            "sendMessage",
            {"message_id": 43},
        ),
        (
            "slack",
            {"type": "message", "user": "12", "channel": "34", "ts": "42", "text": "hi"},
            "chat.postMessage",
            {"ts": "43"},
        ),
        (
            "mattermost",
            {"user_id": "12", "channel_id": "34", "message": "hi", "id": "42"},
            "posts",
            {"id": "43"},
        ),
    ],
)
def test_shared_turn(platform, event, method, response):
    async def run():
        adapter = build_adapter(platform, **SETTINGS)
        adapter.me = "bot"
        host = MercuryHost()
        host.register_adapter(adapter)
        adapter.call = AsyncMock(return_value=response)
        with patch(
            "mercury.gateway.handle_mercury_inbound", new=AsyncMock(return_value="answer")
        ) as dispatch:
            await adapter.receive(event)
            await asyncio.gather(*adapter._session_tasks.values())
            runner, inbound, source, internal = dispatch.await_args.args
            assert runner is host and source.platform == platform and not internal
            assert inbound.text == "hi" and adapter.call.await_args.args[0] == method
            adapter.settings["allowed_users"] = []
            await adapter.receive(event)
            assert not adapter._session_tasks
            adapter.call.side_effect = RuntimeError(TOKEN)
            assert TOKEN not in repr(await adapter.send("34", "hi"))

    asyncio.run(run())


def test_matrix_no_history_or_encrypted_room_delivery():
    from mercury.platforms.messaging import check_room

    room = "!example:chat.example"
    user = "@owner:chat.example"
    config = bridges.validate(
        "matrix", dict(token=TOKEN, server="https://chat.example", allowed_users=[user], channels=[room]), {}
    )
    with pytest.raises(bridges.Refused):
        bridges.validate("matrix", {"server": "https://other.example"}, config)

    async def run():
        adapter = build_adapter("matrix", **config)
        adapter.me = "@bot:chat.example"
        adapter.handle_message = AsyncMock()
        await adapter.receive(
            dict(
                type="m.room.message",
                sender=user,
                room_id=room,
                event_id="$42",
                content={"msgtype": "m.text", "body": "hello"},
            )
        )
        assert adapter.handle_message.await_args.args[0].source.chat_id == room
        with patch(
            "mercury.platforms.messaging.api", AsyncMock(return_value=[{"type": "m.room.encryption"}])
        ):
            with pytest.raises(bridges.Refused):
                await check_room(None, config, room)
            assert not (await adapter.send(room, "hello")).success
        with patch("mercury.platforms.messaging.api", AsyncMock(return_value=[])):
            adapter.call = AsyncMock(return_value={"event_id": "$reply"})
            assert (await adapter.send(room, "hello")).message_id == "$reply"
            assert "/send/m.room.message/" in adapter.call.await_args.args[0]

    asyncio.run(run())


@pytest.mark.parametrize("platform", ["telegram", "slack", "mattermost", "matrix"])
def test_transport_lifecycle_without_real_credentials(tmp_path, platform):
    """Drive each adapter's actual login and teardown against service doubles."""
    import sys
    from unittest.mock import MagicMock

    settings = {
        "telegram": dict(token="123:exampleToken", allowed_users=["12"], channels=["-34"]),
        "slack": dict(token=TOKEN, app_token="xapp-example", allowed_users=["U12345"], channels=["C12345"]),
        "mattermost": dict(
            token=TOKEN, server="https://chat.example", allowed_users=["a" * 26], channels=["b" * 26]
        ),
        "matrix": dict(
            token=TOKEN,
            server="https://chat.example",
            allowed_users=["@owner:chat.example"],
            channels=["!id:chat.example"],
        ),
    }[platform]

    async def fake_api(session, p, config, method, data=None):
        assert p == platform
        if method == "getUpdates" or method.startswith("sync?since="):
            await asyncio.Event().wait()
        return {
            "getMe": {"id": 42},
            "getWebhookInfo": {},
            "getChat": {},
            "auth.test": {"user_id": "U10000", "user": "bot"},
            "apps.connections.open": {"url": "wss://socket.example/"},
            "users/me": {"id": "x" * 26},
            "channels/" + "b" * 26: {},
            "account/whoami": {"user_id": "@bot:chat.example"},
            "joined_rooms": {"joined_rooms": settings["channels"]},
            "rooms/%21id%3Achat.example/state": [],
            "sync?timeout=0": {"next_batch": "cursor"},
        }[method]

    async def run():
        client = MagicMock()
        session = client.ClientSession.return_value
        session.close = AsyncMock()
        ws = AsyncMock()
        ws._response = MagicMock()
        ws._response.url.origin.return_value = "wss://chat.example"
        session.ws_connect = AsyncMock(return_value=ws)

        async def frames(timeout=None):
            if timeout:
                return {"seq_reply": 1, "status": "OK"}
            await asyncio.Event().wait()

        ws.receive_json.side_effect = frames
        manager = bridges.Bridges(MercuryHost(), tmp_path)

        async def change(action, draft=None):
            result = await manager.change(dict(action=action, platform=platform, settings=draft))
            assert TOKEN not in repr(result)
            return result

        with patch.dict(sys.modules, {"aiohttp": client}), patch("mercury.platforms.messaging.api", fake_api):
            assert "account" in await change("test", settings)
            await change("save", settings)
            for action in ("enable", "reconnect"):
                result = await change(action)
                assert result["bridges"][platform]["connected"]
                await asyncio.sleep(0)
            await change("disable")
            assert session.close.await_count == 2
            await change("remove")
            assert manager.entries == {}

    asyncio.run(run())


def test_bad_replacement_preserves_live_adapter(tmp_path):
    async def run():
        host = MercuryHost()
        manager = bridges.Bridges(host, tmp_path)
        with patch("mercury.platforms.discord.DiscordAdapter.connect", AsyncMock(return_value=True)):
            await manager.change(dict(action="save", platform="discord", settings=SETTINGS))
            await manager.change(dict(action="enable", platform="discord"))
        original = host.adapter_for_platform("discord")
        with patch("mercury.platforms.messaging.probe", AsyncMock(side_effect=bridges.Refused("Rejected"))):
            with pytest.raises(bridges.Refused):
                await manager.change(
                    dict(action="save", platform="discord", settings={"token": "bad-replacement"})
                )
        assert host.adapter_for_platform("discord") is original
        assert "bad-replacement" not in manager.path.read_text()
        await host.stop()

    asyncio.run(run())


def test_restricted_discord_rechecks_persisted_origins(monkeypatch):
    host = MercuryHost()
    adapter = build_adapter("discord", channels=["7"], servers=["1"], allowed_users=["12"])
    adapter._connected = True
    adapter._client = NS(get_channel=lambda channel: NS(id=channel, guild=NS(id=1)) if channel != 10 else None)
    host.register_adapter(adapter)

    def delivery(channel, user):
        return host._delivery_adapter_for(NS(platform="discord", chat_id=channel, user_id=user))

    assert delivery("7", "12") is adapter
    assert delivery("7", "13") is None
    assert delivery("9", "12") is None
    assert delivery("10", "12") is None
    assert delivery("7", None) is None
    monkeypatch.setenv("DISCORD_HOME_CHANNEL", "7")
    assert delivery("7", None) is adapter


def test_discord_backoff_recovers_once(tmp_path, monkeypatch):
    delays = []

    async def connect(self):
        self.retryable_failure = len(delays) < 8
        self._connected = not self.retryable_failure
        return self._connected

    async def wait(delay):
        delays.append(delay)

    async def run():
        host = MercuryHost()
        manager = bridges.Bridges(host, tmp_path)
        manager.entries["discord"] = SETTINGS
        with patch("mercury.bridges.asyncio.sleep", side_effect=wait):
            await manager.apply("discord")
            assert "Retrying" in manager.errors["discord"]
            for _ in range(8):
                if manager._discord_retry is None:
                    break
                await manager._discord_retry
        assert delays == [5, 10, 20, 40, 80, 160, 300, 300]
        assert manager._discord_retry is None
        assert manager.summary()["bridges"]["discord"]["connected"]
        assert not manager.errors and len(host.adapters()) == 1
        await host.remove_adapter("discord")

    monkeypatch.setattr("mercury.platforms.discord.DiscordAdapter.connect", connect)
    asyncio.run(run())


@pytest.mark.parametrize("action", ["disable", "remove", "shutdown", "reconnect"])
def test_discord_control_cancels_stale_retry(tmp_path, monkeypatch, action):
    async def connect(self):
        self.retryable_failure = True
        return False

    async def run():
        manager = bridges.Bridges(MercuryHost(), tmp_path)
        manager.entries["discord"] = SETTINGS
        await manager.apply("discord")
        task = manager._discord_retry
        if action == "shutdown":
            await manager.stop_retries()
        else:
            await manager.change({"action": action, "platform": "discord"})
        assert task.cancelled()
        assert (manager._discord_retry is not None) == (action == "reconnect")
        await manager.stop_retries()

    monkeypatch.setattr("mercury.platforms.discord.DiscordAdapter.connect", connect)
    asyncio.run(run())

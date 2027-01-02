"""Behaviour contract for the Discord adapter (``mercury.platforms.discord``).

The messenger subset on Mercury's transport base, exercised without a Discord connection:
the pure payload -> ``MessageEvent``/``SessionSource`` normalisation, the inbound allowlist
(the only authorization gate Mercury has), the shared 2,000-char chunker, and the outbound
send/edit/delete/typing surface. ``connect`` runs against a stub ``discord`` module injected
into ``sys.modules`` — discord.py is not a test dependency.
"""
from __future__ import annotations

import asyncio
import sys
import types
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from mercury.platform import Platform
from mercury.platforms import adapter_class, supported_platforms
from mercury.platforms.discord import DiscordAdapter
from mercury.transport import MessageType, chunk_message


# ---------------------------------------------------------------------------
# The stub discord module (no network, no discord.py)
# ---------------------------------------------------------------------------

def build_stub_discord(*, start_raises: bool = False, reach_ready: bool = True) -> types.ModuleType:
    """A ``discord`` module stand-in: enough of Intents/Client/AllowedMentions/MessageReference."""
    module = types.ModuleType("discord")
    instances: list = []

    class Intents:
        def __init__(self) -> None:
            self.message_content = False
            self.dm_messages = False
            self.guild_messages = False
            self.members = False

        @classmethod
        def default(cls) -> "Intents":
            return cls()

    class Object:
        def __init__(self, *, id: int) -> None:
            self.id = id

    class AllowedMentions:
        def __init__(self, *, users=None, roles=None, everyone: bool = False,
                     replied_user: bool = True) -> None:
            self.users = list(users or [])
            self.roles = list(roles or [])
            self.everyone = everyone
            self.replied_user = replied_user

        def to_dict(self) -> dict:
            """Serialize as discord.py does: every entry is read through its ``.id``."""
            return {
                "users": [x.id for x in self.users],
                "roles": [x.id for x in self.roles],
                "replied_user": self.replied_user,
                "parse": [],
            }

    class MessageReference:
        def __init__(self, *, message_id, channel_id=None, guild_id=None,
                     fail_if_not_exists: bool = True) -> None:
            self.message_id = message_id
            self.channel_id = channel_id
            self.fail_if_not_exists = fail_if_not_exists

    class Client:
        def __init__(self, *, intents) -> None:
            self.intents = intents
            self.user = SimpleNamespace(id=4242, name="mercury-bot")
            self.closed = False
            self.token = None
            self._events: dict = {}
            self._stopped = asyncio.Event()
            instances.append(self)

        def event(self, fn):
            self._events[fn.__name__] = fn
            return fn

        async def start(self, token):
            self.token = token
            if start_raises:
                raise RuntimeError("login failed")
            if reach_ready:
                await self._events["on_ready"]()
            await self._stopped.wait()

        async def close(self) -> None:
            self.closed = True
            self._stopped.set()

    module.Intents = Intents
    module.Client = Client
    module.Object = Object
    module.AllowedMentions = AllowedMentions
    module.MessageReference = MessageReference
    module._instances = instances
    return module


class FakeMessage:
    def __init__(self, message_id: int) -> None:
        self.id = message_id
        self.edits: list = []
        self.deleted = False

    async def edit(self, *, content: str) -> None:
        self.edits.append(content)

    async def delete(self) -> None:
        self.deleted = True


class FakeTyping:
    def __init__(self, channel: "FakeChannel") -> None:
        self.channel = channel

    async def __aenter__(self) -> "FakeTyping":
        self.channel.typing_active = True
        self.channel.typing_shown += 1
        return self

    async def __aexit__(self, *_exc) -> bool:
        self.channel.typing_active = False
        return False


class FakeChannel:
    def __init__(self, channel_id: int, *, refuse: bool = False) -> None:
        self.id = channel_id
        self.refuse = refuse
        self.sent: list = []
        self.messages: dict = {}
        self.typing_shown = 0

    async def send(self, **kwargs):
        if self.refuse:
            raise RuntimeError("discord said no")
        self.sent.append(kwargs)
        message = FakeMessage(len(self.sent))
        self.messages[message.id] = message
        return message

    async def fetch_message(self, message_id: int) -> FakeMessage:
        if message_id not in self.messages:
            raise RuntimeError(f"message {message_id} not found")
        return self.messages[message_id]

    def typing(self) -> FakeTyping:
        return FakeTyping(self)


class FakeClient:
    def __init__(self, *channels: FakeChannel) -> None:
        self._channels = {channel.id: channel for channel in channels}

    def get_channel(self, channel_id: int):
        return self._channels.get(channel_id)

    async def fetch_channel(self, channel_id: int):
        return self._channels.get(channel_id)


def message(*, channel_type: int = 0, channel_id: int = 100, channel_name: str = "general",
            guild_id=5, guild_name: str = "Guild", author_id: int = 7, author_name: str = "ada",
            content: str = "hello", message_id: int = 5000, attachments: list | None = None,
            reference=None, bot: bool = False) -> SimpleNamespace:
    """A ``discord.Message`` shaped well enough for the normalizer."""
    guild = SimpleNamespace(id=guild_id, name=guild_name) if guild_id is not None else None
    channel = SimpleNamespace(id=channel_id, name=channel_name, type=channel_type)
    author = SimpleNamespace(id=author_id, name=author_name, display_name=author_name, bot=bot)
    return SimpleNamespace(channel=channel, guild=guild, author=author, content=content,
                           id=message_id, attachments=list(attachments or []),
                           reference=reference, webhook_id=None, type=0)


# ---------------------------------------------------------------------------
# The shared chunker
# ---------------------------------------------------------------------------

class ChunkMessageTests(unittest.TestCase):
    def test_empty_yields_nothing(self):
        self.assertEqual(chunk_message("", 2000), [])

    def test_short_is_one_chunk(self):
        self.assertEqual(chunk_message("hello", 2000), ["hello"])

    def test_long_splits_under_the_cap(self):
        text = " ".join(["x" * 9] * 500)  # ~5,000 chars
        chunks = chunk_message(text, 2000)
        self.assertEqual(len(chunks), 3)
        self.assertTrue(all(len(chunk) <= 2000 for chunk in chunks))

    def test_unbroken_run_is_hard_cut(self):
        chunks = chunk_message("a" * 2500, 2000)
        self.assertEqual(chunks, ["a" * 2000, "a" * 500])

    def test_breaks_on_newline(self):
        chunks = chunk_message("a" * 100 + "\n" + "b" * 100, 150)
        self.assertEqual(chunks, ["a" * 100, "b" * 100])


# ---------------------------------------------------------------------------
# Payload -> event/source
# ---------------------------------------------------------------------------

class NormalizationTests(unittest.IsolatedAsyncioTestCase):
    def adapter(self) -> DiscordAdapter:
        return DiscordAdapter(Platform.DISCORD, allowed_users=["*"])

    async def test_dm_shape(self):
        adapter = self.adapter()
        event, source = await adapter._normalize_message(message(channel_type=1, guild_id=None))
        self.assertEqual(source.platform, Platform.DISCORD)
        self.assertEqual(source.chat_id, "100")
        self.assertEqual(source.chat_type, "dm")
        self.assertIsNone(source.scope_id)
        self.assertIsNone(source.thread_id)
        self.assertEqual(source.user_id, "7")
        self.assertEqual(source.message_id, "5000")
        self.assertEqual(event.text, "hello")
        self.assertEqual(event.message_type, MessageType.TEXT)
        self.assertEqual(event.media_urls, [])

    async def test_guild_channel_shape(self):
        adapter = self.adapter()
        event, source = await adapter._normalize_message(message())
        self.assertEqual(source.chat_type, "group")
        self.assertEqual(source.scope_id, "5")
        self.assertEqual(source.chat_name, "Guild / #general")
        self.assertIsNone(source.thread_id)
        self.assertEqual(source.guild_id, "5")  # mirrored from scope_id

    async def test_thread_shape(self):
        adapter = self.adapter()
        event, source = await adapter._normalize_message(
            message(channel_type=11, channel_id=777, channel_name="a topic"))
        self.assertEqual(source.chat_type, "thread")
        self.assertEqual(source.thread_id, "777")
        self.assertEqual(source.chat_id, "777")

    async def test_channel_type_member_is_read_through_value(self):
        """discord.py hands ``channel.type`` as a value-carrying member, not an int.

        ``int(member)`` raises ``TypeError``, which killed every real inbound message; the
        numeric payload is ``member.value``. Both a DM and a thread must classify.
        """
        adapter = self.adapter()
        dm = message(guild_id=None)
        dm.channel.type = SimpleNamespace(value=1)  # a ChannelType.dm-like member
        _event, source = await adapter._normalize_message(dm)
        self.assertEqual(source.chat_type, "dm")
        thread = message(channel_id=777, channel_name="a topic")
        thread.channel.type = SimpleNamespace(value=11)  # a ChannelType.public_thread-like member
        _event, source = await adapter._normalize_message(thread)
        self.assertEqual(source.chat_type, "thread")

    async def test_self_mention_is_stripped(self):
        adapter = self.adapter()
        adapter._bot_user_id = "4242"
        event, _source = await adapter._normalize_message(message(content="<@4242> do the thing"))
        self.assertEqual(event.text, "do the thing")

    async def test_command_type(self):
        adapter = self.adapter()
        event, _source = await adapter._normalize_message(message(content="/status"))
        self.assertEqual(event.message_type, MessageType.COMMAND)

    async def test_image_attachment_type(self):
        adapter = self.adapter()
        attachment = SimpleNamespace(content_type="image/png", url=None, filename="p.png")
        event, _source = await adapter._normalize_message(
            message(content="look", attachments=[attachment]))
        self.assertEqual(event.message_type, MessageType.PHOTO)

    async def test_reply_fields(self):
        adapter = self.adapter()
        reference = SimpleNamespace(message_id=99, resolved=SimpleNamespace(content="earlier"))
        event, _source = await adapter._normalize_message(message(reference=reference))
        self.assertEqual(event.reply_to_message_id, "99")
        self.assertEqual(event.reply_to_text, "earlier")

    async def test_empty_message_normalizes_to_nothing(self):
        adapter = self.adapter()
        event, source = await adapter._normalize_message(message(content="   "))
        self.assertIsNone(event)
        self.assertIsNone(source)


# ---------------------------------------------------------------------------
# The inbound allowlist (Mercury's only authorization gate)
# ---------------------------------------------------------------------------

class AuthorizationTests(unittest.TestCase):
    def test_open_wildcard_admits_anyone(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["*"])
        self.assertTrue(adapter._authorized(message(author_id=999), "999"))

    def test_id_allowlist(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["7", "8"])
        self.assertTrue(adapter._authorized(message(author_id=7), "7"))
        self.assertFalse(adapter._authorized(message(author_id=9), "9"))

    def test_no_allowlist_denies_and_warns_once(self):
        adapter = DiscordAdapter(Platform.DISCORD)
        self.assertFalse(adapter._authorized(message(author_id=7), "7"))
        self.assertTrue(adapter._warned_fail_closed)

    def test_role_allowlist_via_guild_member_lookup(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_roles=["42"])
        msg = message(author_id=7)
        msg.guild.get_member = lambda _uid: SimpleNamespace(roles=[SimpleNamespace(id=42)])
        self.assertTrue(adapter._authorized(msg, "7"))

    def test_role_allowlist_via_author_member(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_roles=["42"])
        msg = message(author_id=7)
        msg.author.roles = [SimpleNamespace(id=42)]
        self.assertTrue(adapter._authorized(msg, "7"))

    def test_role_allowlist_does_not_admit_dms(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_roles=["42"])
        msg = message(channel_type=1, guild_id=None)
        self.assertFalse(adapter._authorized(msg, "7"))


# ---------------------------------------------------------------------------
# Inbound gate: bots/webhooks refused, unauthorized dropped, authorized dispatched
# ---------------------------------------------------------------------------

class OnMessageTests(unittest.IsolatedAsyncioTestCase):
    async def test_busy_controls_bypass_the_message_queue(self):
        adapter = DiscordAdapter(allowed_users=["7"])
        adapter.handle_message = AsyncMock()
        adapter.send = AsyncMock()
        with patch.object(adapter, "_turn_is_running", return_value=True), patch(
                "mercury.gateway.dispatch_mercury_input", return_value="OK") as dispatch:
            for command in ("/status", "/cancel"):
                msg = message(author_id=7)
                msg.content = command
                await adapter._on_message(msg)
                self.assertEqual(dispatch.await_args.args[1].text, command)
            adapter.handle_message.assert_not_awaited()
            self.assertEqual(adapter.send.await_count, 2)

    async def test_cancel_defers_then_dispatches_only_for_authorized_user(self):
        adapter = DiscordAdapter(allowed_users=["7"])
        msg = message(author_id=7, channel_type=11)
        interaction = SimpleNamespace(data={"name": "cancel"}, user=msg.author, id=123,
                                      channel=msg.channel, guild=msg.guild, response=AsyncMock(),
                                      edit_original_response=AsyncMock())
        with patch("mercury.gateway.dispatch_mercury_input") as dispatch:
            dispatch.return_value = "Cancelled"
            await adapter._on_command(interaction)
            interaction.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
            interaction.edit_original_response.assert_awaited_once_with(content="Cancelled")
            self.assertEqual(dispatch.await_args.args[1].text, "/cancel")
            self.assertEqual(dispatch.await_args.args[2].thread_id, "100")
            interaction.user = message(author_id=9).author
            await adapter._on_command(interaction)
            interaction.response.send_message.assert_awaited_once()
            dispatch.assert_awaited_once()

    async def test_bot_author_is_refused(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["*"])
        adapter.handle_message = AsyncMock()
        await adapter._on_message(message(bot=True))
        adapter.handle_message.assert_not_awaited()

    async def test_unauthorized_author_is_dropped(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["7"])
        adapter.handle_message = AsyncMock()
        await adapter._on_message(message(author_id=9))
        adapter.handle_message.assert_not_awaited()

    async def test_authorized_author_is_dispatched(self):
        adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["7"])
        adapter.handle_message = AsyncMock()
        await adapter._on_message(message(author_id=7, content="hi there"))
        adapter.handle_message.assert_awaited_once()
        dispatched = adapter.handle_message.await_args.args[0]
        self.assertEqual(dispatched.text, "hi there")
        self.assertEqual(dispatched.source.chat_id, "100")


# ---------------------------------------------------------------------------
# Connection lifecycle against the stub discord module
# ---------------------------------------------------------------------------

class ConnectTests(unittest.IsolatedAsyncioTestCase):
    def use_stub(self, stub: types.ModuleType) -> types.ModuleType:
        patcher = patch.dict(sys.modules, {"discord": stub})
        patcher.start()
        self.addCleanup(patcher.stop)
        return stub

    async def test_connect_reaches_ready(self):
        stub = self.use_stub(build_stub_discord())
        adapter = DiscordAdapter(Platform.DISCORD, token="tok", allowed_users=["*"])
        self.assertTrue(await adapter.connect())
        self.assertTrue(adapter.connected)
        self.assertEqual(adapter._bot_user_id, "4242")
        self.assertEqual(stub._instances[0].token, "tok")
        await adapter.disconnect()
        self.assertFalse(adapter.connected)
        self.assertIsNone(adapter._client)
        self.assertTrue(stub._instances[0].closed)

    async def test_connect_without_token_fails(self):
        self.use_stub(build_stub_discord())
        adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["*"])
        adapter.token = None
        self.assertFalse(await adapter.connect())
        self.assertFalse(adapter.connected)

    async def test_missing_discord_library_raises(self):
        adapter = DiscordAdapter(Platform.DISCORD, token="tok", allowed_users=["*"])
        with patch.dict(sys.modules, {"discord": None}), self.assertRaises(RuntimeError):
            await adapter.connect()

    async def test_gateway_login_failure_is_reported(self):
        self.use_stub(build_stub_discord(start_raises=True))
        adapter = DiscordAdapter(Platform.DISCORD, token="tok", allowed_users=["*"])
        self.assertFalse(await adapter.connect())
        self.assertFalse(adapter.connected)

        self.assertFalse(adapter.retryable_failure)

    async def test_dns_failure_releases_ready_waiter(self):
        import socket
        stub = self.use_stub(build_stub_discord())
        adapter = DiscordAdapter(token="tok")
        with patch.object(stub.Client, "start", side_effect=socket.gaierror("DNS")):
            self.assertFalse(await adapter.connect())
        self.assertTrue(adapter.retryable_failure)
        self.assertTrue(stub._instances[0].closed)
        self.assertFalse(any(t.get_name() == "discord:ready" for t in asyncio.all_tasks()))

    async def test_connect_timeout_fails_fast(self):
        self.use_stub(build_stub_discord(reach_ready=False))
        adapter = DiscordAdapter(Platform.DISCORD, token="tok", allowed_users=["*"],
                                 connect_timeout=0.05)
        self.assertFalse(await adapter.connect())
        self.assertFalse(adapter.connected)
        self.assertTrue(adapter.retryable_failure)


# ---------------------------------------------------------------------------
# Outbound: send / edit / delete / typing
# ---------------------------------------------------------------------------

class SendTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.channel = FakeChannel(100)
        self.adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["*"])
        self.adapter._client = FakeClient(self.channel)

    async def test_dead_client_is_retryable(self):
        self.adapter._client = None
        result = await self.adapter._send_impl("100", "hi")
        self.assertFalse(result.success)
        self.assertEqual(result.error, "send_path_degraded")
        self.assertTrue(result.retryable)

    async def test_empty_message_is_refused(self):
        result = await self.adapter._send_impl("100", "   ")
        self.assertFalse(result.success)
        self.assertEqual(self.channel.sent, [])

    async def test_send_success(self):
        result = await self.adapter._send_impl("100", "hello")
        self.assertTrue(result.success)
        self.assertEqual(result.message_id, "1")
        self.assertEqual(self.channel.sent, [{"content": "hello"}])

    async def test_long_message_is_chunked(self):
        text = " ".join(["x" * 9] * 500)
        result = await self.adapter._send_impl("100", text)
        self.assertTrue(result.success)
        self.assertEqual(len(self.channel.sent), 3)
        self.assertTrue(all(len(call["content"]) <= 2000 for call in self.channel.sent))
        self.assertEqual(result.message_id, "1")

    async def test_thread_metadata_targets_the_thread(self):
        thread = FakeChannel(777)
        self.adapter._client = FakeClient(self.channel, thread)
        result = await self.adapter._send_impl("100", "hi", metadata={"thread_id": "777"})
        self.assertTrue(result.success)
        self.assertEqual(len(thread.sent), 1)
        self.assertEqual(self.channel.sent, [])

    async def test_missing_channel_fails(self):
        result = await self.adapter._send_impl("999", "hi")
        self.assertFalse(result.success)
        self.assertIn("999", result.error)

    async def test_refused_send_is_reported(self):
        self.adapter._client = FakeClient(FakeChannel(100, refuse=True))
        result = await self.adapter._send_impl("100", "hi")
        self.assertFalse(result.success)
        self.assertIn("discord said no", result.error)

    async def test_reply_reference_anchors_first_chunk_only(self):
        stub = build_stub_discord()
        with unittest.mock.patch.dict(sys.modules, {"discord": stub}):
            text = " ".join(["x" * 9] * 500)
            result = await self.adapter._send_impl("100", text, reply_to="99")
        self.assertTrue(result.success)
        self.assertIn("reference", self.channel.sent[0])
        self.assertEqual(self.channel.sent[0]["reference"].message_id, 99)
        self.assertNotIn("reference", self.channel.sent[1])

    async def test_allowed_mentions_override(self):
        stub = build_stub_discord()
        with unittest.mock.patch.dict(sys.modules, {"discord": stub}):
            result = await self.adapter._send_impl(
                "100", "ping", metadata={"allowed_mentions": {"users": ["5"], "roles": ["7"],
                                                              "everyone": False,
                                                              "replied_user": False}})
        self.assertTrue(result.success)
        mentions = self.channel.sent[0]["allowed_mentions"]
        # A notice pings exactly the ids the host listed, and nothing else. discord.py serializes
        # each entry through its ``.id``, so the entries must be snowflakes, never bare ints.
        self.assertEqual([u.id for u in mentions.users], [5])
        self.assertEqual([r.id for r in mentions.roles], [7])
        self.assertIsInstance(mentions.users[0], stub.Object)
        self.assertFalse(mentions.everyone)
        self.assertFalse(mentions.replied_user)
        self.assertEqual(mentions.to_dict(),
                         {"users": [5], "roles": [7], "replied_user": False, "parse": []})


class EditDeleteTypingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.channel = FakeChannel(100)
        self.adapter = DiscordAdapter(Platform.DISCORD, allowed_users=["*"])
        self.adapter._client = FakeClient(self.channel)

    async def test_edit_updates_in_place(self):
        sent = await self.channel.send(content="first")
        result = await self.adapter.edit_message("100", str(sent.id), "second")
        self.assertTrue(result.success)
        self.assertEqual(sent.edits, ["second"])

    async def test_edit_truncates_oversize_content(self):
        sent = await self.channel.send(content="first")
        await self.adapter.edit_message("100", str(sent.id), "y" * 3000)
        self.assertEqual(len(sent.edits[0]), 2000)

    async def test_edit_missing_message_fails(self):
        result = await self.adapter.edit_message("100", "404", "x")
        self.assertFalse(result.success)

    async def test_delete_removes_message(self):
        sent = await self.channel.send(content="bye")
        self.assertTrue(await self.adapter.delete_message("100", str(sent.id)))
        self.assertTrue(sent.deleted)

    async def test_delete_missing_message_is_false(self):
        self.assertFalse(await self.adapter.delete_message("100", "404"))

    async def test_turn_typing_lifetime(self):
        event = SimpleNamespace(source=SimpleNamespace(chat_id="99", thread_id="100"))
        for cancel in (False, True):
            gate = asyncio.Event()

            async def deliver(event):
                await gate.wait()
                return "answer"

            with patch("mercury.transport.base.BaseAdapter._deliver", deliver_mock := AsyncMock(side_effect=deliver)):
                turn = asyncio.create_task(self.adapter._deliver(event))
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                self.assertTrue(self.channel.typing_active)
                if cancel:
                    turn.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await turn
                else:
                    gate.set()
                    self.assertEqual(await turn, "answer")
                self.assertFalse(self.channel.typing_active)
                deliver_mock.assert_awaited_once_with(event)

    async def test_typing_indicator(self):
        await self.adapter.send_typing("100")
        self.assertEqual(self.channel.typing_shown, 1)


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

class RegistryTests(unittest.TestCase):
    def test_discord_is_registered(self):
        self.assertIs(adapter_class(Platform.DISCORD), DiscordAdapter)
        self.assertIs(adapter_class("discord"), DiscordAdapter)
        self.assertIn("discord", supported_platforms())

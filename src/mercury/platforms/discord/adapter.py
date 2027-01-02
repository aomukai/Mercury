"""The Discord messenger adapter on Mercury's transport base.

Hermes' Discord adapter (``donor/plugins/platforms/discord/``, ~9.5k LOC across the package)
serves the whole Hermes gateway: slash-command registration, button approvals, exec-approval
cards, clarify pickers, voice channels, reactions, thread titles, history backfill, mention
routing and text batching. Mercury's core carries none of that, so this is the messenger
subset only:

- ``connect`` builds a ``discord.Client`` from a bot token, installs the ``on_ready`` /
  ``on_message`` callbacks, and waits for READY — a dead login (bad token, no network) fails
  fast instead of hanging until a timeout.
- ``on_message`` refuses bot and webhook authors, applies Mercury's own allowlist — the ported
  core carries no inbound user authorization, so the platform gate is the only one — normalizes
  the payload into a ``MessageEvent`` + ``SessionSource``, and hands it to
  ``BaseAdapter.handle_message`` (which runs the turn and answers).
- ``send`` chunks to Discord's 2,000-char cap, honours ``metadata['thread_id']`` (a thread
  rejects a send addressed to its parent channel) and ``metadata['allowed_mentions']`` (a host
  notice that may ping exactly one recipient), and anchors the first chunk as a reply.
- ``edit_message`` / ``delete_message`` / ``send_typing`` are the activity-rail surface.

Not carried, because they are Hermes-gateway concerns rather than messenger ones: slash
command registration, components/buttons, voice, reactions, auto-threading, mention gating, history
backfill and text batching. The operator's allowlist is the routing policy.

``discord`` (discord.py) is imported lazily, so this package imports
and registers even when the library is absent; ``connect`` then fails loudly. The normalizer
reads the payload duck-typed (including Discord's numeric channel types), so it needs no
discord.py at all and can be exercised against plain test doubles.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from types import SimpleNamespace
from typing import Any, Iterable, Optional

from ...platform import Platform
from ...source import SessionSource
from ...transport import attachments as attachment_media
from ...transport.base import BaseAdapter, SendResult, chunk_message
from ...transport.delivery import DeliveryLedger
from ...transport.events import MessageEvent, MessageType

logger = logging.getLogger(__name__)

# Discord's hard content cap, and the timeout for the gateway to reach READY.
MAX_MESSAGE_LENGTH = 2000
_DEFAULT_CONNECT_TIMEOUT = 30.0

# Discord channel-type numbers we branch on (the API's stable values): DM = 1, group DM = 3,
# threads = news(10) / public(11) / private(12). Using the numbers keeps the normalizer free
# of a discord.py import, so a payload can be normalized without the library present.
_DM_CHANNEL_TYPES = frozenset({1, 3})
_THREAD_CHANNEL_TYPES = frozenset({10, 11, 12})


def _channel_type_id(channel: Any) -> int:
    """A channel's type as a plain int.

    discord.py hands ``channel.type`` as a ``ChannelType`` member, not an ``int``:
    ``int(member)`` raises ``TypeError`` (the member is a tuple-backed enum value). The
    member carries its numeric payload as ``.value``, while a duck-typed double carries the
    number itself — read ``.value`` when present and fall back to the value. An unknown or
    absent type resolves to 0 so it is never mistaken for a DM or a thread.
    """
    raw = getattr(channel, "type", None)
    number = getattr(raw, "value", raw)
    try:
        return int(number)
    except (TypeError, ValueError):
        return 0


def require_discord() -> Any:
    """Import discord.py on demand; raise a clear error when it is not installed."""
    try:
        import discord  # noqa: PLC0415 - resolved lazily
    except ImportError as error:
        raise RuntimeError(
            "discord.py is not installed; install it to use the Discord adapter") from error
    return discord


class DiscordAdapter(BaseAdapter):
    """Discord bot transport (see the module docstring for the carried subset)."""

    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH

    def __init__(self, platform: Platform = Platform.DISCORD, *, token: Optional[str] = None,
                 allowed_users: Optional[Iterable[str]] = None,
                 allowed_roles: Optional[Iterable[str]] = None,
                 servers=(), channels=(), allow_dms=True, all_servers=True,
                 connect_timeout: Optional[float] = None,
                 name: Optional[str] = None, ledger: Optional[DeliveryLedger] = None) -> None:
        super().__init__(platform, name=name or "discord", ledger=ledger)
        self.token = str(token or os.environ.get("DISCORD_BOT_TOKEN") or "").strip() or None
        # The inbound authorization gate (the ported core has none of its own): user IDs, any
        # of which may be "*" to open access, OR guild role IDs. Neither configured => deny.
        self._allowed_users = frozenset(
            str(u).strip() for u in (allowed_users or ()) if str(u).strip())
        self._allowed_roles = frozenset(
            str(r).strip() for r in (allowed_roles or ()) if str(r).strip())
        self.all_servers = all_servers
        self.servers = set(servers)
        self.channels = set(channels)
        self.allow_dms = allow_dms
        self._connect_timeout = float(connect_timeout) if connect_timeout else _DEFAULT_CONNECT_TIMEOUT
        self._client: Any = None
        self._bot_task: Optional[asyncio.Task] = None
        self._ready = asyncio.Event()
        self._bot_user_id: Optional[str] = None
        self.retryable_failure = False
        self._warned_fail_closed = False

    # -- lifecycle ----------------------------------------------------------
    async def connect(self, *, is_reconnect: bool = False) -> bool:
        """Build the client, start the gateway task, and wait for READY.

        ``is_reconnect`` has no distinct behaviour: discord.py resumes a dropped gateway
        itself while the client lives, so a fresh client only follows a full disconnect.
        """
        self.retryable_failure = False
        if self._connected:
            return True
        if not self.token:
            logger.error("[%s] no bot token configured (pass token= or set DISCORD_BOT_TOKEN)",
                         self.name)
            return False
        discord = require_discord()
        intents = discord.Intents.default()
        intents.message_content = True  # reading message text is a privileged intent
        intents.dm_messages = True
        intents.guild_messages = True
        intents.members = bool(self._allowed_roles)  # role allowlisting needs member lookups
        client = discord.Client(intents=intents)
        self._client = client
        self._ready = asyncio.Event()
        self._bot_user_id = None

        @client.event
        async def on_ready() -> None:  # noqa: ANN202 - discord.py event callback
            self._bot_user_id = str(getattr(client.user, "id", "") or "") or None
            logger.info("[%s] connected as %s", self.name,
                        getattr(client.user, "name", client.user))
            self._connected = True
            self._ready.set()

        @client.event
        async def on_disconnect():
            self._connected = False

        @client.event
        async def on_resumed():
            self._connected = True

        @client.event
        async def on_message(message: Any) -> None:  # noqa: ANN202 - discord.py event callback
            await self._on_message(message)

        @client.event
        async def on_interaction(interaction: Any) -> None:
            if interaction.type == discord.InteractionType.application_command:
                await self._on_command(interaction)

        self._bot_task = asyncio.create_task(client.start(self.token), name=f"{self.name}:gateway")
        def finished(task):
            if task is self._bot_task:
                self._connected = False
            if not task.cancelled():
                task.exception()

        self._bot_task.add_done_callback(finished)
        ready = asyncio.create_task(self._ready.wait(), name=f"{self.name}:ready")
        try:
            done, _ = await asyncio.wait({self._bot_task, ready}, timeout=self._connect_timeout,
                                         return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            await self._teardown(client)
            raise
        finally:
            ready.cancel()
            await asyncio.gather(ready, return_exceptions=True)
        if ready in done and not self._bot_task.done():
            self._connected = True
            return True
        # Either the gateway task died (bad token, proxy, no network) or the wait timed out.
        error: Optional[BaseException] = None
        if self._bot_task in done:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                error = self._bot_task.exception()
        # DNS/connect errors, READY timeouts, rate limits and server failures can clear
        # without changing settings. Bad credentials and privileged intents need an operator.
        status = getattr(error, "status", None)
        self.retryable_failure = (error is None or isinstance(error, OSError)
                                  or status == 429 or (isinstance(status, int) and 500 <= status < 600))
        logger.error("[%s] Discord connection failed: %s", self.name,
                     type(error).__name__ if error else "timed out waiting for READY")
        await self._teardown(client)
        return False

    async def disconnect(self) -> None:
        self._connected = False
        self._bot_user_id = None
        await self._teardown()

    async def _teardown(self, client: Any = None) -> None:
        """Close the client and cancel the gateway task; safe to call more than once."""
        client = self._client if client is None else client
        task = self._bot_task
        self._bot_task = None
        if client is not None:
            with contextlib.suppress(Exception):
                await client.close()
        if task is not None:
            if not task.done():
                task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                # Retrieve the result either way so a dead gateway task cannot log "never retrieved".
                task.exception() if task.done() else await task
        if client is self._client:
            self._client = None

    # -- inbound ------------------------------------------------------------
    async def _on_command(self, interaction: Any) -> None:
        """Handle the registered cancel command without queueing behind a turn."""
        if (interaction.data or {}).get("name") != "cancel":
            return
        message = SimpleNamespace(author=interaction.user, channel=interaction.channel,
                                  guild=interaction.guild, id=interaction.id, content="/cancel")
        if not message.channel or not self._authorized(message, str(message.author.id)):
            await interaction.response.send_message("Access denied.", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            from ...gateway import dispatch_mercury_input
            event, source = await self._normalize_message(message)
            reply = await dispatch_mercury_input(self._runner, event, source, {"id": None})
        except Exception:
            logger.exception("Discord /cancel failed")
            reply = "I couldn't confirm cancellation. Check the task status."
        await interaction.edit_original_response(content=reply)

    async def _on_message(self, message: Any) -> None:
        """The platform callback: gate the author, normalize, dispatch."""
        author = getattr(message, "author", None)
        if getattr(author, "bot", False) or isinstance(getattr(message, "webhook_id", None), int):
            # A webhook's author object need not carry ``bot``; its ``webhook_id`` does.
            return
        user_id = str(getattr(author, "id", "") or "")
        if not self._authorized(message, user_id):
            return
        event, _source = await self._normalize_message(message)
        if event is None:
            return
        if ((event.text or "").strip().lower() in ("/status", "/cancel")
                and self._turn_is_running(self._event_session_key(event))):
            from ...gateway import dispatch_mercury_input
            reply = await dispatch_mercury_input(self._runner, event, _source, {"id": None})
            await self.send(str(_source.chat_id), reply, reply_to=event.message_id)
            return
        await self.handle_message(event)

    async def _normalize_message(self, message: Any) -> tuple[Optional[MessageEvent], Optional[SessionSource]]:
        """Turn one ``discord.Message`` into Mercury's ``(MessageEvent, SessionSource)``."""
        author = getattr(message, "author", None)
        channel = getattr(message, "channel", None)
        channel_id = str(getattr(channel, "id", "") or "")
        channel_type = _channel_type_id(channel)
        is_thread = channel_type in _THREAD_CHANNEL_TYPES
        is_dm = not is_thread and channel_type in _DM_CHANNEL_TYPES
        guild = getattr(message, "guild", None)
        text = self._strip_self_mention(str(getattr(message, "content", "") or ""))
        attachments = list(getattr(message, "attachments", None) or [])
        media = await self._download_attachments(attachments)
        if not text.strip() and not media:
            return None, None  # nothing to answer (no text, no usable attachment)
        chat_type = "dm" if is_dm else ("thread" if is_thread else "group")
        source = SessionSource(
            platform=Platform.DISCORD,
            chat_id=channel_id,
            chat_name=self._chat_name(channel, guild, author, is_dm),
            chat_type=chat_type,
            user_id=str(getattr(author, "id", "") or "") or None,
            user_name=getattr(author, "display_name", None) or getattr(author, "name", None),
            thread_id=channel_id if is_thread else None,
            message_id=str(getattr(message, "id", "") or "") or None,
            scope_id=str(getattr(guild, "id", "") or "") or None,
        )
        reply_to_id, reply_to_text = self._reply_fields(getattr(message, "reference", None))
        event = MessageEvent(
            text=text,
            message_type=self._message_type(text, attachments),
            source=source,
            message_id=source.message_id,
            user_id=source.user_id,
            user_name=source.user_name,
            media_urls=[entry["path"] for entry in media],
            media_types=[entry["mime"] for entry in media],
            media_filenames=[entry["name"] for entry in media],
            reply_to_message_id=reply_to_id,
            reply_to_text=reply_to_text,
        )
        return event, source

    async def _download_attachments(self, attachments: list[Any]) -> list[dict[str, str]]:
        """Download each attachment to a local file; skip (with a log) any that fail.

        Mercury's attachment intake reads local paths (``gateway._attachment_entries``),
        so a CDN url that fails to download is dropped rather than handed on.
        """
        downloaded: list[dict[str, str]] = []
        for attachment in attachments:
            url = getattr(attachment, "url", None)
            if not url:
                continue
            filename = getattr(attachment, "filename", None)
            try:
                saved = await asyncio.to_thread(
                    attachment_media.download_attachment, str(url),
                    filename=filename, declared_mime=getattr(attachment, "content_type", None))
            except OSError as error:
                logger.warning("[%s] skipping attachment %s: %s", self.name,
                               filename or "unnamed file", type(error).__name__)
                continue
            downloaded.append({"path": str(saved.path), "name": saved.name, "mime": saved.mime})
        return downloaded

    def _strip_self_mention(self, content: str) -> str:
        """Drop the bot's own @mention from the text (``<@id>`` and the legacy ``<@!id>``)."""
        if not self._bot_user_id:
            return content
        for form in (f"<@{self._bot_user_id}>", f"<@!{self._bot_user_id}>"):
            content = content.replace(form, " ")
        return content.strip()

    @staticmethod
    def _chat_name(channel: Any, guild: Any, author: Any, is_dm: bool) -> Optional[str]:
        if is_dm:
            return getattr(author, "name", None) or getattr(author, "display_name", None)
        name = getattr(channel, "name", None) or str(getattr(channel, "id", "") or "")
        guild_name = getattr(guild, "name", None)
        return f"{guild_name} / #{name}" if guild_name else name

    @staticmethod
    def _message_type(text: str, attachments: list[Any]) -> MessageType:
        if str(text or "").strip().startswith("/"):
            return MessageType.COMMAND
        if attachments:
            mime = str(getattr(attachments[0], "content_type", "") or "")
            if mime.startswith("image/"):
                return MessageType.PHOTO
            if mime.startswith("video/"):
                return MessageType.VIDEO
            if mime.startswith("audio/"):
                return MessageType.AUDIO
            return MessageType.DOCUMENT
        return MessageType.TEXT

    @staticmethod
    def _reply_fields(reference: Any) -> tuple[Optional[str], Optional[str]]:
        if reference is None:
            return None, None
        reply_to_id = str(getattr(reference, "message_id", "") or "") or None
        resolved = getattr(reference, "resolved", None)
        reply_to_text = getattr(resolved, "content", None) or None if resolved is not None else None
        return reply_to_id, reply_to_text

    # -- authorization ------------------------------------------------------
    def permits_source(self, source: SessionSource) -> bool:
        """Recheck queued input and notices after a policy change."""
        user = str(getattr(source, "user_id", "") or "")
        if not user:
            # Host lifecycle messages have no author and use the explicit home target.
            return str(source.chat_id) == os.environ.get("DISCORD_HOME_CHANNEL")
        channel_id = str(source.chat_id)
        guild_id = getattr(source, "scope_id", None)
        channel = None
        if self._client and channel_id.isdigit():
            channel = self._client.get_channel(int(channel_id))
        guild = getattr(channel, "guild", None)
        if guild is None and guild_id and self._client:
            guild = self._client.get_guild(int(guild_id))
        if guild is None and guild_id:
            return False
        if channel is None and guild is None and (
                self.servers or self.channels or not self.all_servers):
            # A queued key can lack its original guild. Never presume an
            # uncached conversation was a DM to bypass a server restriction.
            return False
        if channel is None:
            channel = SimpleNamespace(id=channel_id)
        return self._authorized(SimpleNamespace(guild=guild, channel=channel), user)

    def _authorized(self, message: Any, user_id: str) -> bool:
        """Whether *user_id* may drive the bot — Mercury's inbound authorization gate.

        The ported core has none of its own (the donor Hermes gateway authorized before
        dispatching to Mercury), so the platform gate is the only one. An ID allowlist (with
        ``"*"`` for open access) or a guild role allowlist admits; nothing configured denies,
        once, with a warning rather than silently answering everyone.
        """
        guild = getattr(message, "guild", None)
        channel = getattr(message, "channel", None)
        if guild is None:
            if not self.allow_dms:
                return False
        elif ((not self.all_servers and not self.servers and not self.channels)
              or (self.servers and str(guild.id) not in self.servers)
              or (self.channels and str(channel.id) not in self.channels)):
            return False
        if "*" in self._allowed_users or user_id in self._allowed_users:
            return True
        if self._allowed_roles and self._role_authorized(message, user_id):
            return True
        if not self._allowed_users and not self._allowed_roles:
            self._warn_fail_closed()
        return False

    def _role_authorized(self, message: Any, user_id: str) -> bool:
        """Whether the author holds one of ``allowed_roles`` in this message's guild.

        DMs carry no guild, so a role allowlist never admits a DM (an ID allowlist still
        must): roles are guild-scoped, never a cross-guild escalation.
        """
        guild = getattr(message, "guild", None)
        if guild is None:
            return False
        author = getattr(message, "author", None)
        roles = getattr(author, "roles", None)
        if not roles:
            try:
                member = guild.get_member(int(user_id))
            except (TypeError, ValueError):
                member = None
            roles = getattr(member, "roles", None) or ()
        return bool({str(getattr(role, "id", "") or "") for role in roles} & self._allowed_roles)

    def _warn_fail_closed(self) -> None:
        if self._warned_fail_closed:
            return
        self._warned_fail_closed = True
        logger.warning(
            "[%s] denying all inbound messages: no allowlist configured. Pass allowed_users "
            "(with '*' for open access) or allowed_roles.", self.name)

    # -- outbound -----------------------------------------------------------
    async def _send_impl(self, chat_id: str, content: str, *, reply_to: Optional[str] = None,
                         metadata: Optional[dict[str, Any]] = None) -> SendResult:
        if self._client is None:
            # A dead transport: the delivery path may replay this once reconnected.
            return SendResult(success=False, error="send_path_degraded", retryable=True)
        text = str(content or "")
        if not text.strip():
            return SendResult(success=False, error="Refusing to send an empty message")
        target_id = str(metadata["thread_id"]) if metadata and metadata.get("thread_id") else chat_id
        channel = await self._resolve_channel(target_id)
        if channel is None:
            return SendResult(success=False, error=f"Channel {target_id} not found")
        allowed_mentions = self._allowed_mentions(metadata)
        reference = await self._reply_reference(reply_to, channel) if reply_to else None
        message_ids: list[str] = []
        for index, chunk in enumerate(chunk_message(text, self.MAX_MESSAGE_LENGTH)):
            send_kwargs: dict[str, Any] = {"content": chunk}
            if reference is not None and index == 0:
                send_kwargs["reference"] = reference  # anchor only the first chunk
            if allowed_mentions is not None:
                send_kwargs["allowed_mentions"] = allowed_mentions
            try:
                sent = await channel.send(**send_kwargs)
            except Exception as error:  # noqa: BLE001 - surface any platform failure to the caller
                logger.error("[%s] failed to send to %s: %s", self.name, target_id, type(error).__name__)
                return SendResult(success=False, error=str(error).replace(self.token or "\0", "[redacted]"))
            message_ids.append(str(getattr(sent, "id", "") or ""))
        return SendResult(success=True, message_id=message_ids[0] if message_ids else None,
                          raw_response={"message_ids": message_ids})

    async def edit_message(self, chat_id: str, message_id: str, content: str, *,
                           finalize: bool = False) -> SendResult:
        """Edit a sent message in place (the activity rail's live update)."""
        channel = await self._resolve_channel(chat_id)
        if channel is None:
            return SendResult(success=False, error=f"Channel {chat_id} not found")
        text = str(content or "")
        if len(text) > self.MAX_MESSAGE_LENGTH:
            text = chunk_message(text, self.MAX_MESSAGE_LENGTH)[0]
        try:
            message = await channel.fetch_message(int(message_id))
            await message.edit(content=text)
        except Exception as error:  # noqa: BLE001 - a failed edit is not fatal to the rail
            logger.debug("[%s] edit_message failed for %s: %s", self.name, message_id, type(error).__name__)
            return SendResult(success=False, error=str(error).replace(self.token or "\0", "[redacted]"))
        return SendResult(success=True, message_id=str(message_id))

    async def delete_message(self, chat_id: str, message_id: str) -> bool:
        channel = await self._resolve_channel(chat_id)
        if channel is None:
            return False
        try:
            message = await channel.fetch_message(int(message_id))
            await message.delete()
        except Exception:  # noqa: BLE001 - a failed delete is reported, not raised
            logger.debug("[%s] delete_message failed for %s", self.name, message_id)
            return False
        return True

    async def _deliver(self, event: Any) -> str:
        # Keep Discord's refresh loop alive only while this turn is processing.
        # A slow typing request must never delay dispatch.
        source = getattr(event, "source", None)
        target = getattr(source, "thread_id", None) or getattr(source, "chat_id", None)
        if not target:
            return await super()._deliver(event)
        indicator = asyncio.create_task(self._show_typing(str(target), continuous=True))
        try:
            return await super()._deliver(event)
        finally:
            indicator.cancel()
            await asyncio.gather(indicator, return_exceptions=True)

    async def send_typing(self, chat_id: str, metadata: Optional[dict[str, Any]] = None) -> None:
        await self._show_typing(chat_id, continuous=False)

    async def _show_typing(self, chat_id: str, *, continuous: bool) -> None:
        try:
            channel = await self._resolve_channel(chat_id)
            if channel is None:
                return
            async with channel.typing():
                if continuous:
                    await asyncio.Future()  # Cancelled when delivery finishes.
        except Exception:  # noqa: BLE001 - a missing indicator must never break a turn
            logger.debug("[%s] send_typing failed for %s", self.name, chat_id)

    async def _resolve_channel(self, channel_id: str) -> Any:
        """The channel object for *channel_id*: from cache, else fetched; None on failure."""
        client = self._client
        if client is None:
            return None
        try:
            numeric = int(channel_id)
        except (TypeError, ValueError):
            return None
        channel = client.get_channel(numeric)
        if channel is not None:
            return channel
        try:
            return await client.fetch_channel(numeric)
        except Exception:  # noqa: BLE001 - absent/forbidden channel is a normal miss
            logger.warning("[%s] could not resolve channel %s", self.name, channel_id)
            return None

    async def _reply_reference(self, reply_to: str, channel: Any) -> Any:
        discord = require_discord()
        try:
            return discord.MessageReference(
                message_id=int(reply_to), channel_id=getattr(channel, "id", None),
                fail_if_not_exists=False)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _allowed_mentions(metadata: Optional[dict[str, Any]]) -> Any:
        """A host notice's per-send mention restriction (``metadata['allowed_mentions']``).

        Mercury's notices carry ``{"users": [id], "roles": [...], "everyone": False,
        "replied_user": False}`` so the reply may ping exactly that one recipient and nothing else;
        any other send keeps Discord's client default.
        """
        spec = (metadata or {}).get("allowed_mentions")
        if not isinstance(spec, dict):
            return None
        discord = require_discord()
        # discord.py serializes each entry through ``.id``, so a bare int cannot be sent; an empty
        # list still restricts senders (it forbids every user ping), unlike ``None``.
        users = [discord.Object(id=int(u)) for u in spec.get("users") or () if str(u).isdigit()]
        roles = [discord.Object(id=int(r)) for r in spec.get("roles") or () if str(r).isdigit()]
        return discord.AllowedMentions(users=users, roles=roles,
                                       everyone=bool(spec.get("everyone")),
                                       replied_user=bool(spec.get("replied_user")))

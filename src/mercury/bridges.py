"""Operator-only control plane. The gateway alone owns secrets and live adapters."""

import asyncio
from contextlib import contextmanager
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import socket
import tempfile
from pathlib import Path

from .cores import load_core_config
from .platforms import build_adapter, supported_platforms

FIELDS = {
    "discord": (
        "allowed_users",
        "allowed_roles",
        "servers",
        "channels",
        "allow_dms",
        "all_servers",
        "home_channel",
        "home_thread",
    ),
    "telegram": ("allowed_users", "channels"),
    "slack": ("allowed_users", "channels"),
    "matrix": ("allowed_users", "channels", "server"),
    "mattermost": ("allowed_users", "channels", "server"),
}
IDS = {
    "matrix": r"[@!][A-Za-z0-9._=+/-]+:[a-zA-Z0-9.-]+(?::[0-9]+)?",
    "discord": r"[0-9]{1,20}",
    "telegram": r"-?[0-9]{1,20}",
    "slack": r"[A-Z0-9]{5,24}",
    "mattermost": r"[a-z0-9]{26}",
}


class Refused(Exception):
    """Safe, fixed operator diagnostics only."""


def location(config):
    key = hashlib.sha256(str(config["state_db"]).encode()).hexdigest()[:12]
    return Path.home() / ".config" / "mercury" / key


# Windows has no Unix-domain sockets in CPython, so the gateway publishes a
# loopback TCP control endpoint (port + per-start token) in this file instead.
CONTROL_FILE = "control.json"


@contextmanager
def control_path(root):
    # AF_UNIX paths are limited to 107 bytes on Linux. Use a directory
    # descriptor for deep home directories without moving the socket to /tmp.
    path = root / "control"
    if len(os.fsencode(path)) < 104:
        yield str(path)
        return
    fd = os.open(root, os.O_DIRECTORY | os.O_RDONLY)
    try:
        yield f"/proc/self/fd/{fd}/control"
    finally:
        os.close(fd)


def _windows_control(root):
    """Read the loopback control endpoint a Windows gateway published for *root*."""
    data = json.loads((Path(root) / CONTROL_FILE).read_text(encoding="utf-8"))
    port, token = int(data["port"]), str(data["token"])
    if not 0 < port < 65536 or not token:
        raise ValueError("Invalid Mercury control endpoint.")
    return port, token


def request(body, *, root=None, timeout=55):
    base = root or location(load_core_config())
    if os.name == "nt":
        port, token = _windows_control(base)
        payload = {**body, "_control_token": token}
        with socket.create_connection(("127.0.0.1", port), timeout=timeout) as client:
            client.settimeout(timeout)
            client.sendall(json.dumps(payload).encode() + b"\n")
            with client.makefile("rb") as stream:
                return json.loads(stream.readline(4194304))
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(timeout)
        with control_path(base) as path:
            client.connect(path)
        client.sendall(json.dumps(body).encode() + b"\n")
        with client.makefile("rb") as stream:
            return json.loads(stream.readline(4194304))


def validate(platform, draft, old):
    if not isinstance(draft, dict) or set(draft) - set(FIELDS[platform]) - {"token", "app_token"}:
        raise Refused("Unexpected bridge fields.")
    entry = {}
    for field in FIELDS[platform]:
        value = draft.get(field, old.get(field, []))
        if field in ("allow_dms", "all_servers"):
            value = draft.get(field, old.get(field, False))
            if type(value) is not bool:
                raise Refused("Choose whether to accept direct messages.")
        elif field == "server":
            if not isinstance(value, str) or not re.fullmatch(r"https://[a-zA-Z0-9.-]+(:[0-9]{1,5})?", value):
                raise Refused("Use the HTTPS server origin without a path.")
            if value != old.get(field) and not draft.get("token"):
                raise Refused("Enter a new token when changing servers.")
        elif field.startswith("home_"):
            value = draft.get(field, old.get(field, ""))
            if not isinstance(value, str) or (value and not re.fullmatch(IDS[platform], value)):
                raise Refused("Use a numeric home channel or thread ID.")
        elif (
            not isinstance(value, list)
            or len(value) > 200
            or any(not isinstance(v, str) or not re.fullmatch(IDS[platform], v) for v in value)
        ):
            raise Refused("Check the IDs in " + field.replace("_", " ") + ".")
        if platform == "matrix" and field != "server":
            prefix = "@" if field == "allowed_users" else "!"
            if any(not v.startswith(prefix) for v in value):
                raise Refused("Matrix user IDs start with @ and room IDs start with !.")
        entry[field] = value
    for key in ("token", "app_token") if platform == "slack" else ("token",):
        token = draft.get(key) or old.get(key)
        if not isinstance(token, str) or not re.fullmatch(r"[a-zA-Z0-9_.:+/=-]{8,1024}", token):
            raise Refused("Enter a valid " + key.replace("_", " ") + ".")
        if platform == "telegram" and not re.fullmatch(r"[0-9]+:[a-zA-Z0-9_-]+", token):
            raise Refused("Use the token issued by BotFather.")
        entry[key] = token
    if not entry["allowed_users"] and not entry.get("allowed_roles"):
        raise Refused("Add at least one trusted user or role.")
    if platform != "discord" and not entry["channels"]:
        raise Refused("Add at least one conversation ID.")
    if platform == "discord":
        if not any(entry[k] for k in ("servers", "channels", "allow_dms", "all_servers")):
            raise Refused("Add a server or channel, or enable direct messages.")
        if entry["home_thread"] and not entry["home_channel"]:
            raise Refused("Set the home channel for this thread.")
    return entry


class Bridges:
    def __init__(self, host, root=None):
        self.host = host
        self.root = root or location(host.config)
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.root.chmod(0o700)
        self.path = self.root / "bridges.json"
        self.control_token = None
        from .mcp_tools import Access

        self.mcp = Access(self)
        self.lock = asyncio.Lock()
        self._discord_retry = None
        self.errors = {}
        legacy_token = os.environ.pop("DISCORD_BOT_TOKEN", "")
        if self.path.exists():
            self.path.chmod(0o600)
            self.entries = json.loads(self.path.read_bytes())
        else:
            self.entries = {
                p: dict(v)
                for p, v in host.config.get("platforms", {}).items()
                if p in FIELDS and isinstance(v, dict)
            }
            if "discord" in self.entries:
                d = self.entries["discord"]
                d.setdefault("token", legacy_token)
                d.setdefault("allow_dms", True)
                d.setdefault("all_servers", True)
                d.setdefault("home_channel", os.getenv("DISCORD_HOME_CHANNEL", ""))
                d.setdefault("home_thread", os.getenv("DISCORD_HOME_CHANNEL_THREAD_ID", ""))
            if self.entries:
                self.write(self.entries)
        if "discord" not in self.entries:
            os.environ.pop("DISCORD_HOME_CHANNEL", None)
            os.environ.pop("DISCORD_HOME_CHANNEL_THREAD_ID", None)

    def write(self, entries):
        tmp = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.root, delete=False) as f:
                tmp = Path(f.name)
                f.write(json.dumps(entries).encode())
                f.flush()
                os.fsync(f.fileno())
            # Close the temp file before replacing it: Windows cannot rename an open file.
            os.replace(tmp, self.path)
        finally:
            if tmp is not None:
                tmp.unlink(missing_ok=True)
        self.entries = entries

    def summary(self):
        rows = {}
        for p, entry in self.entries.items():
            adapter = self.host.adapter_for_platform(p)
            online = bool(adapter and adapter.connected)
            rows[p] = {k: entry[k] for k in FIELDS[p] if k in entry}
            rows[p].update(
                enabled=entry.get("enabled", True),
                connected=online,
                credential=bool(entry.get("token")),
                error=self.errors.get(p) or getattr(adapter, "problem", ""),
            )
        return dict(
            bridges=rows,
            mcp=self.mcp.summary(),
            platforms=[p for p in supported_platforms() if p in FIELDS],
            registry_port=self.host.config.get("registry_port"),
            personal_port=self.host.config.get("personal_port"),
        )

    async def stop_retries(self):
        task, self._discord_retry = self._discord_retry, None
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _retry_discord(self, delay):
        await asyncio.sleep(delay)
        async with self.lock:
            if self._discord_retry is asyncio.current_task():
                try:
                    await self.apply("discord", delay=min(300, delay * 2))
                finally:
                    if self._discord_retry is asyncio.current_task():
                        self._discord_retry = None

    async def apply(self, p, *, delay=5):
        if p == "discord" and self._discord_retry is not asyncio.current_task():
            await self.stop_retries()
        await self.host.remove_adapter(p)
        self.errors.pop(p, None)
        entry = self.entries.get(p, {})
        if p == "discord":
            for key, field in [
                ("DISCORD_HOME_CHANNEL", "home_channel"),
                ("DISCORD_HOME_CHANNEL_THREAD_ID", "home_thread"),
            ]:
                os.environ[key] = entry.get(field) or ""
        if not entry or not entry.get("enabled", True):
            return
        adapter = None
        try:
            kwargs = {k: v for k, v in entry.items() if k not in ("enabled", "home_channel", "home_thread")}
            adapter = build_adapter(p, **kwargs)
            adapter.bind_runner(self.host)
            if await adapter.connect():
                self.host.register_adapter(adapter)
                return
        except Refused as error:
            self.errors[p] = str(error)
        except Exception:
            self.errors[p] = "Connection failed. Check credentials, network and service access."
        if adapter:
            await adapter.disconnect()
        if p in self.errors:
            return
        if p == "discord" and getattr(adapter, "retryable_failure", False) is True:
            self.errors[p] = f"Temporary connection failure. Retrying in {delay} seconds."
            logging.getLogger(__name__).warning("Discord connection failed. Retrying in %ds", delay)
            self._discord_retry = asyncio.create_task(self._retry_discord(delay), name="discord:retry")
            return
        self.errors[p] = (
            "Could not connect. Check the bot token, network and gateway intents."
            if p == "discord"
            else "Check credentials, service access and network."
        )

    async def change(self, body):
        async with self.lock:
            action = body.get("action")
            if action == "mcp_configure":
                return self.mcp.configure(body.get("settings"))
            if action == "list":
                return self.summary()
            p = body.get("platform")
            if p not in FIELDS or p not in supported_platforms():
                raise Refused("Unsupported platform.")
            entries = self.entries.copy()
            old = entries.get(p, {})
            if action in ("test", "save"):
                entry = validate(p, body.get("settings"), old)
                if action == "test":
                    from .platforms.messaging import probe

                    return {"account": await probe(p, entry)}
                if old.get("enabled", bool(old)) and any(
                    entry.get(k) != old.get(k) for k in ("token", "app_token", "server")
                ):
                    from .platforms.messaging import probe

                    await probe(p, entry)
                entries[p] = dict(entry, enabled=old.get("enabled", bool(old)))
            elif not old:
                raise Refused("Save the bridge first.")
            elif action == "remove":
                del entries[p]
            elif action in ("enable", "disable", "reconnect"):
                if action == "reconnect" and not old.get("enabled", True):
                    raise Refused("Enable the bridge first.")
                entries[p] = dict(old, enabled=action != "disable")
            else:
                raise Refused("Unknown action.")
            self.write(entries)
            await self.apply(p)
            return self.summary()

    async def handle(self, reader, writer):
        try:
            body = json.loads(await asyncio.wait_for(reader.readline(), 5))
            if self.control_token is not None:
                if (not isinstance(body, dict)
                        or not hmac.compare_digest(str(body.pop("_control_token", "")),
                                                   self.control_token)):
                    raise Refused("Control token mismatch.")
            if body.get("action") in ("mcp_list", "mcp_call"):
                result = await self.mcp.handle(body)
            else:
                result = await self.change(body)
        except Refused as error:
            result = {"error": str(error)}
        except Exception:
            result = {"error": "Bridge operation failed. Check storage and gateway availability."}
        writer.write(json.dumps(result).encode() + b"\n")
        await writer.drain()
        writer.close()

    async def start(self):
        await asyncio.gather(*(self.apply(p) for p in self.entries))
        if os.name == "nt":
            self.control_token = secrets.token_hex(24)
            server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            target = self.root / CONTROL_FILE
            tmp = self.root / f".{CONTROL_FILE}.{os.getpid()}"
            tmp.write_text(json.dumps({"port": port, "token": self.control_token}),
                           encoding="utf-8")
            os.replace(tmp, target)
            return server
        with control_path(self.root) as path:
            return await asyncio.start_unix_server(self.handle, path)

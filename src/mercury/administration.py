"""Mercury's administration plane for centralised backup management.

A registered application reaches this plane through its management endpoint
with one shared secret (``X-Control-Room-Admin-Key``); no browser session or
loopback cookie travels on this path. Every operation binds to *this*
installation's own active store — the root resolves from ``MERCURY_PERSONAL_ROOT``,
then the config file's ``personal_root``, then the default mycelium root — and
is forwarded to that store's Control Room hub over its established loopback
routes. There is no Mycelium import here, and never a fallback: an unreachable
or refusing hub is a reported refusal, not a redirect to another mind or store.
"""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

from . import identity
from .control_room import ControlRoomClient, ControlRoomError

SERVICE = "mercury"
ADMIN_MAX_BODY = 8192
HUB_TIMEOUT = 30  # seconds; mirrors the Control Room side's own admin bound.

OPERATIONS = frozenset({"status", "policy", "backup", "prune", "previewRestore",
                        "restore", "quicksave", "quickload", "checkpoint"})
# Operations whose hub route requires a mind name: this plane resolves the
# active mind itself when the caller names none, and never substitutes another.
_MIND_RESOLVED = ("previewRestore", "restore")
_MIND_WORD = {"previewRestore": "preview", "restore": "restore"}


class AdminError(Exception):
    """A refused administration request; ``status`` is what the proxy answers."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def _raw_secret(env_primary: str, env_fallback: str, config_key: str) -> str:
    """One secret's own chain: primary env, fallback env, then config file."""
    secret = (os.environ.get(env_primary, "") or os.environ.get(env_fallback, ""))
    if secret:
        return secret
    configured = identity.config().get(config_key)
    return str(configured) if configured else ""


def _distinct(raw: str, other_raw: str) -> str:
    """A secret reused for both planes disables both, never silently shares."""
    return "" if raw and raw == other_raw else raw


def admin_secret() -> str:
    """The shared secret for ``/admin/*``; distinct from the notify secret.

    An empty result disables the plane entirely (a 503, never a silent accept),
    exactly like notification delivery.
    """
    return _distinct(
        _raw_secret("CONTROL_ROOM_MERCURY_ADMIN_SECRET", "MERCURY_ADMIN_SECRET",
                    "admin_secret"),
        _raw_secret("CONTROL_ROOM_MERCURY_NOTIFY_SECRET", "MERCURY_NOTIFY_SECRET",
                    "notify_secret"))


def notify_secret() -> str:
    """The shared secret for ``/notifications``; distinct from the admin secret.

    An empty result disables delivery entirely (a 503, never a silent accept).
    """
    return _distinct(
        _raw_secret("CONTROL_ROOM_MERCURY_NOTIFY_SECRET", "MERCURY_NOTIFY_SECRET",
                    "notify_secret"),
        _raw_secret("CONTROL_ROOM_MERCURY_ADMIN_SECRET", "MERCURY_ADMIN_SECRET",
                    "admin_secret"))


def store_root() -> Path:
    """This installation's own store root; never another mind's store."""
    root = os.environ.get("MERCURY_PERSONAL_ROOT", "")
    if not root.strip():
        configured = identity.config().get("personal_root")
        root = str(configured) if configured else ""
    if not root.strip():
        root = str(Path.home() / ".local/share/mercury/mycelium")
    return Path(root).expanduser()


def validate_operation(body) -> tuple[str, dict]:
    """The strict shape of one operation request; anything else is a 400."""
    if not isinstance(body, dict) or set(body) - {"name", "payload"}:
        raise AdminError(400, 'Send an operation as {"name": ..., "payload": {...}}.')
    name = body.get("name")
    payload = body.get("payload", {})
    if not isinstance(name, str) or name not in OPERATIONS:
        raise AdminError(400, f"Unknown backup operation {name!r}.")
    if not isinstance(payload, dict):
        raise AdminError(400, "The operation payload must be a JSON object.")
    return name, payload


def admin_describe() -> dict:
    """Identity and the bound store; no side effects and no hub call."""
    return {"service": SERVICE, "activeStore": str(store_root())}


def _hub(client, method, path, body=None):
    """One hub call; a refusal keeps its meaning, an outage becomes 503."""
    try:
        return client.request(method, path, body, timeout=HUB_TIMEOUT)
    except ControlRoomError as error:
        if 400 <= error.status < 500:
            raise AdminError(400, str(error)) from error
        raise AdminError(
            503, f"The Control Room hub did not serve this operation ({error}).") from error
    except (OSError, ValueError, sqlite3.Error) as error:
        raise AdminError(503, f"The Control Room hub is unavailable ({error}).") from error


def _forward(payload, *keys):
    return {key: payload[key] for key in keys if key in payload}


def admin_operation(name: str, payload: dict) -> dict:
    """Perform exactly one operation against this installation's active store."""
    client = ControlRoomClient(store_root())
    if name == "status":
        return _hub(client, "GET", "/api/storage/backups")
    if name == "policy":
        # No action: the hub reads the current policy, or applies the named changes.
        return _hub(client, "POST", "/api/storage/backups",
                    _forward(payload, "intervalHours", "retention"))
    if name == "backup":
        body = {"action": "backup"}
        body.update(_forward(payload, "mind"))
        return _hub(client, "POST", "/api/storage/backups", body)
    if name == "prune":
        body = {"confirm": True}
        body.update(_forward(payload, "mind"))
        return _hub(client, "POST", "/api/storage/prune", body)
    if name in _MIND_RESOLVED:
        mind = payload.get("mind")
        if not isinstance(mind, str) or not mind.strip():
            result = _hub(client, "GET", "/api/personal-ai")
            active = result.get("mind") if isinstance(result, dict) else None
            mind = active.get("id") if isinstance(active, dict) and active.get("id") else ""
        if not mind:
            raise AdminError(400, f"Name the mind to {_MIND_WORD[name]}, or bind an active one.")
        body = {"mind": mind}
        body.update(_forward(payload, "archive", "digest"))
        if name == "restore":
            body["confirm"] = True
            return _hub(client, "POST", "/api/storage/restore", body)
        return _hub(client, "POST", "/api/storage/preview", body)
    if name == "quicksave":
        return _hub(client, "POST", "/api/storage/quicksave", _forward(payload, "mind"))
    if name == "quickload":
        body = {"confirm": True}
        body.update(_forward(payload, "mind"))
        return _hub(client, "POST", "/api/storage/quickload", body)
    # checkpoint
    return _hub(client, "POST", "/api/storage/checkpoint",
                _forward(payload, "mind", "name"))
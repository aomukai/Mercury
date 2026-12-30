"""Mercury's entry point: build the host, connect the enabled adapters, serve until stopped.

``mercury`` (``[project.scripts]`` → ``mercury.__main__:main``) is the whole process:

1. load Mercury's config;
2. create the :class:`~mercury.host.MercuryHost` — the object the ported core reaches
   for (adapter lookup, supervised tasks, busy-path overflow queue, first-use services);
3. build one adapter per enabled platform, connect it, and register it on the host;
4. start the completion-notification sweep and the durable-queue replay
   (``mercury.gateway.spawn_mercury_notifier``);
5. block until SIGINT/SIGTERM, then stop the host — cancelling in-flight turns, every
   accepted message already being in the durable queue.

Config is the same file the ported core reads (``~/.local/share/mercury/config.json``,
or ``MERCURY_CONFIG``): the core keys plus a ``platforms`` map whose each entry is that
adapter's own keyword arguments (``enabled``, default true, gates it)::

    {
      "personal_root": "...", "personal_port": 8877, ...,
      "platforms": {
        "discord": {"enabled": true, "allowed_users": ["..."], "allowed_roles": ["..."]}
      }
    }

The gateway imports existing platforms and DISCORD_BOT_TOKEN once. Subsequent
changes are owned by Options in the personal dashboard.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
from pathlib import Path
from typing import Any, Optional

from . import __version__
from .bridges import Bridges
from .cores import DEFAULT_CONFIG, load_core_config
from .gateway import spawn_mercury_notifier
from .host import MercuryHost
from .platforms import build_adapter

logger = logging.getLogger("mercury")


def load_config() -> dict[str, Any]:
    """Mercury's config: the core's normalized keys plus the raw ``platforms`` map.

    The core keys go through :func:`mercury.cores.load_core_config` so the environment
    overrides (``MERCURY_*_ROOT``/``_PORT``/``_STATE_DB``) apply exactly as they do for
    the ported core; the ``platforms`` map is read from the same file the core reads.
    A missing or malformed file yields the core's defaults and no platforms.
    """
    raw: Any = {}
    try:
        raw = json.loads(Path(os.environ.get("MERCURY_CONFIG", DEFAULT_CONFIG)).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raw = {}
    if not isinstance(raw, dict):
        raw = {}
    config = load_core_config(raw)
    platforms = raw.get("platforms")
    config["platforms"] = platforms if isinstance(platforms, dict) else {}
    return config


def build_adapters(config: dict[str, Any]) -> list[Any]:
    """One adapter per enabled platform in ``config``, not yet connected.

    A platform entry is ``{...adapter kwargs...}``; ``enabled: false`` gates it. An
    entry naming a platform with no registered adapter is skipped with an error rather
    than taking the process down: one bad entry must not strand the others.
    """
    adapters: list[Any] = []
    for name, entry in sorted((config.get("platforms") or {}).items()):
        if not isinstance(entry, dict) or entry.get("enabled", True) is False:
            continue
        kwargs = {key: value for key, value in entry.items() if key != "enabled"}
        try:
            adapters.append(build_adapter(name, **kwargs))
        except ValueError:
            logger.error("no Mercury adapter is registered for platform %r; skipping it", name)
    return adapters


async def connect_adapters(host: MercuryHost, adapters: list[Any]) -> int:
    """Connect each adapter and register the ones that came up; return how many did.

    A connect that fails (bad token, no network, missing dependency) leaves that
    platform offline with a logged reason; a frozen connect is bounded by the adapter's
    own connect timeout, not here.
    """
    connected = 0
    for adapter in adapters:
        try:
            ok = await adapter.connect()
        except Exception:
            logger.exception("Mercury adapter %s failed to connect", adapter.name)
            continue
        if not ok:
            logger.error("Mercury adapter %s did not connect; %s stays offline",
                         adapter.name, adapter.platform)
            continue
        host.register_adapter(adapter)
        connected += 1
    return connected


async def _wait_for_shutdown() -> None:
    """Block until SIGINT or SIGTERM asks the process to stop."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed: list[signal.Signals] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
            installed.append(sig)
        except (NotImplementedError, RuntimeError, ValueError):
            # A platform without loop signal handlers; the default handler then
            # terminates the process, which is an acceptable stop on such a host.
            logger.debug("could not install a handler for %s", sig)
    try:
        await stop.wait()
    finally:
        for sig in installed:
            loop.remove_signal_handler(sig)


async def _serve(host: MercuryHost) -> None:
    """Run the host: start the background sweeps, block until stopped."""
    host._running = True
    spawn_mercury_notifier(host)
    logger.info("Mercury %s is serving %s", __version__,
                ", ".join(adapter.name for adapter in host.adapters()) or "no platform")
    await _wait_for_shutdown()
    logger.info("Mercury stopping")


async def run(config: dict[str, Any]) -> int:
    """The whole lifecycle; the exit code the process returns."""
    host = MercuryHost(config)
    bridges = Bridges(host)
    try:
        async with await bridges.start():
            await _serve(host)
    finally:
        await bridges.stop_retries()
        await host.stop()
    return 0


def main() -> int:
    """The console-script entry point."""
    parser = argparse.ArgumentParser(prog="mercury", description=__doc__.splitlines()[0])
    parser.add_argument("--version", action="version", version=f"mercury {__version__}")
    parser.add_argument("--install-skills", action="store_true", help="Install missing starter skills and exit")
    if parser.parse_args().install_skills:
        from .skills import SkillLibrary, install_starters
        names = install_starters(SkillLibrary())
        print("Installed " + ", ".join(names) if names else "Starter skills already present")
        return 0
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return asyncio.run(run(load_config()))


if __name__ == "__main__":
    raise SystemExit(main())

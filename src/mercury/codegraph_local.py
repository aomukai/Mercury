"""Bounded local graph queries for the trusted native worker."""
import json
import os
from pathlib import Path
import subprocess

ACTIONS = ("query", "callers", "callees")


def configured():
    try:
        data = json.loads((Path.home() / ".config/codegraph-local/projects.json").read_text())
        command = Path(data["command"])
        if command.is_absolute() and os.access(command, os.X_OK) and command.is_file():
            return command, {name: Path(root) for name, root in data["projects"].items()
                             if Path(root).is_absolute() and (Path(root) / ".codegraph/codegraph.db").is_file()}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        pass
    return None, {}


def lookup(project, action, symbol):
    command, projects = configured()
    if project not in projects or action not in ACTIONS or not isinstance(symbol, str) or not (
            0 < len(symbol) <= 200 and symbol.isprintable() and symbol.strip() and not symbol.startswith("-")):
        raise ValueError("Choose an indexed project, supported action and symbol.")
    root = projects[project]
    result = subprocess.run([str(command), action, "--path", str(root), "--limit", "12", symbol],
                            cwd=root, env={**os.environ, "CODEGRAPH_TELEMETRY": "0", "NO_COLOR": "1"},
                            capture_output=True, text=True, timeout=20, check=True)
    return result.stdout[:12000]

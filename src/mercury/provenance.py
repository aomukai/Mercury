"""Host-recorded turn provenance for Mercury's diagnostics journal.

The record must name the core card and model the Control Room host actually
recorded for the completed turn (``personal/conversations.py`` writes
``turn_provenance`` when it captures a card-chat exchange), never the model's
self-report and never merely the locally selected card: those can disagree, and
the record is the only evidence of what really ran. The host exposes no HTTP
route for a card-chat turn's provenance, so this reads the host's own store
read-only — the same read-only access ``control_room._pairing`` already uses for
the private pairing database, and no new server endpoint.

The record is Mercury's own, kept for operations: it is written to the logger
and to the diagnostics journal beside Mercury's state database, and it never
reaches the operator's reply (which carries only what the model produced).
Journal entries are pruned once older than ``DIAGNOSTIC_RETENTION_DAYS``.
"""
from __future__ import annotations

import datetime
import fcntl
import json
import logging
import os
import re
import sqlite3
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

logger = logging.getLogger(__name__)

#: How long the diagnostics journal keeps a recorded turn before pruning it.
DIAGNOSTIC_RETENTION_DAYS = 7

_MIND_ID = re.compile(r"[0-9a-f]{32}")
# The host's own label for a card-chat exchange; Mercury only ever writes those.
_CARD_CHAT_CORE = "card-chat"


def _short(value, limit=8):
    return str(value or "")[:limit]


def read_turn_provenance(personal_root, mind_id, reply):
    """The provenance snapshot the host recorded for the card-chat turn whose
    answer is exactly ``reply`` (host records, not the model's own claim).

    Returns ``None`` when the store, the turn, or its snapshot cannot be read;
    callers report that explicitly rather than substituting the selection.
    """
    text = str(reply or "")
    mind = str(mind_id or "")
    if not text or not _MIND_ID.fullmatch(mind):
        return None
    path = Path(personal_root) / f"chat-{mind}.sqlite3"
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
            db.row_factory = sqlite3.Row
            row = db.execute(
                "SELECT turn_provenance.snapshot AS snapshot FROM turns "
                "LEFT JOIN turn_provenance ON turn_provenance.turn = turns.id "
                "WHERE turns.answer = ? AND turns.core = ? ORDER BY turns.rowid DESC LIMIT 1",
                (text, _CARD_CHAT_CORE),
            ).fetchone()
    except (OSError, sqlite3.Error, ValueError) as error:
        logger.warning("Mercury provenance read failed for mind %s: %s", mind, error)
        return None
    if row is None or row["snapshot"] is None:
        return None
    try:
        snapshot = json.loads(row["snapshot"])
    except (TypeError, ValueError):
        return None
    return snapshot if isinstance(snapshot, dict) else None


def _discrepancies(selected_card, recorded):
    """Mismatches between the selected conversation card and what the host ran."""
    if not selected_card:
        return []
    problems = []
    wanted_id = str(selected_card.get("id") or "")
    if wanted_id and str(recorded.get("presetId") or "") != wanted_id:
        problems.append(
            f"the host recorded card \"{recorded.get('core')}\" [{_short(recorded.get('presetId'))}] but the "
            f"selected conversation card is \"{selected_card.get('name')}\" [{_short(wanted_id)}]")
    wanted_model = str(selected_card.get("model") or "")
    if wanted_model and str(recorded.get("model") or "") != wanted_model:
        problems.append(
            f"the host recorded model {recorded.get('model')} but the selected card's model is {wanted_model}")
    return problems


def footer(selected_card, recorded):
    """The provenance detail line for one recorded turn.

    Names the host-recorded core card and model, states any routing discrepancy
    between them and the selected card, and says so explicitly when the host
    recorded nothing. It never falls back to the selected card, which would
    misattribute the model that actually produced the reply. This renders the
    diagnostics record only; it is never appended to the operator's reply.
    """
    if not recorded:
        return ("Mercury provenance unavailable: the Control Room host recorded no completed card-chat "
                "turn for this reply, so the core and model behind it cannot be attributed.")
    parts = [
        f"core \"{recorded.get('core') or 'unknown'}\" [{_short(recorded.get('presetId'))}]",
        f"model {recorded.get('model') or 'unknown'}",
        f"provider {recorded.get('modelProvider') or recorded.get('provider') or 'unknown'}",
        f"runtime {recorded.get('runtime') or 'unknown'}",
    ]
    text = "Mercury host-recorded provenance: " + " · ".join(parts)
    problems = _discrepancies(selected_card, recorded)
    if problems:
        text += ("\nMercury routing discrepancy: " + "; ".join(problems)
                 + ". The host-recorded core and model are authoritative for this reply.")
    return text


def diagnostics_journal(state_db):
    """The provenance diagnostics journal beside Mercury's state database."""
    return Path(state_db).expanduser().parent / "diagnostics" / "provenance.jsonl"


@contextmanager
def _locked_journal(path):
    """Hold an exclusive advisory flock on ``provenance.lock``.

    ``record`` is read-modify-write when it prunes and appends otherwise;
    without this, a writer reading the journal while another replaces it can
    publish a stale view and lose the other writer's entry. A separate lock
    file (not the journal) keeps the lock held across the read and write.
    """
    with (path.with_name(path.name + ".lock")).open("a+", encoding="utf-8") as lock:
        os.fchmod(lock.fileno(), 0o600)
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _write_atomically(path, lines):
    """Publish ``lines`` as the journal; a failed write leaves the old file intact."""
    stream = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".provenance-", delete=False)
    temporary = Path(stream.name)
    try:
        with stream:
            for line in lines:
                stream.write(line + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _backup_damaged(path, raw):
    """Preserve the exact damaged bytes in a unique private backup; return its name."""
    with tempfile.NamedTemporaryFile(mode="wb", dir=path.parent, prefix="provenance.damaged-",
                                     delete=False) as backup:
        backup.write(raw)
        backup.flush()
        os.fsync(backup.fileno())
    return Path(backup.name).name


def _logged_at(line):
    """The ``loggedAt`` of a journal line, or ``None`` when it is not one of ours."""
    try:
        logged = datetime.datetime.fromisoformat(json.loads(line)["loggedAt"])
    except (ValueError, KeyError, TypeError):
        return None
    if logged.tzinfo is None:
        logged = logged.replace(tzinfo=datetime.UTC)
    return logged


def _aged_out(line, now):
    """True when ``line`` has left the retention window (or is not one of our entries)."""
    logged = _logged_at(line)
    if logged is None:
        return True  # a truncated or foreign line is not a record whose age we can trust
    return logged < now - datetime.timedelta(days=DIAGNOSTIC_RETENTION_DAYS)


def record(state_db, *, reply, recorded, selected_card, mind=None):
    """Preserve this turn's host-recorded provenance for diagnostics.

    The operator's reply never carries it: the record goes only to the logger and
    to the journal beside Mercury's state database, where entries older than
    ``DIAGNOSTIC_RETENTION_DAYS`` are pruned on each write. Returns the journal
    entry, or ``None`` when the journal could not be written — an unavailable
    journal must never fail the turn that produced the reply.
    """
    entry = {
        "loggedAt": datetime.datetime.now(datetime.UTC).isoformat(),
        "mind": str(mind or ""),
        "answerChars": len(str(reply or "")),
        "recorded": recorded if isinstance(recorded, dict) else None,
        "detail": footer(selected_card, recorded),
    }
    logger.info("Mercury turn provenance: %s", entry["detail"].replace("\n", " "))
    line = json.dumps(entry, ensure_ascii=False)
    path = diagnostics_journal(state_db)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with _locked_journal(path):
            now = datetime.datetime.fromisoformat(entry["loggedAt"])
            raw = path.read_bytes() if path.is_file() else b""
            existing = []
            damaged = 0
            for raw_line in raw.splitlines():
                if not raw_line.strip():
                    continue
                try:
                    line_text = raw_line.decode("utf-8")
                except UnicodeDecodeError:
                    damaged += 1
                    continue
                existing.append(line_text)
                if _logged_at(line_text) is None:
                    damaged += 1
            # Any stale or damaged line triggers a rewrite that filters every entry.
            if damaged or any(_aged_out(item, now) for item in existing):
                if damaged:
                    backup_name = _backup_damaged(path, raw)
                    logger.warning("Isolated %d damaged provenance journal line(s). Original saved in %s",
                                   damaged, backup_name)
                kept = [item for item in existing if not _aged_out(item, now)]
                _write_atomically(path, kept + [line])
            else:
                with path.open("a", encoding="utf-8") as journal:
                    journal.write(line + "\n")
                    journal.flush()
                    os.fsync(journal.fileno())
    except (OSError, ValueError) as error:
        logger.warning("Mercury provenance journal write failed: %s", error)
        return None
    return entry

"""Inbound attachment intake and outbound attachment preparation, shared by adapters.

Every messenger hands an attachment over in its own shape — Discord a CDN url with
a filename and size, Telegram a file id, an email a MIME part. The pieces that are
the same across all of them live here:

- the size cap and the display-safe filename normalisation (an untrusted platform
  filename never reaches the filesystem verbatim),
- mime guessing from the declared type or the name's suffix, and the
  image / text / binary classification ``mercury.gateway._attachment_entries`` uses
  to decide whether a Control Room attachment carries base64 data or inlined text,
- a bounded download to a temp path for an adapter whose transport is an http url.

Outbound upload preparation (resolving a local path to what a platform's upload
call needs) stays in the adapter, which alone knows that platform's API.
"""
from __future__ import annotations

import logging
import mimetypes
import tempfile
import unicodedata
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

# The cap Mercury's attachment intake enforces end to end: a file larger than this
# is skipped (gateway._attachment_entries drops it too), so the adapter never reads
# an unbounded attachment into memory.
MAX_ATTACHMENT_BYTES = 3 * 1024 * 1024

_DOWNLOAD_TIMEOUT_SECONDS = 30.0
_MAX_FILENAME_CHARS = 255

# A real User-Agent. urllib's default ("Python-urllib/x.y") is refused with HTTP 403
# by some CDNs (Discord's, for one), which made every image attachment unreadable.
_DEFAULT_USER_AGENT = "Mercury/0.1"

# Suffixes gateway._attachment_entries will inline as text when the mime is generic.
_TEXT_SUFFIXES = frozenset({
    ".txt", ".md", ".py", ".json", ".csv", ".rs", ".cs", ".js", ".ts", ".yaml", ".yml",
})


@dataclass
class DownloadedAttachment:
    """One attachment saved to disk, ready to attach to a ``MessageEvent``."""
    path: Path
    name: str
    mime: str
    size: int


def sanitize_filename(name: object, *, fallback: str = "attachment") -> str:
    """An untrusted platform filename reduced to a display-safe basename.

    Control/format characters are stripped (a newline in a name could forge a log
    line or split a path), ``.``/``..``/empty become *fallback*, and the result is
    bounded to a filesystem-reasonable length keeping the extension.
    """
    base = Path(str(name or "")).name
    base = "".join(ch for ch in base if unicodedata.category(ch) not in {"Cc", "Cf"}).strip()
    if base in {"", ".", ".."}:
        return fallback
    if len(base) > _MAX_FILENAME_CHARS:
        stem, dot, ext = base.rpartition(".")
        keep = f"{dot}{ext}" if stem and len(ext) <= 16 else ""
        base = base[: _MAX_FILENAME_CHARS - len(keep)] + keep
    return base


def guess_mime(name: Optional[str] = None, declared: Optional[str] = None) -> str:
    """The best mime for an attachment: the declared type if usable, else the suffix."""
    declared = str(declared or "").strip().lower()
    if declared and declared != "application/octet-stream":
        return declared
    guessed, _ = mimetypes.guess_type(str(name or ""))
    return guessed or declared or "application/octet-stream"


def is_image_mime(mime: str) -> bool:
    return str(mime or "").lower().startswith("image/")


def is_text_like(mime: str, name: Optional[str] = None) -> bool:
    """Whether ``gateway._attachment_entries`` would inline this attachment as text."""
    mime = str(mime or "").lower()
    if mime.startswith("text/"):
        return True
    if mime == "application/octet-stream" and name:
        return Path(str(name)).suffix.lower() in _TEXT_SUFFIXES
    return False


def classify_attachment(name: Optional[str], mime: Optional[str] = None) -> str:
    """``"image"`` | ``"text"`` | ``"binary"`` — the intake decision, from name and mime."""
    resolved = guess_mime(name, mime)
    if is_image_mime(resolved):
        return "image"
    if is_text_like(resolved, name):
        return "text"
    return "binary"


def _read_bounded(response, max_bytes: int) -> bytes:
    """Read a urllib response up to *max_bytes*; a body past the cap is refused."""
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = response.read(64 * 1024)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise OSError(f"attachment exceeds the {max_bytes}-byte cap")
        chunks.append(chunk)
    return b"".join(chunks)


def download_attachment(url: str, dest_dir: Optional[str | Path] = None, *,
                        filename: Optional[str] = None, declared_mime: Optional[str] = None,
                        headers: Optional[dict[str, str]] = None,
                        max_bytes: int = MAX_ATTACHMENT_BYTES,
                        timeout: float = _DOWNLOAD_TIMEOUT_SECONDS) -> DownloadedAttachment:
    """Download *url* to a temp file under *dest_dir*; raise ``OSError`` on any failure.

    A plain http fetch for adapters whose attachments are urls (Discord's CDN). The
    body is read under *max_bytes*, the filename normalised, and the mime resolved
    from the declared type, then the response's own ``Content-Type``, then the name.
    """
    request_headers = dict(headers or {})
    if not any(key.lower() == "user-agent" for key in request_headers):
        request_headers["User-Agent"] = _DEFAULT_USER_AGENT
    request = urllib.request.Request(str(url), headers=request_headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = _read_bounded(response, int(max_bytes))
            response_mime = response.headers.get("Content-Type")
    except urllib.error.HTTPError as error:
        raise OSError(f"attachment download failed: HTTP {error.code}") from error
    except urllib.error.URLError as error:
        raise OSError(f"attachment download failed: {error.reason}") from error

    name = sanitize_filename(filename or _name_from_url(url))
    mime = guess_mime(name, declared_mime or response_mime)
    directory = Path(dest_dir) if dest_dir is not None else Path(tempfile.mkdtemp(prefix="mercury-att-"))
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_bytes(body)
    return DownloadedAttachment(path=path, name=name, mime=mime, size=len(body))


def _name_from_url(url: str) -> str:
    tail = str(url or "").split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1]
    return tail or "attachment"

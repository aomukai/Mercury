"""Behaviour contract for Mercury's transport seam (``mercury/transport``).

Exercises the shape the ported core calls, not the wiring: a subclassed
:class:`BaseAdapter` sends and edits, the delivery ledger attests a final reply
across an ambiguous (crashed) send, attachments normalise and classify, the
registry builds what it was given, the inbound pump forwards to the one dispatcher,
and every transport module imports without a donor-tree or third-party dependency.
"""
from __future__ import annotations

import importlib
import pkgutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pytest

import mercury.platforms
import mercury.transport
from mercury.platform import Platform
from mercury.transport import (BaseAdapter, DeliveryLedger, InboundPump, MessageEvent,
                               MessageType, SendResult, classify_attachment, download_attachment,
                               guess_mime, is_text_like, sanitize_filename)

_MAX_FILENAME_CHARS = 255  # mirrors mercury.transport.attachments


def _iter_package_modules(package_name: str):
    package = importlib.import_module(package_name)
    for module in pkgutil.iter_modules(package.__path__):
        yield f"{package_name}.{module.name}"


class FakeAdapter(BaseAdapter):
    """A minimal in-memory adapter recording what ``send`` was asked to do."""

    def __init__(self, platform=Platform.DISCORD, *, ledger=None, fail=False, raise_on_send=False):
        super().__init__(platform, ledger=ledger)
        self.sent: list[tuple[str, str, object, dict]] = []
        self.fail = fail
        self.raise_on_send = raise_on_send

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        self._connected = True
        return True

    async def disconnect(self) -> None:
        self._connected = False

    async def _send_impl(self, chat_id, content, *, reply_to=None, metadata=None):
        self.sent.append((chat_id, content, reply_to, dict(metadata or {})))
        if self.raise_on_send:
            raise RuntimeError("transport dropped")
        if self.fail:
            return SendResult(success=False, error="rejected")
        return SendResult(success=True, message_id="msg-1")


class ImportContractTests(unittest.TestCase):
    def test_transport_and_platform_modules_import_cleanly(self):
        failures = {}
        for name in list(_iter_package_modules("mercury.transport")) + \
                list(_iter_package_modules("mercury.platforms")):
            try:
                importlib.import_module(name)
            except Exception as exc:  # noqa: BLE001 - report every failure
                failures[name] = f"{type(exc).__name__}: {exc}"
        self.assertEqual(failures, {})


class AdapterContractTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)

    async def test_send_returns_the_platform_result(self):
        adapter = FakeAdapter()
        result = await adapter.send("chat-1", "hello", reply_to="in-1",
                                    metadata={"notify": True})
        self.assertTrue(result.success)
        self.assertEqual(result.message_id, "msg-1")
        self.assertEqual(adapter.sent, [("chat-1", "hello", "in-1", {"notify": True})])

    async def test_edit_message_defaults_to_unsupported(self):
        class Bare(BaseAdapter):
            async def connect(self, *, is_reconnect=False):
                return True

            async def disconnect(self):
                return None

            async def _send_impl(self, chat_id, content, *, reply_to=None, metadata=None):
                return SendResult(success=True, message_id="m")

        result = await Bare(Platform.DISCORD).edit_message("c", "m", "x")
        self.assertFalse(result.success)

    async def test_notify_final_reply_is_ledgered_and_attested(self):
        ledger = DeliveryLedger(self.tmp / "delivery.sqlite3")
        self.addCleanup(ledger.close)
        adapter = FakeAdapter(ledger=ledger)
        await adapter.send("chat-1", "the answer", reply_to="in-1", metadata={"notify": True})
        self.assertTrue(adapter.delivery_evidence("in-1"))
        self.assertEqual(ledger.row_for("in-1")["state"], "delivered")

    async def test_ambiguous_send_is_not_attested(self):
        ledger = DeliveryLedger(self.tmp / "delivery.sqlite3")
        self.addCleanup(ledger.close)
        # The process died between the wire call and settlement: the row stays attempted.
        ledger.record_attempt("chat-1", "in-2", "the answer")
        adapter = FakeAdapter(ledger=ledger)
        self.assertFalse(adapter.delivery_evidence("in-2"))
        self.assertEqual(ledger.pending()[0]["reply_to"], "in-2")

    async def test_failed_and_raised_sends_leave_the_reply_owed(self):
        ledger = DeliveryLedger(self.tmp / "delivery.sqlite3")
        self.addCleanup(ledger.close)
        refused = FakeAdapter(ledger=ledger, fail=True)
        result = await refused.send("c", "x", reply_to="in-3", metadata={"notify": True})
        self.assertFalse(result.success)
        self.assertFalse(refused.delivery_evidence("in-3"))

        raised = FakeAdapter(ledger=ledger, raise_on_send=True)
        with self.assertRaises(RuntimeError):
            await raised.send("c", "x", reply_to="in-4", metadata={"notify": True})
        self.assertFalse(raised.delivery_evidence("in-4"))

    async def test_a_plain_send_is_not_ledgered(self):
        ledger = DeliveryLedger(self.tmp / "delivery.sqlite3")
        self.addCleanup(ledger.close)
        adapter = FakeAdapter(ledger=ledger)
        await adapter.send("c", "an activity line")  # no notify metadata: not a final reply
        self.assertEqual(ledger.pending(), [])
        self.assertFalse(adapter.delivery_evidence(""))

    async def test_inbound_pump_forwards_to_the_one_dispatcher(self):
        event = MessageEvent(text="hi", message_id="m-1")
        source = object()
        captured = {}

        async def fake_dispatch(runner, ev, src, is_internal=False):
            captured.update(runner=runner, event=ev, source=src, is_internal=is_internal)
            return "reply"

        runner = object()
        with patch("mercury.gateway.handle_mercury_inbound", new=fake_dispatch):
            reply = await InboundPump(runner).deliver(event, source)
            self.assertEqual(reply, "reply")
            self.assertEqual(captured, {"runner": runner, "event": event, "source": source,
                                        "is_internal": False})

            event.internal = True
            await InboundPump(runner).deliver(event, source)
            self.assertTrue(captured["is_internal"])


def test_ledger_resend_reuses_one_row(tmp_path):
    with DeliveryLedger(tmp_path / "d.sqlite3") as ledger:
        first = ledger.record_attempt("c", "in-5", "v1")
        second = ledger.record_attempt("c", "in-5", "v2")
        assert first == second
        assert ledger.row_for("in-5")["attempts"] == 2


def test_ledger_delivered_reply_is_not_reopened(tmp_path):
    with DeliveryLedger(tmp_path / "d.sqlite3") as ledger:
        obligation = ledger.record_attempt("c", "in-9", "v1")
        ledger.settle(obligation, delivered=True, message_id="m-9")
        assert ledger.is_persistently_complete("in-9")
        ledger.record_attempt("c", "in-9", "v2")  # a redundant later attempt
        assert ledger.is_persistently_complete("in-9")


def test_registry_builds_what_it_was_given():
    with patch.dict(mercury.platforms._REGISTRY, {}, clear=True):
        assert mercury.platforms.adapter_class(Platform.DISCORD) is None
        assert mercury.platforms.supported_platforms() == ()
        mercury.platforms.register(Platform.DISCORD, FakeAdapter)
        assert mercury.platforms.adapter_class(Platform.DISCORD) is FakeAdapter
        built = mercury.platforms.build_adapter(Platform.DISCORD)
        assert isinstance(built, FakeAdapter) and built.platform is Platform.DISCORD
        with pytest.raises(RuntimeError):
            mercury.platforms.register(Platform.DISCORD, BaseAdapter)


def test_attachment_normalisation_and_classification():
    assert sanitize_filename("../../etc/passwd") == "passwd"
    assert sanitize_filename("bad\nname.txt") == "badname.txt"
    assert sanitize_filename("") == "attachment"
    assert len(sanitize_filename("a" * 400 + ".png")) <= _MAX_FILENAME_CHARS
    assert guess_mime("x.png") == "image/png"
    assert guess_mime("x", "application/octet-stream") == "application/octet-stream"
    assert guess_mime("notes.md") == "text/markdown"
    assert is_text_like("application/octet-stream", "notes.md") is True
    assert is_text_like("image/png", "notes.md") is False
    assert classify_attachment("a.png") == "image"
    assert classify_attachment("a.md") == "text"
    assert classify_attachment("a.bin") == "binary"


def test_download_attachment_writes_under_the_cap(tmp_path):
    url = "data:text/plain;base64,aGVsbG8="  # "hello"
    saved = download_attachment(url, tmp_path, filename="greeting.txt", declared_mime="text/plain")
    assert saved.path.read_bytes() == b"hello"
    assert (saved.name, saved.mime, saved.size) == ("greeting.txt", "text/plain", 5)
    with pytest.raises(OSError):
        download_attachment(url, tmp_path, filename="big.txt", max_bytes=2)


def test_download_attachment_sends_a_real_user_agent(tmp_path):
    class _Response:
        headers = {"Content-Type": "image/png"}

        def __init__(self):
            self._body = [b"png"]

        def read(self, _size=-1):
            return self._body.pop() if self._body else b""

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    seen = []

    def fake_urlopen(request, timeout=None):
        seen.append(request)
        return _Response()

    # Discord's CDN answers urllib's own "Python-urllib/x.y" with HTTP 403, which is
    # how every image attachment used to be dropped before reaching the model.
    with patch("urllib.request.urlopen", fake_urlopen):
        download_attachment("https://cdn.example/a.png", tmp_path, filename="a.png")
        download_attachment("https://cdn.example/b.png", tmp_path, filename="b.png",
                            headers={"user-agent": "Other/9"})

    assert dict(seen[0].header_items())["User-agent"] == "Mercury/0.1"
    assert dict(seen[1].header_items())["User-agent"] == "Other/9"

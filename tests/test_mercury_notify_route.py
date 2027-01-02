"""The ``/notifications`` route: strict schema, shared-secret auth, durable dedupe.

Covers the gateway half of health-check delivery end to end at each layer:
the event validator's refusal matrix, the delivery store (dedupe, pruning,
restart persistence, foreign files), the proxy route (secret resolution, key
header, body limits, status forwarding) and ``Bridges._notify`` against a fake
host — every sink is injected, so nothing here touches Discord or a model.
"""

import asyncio
import json
import os
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from mercury import bridges, notifications, proxy
from mercury.host import MercuryHost


def valid_event(**overrides):
    event = {"eventId": "hygieia-check", "type": "health.check", "severity": "green",
             "reportId": "report-001", "complete": True}
    event.update(overrides)
    return event


class ValidateEventTest(unittest.TestCase):
    def test_accepts_the_exact_schema(self):
        event = valid_event()
        self.assertIs(notifications.validate_event(event), event)
        notifications.validate_event(valid_event(severity="yellow", complete=False))
        notifications.validate_event(valid_event(severity="red", complete=False))

    def _refused(self, event):
        with self.assertRaises(notifications.NotificationError) as caught:
            notifications.validate_event(event)
        self.assertEqual(caught.exception.status, 400)
        self.assertTrue(caught.exception.message)

    def test_refuses_non_dicts_and_key_mistakes(self):
        for bad in (None, "event", 7, [], {"eventId": "a"}):
            self._refused(bad)
        event = valid_event()
        del event["complete"]
        self._refused(event)
        self._refused(dict(valid_event(), extra="x"))

    def test_refuses_bad_slugs(self):
        for bad in ("", "Upper", "-lead", "_x", "has space", "a" * 65):
            self._refused(valid_event(eventId=bad))
            self._refused(valid_event(type=bad))
        notifications.validate_event(valid_event(eventId="a" * 64, type="a.b-c_d"))

    def test_refuses_bad_severity(self):
        for bad in ("blue", "GREEN", "", 3, None, True):
            self._refused(valid_event(severity=bad))

    def test_refuses_bad_report_ids(self):
        for bad in ("", "has space", "x" * 129, "\x7f", 5, None):
            self._refused(valid_event(reportId=bad))
        notifications.validate_event(valid_event(reportId="x" * 128))

    def test_complete_must_be_a_real_bool(self):
        for bad in (1, 0, "true", None):
            self._refused(valid_event(complete=bad))

    def test_incomplete_green_is_refused(self):
        with self.assertRaises(notifications.NotificationError) as caught:
            notifications.validate_event(valid_event(severity="green", complete=False))
        self.assertEqual(caught.exception.status, 400)
        self.assertIn("incomplete", caught.exception.message)


class NotificationTargetTest(unittest.TestCase):
    def test_resolves_the_home_channel(self):
        entries = {"discord": {"home_channel": "42", "home_thread": "7"}}
        self.assertEqual(notifications.notification_target(entries),
                         {"platform": "discord", "chat_id": "42", "thread_id": "7"})

    def test_absent_or_blank_destinations(self):
        self.assertIsNone(notifications.notification_target({}))
        self.assertIsNone(notifications.notification_target({"discord": "not a dict"}))
        self.assertIsNone(notifications.notification_target({"discord": {"home_channel": "  "}}))
        entries = {"discord": {"home_channel": "42", "home_thread": "  "}}
        self.assertEqual(notifications.notification_target(entries)["thread_id"], None)


class NotificationStoreTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "notifications.json"

    def test_records_are_durable_and_deduping(self):
        store = notifications.NotificationStore(self.path)
        self.assertFalse(store.seen("e1"))
        store.record("e1")
        self.assertTrue(store.seen("e1"))
        reopened = notifications.NotificationStore(self.path)  # a restart loads the same file
        self.assertTrue(reopened.seen("e1"))
        data = json.loads(self.path.read_text())
        self.assertEqual(data["version"], 1)
        self.assertIn("deliveredAt", data["events"]["e1"])
        self.assertFalse(self.path.with_name(self.path.name + ".tmp").exists())

    def test_prunes_to_the_newest_max_stored(self):
        store = notifications.NotificationStore(self.path)
        total = notifications.MAX_STORED + 80          # records e0000 .. e0591
        for index in range(total):
            store.record(f"e{index:04d}")
        events = json.loads(self.path.read_text())["events"]
        self.assertEqual(len(events), notifications.MAX_STORED)
        self.assertIn(f"e{total - 1:04d}", events)     # the newest survives
        self.assertIn("e0080", events)                 # the oldest survivor
        self.assertNotIn("e0079", events)              # the first one pruned

    def test_refuses_a_foreign_file(self):
        self.path.write_text("not json")
        with self.assertRaises(ValueError):
            notifications.NotificationStore(self.path)
        self.path.write_text(json.dumps({"version": 2, "events": {}}))
        with self.assertRaises(ValueError):
            notifications.NotificationStore(self.path)


class FakeAdapter:
    """The connected Discord adapter's whole surface: ``connected`` and ``send``."""

    platform = "discord"

    def __init__(self, connected=True, success=True):
        self._connected = connected
        self.success = success
        self.sent = []

    @property
    def connected(self):
        return self._connected

    async def send(self, chat_id, content, reply_to=None, metadata=None):
        await asyncio.sleep(0)
        self.sent.append((chat_id, content, metadata))
        return SimpleNamespace(success=self.success)


class BridgeNotifyTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        env = patch.dict(os.environ, {"DISCORD_BOT_TOKEN": "", "DISCORD_HOME_CHANNEL": "",
                                      "DISCORD_HOME_CHANNEL_THREAD_ID": ""})
        env.start()
        self.addCleanup(env.stop)
        self.host = MercuryHost()
        self.manager = bridges.Bridges(self.host, self.root)
        self.manager.entries = {"discord": {"home_channel": "42", "home_thread": "",
                                            "token": "t", "allow_dms": True, "all_servers": True}}

    def notify(self, event):
        return asyncio.run(self.manager._notify({"action": "notify", "event": event}))

    def test_delivers_the_fixed_template_and_records_it(self):
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        result = self.notify(valid_event())
        self.assertEqual(result, {"ok": True, "duplicate": False})
        self.assertEqual(adapter.sent, [("42", notifications.TEMPLATES["green"], None)])
        self.assertTrue(self.manager._notifications_store.seen("hygieia-check"))
        data = json.loads((self.root / "notifications.json").read_text())
        self.assertEqual(data["version"], 1)

    def test_thread_destination_is_passed_as_metadata(self):
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        self.manager.entries["discord"]["home_thread"] = "7"
        result = self.notify(valid_event())
        self.assertEqual(result, {"ok": True, "duplicate": False})
        chat_id, content, metadata = adapter.sent[0]
        self.assertEqual((chat_id, content), ("42", notifications.TEMPLATES["green"]))
        self.assertEqual(metadata, {"thread_id": "7"})

    def test_duplicate_is_never_resent_even_across_a_restart(self):
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        first = self.notify(valid_event())
        second = self.notify(valid_event())  # the in-memory store already dedupes
        self.assertEqual((first["duplicate"], second["duplicate"]), (False, True))
        reopened = bridges.Bridges(self.host, self.root)  # a fresh store reloads from disk
        reopened.entries = dict(self.manager.entries)
        third = asyncio.run(reopened._notify({"action": "notify", "event": valid_event()}))
        self.assertEqual(third, {"ok": True, "duplicate": True})
        self.assertEqual(len(adapter.sent), 1)

    def test_concurrent_duplicates_deliver_once(self):
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        async def notify_concurrently():
            return await asyncio.gather(
                self.manager._notify({"action": "notify", "event": valid_event()}),
                self.manager._notify({"action": "notify", "event": valid_event()}))
        first, second = asyncio.run(notify_concurrently())
        self.assertEqual((first["duplicate"], second["duplicate"]), (False, True))
        self.assertEqual(len(adapter.sent), 1)


    def test_disconnected_bridge_is_502_and_unrecorded(self):
        adapter = FakeAdapter(connected=False)
        self.host._adapters["discord"] = adapter
        result = self.notify(valid_event())
        self.assertEqual(result, {"ok": False, "status": 502,
                                  "message": "The Discord bridge is not connected."})
        self.assertFalse(self.manager._notifications_store.seen("hygieia-check"))

    def test_missing_adapter_is_502(self):
        result = self.notify(valid_event())
        self.assertEqual(result, {"ok": False, "status": 502,
                                  "message": "The Discord bridge is not connected."})

    def test_no_destination_is_503(self):
        self.manager.entries = {}
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        result = self.notify(valid_event())
        self.assertEqual(result, {"ok": False, "status": 503,
                                  "message": "No notification destination is configured."})
        self.assertEqual(adapter.sent, [])

    def test_a_failed_send_is_not_recorded_so_retry_delivers(self):
        adapter = FakeAdapter(success=False)
        self.host._adapters["discord"] = adapter
        result = self.notify(valid_event())
        self.assertEqual(result, {"ok": False, "status": 502,
                                  "message": "The Discord bridge did not confirm the message."})
        self.assertFalse(self.manager._notifications_store.seen("hygieia-check"))
        adapter.success = True
        retry = self.notify(valid_event())
        self.assertEqual(retry, {"ok": True, "duplicate": False})
        self.assertEqual(len(adapter.sent), 2)

    def test_malformed_event_falls_back_to_500(self):
        adapter = FakeAdapter()
        self.host._adapters["discord"] = adapter
        result = asyncio.run(self.manager._notify({"action": "notify"}))  # no event at all
        self.assertEqual(result, {"ok": False, "status": 500,
                                  "message": "Notification delivery failed."})


class ProxyNotificationsTest(unittest.TestCase):
    """The route matrix over a live loopback server; the gateway call is scripted."""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), proxy.Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

        def close():
            self.server.shutdown()
            self.server.server_close()
            self.thread.join(timeout=3)

        self.addCleanup(close)
        env = patch.dict(os.environ, {
            "MERCURY_CONFIG": str(Path(tmp.name) / "absent.json"),  # identity.config() -> {}
            "CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "",
            "MERCURY_NOTIFY_SECRET": "",
        })
        env.start()
        self.addCleanup(env.stop)

    def post(self, data, headers=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.server.server_port}/notifications",
            data=data, headers=headers or {}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            with error:
                return error.code, json.loads(error.read().decode("utf-8"))

    def test_secret_unset_is_503(self):
        with patch("mercury.bridges.request") as request:
            status, payload = self.post(json.dumps(valid_event()).encode(),
                                        {"X-Control-Room-Notify-Key": "k"})
        self.assertEqual(status, 503)
        self.assertEqual(payload["error"]["message"], "Notification delivery is not configured.")
        self.assertEqual(payload["error"]["type"], "mercury_proxy_error")
        request.assert_not_called()

    def test_secret_can_come_from_the_config_file(self):
        config = Path(os.environ["MERCURY_CONFIG"])
        config.write_text(json.dumps({"notify_secret": "from-config"}))
        with patch("mercury.bridges.request", return_value={"ok": True, "duplicate": False}):
            status, _ = self.post(json.dumps(valid_event()).encode(),
                                  {"X-Control-Room-Notify-Key": "from-config"})
        self.assertEqual(status, 200)

    def test_missing_and_wrong_key_are_401(self):
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                patch("mercury.bridges.request") as request:
            status, payload = self.post(json.dumps(valid_event()).encode())
            self.assertEqual((status, payload["error"]["message"]),
                             (401, "Not authorised to deliver notifications."))
            status, _ = self.post(json.dumps(valid_event()).encode(),
                                  {"X-Control-Room-Notify-Key": "wrong"})
            self.assertEqual(status, 401)
        request.assert_not_called()

    def test_delivered_and_duplicate_responses(self):
        event = valid_event()
        headers = {"X-Control-Room-Notify-Key": "s3cret"}
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                patch("mercury.bridges.request", return_value={"ok": True, "duplicate": False}) as request:
            status, payload = self.post(json.dumps(event).encode(), headers)
        self.assertEqual((status, payload), (200, {"delivered": True, "duplicate": False}))
        request.assert_called_once_with({"action": "notify", "event": event}, timeout=10)

        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                patch("mercury.bridges.request", return_value={"ok": True, "duplicate": True}):
            status, payload = self.post(json.dumps(event).encode(), headers)
        self.assertEqual((status, payload), (200, {"delivered": False, "duplicate": True}))

    def test_gateway_results_map_to_their_status(self):
        cases = (
            ({"ok": False, "status": 502, "message": "The Discord bridge is not connected."},
             (502, "The Discord bridge is not connected.")),
            ({"ok": False, "status": 503, "message": "No notification destination is configured."},
             (503, "No notification destination is configured.")),
            ({"ok": False, "error": "Gateway refused the event."},
             (502, "Gateway refused the event.")),
            ({"ok": False}, (502, "Notification delivery failed.")),
            ("gateway result", (502, "Notification delivery failed.")),
        )
        headers = {"X-Control-Room-Notify-Key": "s3cret"}
        for result, expected in cases:
            with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                    patch("mercury.bridges.request", return_value=result):
                status, payload = self.post(json.dumps(valid_event()).encode(), headers)
            self.assertEqual(status, expected[0])
            self.assertEqual(payload["error"]["message"], expected[1])
            self.assertEqual(payload["error"]["type"], "mercury_proxy_error")

    def test_bad_events_are_rejected_before_the_socket(self):
        cases = (
            [1, 2],  # a JSON body that is not an event at all
            valid_event(severity="blue"),
            valid_event(severity="green", complete=False),
        )
        headers = {"X-Control-Room-Notify-Key": "s3cret"}
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                patch("mercury.bridges.request") as request:
            for case in cases:
                status, payload = self.post(json.dumps(case).encode(), headers)
                self.assertEqual(status, 400)
                self.assertTrue(payload["error"]["message"])
            request.assert_not_called()

    def test_bad_json_oversized_and_empty_bodies(self):
        headers = {"X-Control-Room-Notify-Key": "s3cret"}
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                patch("mercury.bridges.request") as request:
            status, payload = self.post(b"{not json", headers)
            self.assertEqual((status, payload["error"]["message"]),
                             (400, "Send one strict JSON event."))
            oversized = b'"' + b"a" * proxy.NOTIFY_MAX_BODY + b'"'
            status, _ = self.post(oversized, headers)
            self.assertEqual(status, 400)
            status, _ = self.post(b"", headers)
            self.assertEqual(status, 400)
            request.assert_not_called()

    def test_gateway_unavailable_is_503(self):
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "s3cret"}), \
                patch("mercury.bridges.request", side_effect=OSError("socket gone")):
            status, payload = self.post(json.dumps(valid_event()).encode(),
                                        {"X-Control-Room-Notify-Key": "s3cret"})
        self.assertEqual((status, payload["error"]["message"]),
                         (503, "Mercury gateway unavailable. Check that it is running."))


if __name__ == "__main__":
    unittest.main()
"""The ``/admin/*`` routes: shared-secret auth, strict operations, hub mapping.

Covers Mercury's side of centralised backup administration end to end at the
route layer: secret resolution (environment chain then the config file), the
describe identity answer, and every operation's mapping onto Control Room hub
routes through a scripted hub stand-in — including active-mind resolution,
forced confirmations, refusal mapping (a hub 4xx becomes a 400) and outage
mapping (an unreachable or failing hub becomes a 503). Nothing here touches
Mycelium, a real Control Room host, Discord or a model.
"""

import json
import os
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from mercury import administration, proxy
from mercury.control_room import ControlRoomError


class FakeHub:
    """A scripted stand-in for ControlRoomClient: records calls, answers in order."""

    def __init__(self, data_root=None, *, port=None, timeout=None):
        self.calls = []
        self.answers = []

    def queue(self, *answers):
        self.answers.extend(answers)

    def request(self, method, path, body=None, *, timeout=None):
        self.calls.append((method, path, body))
        answer = self.answers.pop(0) if self.answers else {}
        if isinstance(answer, Exception):
            raise answer
        return answer


class AdminUnitTests(unittest.TestCase):
    """The secret and store-root resolution chains, without a server."""

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        env = patch.dict(os.environ, {
            "MERCURY_CONFIG": str(self.root / "absent.json"),  # identity.config() -> {}
            "CONTROL_ROOM_MERCURY_ADMIN_SECRET": "",
            "MERCURY_ADMIN_SECRET": "",
            "CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "",
            "MERCURY_NOTIFY_SECRET": "",
            "MERCURY_PERSONAL_ROOT": "",
        })
        env.start()
        self.addCleanup(env.stop)

    def test_the_secret_prefers_environment_then_config(self):
        self.assertEqual(administration.admin_secret(), "")
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_ADMIN_SECRET": "one"}):
            self.assertEqual(administration.admin_secret(), "one")
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_ADMIN_SECRET": "",
                                     "MERCURY_ADMIN_SECRET": "two"}):
            self.assertEqual(administration.admin_secret(), "two")
        config = self.root / "config.json"
        config.write_text(json.dumps({"admin_secret": "from-config"}))
        with patch.dict(os.environ, {"MERCURY_CONFIG": str(config)}):
            self.assertEqual(administration.admin_secret(), "from-config")
        self.assertEqual(administration.notify_secret(), "")
        config.write_text(json.dumps({"notify_secret": "notify-config"}))
        with patch.dict(os.environ, {"MERCURY_CONFIG": str(config)}):
            self.assertEqual(administration.notify_secret(), "notify-config")

    def test_reused_secret_disables_both_planes(self):
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_ADMIN_SECRET": "same",
                                     "CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "same"}):
            self.assertEqual(administration.admin_secret(), "")
            self.assertEqual(administration.notify_secret(), "")
        config = self.root / "config.json"
        config.write_text(json.dumps({"notify_secret": "shared"}))
        with patch.dict(os.environ, {"MERCURY_CONFIG": str(config),
                                     "CONTROL_ROOM_MERCURY_ADMIN_SECRET": "shared"}):
            self.assertEqual(administration.admin_secret(), "")
            self.assertEqual(administration.notify_secret(), "")
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_ADMIN_SECRET": "admin-one",
                                     "CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "notify-two"}):
            self.assertEqual(administration.admin_secret(), "admin-one")
            self.assertEqual(administration.notify_secret(), "notify-two")

    def test_the_store_root_prefers_environment_then_config_then_the_default(self):
        expected_default = str(Path.home() / ".local/share/mercury/mycelium")
        self.assertEqual(str(administration.store_root()), expected_default)
        with patch.dict(os.environ, {"MERCURY_PERSONAL_ROOT": str(self.root / "env-store")}):
            self.assertEqual(str(administration.store_root()), str(self.root / "env-store"))
        config = self.root / "config.json"
        config.write_text(json.dumps({"personal_root": str(self.root / "cfg-store")}))
        with patch.dict(os.environ, {"MERCURY_CONFIG": str(config)}):
            self.assertEqual(str(administration.store_root()), str(self.root / "cfg-store"))


class AdminRouteTests(unittest.TestCase):
    """The route matrix over a live loopback server; the hub call is scripted."""

    KEY = "s3cret"

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.hub = FakeHub()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), proxy.Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

        def close():
            self.server.shutdown()
            self.server.server_close()

        self.addCleanup(close)
        env = patch.dict(os.environ, {
            "MERCURY_CONFIG": str(self.root / "absent.json"),  # identity.config() -> {}
            "CONTROL_ROOM_MERCURY_ADMIN_SECRET": self.KEY,
            "MERCURY_ADMIN_SECRET": "",
            "CONTROL_ROOM_MERCURY_NOTIFY_SECRET": "notify-secret",
            "MERCURY_NOTIFY_SECRET": "",
            "MERCURY_PERSONAL_ROOT": str(self.root / "store"),
        })
        env.start()
        self.addCleanup(env.stop)
        client = patch("mercury.administration.ControlRoomClient",
                       lambda *args, **kwargs: self.hub)
        client.start()
        self.addCleanup(client.stop)

    def call(self, method, path, data=None, key=KEY):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.server.server_port}{path}",
            data=data, headers={"X-Control-Room-Admin-Key": key} if key else {},
            method=method)
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            with error:
                return error.code, json.loads(error.read().decode("utf-8"))

    def operation(self, name, payload=None):
        body = {"name": name}
        if payload is not None:
            body["payload"] = payload
        return self.call("POST", "/admin/operations", json.dumps(body).encode())

    # -- authentication ------------------------------------------------------------

    def test_describe_reports_identity_and_the_bound_store_without_touching_the_hub(self):
        status, payload = self.call("GET", "/admin/describe")
        self.assertEqual(status, 200)
        self.assertEqual(payload["service"], "mercury")
        self.assertEqual(payload["activeStore"], str(self.root / "store"))
        self.assertEqual(self.hub.calls, [])

    def test_secret_unset_is_503(self):
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_ADMIN_SECRET": "",
                                     "MERCURY_ADMIN_SECRET": ""}):
            status, payload = self.call("GET", "/admin/describe", key="anything")
        self.assertEqual(status, 503)
        self.assertEqual(payload["error"]["message"], "Backup administration is not configured.")
        self.assertEqual(payload["error"]["type"], "mercury_proxy_error")

    def test_missing_and_wrong_keys_are_401(self):
        status, payload = self.call("GET", "/admin/describe", key=None)
        self.assertEqual((status, payload["error"]["message"]),
                         (401, "Not authorised to administer backups."))
        status, _ = self.call("GET", "/admin/describe", key="wrong")
        self.assertEqual(status, 401)
        status, _ = self.call("POST", "/admin/operations",
                              json.dumps({"name": "status"}).encode(), key="wrong")
        self.assertEqual(status, 401)

    def test_notify_secret_does_not_authorise_admin(self):
        status, _ = self.call("GET", "/admin/describe", key="notify-secret")
        self.assertEqual(status, 401)
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_NOTIFY_SECRET": self.KEY}):
            status, _ = self.call("GET", "/admin/describe")
        self.assertEqual(status, 503)  # reused value disables the plane

    def test_secret_can_come_from_the_second_environment_variable(self):
        with patch.dict(os.environ, {"CONTROL_ROOM_MERCURY_ADMIN_SECRET": "",
                                     "MERCURY_ADMIN_SECRET": "env-two"}):
            status, _ = self.call("GET", "/admin/describe", key="env-two")
            self.assertEqual(status, 200)
            status, _ = self.call("GET", "/admin/describe", key=self.KEY)
            self.assertEqual(status, 401)

    # -- operations mapping ----------------------------------------------------------

    def test_status_maps_to_the_backups_route(self):
        self.hub.queue({"policy": {"intervalHours": 24}})
        status, payload = self.operation("status")
        self.assertEqual((status, payload),
                         (200, {"service": "mercury", "result": {"policy": {"intervalHours": 24}}}))
        self.assertEqual(self.hub.calls, [("GET", "/api/storage/backups", None)])

    def test_policy_forwards_named_changes_and_reads_otherwise(self):
        self.operation("policy", {"intervalHours": 24})
        self.operation("policy")
        self.assertEqual(self.hub.calls, [
            ("POST", "/api/storage/backups", {"intervalHours": 24}),
            ("POST", "/api/storage/backups", {}),
        ])

    def test_backup_adds_the_action_and_carries_a_named_mind(self):
        self.operation("backup", {"mind": "m9"})
        self.operation("backup")
        self.assertEqual(self.hub.calls, [
            ("POST", "/api/storage/backups", {"action": "backup", "mind": "m9"}),
            ("POST", "/api/storage/backups", {"action": "backup"}),
        ])

    def test_prune_and_quickload_force_the_confirmation(self):
        self.operation("prune")
        self.operation("quickload", {"confirm": False})
        self.assertEqual(self.hub.calls, [
            ("POST", "/api/storage/prune", {"confirm": True}),
            ("POST", "/api/storage/quickload", {"confirm": True}),
        ])

    def test_quicksave_and_checkpoint_forward_only_their_named_fields(self):
        self.operation("quicksave", {"mind": "m1", "ignored": True})
        self.operation("checkpoint", {"name": "before-upgrade", "root": "/nowhere"})
        self.assertEqual(self.hub.calls, [
            ("POST", "/api/storage/quicksave", {"mind": "m1"}),
            ("POST", "/api/storage/checkpoint", {"name": "before-upgrade"}),
        ])

    def test_preview_restore_resolves_the_active_mind(self):
        self.hub.queue({"mind": {"id": "m7"}}, {"preview": {"ok": True}})
        status, payload = self.operation("previewRestore", {"archive": "a1.sqlite3"})
        self.assertEqual((status, payload),
                         (200, {"service": "mercury", "result": {"preview": {"ok": True}}}))
        self.assertEqual(self.hub.calls, [
            ("GET", "/api/personal-ai", None),
            ("POST", "/api/storage/preview", {"mind": "m7", "archive": "a1.sqlite3"}),
        ])

    def test_a_named_mind_skips_resolution_and_restore_carries_its_digest(self):
        self.hub.queue({"restored": True})
        status, _ = self.operation("restore", {"mind": "m8", "archive": "a2.sqlite3",
                                              "digest": "d3", "confirm": True})
        self.assertEqual(status, 200)
        self.assertEqual(self.hub.calls, [
            ("POST", "/api/storage/restore",
             {"mind": "m8", "archive": "a2.sqlite3", "digest": "d3", "confirm": True}),
        ])

    def test_restore_without_any_active_mind_is_400(self):
        self.hub.queue({"mind": None})
        status, payload = self.operation("restore", {"archive": "a1.sqlite3"})
        self.assertEqual((status, payload["error"]["message"]),
                         (400, "Name the mind to restore, or bind an active one."))
        self.assertEqual(self.hub.calls, [("GET", "/api/personal-ai", None)])

    # -- hub failures ------------------------------------------------------------------

    def test_hub_refusals_map_to_400_and_outages_to_503(self):
        self.hub.queue(ControlRoomError(404, "No such archive.", kind="refused"))
        status, payload = self.operation("restore", {"mind": "m1", "archive": "gone"})
        self.assertEqual(status, 400)
        self.assertIn("No such archive.", payload["error"]["message"])

        self.hub.queue(ControlRoomError(503, "Control Room is unavailable; confirm the loopback "
                                             "host is running, then retry.", kind="unavailable"))
        status, _ = self.operation("status")
        self.assertEqual(status, 503)

        self.hub.queue(OSError("socket gone"))
        status, payload = self.operation("status")
        self.assertEqual(status, 503)
        self.assertIn("unavailable", payload["error"]["message"])

    # -- request shape -------------------------------------------------------------------

    def test_unknown_operations_and_bad_shapes_are_refused_before_the_hub(self):
        cases = [
            ({"name": "bogus"}, "Unknown backup operation 'bogus'."),
            ([1, 2], 'Send an operation as {"name": ..., "payload": {...}}.'),
            ({"name": "status", "extra": 1},
             'Send an operation as {"name": ..., "payload": {...}}.'),
            ({"name": 7}, "Unknown backup operation 7."),
            ({"name": "status", "payload": []}, "The operation payload must be a JSON object."),
        ]
        for body, message in cases:
            status, payload = self.call("POST", "/admin/operations", json.dumps(body).encode())
            self.assertEqual(status, 400)
            self.assertEqual(payload["error"]["message"], message)
        self.assertEqual(self.hub.calls, [])

    def test_bad_json_oversized_and_empty_bodies(self):
        status, payload = self.call("POST", "/admin/operations", b"{not json")
        self.assertEqual((status, payload["error"]["message"]),
                         (400, "Send one strict JSON operation."))
        oversized = b'"' + b"a" * administration.ADMIN_MAX_BODY + b'"'
        status, _ = self.call("POST", "/admin/operations", oversized)
        self.assertEqual(status, 400)
        status, _ = self.call("POST", "/admin/operations", b"")
        self.assertEqual(status, 400)


if __name__ == "__main__":
    unittest.main()
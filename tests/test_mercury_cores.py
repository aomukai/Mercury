import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from mercury import gateway, proxy
from mercury.control_room import ControlRoomError, turn_core_fields
from mercury.cores import (
    CoreDirectory,
    CoreSelectionStore,
    card_snapshot,
    format_cores,
    host_installation,
    load_core_config,
)
from mercury.local_tasks import LocalStore, MercuryTaskService


class FakeHost:
    """One Control Room role: a registry (cards), a personal execution host, or a worker."""

    def __init__(self, cards, *, down=False, runtimes=None,
                 protocol="core-registry/v1", registries=("main",), effort=True,
                 version_error=None):
        self.cards = cards
        self.down = down
        self.runtimes = runtimes if runtimes is not None else [
            {"id": "codex", "family": None, "available": True},
            {"id": "oh-my-pi", "family": "oh-my-pi", "available": True},
            {"id": "omp-model-1", "family": "oh-my-pi", "available": True},
        ]
        self.protocol = protocol
        self.registries = list(registries)
        # The personal host's capability advertisement: ``True`` advertises
        # effort.policy, ``False`` advertises other capabilities without it, and
        # ``None`` predates /api/version altogether.
        self.effort = effort
        self.version_error = version_error
        self.version_reads = 0
        self.requests = []

    def optional_version(self):
        self.version_reads += 1
        if self.version_error is not None:
            raise ControlRoomError(503, self.version_error)
        if self.effort is None:
            return None
        capabilities = {"capabilityVersion": 1, "storage": {"summary": 1}}
        if self.effort:
            capabilities["effort"] = {"policy": 1}
        return {"build": "b" * 40, "version": "0.6.0", "capabilities": capabilities}

    def presets(self):
        if self.down:
            raise ControlRoomError(503, "Control Room is unavailable: refused")
        return [dict(card) for card in self.cards]

    def registry_status(self):
        if self.protocol is None:
            raise ControlRoomError(404, "no /api/core-registry route")
        return {"protocol": self.protocol, "registries": [{"id": rid} for rid in self.registries]}

    def request(self, method, path, body=None, timeout=None):
        self.requests.append((method, path, body))
        if path == "/api/ide-runtimes":
            return {"runtimes": self.runtimes}
        raise AssertionError(path)


class StubClient:
    """A personal Control Room client for one conversation/local turn."""

    def __init__(self):
        self.starts = []

    def personal_ai(self, timeout=None):
        return {"id": "mind-1", "name": "Hermes"}

    def worker_memory(self, mind_id, query="", *, limit=6):
        return {"memories": []}

    def request(self, method, path, body=None, *, timeout=None):
        self.starts.append((method, path, body))
        return {"conversationId": "conv-1", "sessionId": "sess-1", "turnId": "turn-1"}


def card(core_id, name, *, endpoint="p1", model="m1", cli=None, provider="openai-compatible"):
    return {"id": core_id, "name": name, "endpoint": endpoint, "model": model,
            "cli": cli, "provider": provider, "runtimeId": endpoint if endpoint else cli,
            "internet": True, "archived": False}


class CoreDirectoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = CoreSelectionStore(Path(self.tmp.name) / "state.sqlite3")
        self.registry = FakeHost([
            card("p-conv-a", "Mercury · A", endpoint="p1", model="m-a"),
            card("p-conv-b", "Mercury · B", endpoint="p1", model="m-b"),
            card("p-local", "Mercury Local · Qwen4", endpoint=None, model=None,
                 cli="omp-model-1", provider="configured"),
            card("p-unusable", "Plain CLI", endpoint=None, model=None, cli="missing", provider="configured"),
        ])
        self.personal = FakeHost([])
        self.worker = FakeHost([
            card("w-a", "Worker A", endpoint="w1", model="qm", cli="oh-my-pi"),
            card("w-b", "Worker B", endpoint="w1", model="dm", cli="oh-my-pi"),
        ])
        self.directory = CoreDirectory(
            registry=self.registry, personal=self.personal, worker=self.worker, store=self.store)

    def test_codex_chat_requires_host_support_and_available_runtime(self):
        self.registry.cards.append(card("native", "Codex Native", endpoint=None, model=None,
                                        cli="codex", provider="configured"))
        self.assertIn("Codex Native", self.directory.summary()["scopes"]["conversation"]["excluded"][-1]["name"])
        self.personal.optional_version = lambda: {"capabilities": {"capabilityVersion": 1, "chat": {"codex": 1}}}
        self.directory._contracts = None
        self.directory.select("conversation", "native")
        self.assertEqual(self.directory.resolve_selected("conversation")["id"], "native")
        self.personal.runtimes[0]["available"] = False
        with self.assertRaisesRegex(ControlRoomError, "unavailable"):
            self.directory.resolve_selected("conversation")

    def test_conversation_and_local_cards_come_from_the_registry_host(self):
        summary = self.directory.summary()
        self.assertTrue(summary["registry_available"])
        self.assertTrue(summary["worker_available"])
        conv = summary["scopes"]["conversation"]
        self.assertEqual([c["id"] for c in conv["cards"]], ["p-conv-a", "p-conv-b"])
        local = summary["scopes"]["local"]
        self.assertEqual([c["id"] for c in local["cards"]], ["p-local"])
        worker = summary["scopes"]["worker"]
        self.assertEqual([c["id"] for c in worker["cards"]], ["w-a", "w-b"])
        text = format_cores(summary)
        self.assertIn("Mercury · A", text)
        self.assertIn("Worker B", text)
        self.assertIn("No automatic routing", text)

    def test_ineligible_registry_cards_are_reported_with_a_reason_per_scope(self):
        # A subscription card the registry lists but a scope cannot use: it is
        # named under "excluded" with the provider reason instead of vanishing,
        # and never appears among the selectable cards.
        self.registry.cards.append(
            card("p-plan", "Astra", endpoint=None, model="gpt-plan", cli="codex", provider="chatgpt-plan"))
        summary = self.directory.summary()
        conv = summary["scopes"]["conversation"]
        self.assertNotIn("p-plan", [c["id"] for c in conv["cards"]])
        conv_excluded = {row["id"]: row for row in conv["excluded"]}
        self.assertIn("p-plan", conv_excluded)
        self.assertIn("chatgpt-plan", conv_excluded["p-plan"]["reason"])
        local_excluded = {row["id"]: row for row in summary["scopes"]["local"]["excluded"]}
        self.assertIn("chatgpt-plan", local_excluded["p-plan"]["reason"])
        # A card the scope cannot use for another reason names that reason too.
        self.assertIn("p-unusable", local_excluded)
        self.assertIn("runtime missing", local_excluded["p-unusable"]["reason"])
        self.assertIn("Astra", format_cores(summary))

    def test_explicit_selection_is_required_and_switches_without_mind_change(self):
        with self.assertRaises(ControlRoomError) as missing:
            self.directory.resolve_selected("conversation")
        self.assertIn("No conversation core selected", str(missing.exception))
        chosen = self.directory.select("conversation", "Mercury · B")
        self.assertEqual(chosen["id"], "p-conv-b")
        self.assertEqual(self.directory.resolve_selected("conversation")["id"], "p-conv-b")
        local = self.directory.select("local", "p-local")
        self.assertEqual(local["id"], "p-local")
        worker = self.directory.select("worker", "Worker A")
        self.assertEqual(worker["id"], "w-a")
        self.assertNotIn("mind", self.store.get("conversation"))

    def test_archived_or_missing_selection_is_not_auto_replaced(self):
        self.directory.select("conversation", "p-conv-a")
        self.registry.cards = [c for c in self.registry.cards if c["id"] != "p-conv-a"]
        with self.assertRaises(ControlRoomError) as error:
            self.directory.resolve_selected("conversation")
        self.assertIn("no longer available", str(error.exception))

    def test_a_changed_definition_is_adopted_from_the_registry(self):
        # The registry is authoritative: editing a selected card's definition is
        # not refused. The next turn adopts the current definition, and the stored
        # provenance is re-recorded so it never goes stale.
        self.directory.select("conversation", "p-conv-a")
        self.registry.cards[0]["model"] = "m-a-changed"
        resolved = self.directory.resolve_selected("conversation")
        self.assertEqual(resolved["model"], "m-a-changed")
        stored = self.store.get("conversation")
        self.assertEqual(stored["digest"], resolved["digest"])
        self.assertEqual(json.loads(stored["definition"])["model"], "m-a-changed")
        self.assertTrue(self.directory.summary()["scopes"]["conversation"]["selected"]["valid"])

    def test_selection_recorded_under_another_registry_is_refused(self):
        snapshot = card_snapshot(dict(self.registry.cards[0]), "other")
        self.store.select("conversation", snapshot, "personal", "other", snapshot)
        with self.assertRaisesRegex(ControlRoomError, "belongs to registry 'other'"):
            self.directory.resolve_selected("conversation")
        self.assertFalse(self.directory.summary()["scopes"]["conversation"]["selected"]["valid"])

    def test_effort_is_adopted_but_runtime_default_preserves_the_legacy_digest(self):
        row = self.registry.cards[0]
        old = self.directory.select("conversation", row["id"])
        row["effort"] = None
        self.assertEqual(self.directory.resolve_selected("conversation")["digest"], old["digest"])
        # A sealed effort is the sixth digest field. The registry edit is adopted
        # and the stored digest follows it, rather than refusing the selection.
        row["effort"] = "high"
        resolved = self.directory.resolve_selected("conversation")
        self.assertEqual(resolved["effort"], "high")
        self.assertNotEqual(resolved["digest"], old["digest"])
        self.assertEqual(self.store.get("conversation")["digest"], resolved["digest"])
        self.assertTrue(self.directory.summary()["scopes"]["conversation"]["selected"]["valid"])
        self.assertIn("sealed effort=high", format_cores(self.directory.summary()))
        # A provider that cannot enforce the effort is still refused: that is a
        # separate eligibility gate, not the digest.
        row["effortRefusal"] = "Provider cannot enforce high effort"
        with self.assertRaisesRegex(ControlRoomError, "cannot enforce high effort"):
            self.directory.resolve_selected("conversation")
        self.assertIn("cannot enforce high effort", format_cores(self.directory.summary()))

    def test_explicit_effort_is_refused_before_selection_without_the_capability(self):
        # The accepted stable host predates /api/version, so it computes the
        # five-field digest. Selecting an explicit-effort card there would fail at
        # turn start with a digest the host never could have reproduced.
        self.registry.cards[0]["effort"] = "high"
        self.personal.effort = None
        summary = self.directory.summary()
        excluded = {row["id"]: row for row in summary["scopes"]["conversation"]["excluded"]}
        self.assertIn("effort.policy", excluded["p-conv-a"]["reason"])
        self.assertIn("five-field", excluded["p-conv-a"]["reason"])
        self.assertIn("effort.policy", format_cores(summary))
        with self.assertRaises(ControlRoomError) as error:
            self.directory.select("conversation", "p-conv-a")
        self.assertEqual(error.exception.status, 409)
        self.assertIn("effort.policy", str(error.exception))
        self.assertIsNone(self.store.get("conversation"))

    def test_explicit_effort_is_refused_when_the_host_advertises_other_capabilities(self):
        self.registry.cards[0]["effort"] = "high"
        self.personal.effort = False
        with self.assertRaisesRegex(ControlRoomError, "does not advertise effort.policy"):
            self.directory.select("conversation", "p-conv-a")
        # A second directory on a host that does advertise it selects normally.
        supported = CoreDirectory(registry=self.registry, personal=FakeHost([], effort=True),
                                  worker=self.worker, store=self.store)
        self.assertEqual(supported.select("conversation", "p-conv-a")["effort"], "high")

    def test_an_unreadable_capability_advertisement_refuses_explicit_effort(self):
        self.registry.cards[0]["effort"] = "high"
        self.personal.version_error = "Control Room is unavailable; confirm the loopback host is running"
        with self.assertRaisesRegex(ControlRoomError, "could not be read"):
            self.directory.select("conversation", "p-conv-a")
        self.assertIsNone(self.store.get("conversation"))

    def test_default_effort_resolves_on_a_host_without_the_capability_route(self):
        # A default-effort card carries no sixth digest field, so the five-field
        # digest still agrees on a host that predates /api/version — and resolving
        # it never reads the advertisement at all.
        self.directory.select("conversation", "p-conv-a")
        self.personal.effort = None
        self.directory._contracts = None
        resolved = self.directory.resolve_selected("conversation")
        self.assertEqual(resolved["digest"],
                         card_snapshot(dict(self.registry.cards[0]), "main")["digest"])
        self.assertEqual(self.personal.version_reads, 0)

    def test_archived_card_id_cannot_select_a_similarly_named_replacement(self):
        old = "a" * 32
        self.registry.cards[0].update(id=old, archived=True)
        self.registry.cards[1]["name"] = old
        with self.assertRaisesRegex(ControlRoomError, "Unknown conversation core"):
            self.directory.select("conversation", old)
        self.assertIsNone(self.store.get("conversation"))

    def test_separate_registry_is_not_silently_read_from_worker(self):
        config = {"worker_root": "worker", "registry_root": "registry", "registry_port": 9001}
        with patch("mercury.cores.ControlRoomClient", return_value=self.registry) as client:
            directory = CoreDirectory(config, personal=self.personal, worker=self.worker, store=self.store)
            selected = directory.select("conversation", "p-conv-a")
        client.assert_called_once_with("registry", port=9001, timeout=15)
        self.assertEqual(selected["model"], "m-a")

    def test_a_rename_keeps_the_stable_id_selection(self):
        self.directory.select("conversation", "p-conv-a")
        self.registry.cards[0]["name"] = "Mercury · A renamed"
        resolved = self.directory.resolve_selected("conversation")
        self.assertEqual(resolved["id"], "p-conv-a")
        self.assertEqual(resolved["name"], "Mercury · A renamed")
        self.assertEqual(self.store.get("conversation")["core_name"], "Mercury · A renamed")

    def test_personal_turn_requires_the_host_registry_contract(self):
        self.personal.protocol = None
        self.directory.select("conversation", "p-conv-a")
        with self.assertRaises(ControlRoomError) as error:
            self.directory.resolve_selected("conversation")
        self.assertEqual(error.exception.status, 409)
        self.assertIn("cannot execute a core from registry 'main'", str(error.exception))
        # The worker scope talks to its own host: it never needs the personal contract.
        self.directory.select("worker", "w-a")
        self.assertEqual(self.directory.resolve_selected("worker")["id"], "w-a")

    def test_legacy_selection_without_registry_metadata_still_resolves(self):
        with self.store._connect() as db:
            db.execute("INSERT INTO core_selections(scope,core_id,core_name,host,updated) "
                       "VALUES('conversation','p-conv-a','Mercury · A','personal',1.0)")
        self.assertEqual(self.directory.resolve_selected("conversation")["id"], "p-conv-a")

    def test_worker_unavailable_does_not_block_personal_discovery(self):
        self.worker.down = True
        summary = self.directory.summary()
        self.assertTrue(summary["registry_available"])
        self.assertFalse(summary["worker_available"])
        self.assertEqual(len(summary["scopes"]["conversation"]["cards"]), 2)
        self.assertEqual(summary["scopes"]["worker"]["cards"], [])
        self.assertIn("Worker Control Room: unavailable", format_cores(summary))


class LocalTaskBindingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = LocalStore(Path(self.tmp.name) / "local.sqlite3")
        self.registry = FakeHost([card("p-local", "Mercury Local · Qwen4", endpoint=None, model=None,
                                       cli="omp-model-1", provider="configured")])
        self.directory = CoreDirectory(
            registry=self.registry, personal=FakeHost([]), worker=FakeHost([]),
            store=CoreSelectionStore(Path(self.tmp.name) / "state.sqlite3"))
        self.directory.select("local", "p-local")
        self.service = MercuryTaskService(
            config={"personal_root": self.tmp.name, "personal_port": 1,
                    "worker_root": self.tmp.name, "worker_port": 1,
                    "local_workspace_path": self.tmp.name, "local_workspace_id": "ws",
                    "state_db": str(Path(self.tmp.name) / "tasks.sqlite3")},
            client=StubClient(), cores=self.directory)

    def _create(self, **extra):
        return self.store.create_task(
            thread_key="t", objective="o", agreed_scope="s", completion_criteria="c",
            originating_conversation_id="conv", authorization_reference="a",
            workspace_id="ws", runtime_id="omp-model-1", core_id="p-local", **extra)

    def test_a_task_replays_its_recorded_registry_definition_on_every_start(self):
        resolved = self.directory.resolve_selected("local")
        task = self._create(core_snapshot=json.dumps(turn_core_fields(resolved)))
        body = self.service._native_start_body(task, "question")
        self.assertEqual(body["coreRegistry"], "main")
        self.assertEqual(body["coreDigest"], resolved["digest"])
        self.assertEqual(body["coreSnapshot"]["id"], "p-local")

    def test_a_task_without_a_snapshot_sends_no_registry_fields(self):
        body = self.service._native_start_body(self._create(), "question")
        self.assertNotIn("coreRegistry", body)
        self.assertNotIn("coreSnapshot", body)


class ConversationMappingTests(unittest.TestCase):
    def test_changing_core_keeps_mind_and_current_conversation_uid_continuity(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = CoreSelectionStore(Path(tmp.name) / "state.sqlite3")
        registry = FakeHost([
            card("core-a", "Core A", endpoint="p1", model="ma"),
            card("core-b", "Core B", endpoint="p1", model="mb"),
        ])
        directory = CoreDirectory(registry=registry, personal=FakeHost([]),
                                  worker=FakeHost([]), store=store)
        directory.select("conversation", "core-a")
        calls = []
        dispatches = proxy.Dispatches(Path(tmp.name) / "mercury.sqlite3")

        class Client:
            def personal_ai(self, timeout=None):
                return {"id": "mind-identity-1", "name": "Hermes"}

            def simple_chat(self, mind_id, preset_id, question, *, conversation_id=None, files=None,
                            remember=True, new_conversation=False, conversation_uid=None, core=None):
                calls.append((mind_id, preset_id, conversation_id, question, conversation_uid,
                              new_conversation, core))
                uid = conversation_uid or conversation_id or "uid-stable-1"
                return {"conversationId": uid, "conversationUid": uid, "reply": "ok", "memoryWarning": False}

        config = {"personal_root": tmp.name, "personal_port": 1, "state_db": str(dispatches.path),
                  "worker_root": tmp.name, "worker_port": 1}
        with patch.object(gateway, "DISPATCHES", dispatches):
            chat = gateway.MercuryChat(config=config, cores=directory)
            chat.client = Client()
            first = chat.send("discord|chat|t|u", "hello")
            self.assertEqual(first["conversationId"], "uid-stable-1")
            self.assertEqual(dispatches.thread_uid("discord|chat|t|u"), "uid-stable-1")
            directory.select("conversation", "core-b")
            second = chat.send("discord|chat|t|u", "next")
            self.assertEqual(second["conversationId"], "uid-stable-1")
            self.assertEqual(calls[1][2], "uid-stable-1")
            self.assertEqual(calls[1][4], "uid-stable-1")
            # The UID is conversation-level, not a per-card branch.
            self.assertEqual(dispatches.thread_uid("discord|chat|t|u"), "uid-stable-1")
            directory.select("conversation", "core-a")
            third = chat.send("discord|chat|t|u", "back")
            self.assertEqual(third["conversationId"], "uid-stable-1")
            self.assertEqual(calls[2][2], "uid-stable-1")
            self.assertEqual(calls[2][4], "uid-stable-1")
            # First turn creates the UID; every later turn carries it across cards.
            self.assertTrue(calls[0][5] is True)
            self.assertIsNone(calls[0][2])
            self.assertEqual([call[1] for call in calls], ["core-a", "core-b", "core-a"])
            self.assertTrue(all(call[0] == "mind-identity-1" for call in calls))
            # Every turn carries the resolved registry definition, not just the preset id.
            self.assertEqual([call[6]["registry"] for call in calls], ["main", "main", "main"])
            self.assertEqual(calls[0][6]["digest"],
                             card_snapshot(card("core-a", "Core A", endpoint="p1", model="ma"),
                                           "main")["digest"])


class WorkerUnavailableTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = CoreSelectionStore(Path(self.tmp.name) / "state.sqlite3")
        self.dispatches = proxy.Dispatches(Path(self.tmp.name) / "mercury.sqlite3")
        self.registry = FakeHost([card("p-conv-a", "Mercury · A")])
        self.worker = FakeHost([card("w-a", "Worker A", endpoint="w1", model="qm")])
        self.directory = CoreDirectory(registry=self.registry, personal=FakeHost([]),
                                       worker=self.worker, store=self.store)
        self.directory.select("conversation", "p-conv-a")
        self.directory.select("worker", "w-a")

    def test_worker_down_returns_clear_error_and_chat_selection_still_works(self):
        self.worker.down = True
        with patch.object(proxy, "CORE_DIRECTORY", self.directory), \
             patch.object(proxy, "DISPATCHES", self.dispatches):
            result = proxy.lantern_start("do a thing", "workbench")
            self.assertIn("error", result)
            self.assertIn("Worker Control Room is unavailable", result["error"])
            self.directory.resolve_selected("conversation")
            listed = proxy.cores_list()
        self.assertEqual(listed["scopes"]["conversation"]["selected"]["id"], "p-conv-a")


class ControlRoomInstallationTests(unittest.TestCase):
    """The Control Room installation Mercury executes personal turns with."""

    def test_config_reads_the_installation_root_from_the_environment_then_the_file(self):
        with patch.dict(os.environ, {"MERCURY_CONTROL_ROOM_ROOT": "/env/room"}):
            self.assertEqual(load_core_config({"control_room_root": "/cfg/room"})["control_room_root"],
                             "/env/room")
        with patch.dict(os.environ, {"MERCURY_CONTROL_ROOM_ROOT": ""}):
            self.assertEqual(load_core_config({"control_room_root": "/cfg/room"})["control_room_root"],
                             "/cfg/room")
            self.assertIsNone(load_core_config({})["control_room_root"])

    def test_host_installation_reports_the_entry_point_and_whether_it_exists(self):
        self.assertEqual(host_installation(None), {"root": None, "host": None, "present": False})
        self.assertEqual(host_installation({}), {"root": None, "host": None, "present": False})
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            host = str(root / "personal" / "host.py")
            self.assertEqual(host_installation({"control_room_root": str(root)}),
                             {"root": str(root), "host": host, "present": False})
            (root / "personal").mkdir()
            (root / "personal" / "host.py").write_text("", encoding="utf-8")
            self.assertEqual(host_installation({"control_room_root": str(root)}),
                             {"root": str(root), "host": host, "present": True})

    def test_summary_names_the_installation_and_flags_a_missing_entry_point(self):
        with tempfile.TemporaryDirectory() as tmp, \
                patch.dict(os.environ, {"MERCURY_CONTROL_ROOM_ROOT": ""}):
            root = Path(tmp)
            home = root / "room"
            (home / "personal").mkdir(parents=True)
            (home / "personal" / "host.py").write_text("", encoding="utf-8")
            registry = FakeHost([card("p-conv-a", "Mercury · A")])

            def directory(config, name):
                return CoreDirectory(config=config, registry=registry, personal=FakeHost([]),
                                     worker=FakeHost([]),
                                     store=CoreSelectionStore(root / f"{name}.sqlite3"))

            bound = directory({"control_room_root": str(home)}, "bound")
            self.assertEqual(bound.summary()["control_room"],
                             {"root": str(home), "host": str(home / "personal" / "host.py"),
                              "present": True})
            self.assertIn("Control Room installation: " + str(home / "personal" / "host.py"),
                          format_cores(bound.summary()))
            self.assertIn("missing — configure control_room_root",
                          format_cores(directory({"control_room_root": str(root / "gone")},
                                                 "gone").summary()))
            self.assertNotIn("Control Room installation:",
                             format_cores(directory({"control_room_root": None}, "unset").summary()))


if __name__ == "__main__":
    unittest.main()

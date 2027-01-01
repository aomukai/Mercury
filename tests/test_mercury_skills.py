import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from mercury import gateway, proxy
from mercury.skills import SkillError, SkillLibrary


def write_skill(root, rel, name=None, description="A demo skill.", body="# Demo\n\nDo the thing."):
    path = root / rel / "SKILL.md"
    path.parent.mkdir(parents=True, exist_ok=True)
    name = name or rel.split("/")[-1]
    path.write_text(f"---\nname: {name}\ndescription: {description}\n---\n\n{body}\n", encoding="utf-8")
    return path


class SkillLibraryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        self.root = base / "skills"
        self.history = base / "skill-history"
        self.root.mkdir()
        write_skill(self.root, "research/demo", "demo", "A demo skill.", "# Demo\n\n1. Read input.\n2. Reply.")
        write_skill(self.root, ".archive/old-skill", "old-skill")
        write_skill(self.root, ".curator_backups/2026-09-01/backup-skill", "backup-skill")
        self.lib = SkillLibrary(self.root, self.history)

    def test_discovery_excludes_archive_and_curator_backups_and_is_read_only(self):
        before = {str(p): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        listing = self.lib.list()
        self.assertEqual(listing["count"], 1)
        self.assertEqual(listing["skills"][0]["name"], "demo")
        viewed = self.lib.view("demo")
        self.assertIn("Read input", viewed["text"])
        self.assertEqual(self.lib.revisions(), [])
        after = {str(p): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        self.assertEqual(before, after)
        with self.assertRaises(SkillError):
            self.lib.resolve("old-skill")
        self.assertIn("error", self.lib.view("demo", "../../etc/passwd"))

    def test_mutation_requires_rationale_evidence_and_explicit_authorization(self):
        with self.assertRaises(SkillError) as error:
            self.lib.create("new-skill", "A new procedure", "# New\n\nSteps.", rationale="", evidence="", authorization_reference="")
        self.assertIn("rationale", str(error.exception))
        with self.assertRaises(SkillError):
            self.lib.patch("demo", "Read input.", "Read carefully.", rationale="short", evidence="short", authorization_reference="x")
        self.assertFalse((self.root / "new-skill").exists())
        self.assertEqual(self.lib.revisions(), [])

    def test_create_is_versioned_and_rollback_is_reversible(self):
        result = self.lib.create(
            "rollback-check", "A reversible procedure", "# Rollback\n\n1. Do work.\n2. Verify.",
            category="devops", rationale="Missing procedure for rollback verification.",
            evidence="No existing skill documents this maintenance procedure.",
            authorization_reference="stage-d-procedural-test",
        )
        self.assertTrue(Path(result["path"]).is_file())
        self.assertIn("Do work", result["diff"])
        self.assertIn("rollback-check", [s["name"] for s in self.lib.list()["skills"]])
        self.assertEqual(len(self.lib.revisions("rollback-check")), 1)
        rolled = self.lib.rollback(result["revision"])
        self.assertFalse(Path(result["path"]).exists())
        self.assertFalse((self.root / "devops" / "rollback-check").exists())
        self.assertEqual(len(self.lib.revisions("rollback-check")), 2)

    def test_create_rejects_existing_invalid_names_secrets_and_noops(self):
        with self.assertRaises(SkillError):
            self.lib.create("demo", "dup", "# Dup\n\nbody", rationale="duplicate", evidence="duplicate", authorization_reference="test")
        with self.assertRaises(SkillError):
            self.lib.create("Bad_Name!", "bad", "# Bad\n\nbody", rationale="bad name", evidence="bad name", authorization_reference="test")
        with self.assertRaises(SkillError):
            self.lib.create("secret-skill", "bad", "# Bad\n\nOPENROUTER_API_KEY=abcdef123456", rationale="bad secret", evidence="bad secret", authorization_reference="test")
        with self.assertRaises(SkillError):
            self.lib.update("demo", instructions="# Demo\n\n1. Read input.\n2. Reply.", rationale="no change", evidence="no change", authorization_reference="test")

    def test_patch_update_and_support_files_are_versioned_with_diff(self):
        common = {"rationale": "The instruction omits a verification step.", "evidence": "A prior invocation reported success without checking output.",
                  "authorization_reference": "stage-d-procedural-test"}
        patched = self.lib.patch("demo", "2. Reply.", "2. Reply with exactly the requested format.\n3. Verify the reply.", **common)
        self.assertIn("Verify the reply", patched["diff"])
        self.assertEqual(len(self.lib.revisions("demo")), 1)
        self.assertIn("Verify the reply", self.lib.view("demo")["text"])
        updated = self.lib.update("demo", instructions="# Demo\n\n1. Read input.\n2. Reply concisely.\n3. Verify.",
                                  description="A proven demo skill.", **common)
        self.assertIn("proven demo", updated["diff"])
        support = self.lib.write_file("demo", "references/checklist.md", "- verify output\n", **common)
        self.assertTrue((self.root / "research/demo/references/checklist.md").is_file())
        self.assertIn("verify output", self.lib.view("demo", "references/checklist.md")["text"])
        removed = self.lib.remove_file("demo", "references/checklist.md", **common)
        self.assertFalse((self.root / "research/demo/references/checklist.md").exists())
        self.assertEqual(len(self.lib.revisions("demo")), 4)
        self.lib.rollback(removed["revision"])
        self.assertTrue((self.root / "research/demo/references/checklist.md").is_file())
        self.lib.rollback(patched["revision"])
        self.assertIn("2. Reply.", self.lib.view("demo")["text"])


class ProxySkillToolTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        self.root = base / "skills"
        self.history = base / "skill-history"
        self.root.mkdir()
        write_skill(self.root, "research/demo", "demo", "A demo skill.", "# Demo\n\n1. Read.\n2. Reply.")
        self.patches = [mock.patch.object(proxy, "SKILLS_DIR", self.root),
                        mock.patch.object(proxy, "SKILL_HISTORY", self.history)]
        for patch in self.patches:
            patch.start()
            self.addCleanup(patch.stop)

    def test_proxy_tools_read_without_mutation_and_criterion_is_explicit(self):
        before = {str(p): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        listing = json.loads(proxy._run_internal_tool("skills_list", {}))
        self.assertEqual(listing["count"], 1)
        view = json.loads(proxy._run_internal_tool("skill_view", {"name": "demo"}))
        self.assertIn("Read.", view["text"])
        self.assertEqual(list(self.history.glob("*")) if self.history.exists() else [], [])
        self.assertEqual(before, {str(p): p.read_bytes() for p in self.root.rglob("*") if p.is_file()})
        self.assertIn("You are Vesta", proxy.MERCURY_PROMPT)
        self.assertIn("skill_manage", [t["function"]["name"] for t in proxy.TOOLS])

    def test_skill_manage_create_and_improve_via_internal_tool(self):
        denied = json.loads(proxy._run_internal_tool("skill_manage", {
            "action": "create", "name": "managed-skill", "description": "Managed procedure",
            "instructions": "# Managed\n\n1. Do it.", "rationale": "", "evidence": "", "authorization_reference": ""}))
        self.assertIn("error", denied)
        created = json.loads(proxy._run_internal_tool("skill_manage", {
            "action": "create", "name": "managed-skill", "description": "Managed procedure",
            "instructions": "# Managed\n\n1. Do it.", "category": "research",
            "rationale": "Missing procedure for a commissioned maintenance workflow.",
            "evidence": "No existing skill covers this exact procedure.",
            "authorization_reference": "test-commission"}))
        self.assertEqual(created["action"], "create")
        self.assertTrue(Path(created["path"]).is_file())
        improved = json.loads(proxy._run_internal_tool("skill_manage", {
            "action": "patch", "name": "managed-skill", "old_text": "1. Do it.",
            "new_text": "1. Do it.\n2. Verify the result.", "rationale": "Instruction omitted verification.",
            "evidence": "Observed a run that claimed success without a verification step.",
            "authorization_reference": "test-commission"}))
        self.assertEqual(improved["action"], "patch")
        self.assertIn("Verify the result", improved["diff"])
        self.assertEqual(json.loads(proxy._run_internal_tool("skills_list", {}))["count"], 2)


class GatewaySkillCommandTests(unittest.TestCase):
    def test_skill_command_uses_active_skill_without_mutation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "skills"
            root.mkdir()
            write_skill(root, "research/demo", "demo", "A demo skill.", "# Demo\n\nProcedure body.")
            with mock.patch("mercury.gateway.SkillLibrary") as cls:
                lib = SkillLibrary(root, Path(tmp) / "history")
                cls.return_value = lib
                listing = gateway._skills_command("")
                self.assertIn("1 active skills", listing)
                prompt = gateway._skill_command("demo do the task")
                self.assertIn("[Explicit skill invocation: demo]", prompt)
                self.assertIn("Procedure body", prompt)
                self.assertIn("User request: do the task", prompt)
                self.assertIn("Skill invocation failed", gateway._skill_command("nope"))


if __name__ == "__main__":
    unittest.main()

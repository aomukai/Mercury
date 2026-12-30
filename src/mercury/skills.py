"""Mercury-owned procedural skill library with deliberate, versioned changes.

Skills are reusable procedures separate from Mycelium experience memory.
Mercury can discover and load them during ordinary chat. Creation and updates
are deliberately exceptional: every mutation requires a rationale, evidence
and an explicit authorization reference, writes a reversible before/after
snapshot under the skill-history directory, and returns a unified diff.
Nothing here runs automatically on successful skill use or chat turns; there
is no curator, background review, usage counter or nudge hook.
"""
from __future__ import annotations

import difflib
import hashlib
import json
import os
import re
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

HOME = Path.home()
DEFAULT_SKILLS_DIR = HOME / ".local/share/mercury/skills"
DEFAULT_HISTORY_DIR = HOME / ".local/share/mercury/skill-history"
DEFAULT_CONFIG = HOME / ".local/share/mercury/config.json"
EXCLUDED_PARTS = {".archive", ".curator_backups", ".hub", ".locks", ".git"}
NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}$")
CATEGORY_RE = re.compile(r"^[a-z0-9][a-z0-9-]*(?:/[a-z0-9][a-z0-9-]*)*$")
SECRET_RE = re.compile(
    r"(sk-[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|"
    r"xox[baprs]-[A-Za-z0-9-]{12,}|(?i:OPENROUTER_API_KEY|INKLING_BRIDGE_TOKEN|OMP_PROVIDER_KEY|"
    r"BWS_ACCESS_TOKEN|DISCORD_BOT_TOKEN|SESSION_SECRET|PASSWORD)\s*[=:]\s*\S+|(?i:Bearer)\s+[A-Za-z0-9._~+/=-]{20,})"
)


class SkillError(ValueError):
    pass


def _skills_dir():
    if os.environ.get("MERCURY_SKILLS_DIR"):
        return Path(os.environ["MERCURY_SKILLS_DIR"])
    try:
        configured = json.loads(DEFAULT_CONFIG.read_text(encoding="utf-8")).get("skills_dir")
        if configured:
            return Path(configured)
    except (OSError, ValueError):
        pass
    return DEFAULT_SKILLS_DIR


def _history_dir():
    if os.environ.get("MERCURY_SKILL_HISTORY"):
        return Path(os.environ["MERCURY_SKILL_HISTORY"])
    try:
        configured = json.loads(DEFAULT_CONFIG.read_text(encoding="utf-8")).get("skill_history_dir")
        if configured:
            return Path(configured)
    except (OSError, ValueError):
        pass
    return DEFAULT_HISTORY_DIR


def _is_active(rel: Path):
    return not any(part in EXCLUDED_PARTS or part.startswith(".") for part in rel.parts)


def parse_skill_text(text):
    """Return (frontmatter_dict, body, raw_frontmatter_lines)."""
    text = str(text or "")
    lines = text.splitlines()
    if not lines or lines[0].strip() != "---":
        raise SkillError("A SKILL.md must start with YAML frontmatter delimited by ---.")
    end = None
    for index in range(1, len(lines)):
        if lines[index].strip() == "---":
            end = index
            break
    if end is None:
        raise SkillError("A SKILL.md frontmatter block is not closed.")
    front = lines[1:end]
    fields = {}
    current = None
    for line in front:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if line[:1].isspace():
            continue
        if ":" in line:
            key, value = line.split(":", 1)
            current = key.strip()
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            fields[current] = value
    body = "\n".join(lines[end + 1:]).strip("\n")
    return fields, body, front


def validate_skill_text(text, expected_name=None):
    fields, body, front = parse_skill_text(text)
    name = str(fields.get("name") or "").strip()
    description = str(fields.get("description") or "").strip()
    if not NAME_RE.fullmatch(name):
        raise SkillError("Skill name must be lowercase letters, digits and hyphens (2-63 chars).")
    if expected_name and name != expected_name:
        raise SkillError("Frontmatter name must match the skill name.")
    if not description or len(description) > 1024:
        raise SkillError("Skill description is required and must be at most 1024 characters.")
    if not body.strip():
        raise SkillError("Skill instructions body is required.")
    if len(text.encode("utf-8")) > 400_000:
        raise SkillError("Skill file is too large.")
    if SECRET_RE.search(text):
        raise SkillError("Credential-like material is not allowed in skill files.")
    return fields, body


def _frontmatter_for(name, description):
    clean = description.replace("\n", " ").strip()
    if any(ch in clean for ch in ':"\'[]{}') or clean.startswith((" ", "-", "?", ":")):
        clean = json.dumps(clean, ensure_ascii=False)
    return f"---\nname: {name}\ndescription: {clean}\n---\n\n"


class SkillLibrary:
    def __init__(self, root=None, history=None):
        self.root = Path(root if root is not None else _skills_dir())
        self.history = Path(history if history is not None else _history_dir())

    def _active_skill_files(self):
        if not self.root.is_dir():
            return []
        out = []
        for path in sorted(self.root.rglob("SKILL.md")):
            if path.is_symlink() or not path.is_file():
                continue
            rel = path.relative_to(self.root)
            if _is_active(rel):
                out.append(path)
        return out

    def _meta(self, path):
        try:
            fields, body, _ = parse_skill_text(path.read_text(encoding="utf-8", errors="replace"))
        except (OSError, SkillError):
            fields, body = {}, ""
        return {"name": str(fields.get("name") or path.parent.name),
                "description": str(fields.get("description") or "")[:300],
                "path": str(path.parent.relative_to(self.root))}

    def list(self, category=""):
        rows = []
        for path in self._active_skill_files():
            meta = self._meta(path)
            if category and category.casefold() not in meta["path"].casefold():
                continue
            rows.append(meta)
        rows.sort(key=lambda item: (item["path"].casefold(), item["name"].casefold()))
        return {"count": len(rows), "skills": rows[:200]}

    def resolve(self, name):
        if not name or not isinstance(name, str):
            raise SkillError("Specify a skill name.")
        key = name.strip().casefold()
        matches = []
        for path in self._active_skill_files():
            meta = self._meta(path)
            if key in (meta["name"].casefold(), path.parent.name.casefold(),
                       meta["path"].casefold()):
                matches.append((path, meta))
        if len(matches) != 1:
            raise SkillError("Unknown or ambiguous skill. Use skills_list.")
        return matches[0]

    def view(self, name="", file_path=""):
        try:
            skill_md, meta = self.resolve(name)
        except SkillError as error:
            return {"error": str(error)}
        root = skill_md.parent
        target = skill_md
        if file_path:
            rel = Path(str(file_path))
            if rel.is_absolute() or ".." in rel.parts or any(part.startswith(".") for part in rel.parts):
                return {"error": "Invalid skill reference path."}
            candidate = (root / rel).resolve()
            if candidate != root.resolve() and root.resolve() not in candidate.parents:
                return {"error": "Invalid skill reference path."}
            target = candidate
        if not target.is_file() or target.is_symlink():
            return {"error": "Skill file not found."}
        text = target.read_text(encoding="utf-8", errors="replace")
        linked = []
        for item in sorted(root.rglob("*")):
            if item.is_file() and not item.is_symlink() and item != skill_md:
                rel = item.relative_to(root)
                if not any(part.startswith(".") for part in rel.parts):
                    linked.append(str(rel))
        return {"name": meta["name"], "description": meta["description"],
                "path": str(target), "text": text[:100_000], "truncated": len(text) > 100_000,
                "linked_files": linked[:80]}

    def _skill_dir(self, name, category=""):
        if not NAME_RE.fullmatch(str(name or "")):
            raise SkillError("Skill name must be lowercase letters, digits and hyphens (2-63 chars).")
        category = str(category or "").strip().strip("/")
        if category and not CATEGORY_RE.fullmatch(category):
            raise SkillError("Category must be lowercase path segments separated by /.")
        target = (self.root / category / name) if category else (self.root / name)
        target = target.resolve()
        root = self.root.resolve()
        if target != root and root not in target.parents:
            raise SkillError("Skill path escapes the skills directory.")
        return target

    def _check_fields(self, rationale, evidence, authorization_reference):
        rationale = str(rationale or "").strip()
        evidence = str(evidence or "").strip()
        authorization_reference = str(authorization_reference or "").strip()
        if len(rationale) < 10:
            raise SkillError("A skill change needs a concrete rationale (what procedural problem it fixes).")
        if len(evidence) < 10:
            raise SkillError("A skill change needs evidence (observed defect, missing capability or verified improvement).")
        if len(authorization_reference) < 3:
            raise SkillError("A skill change needs an explicit authorization reference; discussion alone is not a commission.")
        return rationale, evidence, authorization_reference

    def _record(self, action, name, changes, metadata):
        """changes: {relative_path: (before_text_or_None, after_text_or_None)}"""
        now = time.time()
        stamp = datetime.fromtimestamp(now, timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        revision = f"{stamp}-{uuid4().hex[:8]}"
        directory = self.history / revision
        directory.mkdir(parents=True, exist_ok=False)
        packs = []
        for rel, (before, after) in sorted(changes.items()):
            rel_path = Path(rel)
            if rel_path.is_absolute() or ".." in rel_path.parts:
                raise SkillError("Invalid history path.")
            if before is not None:
                target = directory / "before" / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(before, encoding="utf-8")
            if after is not None:
                target = directory / "after" / rel_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(after, encoding="utf-8")
            old_lines = (before or "").splitlines(keepends=True)
            new_lines = (after or "").splitlines(keepends=True)
            diff = "".join(difflib.unified_diff(old_lines, new_lines,
                                                fromfile=f"a/{rel}" if before is not None else "/dev/null",
                                                tofile=f"b/{rel}" if after is not None else "/dev/null"))
            packs.append(f"diff --git a/{rel} b/{rel}\n{diff}")
        (directory / "diff.patch").write_text("\n".join(packs), encoding="utf-8")
        record_meta = {"revision": revision, "action": action, "name": name, "created": now,
                       "files": sorted(changes), **metadata}
        (directory / "metadata.json").write_text(json.dumps(record_meta, ensure_ascii=False, indent=2) + "\n",
                                                 encoding="utf-8")
        return revision, "\n".join(packs)

    def revisions(self, name=None):
        if not self.history.is_dir():
            return []
        out = []
        for directory in sorted(self.history.iterdir(), reverse=True):
            meta_path = directory / "metadata.json"
            if not meta_path.is_file():
                continue
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if name and meta.get("name") != name:
                continue
            out.append(meta)
        return out

    def rollback(self, revision, *, rationale="Restoring the pre-change skill snapshot", evidence="explicit rollback request", authorization_reference="rollback"):
        directory = self.history / str(revision)
        meta_path = directory / "metadata.json"
        if not meta_path.is_file():
            raise SkillError("Unknown skill revision.")
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        name = meta.get("name", "")
        self._check_fields(rationale, evidence, authorization_reference)
        changes = {}
        for rel in meta.get("files", []):
            rel_path = Path(rel)
            before_path = directory / "before" / rel_path
            after_path = directory / "after" / rel_path
            target = (self.root / rel_path).resolve()
            if self.root.resolve() not in target.parents:
                raise SkillError("Rollback path escapes the skills directory.")
            current = target.read_text(encoding="utf-8") if target.is_file() else None
            restore = before_path.read_text(encoding="utf-8") if before_path.is_file() else None
            if restore is None:
                if target.is_file():
                    target.unlink()
                    parent = target.parent
                    while parent != self.root.resolve() and parent.is_dir() and not any(parent.iterdir()):
                        parent.rmdir(); parent = parent.parent
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(restore, encoding="utf-8")
            changes[rel] = (current, restore)
        new_rev, diff = self._record("rollback", name, changes, {
            "rolled_back_revision": str(revision), "rationale": rationale,
            "evidence": evidence, "authorization_reference": authorization_reference,
        })
        return {"rolled_back": str(revision), "revision": new_rev, "diff": diff[:6000]}

    def create(self, name, description, instructions, *, rationale, evidence,
               authorization_reference="", category=""):
        rationale, evidence, auth = self._check_fields(rationale, evidence, authorization_reference)
        target = self._skill_dir(name, category)
        if target.exists():
            raise SkillError("A skill directory with that name already exists.")
        body = str(instructions or "").strip()
        if not body:
            raise SkillError("Provide the skill instructions.")
        text = _frontmatter_for(name, description) + body + "\n"
        validate_skill_text(text, expected_name=name)
        target.mkdir(parents=True, exist_ok=False)
        skill_md = target / "SKILL.md"
        rel = str(skill_md.relative_to(self.root.resolve()))
        skill_md.write_text(text, encoding="utf-8")
        revision, diff = self._record("create", name, {rel: (None, text)}, {
            "rationale": rationale, "evidence": evidence, "authorization_reference": auth,
        })
        return {"action": "create", "name": name, "path": str(skill_md),
                "revision": revision, "diff": diff[:6000], "rollback": f"skill rollback {revision}"}

    def update(self, name, *, instructions=None, description=None, rationale, evidence,
               authorization_reference=""):
        rationale, evidence, auth = self._check_fields(rationale, evidence, authorization_reference)
        skill_md, meta = self.resolve(name)
        original = skill_md.read_text(encoding="utf-8")
        fields, body, front = parse_skill_text(original)
        new_body = str(instructions if instructions is not None else body).strip()
        if not new_body:
            raise SkillError("Skill instructions body is required.")
        new_description = str(description if description is not None else fields.get("description", "")).strip()
        if new_description == str(fields.get("description", "")).strip():
            new_front = front
        else:
            new_front = []
            replaced = False
            for line in front:
                if line.strip().startswith("description:") and not replaced:
                    new_front.append("description: " + (json.dumps(new_description) if any(c in new_description for c in ':\"\'[]{}') else new_description))
                    replaced = True
                else:
                    new_front.append(line)
            if not replaced:
                new_front.insert(1, "description: " + new_description)
        new_text = "---\n" + "\n".join(new_front) + "\n---\n\n" + new_body + "\n"
        validate_skill_text(new_text, expected_name=meta["name"])
        if new_text == original:
            raise SkillError("No procedural change: the proposed skill content is identical.")
        skill_md.write_text(new_text, encoding="utf-8")
        rel = str(skill_md.relative_to(self.root.resolve()))
        revision, diff = self._record("update", meta["name"], {rel: (original, new_text)}, {
            "rationale": rationale, "evidence": evidence, "authorization_reference": auth,
        })
        return {"action": "update", "name": meta["name"], "path": str(skill_md),
                "revision": revision, "diff": diff[:6000], "rollback": f"skill rollback {revision}"}

    def patch(self, name, old_text, new_text, *, rationale, evidence,
              authorization_reference="", replace_all=False):
        rationale, evidence, auth = self._check_fields(rationale, evidence, authorization_reference)
        if not isinstance(old_text, str) or not old_text:
            raise SkillError("Provide the text to replace.")
        if not isinstance(new_text, str):
            raise SkillError("Replacement text must be a string.")
        skill_md, meta = self.resolve(name)
        original = skill_md.read_text(encoding="utf-8")
        count = original.count(old_text)
        if count == 0:
            raise SkillError("The target text was not found in the skill.")
        if count > 1 and not replace_all:
            raise SkillError("The target text occurs more than once; provide more context or replace_all.")
        updated = original.replace(old_text, new_text) if replace_all else original.replace(old_text, new_text, 1)
        validate_skill_text(updated, expected_name=meta["name"])
        skill_md.write_text(updated, encoding="utf-8")
        rel = str(skill_md.relative_to(self.root.resolve()))
        revision, diff = self._record("patch", meta["name"], {rel: (original, updated)}, {
            "rationale": rationale, "evidence": evidence, "authorization_reference": auth,
        })
        return {"action": "patch", "name": meta["name"], "path": str(skill_md),
                "revision": revision, "diff": diff[:6000], "rollback": f"skill rollback {revision}"}

    def write_file(self, name, file_path, content, *, rationale, evidence,
                   authorization_reference=""):
        rationale, evidence, auth = self._check_fields(rationale, evidence, authorization_reference)
        skill_md, meta = self.resolve(name)
        rel_path = Path(str(file_path or ""))
        if (not str(file_path or "").strip() or rel_path.is_absolute() or ".." in rel_path.parts
                or any(part.startswith(".") for part in rel_path.parts)
                or rel_path.as_posix() == "SKILL.md"):
            raise SkillError("Provide a safe support-file path relative to the skill (not SKILL.md).")
        target = (skill_md.parent / rel_path).resolve()
        if skill_md.parent.resolve() not in target.parents:
            raise SkillError("Skill support file path escapes the skill directory.")
        if SECRET_RE.search(str(content or "")):
            raise SkillError("Credential-like material is not allowed in skill files.")
        before = target.read_text(encoding="utf-8") if target.is_file() else None
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(str(content or ""), encoding="utf-8")
        rel = str(target.relative_to(self.root.resolve()))
        revision, diff = self._record("write_file", meta["name"], {rel: (before, str(content or ""))}, {
            "rationale": rationale, "evidence": evidence, "authorization_reference": auth,
        })
        return {"action": "write_file", "name": meta["name"], "path": str(target),
                "revision": revision, "diff": diff[:6000], "rollback": f"skill rollback {revision}"}

    def remove_file(self, name, file_path, *, rationale, evidence,
                    authorization_reference=""):
        rationale, evidence, auth = self._check_fields(rationale, evidence, authorization_reference)
        skill_md, meta = self.resolve(name)
        rel_path = Path(str(file_path or ""))
        if (not str(file_path or "").strip() or rel_path.is_absolute() or ".." in rel_path.parts
                or any(part.startswith(".") for part in rel_path.parts)
                or rel_path.as_posix() == "SKILL.md"):
            raise SkillError("Provide a safe support-file path relative to the skill (not SKILL.md).")
        target = (skill_md.parent / rel_path).resolve()
        if skill_md.parent.resolve() not in target.parents or not target.is_file():
            raise SkillError("Skill support file not found.")
        before = target.read_text(encoding="utf-8")
        target.unlink()
        rel = str(target.relative_to(self.root.resolve()))
        revision, diff = self._record("remove_file", meta["name"], {rel: (before, None)}, {
            "rationale": rationale, "evidence": evidence, "authorization_reference": auth,
        })
        return {"action": "remove_file", "name": meta["name"], "path": str(target),
                "revision": revision, "diff": diff[:6000], "rollback": f"skill rollback {revision}"}


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(prog="python -m mercury.skills")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list")
    p = sub.add_parser("history"); p.add_argument("--name")
    p = sub.add_parser("show"); p.add_argument("revision")
    p = sub.add_parser("rollback"); p.add_argument("revision")
    args = parser.parse_args(argv)
    lib = SkillLibrary()
    if args.command == "list":
        print(json.dumps(lib.list(), ensure_ascii=False, indent=2))
    elif args.command == "history":
        print(json.dumps(lib.revisions(args.name), ensure_ascii=False, indent=2))
    elif args.command == "show":
        directory = lib.history / args.revision
        if not (directory / "metadata.json").is_file():
            print("Unknown skill revision.")
            return 2
        print((directory / "metadata.json").read_text(encoding="utf-8"))
        print((directory / "diff.patch").read_text(encoding="utf-8")[:12000])
    elif args.command == "rollback":
        print(json.dumps(lib.rollback(args.revision), ensure_ascii=False, indent=2))
    return 0


def install_starters(library):
    """Install missing procedures once, preserving local edits and categories."""
    existing = set()
    for path in library._active_skill_files():
        existing.update((path.parent.name.casefold(), library._meta(path)["name"].casefold()))
    installed = []
    for source in sorted(Path(__file__).with_name("starters").glob("*.md")):
        if source.stem in existing:
            continue
        fields, body, _ = parse_skill_text(source.read_text(encoding="utf-8"))
        library.create(source.stem, fields["description"], body,
                       rationale="Install bundled Mercury procedures",
                       evidence=f"Missing bundled skill {source.name}", authorization_reference="mercury --install-skills")
        installed.append(source.stem)
    return installed


if __name__ == "__main__":
    raise SystemExit(main())

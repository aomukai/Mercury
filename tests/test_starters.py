from mercury.skills import SkillLibrary, install_starters


def test_install_preserves_custom_skills(tmp_path):
    library = SkillLibrary(tmp_path / "skills", tmp_path / "history")
    assert install_starters(library) == ["gramps", "lantern-line-dispatch", "mind-reading"]
    path, _ = library.resolve("mind-reading")
    custom = library.root / "custom"
    custom.mkdir()
    path.parent.rename(custom / path.parent.name)
    path, _ = library.resolve("mind-reading")
    path.write_text(path.read_text() + "Local edits")
    assert install_starters(library) == []
    assert path.read_text().endswith("Local edits")

from __future__ import annotations

from lib.config import PROJECT_ROOT, load_profile


def test_local_profile_paths():
    profile = load_profile("local")
    assert profile.name == "local"
    assert profile.data_base_path == (PROJECT_ROOT / "data").resolve()
    assert profile.schemas_base_path == (PROJECT_ROOT / "schemas").resolve()


def test_resolve_data_path():
    profile = load_profile("local")
    resolved = profile.resolve_data_path("input/events/person/sample.jsonl")
    assert resolved.endswith("data/input/events/person/sample.jsonl")


def test_resolve_schema_path():
    profile = load_profile("local")
    resolved = profile.resolve_schema_path("schemas/person.json")
    assert resolved.endswith("schemas/person.json")

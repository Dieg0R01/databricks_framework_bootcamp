from __future__ import annotations

from pathlib import Path

import pytest

from lib.config import PROJECT_ROOT
from lib.schema_validator import SchemaValidationError, load_json_schema, validate_record_schema


def test_valid_record_passes_schema():
    schema = load_json_schema(str(PROJECT_ROOT / "schemas" / "person.json"))
    errors = validate_record_schema({"name": "Fran", "age": 31, "office": "RIO"}, schema)
    assert errors == []


def test_missing_required_field_fails_schema():
    schema = load_json_schema(str(PROJECT_ROOT / "schemas" / "person.json"))
    errors = validate_record_schema({"name": "Miguel"}, schema)
    assert any(error["rule"] == "schemaViolation" for error in errors)


def test_invalid_type_fails_schema():
    schema = load_json_schema(str(PROJECT_ROOT / "schemas" / "person.json"))
    errors = validate_record_schema(
        {"name": "Fran", "age": "thirty-one", "office": "RIO"},
        schema,
    )
    assert any(error["rule"] == "schemaViolation" for error in errors)


def test_missing_schema_path_raises():
    with pytest.raises(SchemaValidationError):
        load_json_schema("/tmp/does-not-exist.json")

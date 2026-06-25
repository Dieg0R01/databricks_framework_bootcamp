"""JSON Schema validation for source records."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import jsonschema
from jsonschema import Draft202012Validator


class SchemaValidationError(Exception):
    """Raised when schema file cannot be loaded."""


def load_json_schema(schema_path: str) -> dict[str, Any]:
    path = Path(schema_path)
    if not path.exists():
        raise SchemaValidationError(f"schemaPath not found: {schema_path}")

    with path.open(encoding="utf-8") as handle:
        try:
            schema = json.load(handle)
        except json.JSONDecodeError as exc:
            raise SchemaValidationError(f"Invalid JSON Schema file: {schema_path}") from exc

    return schema


def validate_record_schema(
    record: dict[str, Any],
    schema: dict[str, Any],
) -> list[dict[str, str]]:
    validator = Draft202012Validator(schema)
    errors: list[dict[str, str]] = []
    for error in sorted(validator.iter_errors(record), key=lambda item: item.path):
        field = ".".join(str(part) for part in error.path) or error.validator_value
        if isinstance(field, list):
            field = str(field)
        errors.append(
            {
                "field": str(field) if field else "root",
                "rule": "schemaViolation",
                "code": error.validator,
                "message": error.message,
            }
        )
    return errors

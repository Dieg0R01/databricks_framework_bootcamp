"""Metadata loading and validation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import jsonschema

from lib.config import PROJECT_ROOT


class MetadataError(Exception):
    """Raised when metadata configuration is invalid."""


def _schema_path() -> Path:
    return PROJECT_ROOT / "schemas" / "metadata-schema.json"


def load_metadata(metadata_path: Path) -> dict[str, Any]:
    if not metadata_path.exists():
        raise MetadataError(f"Metadata file not found: {metadata_path}")

    with metadata_path.open(encoding="utf-8") as handle:
        try:
            metadata = json.load(handle)
        except json.JSONDecodeError as exc:
            raise MetadataError(f"Invalid JSON in metadata file: {metadata_path}") from exc

    schema_file = _schema_path()
    if not schema_file.exists():
        raise MetadataError(f"Metadata schema file not found: {schema_file}")

    with schema_file.open(encoding="utf-8") as handle:
        schema = json.load(handle)

    try:
        jsonschema.validate(instance=metadata, schema=schema)
    except jsonschema.ValidationError as exc:
        raise MetadataError(f"Metadata validation failed: {exc.message}") from exc

    names = [flow["name"] for flow in metadata.get("dataflows", [])]
    if len(names) != len(set(names)):
        raise MetadataError("Duplicate dataflow names in metadata")

    known_types = {"validate_fields", "add_fields"}
    for flow in metadata["dataflows"]:
        for transformation in flow["transformations"]:
            if transformation["type"] not in known_types:
                raise MetadataError(
                    f"Unknown transformation type '{transformation['type']}' "
                    f"in dataflow '{flow['name']}'"
                )

    return metadata


def select_dataflows(metadata: dict[str, Any], dataflow_name: str | None) -> list[dict[str, Any]]:
    flows = metadata["dataflows"]
    if not dataflow_name:
        return flows

    selected = [flow for flow in flows if flow["name"] == dataflow_name]
    if not selected:
        raise MetadataError(f"Dataflow not found: {dataflow_name}")
    return selected

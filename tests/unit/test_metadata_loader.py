from __future__ import annotations

from pathlib import Path

import pytest

from lib.config import PROJECT_ROOT, load_profile
from lib.metadata_loader import MetadataError, load_metadata, select_dataflows


def test_load_valid_metadata():
    metadata = load_metadata(PROJECT_ROOT / "metadata" / "dataflows.json")
    assert len(metadata["dataflows"]) == 2


def test_duplicate_dataflow_names(tmp_path: Path):
    flow = """
            {
              "name": "dup",
              "sources": [{
                "name": "s",
                "path": "input/x",
                "format": "JSON",
                "schemaPath": "schemas/person.json"
              }],
              "transformations": [{
                "name": "validation",
                "type": "validate_fields",
                "params": {
                  "input": "s",
                  "validations": [{"field": "office", "validations": ["notEmpty"]}]
                }
              }],
              "sinks": [{
                "name": "sink",
                "input": "validation_ok",
                "paths": ["output/x"],
                "format": "DELTA",
                "saveMode": "OVERWRITE"
              }]
            }
    """
    metadata_file = tmp_path / "metadata.json"
    metadata_file.write_text(
        f'{{"dataflows": [{flow}, {flow}]}}',
        encoding="utf-8",
    )
    with pytest.raises(MetadataError, match="Duplicate dataflow names"):
        load_metadata(metadata_file)


def test_unknown_transformation_type(tmp_path: Path):
    metadata_file = tmp_path / "metadata.json"
    metadata_file.write_text(
        """
        {
          "dataflows": [{
            "name": "bad",
            "sources": [{
              "name": "s",
              "path": "input/x",
              "format": "JSON",
              "schemaPath": "schemas/person.json"
            }],
            "transformations": [{
              "name": "t",
              "type": "unknown_type",
              "params": {"input": "s", "validations": []}
            }],
            "sinks": [{
              "name": "sink",
              "input": "s",
              "paths": ["output/x"],
              "format": "DELTA",
              "saveMode": "OVERWRITE"
            }]
          }]
        }
        """,
        encoding="utf-8",
    )
    with pytest.raises(MetadataError):
        load_metadata(metadata_file)


def test_select_missing_dataflow():
    metadata = load_metadata(PROJECT_ROOT / "metadata" / "dataflows.json")
    with pytest.raises(MetadataError):
        select_dataflows(metadata, "missing-flow")

from __future__ import annotations

import logging

import pytest

from lib.config import PROJECT_ROOT, load_profile
from lib.metadata_loader import MetadataError, load_metadata
from lib.schema_validator import SchemaValidationError
from lib.transformations import apply_validate_fields


def test_invalid_schema_path_logged_in_metadata_stage(caplog):
    profile = load_profile("local")
    with pytest.raises(MetadataError):
        load_metadata(PROJECT_ROOT / "metadata" / "does-not-exist.json")


def test_schema_path_failure_during_validation(spark, caplog, local_profile):
    caplog.set_level(logging.INFO)
    source = {
        "name": "person_inputs",
        "path": "input/events/person/*.jsonl",
        "format": "JSON",
        "schemaPath": "schemas/missing.json",
    }
    df = spark.read.json(local_profile.resolve_data_path(source["path"]))
    params = {"input": "person_inputs", "validations": []}

    with pytest.raises(SchemaValidationError):
        apply_validate_fields(
            spark,
            df,
            params,
            local_profile,
            "prueba-acceso",
            [source],
        )

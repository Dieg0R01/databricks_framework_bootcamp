"""Transformation handlers registered by metadata type."""

from __future__ import annotations

from typing import Any, Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from lib.config import ExecutionProfile
from lib.field_validators import apply_field_rules
from lib.schema_validator import load_json_schema, validate_record_schema
from lib.tracing import StageTimer, log_stage

VALIDATION_ERROR_SCHEMA = ArrayType(
    StructType(
        [
            StructField("field", StringType(), False),
            StructField("rule", StringType(), False),
            StructField("code", StringType(), False),
            StructField("message", StringType(), False),
        ]
    )
)

FIELD_FUNCTIONS = {
    "current_timestamp": lambda: F.current_timestamp(),
}


def _records_as_dicts(df: DataFrame) -> list[dict[str, Any]]:
    return [row.asDict(recursive=True) for row in df.collect()]


def _dicts_to_dataframe(spark, records: list[dict[str, Any]], schema: StructType | None = None) -> DataFrame:
    if not records:
        return spark.createDataFrame([], schema=schema or StructType([]))
    return spark.createDataFrame(records, schema=schema)


def apply_validate_fields(
    spark,
    df: DataFrame,
    params: dict[str, Any],
    profile: ExecutionProfile,
    dataflow_name: str,
    sources: list[dict[str, Any]],
) -> tuple[DataFrame, DataFrame]:
    timer = StageTimer()
    source_by_name = {source["name"]: source for source in sources}
    input_name = params["input"]
    source = source_by_name.get(input_name)
    if source is None:
        raise ValueError(f"validate_fields input source not found: {input_name}")

    schema_path = profile.resolve_schema_path(source["schemaPath"])
    json_schema = load_json_schema(schema_path)
    validations = params.get("validations", [])

    ok_records: list[dict[str, Any]] = []
    ko_records: list[dict[str, Any]] = []

    for record in _records_as_dicts(df):
        clean_record = {key: value for key, value in record.items() if not key.startswith("_")}
        errors = validate_record_schema(clean_record, json_schema)
        errors.extend(apply_field_rules(clean_record, validations))

        if errors:
            ko_record = dict(clean_record)
            ko_record["validation_errors"] = errors
            ko_records.append(ko_record)
        else:
            ok_records.append(clean_record)

    ok_df = _dicts_to_dataframe(spark, ok_records)
    ko_df = _dicts_to_dataframe(spark, ko_records)

    log_stage(
        dataflow_name,
        "validate",
        "validation completed",
        records_in=len(ok_records) + len(ko_records),
        records_ok=len(ok_records),
        records_ko=len(ko_records),
        duration_ms=timer.elapsed_ms(),
    )
    return ok_df, ko_df


def apply_add_fields(
    spark,
    df: DataFrame,
    params: dict[str, Any],
    profile: ExecutionProfile,
    dataflow_name: str,
    sources: list[dict[str, Any]],
) -> DataFrame:
    timer = StageTimer()
    result = df
    for field_spec in params.get("addFields", []):
        function_name = field_spec["function"]
        column_builder = FIELD_FUNCTIONS.get(function_name)
        if column_builder is None:
            raise ValueError(f"Unknown add_fields function: {function_name}")
        result = result.withColumn(field_spec["name"], column_builder())

    log_stage(
        dataflow_name,
        "transform",
        "fields added",
        records_in=result.count(),
        duration_ms=timer.elapsed_ms(),
    )
    return result


TransformationHandler = Callable[..., Any]

TRANSFORMATION_HANDLERS: dict[str, TransformationHandler] = {
    "validate_fields": apply_validate_fields,
    "add_fields": apply_add_fields,
}

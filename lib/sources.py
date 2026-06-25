"""Source readers for metadata-driven dataflows."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession

from lib.config import ExecutionProfile
from lib.tracing import StageTimer, log_stage


def read_source(
    spark: SparkSession,
    source: dict[str, Any],
    profile: ExecutionProfile,
    dataflow_name: str,
) -> DataFrame:
    timer = StageTimer()
    resolved_path = profile.resolve_data_path(source["path"])
    source_format = source["format"].upper()

    if source_format != "JSON":
        raise ValueError(f"Unsupported source format: {source['format']}")

    df = spark.read.json(resolved_path)
    log_stage(
        dataflow_name,
        "read",
        "source loaded",
        source=source["name"],
        path=resolved_path,
        records_in=df.count(),
        duration_ms=timer.elapsed_ms(),
    )
    return df

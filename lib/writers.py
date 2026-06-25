"""Delta sink writers."""

from __future__ import annotations

import os
from typing import Any

from pyspark.sql import DataFrame

from lib.config import ExecutionProfile
from lib.tracing import StageTimer, log_stage


def _prepare_dataframe(df: DataFrame, write_options: dict[str, Any] | None) -> DataFrame:
    if not write_options:
        return df

    repartition = write_options.get("repartition")
    coalesce = write_options.get("coalesce")

    if repartition is not None and coalesce is not None:
        raise ValueError("Cannot use repartition and coalesce together")

    if repartition is not None:
        return df.repartition(int(repartition))
    if coalesce is not None:
        return df.coalesce(int(coalesce))
    return df


def write_sink(
    df: DataFrame,
    sink: dict[str, Any],
    profile: ExecutionProfile,
    dataflow_name: str,
) -> list[str]:
    timer = StageTimer()
    written_paths: list[str] = []

    prepared = _prepare_dataframe(df, sink.get("writeOptions"))
    save_mode = sink.get("saveMode", "OVERWRITE")

    for relative_path in sink["paths"]:
        resolved_path = profile.resolve_data_path(relative_path)
        if profile.name == "local":
            os.makedirs(os.path.dirname(resolved_path) or resolved_path, exist_ok=True)

        (
            prepared.write.format("delta")
            .mode(save_mode)
            .save(resolved_path)
        )
        written_paths.append(resolved_path)

    log_stage(
        dataflow_name,
        "sink",
        "sink written",
        sink=sink["name"],
        records_in=df.count(),
        sink_paths=written_paths,
        duration_ms=timer.elapsed_ms(),
    )
    return written_paths

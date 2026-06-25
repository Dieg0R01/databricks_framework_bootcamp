"""Metadata-driven dataflow orchestration."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession

from lib.config import ExecutionProfile
from lib.metadata_loader import MetadataError
from lib.sources import read_source
from lib.tracing import ProcessMetrics, StageTimer, log_summary, log_stage
from lib.transformations import TRANSFORMATION_HANDLERS
from lib.writers import write_sink


class DataflowExecutionError(Exception):
    """Raised when Spark execution fails."""


class DataflowEngine:
    def __init__(self, spark: SparkSession, profile: ExecutionProfile) -> None:
        self.spark = spark
        self.profile = profile
        self._cached_frames: list[DataFrame] = []

    def run_dataflows(self, dataflows: list[dict[str, Any]]) -> list[ProcessMetrics]:
        metrics: list[ProcessMetrics] = []
        for dataflow in dataflows:
            metrics.append(self._run_single_dataflow(dataflow))
        return metrics

    def _run_single_dataflow(self, dataflow: dict[str, Any]) -> ProcessMetrics:
        dataflow_name = dataflow["name"]
        timer = StageTimer()
        metrics = ProcessMetrics(dataflow=dataflow_name, profile=self.profile.name)
        logical_outputs: dict[str, DataFrame] = {}

        try:
            for source in dataflow["sources"]:
                logical_outputs[source["name"]] = read_source(
                    self.spark,
                    source,
                    self.profile,
                    dataflow_name,
                )

            metrics.records_in = sum(
                read_source_df.count()
                for name, read_source_df in logical_outputs.items()
                if name in {source["name"] for source in dataflow["sources"]}
            )

            for transformation in dataflow["transformations"]:
                handler = TRANSFORMATION_HANDLERS.get(transformation["type"])
                if handler is None:
                    raise MetadataError(
                        f"Unknown transformation type: {transformation['type']}"
                    )

                params = transformation["params"]
                input_ref = params.get("input")
                input_names = input_ref if isinstance(input_ref, list) else [input_ref]

                if transformation["type"] == "validate_fields":
                    input_df = logical_outputs[input_names[0]]
                    ok_df, ko_df = handler(
                        self.spark,
                        input_df,
                        params,
                        self.profile,
                        dataflow_name,
                        dataflow["sources"],
                    )
                    logical_outputs["validation_ok"] = ok_df
                    logical_outputs["validation_ko"] = ko_df
                    metrics.records_ok = ok_df.count()
                    metrics.records_ko = ko_df.count()

                    performance = dataflow.get("performance", {})
                    if performance.get("cacheAfterValidation"):
                        ok_df.cache()
                        ko_df.cache()
                        self._cached_frames.extend([ok_df, ko_df])
                else:
                    for name in input_names:
                        logical_outputs[transformation["name"]] = handler(
                            self.spark,
                            logical_outputs[name],
                            params,
                            self.profile,
                            dataflow_name,
                            dataflow["sources"],
                        )

            for sink in dataflow["sinks"]:
                input_df = logical_outputs[sink["input"]]
                paths = write_sink(input_df, sink, self.profile, dataflow_name)
                metrics.sink_paths.extend(paths)

            performance = dataflow.get("performance", {})
            if performance.get("unpersistAfterSink", True):
                for frame in self._cached_frames:
                    frame.unpersist()
                self._cached_frames.clear()

        except MetadataError:
            raise
        except Exception as exc:
            raise DataflowExecutionError(
                f"Execution failed for dataflow '{dataflow_name}': {exc}"
            ) from exc

        metrics.duration_ms = timer.elapsed_ms()
        log_summary(metrics)
        return metrics

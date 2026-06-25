"""Structured logging and process metrics."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass, field
from typing import Any


logger = logging.getLogger("metadata_ingestion")


def configure_logging(level: int = logging.INFO) -> None:
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
    logger.setLevel(level)


@dataclass
class ProcessMetrics:
    dataflow: str
    profile: str
    records_in: int = 0
    records_ok: int = 0
    records_ko: int = 0
    duration_ms: int = 0
    sink_paths: list[str] = field(default_factory=list)
    stages: list[dict[str, Any]] = field(default_factory=list)
    scenario: str | None = None

    def add_stage(
        self,
        stage: str,
        records_in: int,
        duration_ms: int,
        extra: dict[str, Any] | None = None,
    ) -> None:
        payload = {
            "stage": stage,
            "records_in": records_in,
            "duration_ms": duration_ms,
        }
        if extra:
            payload.update(extra)
        self.stages.append(payload)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


class StageTimer:
    def __init__(self) -> None:
        self._start = time.perf_counter()

    def elapsed_ms(self) -> int:
        return int((time.perf_counter() - self._start) * 1000)


def log_stage(
    dataflow: str,
    stage: str,
    message: str,
    **fields: Any,
) -> None:
    parts = [f"[dataflow={dataflow}]", f"[stage={stage}]", message]
    for key, value in fields.items():
        parts.append(f"{key}={value}")
    logger.info(" ".join(parts))


def log_summary(metrics: ProcessMetrics) -> None:
    log_stage(
        metrics.dataflow,
        "summary",
        "dataflow completed",
        profile=metrics.profile,
        records_in=metrics.records_in,
        records_ok=metrics.records_ok,
        records_ko=metrics.records_ko,
        duration_ms=metrics.duration_ms,
        sink_paths=metrics.sink_paths,
    )

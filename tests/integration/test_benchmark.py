from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

try:
    from lib.config import load_profile
    from lib.spark_session import build_spark_session

    _profile = load_profile("local")
    _probe = build_spark_session(_profile)
    _probe.stop()
    SPARK_AVAILABLE = True
except Exception:
    SPARK_AVAILABLE = False

pytestmark = pytest.mark.skipif(not SPARK_AVAILABLE, reason="Spark session unavailable")

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


def test_benchmark_runner_produces_metrics(tmp_path):
    small_volume = 200
    subprocess.run(
        [
            sys.executable,
            str(PROJECT_ROOT / "scripts" / "generate_faker_data.py"),
            "--records",
            str(small_volume),
            "--seed",
            "42",
            "--output",
            str(PROJECT_ROOT / "data" / "input" / "benchmark" / f"person_{small_volume}.jsonl"),
        ],
        check=True,
        cwd=str(PROJECT_ROOT),
    )

    subprocess.run(
        [
            sys.executable,
            str(PROJECT_ROOT / "scripts" / "run_benchmark.py"),
            "--profile",
            "local",
            "--volumes",
            str(small_volume),
        ],
        check=True,
        cwd=str(PROJECT_ROOT),
    )

    metrics_dir = PROJECT_ROOT / "data" / "output" / "benchmark" / "metrics"
    metric_files = list(metrics_dir.glob("scenario_*.json"))
    assert len(metric_files) >= 2

    for metric_file in metric_files:
        payload = json.loads(metric_file.read_text(encoding="utf-8"))
        assert "throughput_rps" in payload
        assert payload["records_in"] == small_volume

    report = PROJECT_ROOT / "docs" / "benchmark-report.md"
    assert report.exists()
    assert "Configuración óptima" in report.read_text(encoding="utf-8")

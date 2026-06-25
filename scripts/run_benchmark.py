#!/usr/bin/env python3
"""Run benchmark scenarios and write metrics/report."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from lib.config import load_profile
from lib.dataflow_engine import DataflowEngine
from lib.metadata_loader import load_metadata, select_dataflows
from lib.spark_session import build_spark_session


def _run_scenario(profile_name: str, volume: int, cache: bool, repartition: int | None) -> dict:
    profile = load_profile(profile_name)
    metadata_path = profile.metadata_path
    metadata = load_metadata(metadata_path)
    dataflows = select_dataflows(metadata, "benchmark-person")

    for flow in dataflows:
        flow["performance"] = {
            "cacheAfterValidation": cache,
            "unpersistAfterSink": True,
        }
        for sink in flow["sinks"]:
            sink["writeOptions"] = {"repartition": repartition} if repartition else {}

        for source in flow["sources"]:
            source["path"] = f"input/benchmark/person_{volume}.jsonl"

    spark = build_spark_session(profile)
    started = time.perf_counter()
    try:
        metrics = DataflowEngine(spark, profile).run_dataflows(dataflows)
    finally:
        spark.stop()

    duration_s = time.perf_counter() - started
    result = metrics[0].to_dict()
    result["scenario"] = {
        "volume": volume,
        "profile": profile_name,
        "cacheAfterValidation": cache,
        "repartition": repartition,
    }
    result["duration_s"] = round(duration_s, 3)
    result["throughput_rps"] = round(
        result["records_in"] / duration_s if duration_s > 0 else 0,
        2,
    )
    return result


def _write_report(results: list[dict], report_path: Path) -> None:
    lines = [
        "# Benchmark Report",
        "",
        "| Scenario | Volume | Profile | Cache | Repartition | Duration (s) | Throughput (rps) | OK | KO |",
        "|----------|--------|---------|-------|-------------|--------------|------------------|----|----|",
    ]
    for item in results:
        scenario = item["scenario"]
        lines.append(
            f"| {scenario['volume']}-{scenario['cacheAfterValidation']}-{scenario['repartition']} "
            f"| {scenario['volume']} | {scenario['profile']} | {scenario['cacheAfterValidation']} "
            f"| {scenario['repartition'] or '-'} | {item['duration_s']} | {item['throughput_rps']} "
            f"| {item['records_ok']} | {item['records_ko']} |"
        )

    best = max(results, key=lambda row: row["throughput_rps"])
    lines.extend(
        [
            "",
            "## Configuración óptima",
            "",
            (
                f"Escenario recomendado: volumen {best['scenario']['volume']}, "
                f"cache={best['scenario']['cacheAfterValidation']}, "
                f"repartition={best['scenario']['repartition'] or 'default'} "
                f"(throughput {best['throughput_rps']} rps)."
            ),
        ]
    )
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run benchmark scenarios")
    parser.add_argument("--profile", default="local", choices=["local", "databricks"])
    parser.add_argument("--volumes", type=int, default=50000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    input_file = PROJECT_ROOT / "data" / "input" / "benchmark" / f"person_{args.volumes}.jsonl"
    if not input_file.exists():
        subprocess.run(
            [
                sys.executable,
                str(PROJECT_ROOT / "scripts" / "generate_faker_data.py"),
                "--records",
                str(args.volumes),
                "--seed",
                str(args.seed),
            ],
            check=True,
        )

    scenarios = [
        {"cache": False, "repartition": None},
        {"cache": True, "repartition": 8},
    ]

    metrics_dir = PROJECT_ROOT / "data" / "output" / "benchmark" / "metrics"
    if metrics_dir.exists():
        shutil.rmtree(metrics_dir)
    metrics_dir.mkdir(parents=True, exist_ok=True)

    results: list[dict] = []
    for index, scenario in enumerate(scenarios, start=1):
        result = _run_scenario(args.profile, args.volumes, scenario["cache"], scenario["repartition"])
        metric_file = metrics_dir / f"scenario_{index}.json"
        metric_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
        results.append(result)

    _write_report(results, PROJECT_ROOT / "docs" / "benchmark-report.md")
    print(f"Benchmark completed with {len(results)} scenarios")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

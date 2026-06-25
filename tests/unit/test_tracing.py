from __future__ import annotations

import json

from lib.tracing import ProcessMetrics


def test_process_metrics_to_json():
    metrics = ProcessMetrics(
        dataflow="prueba-acceso",
        profile="local",
        records_in=3,
        records_ok=1,
        records_ko=2,
        duration_ms=120,
        sink_paths=["/tmp/ok", "/tmp/ko"],
    )
    metrics.add_stage("read", 3, 10)
    payload = json.loads(metrics.to_json())
    assert payload["records_in"] == 3
    assert payload["sink_paths"] == ["/tmp/ok", "/tmp/ko"]
    assert payload["stages"][0]["stage"] == "read"

from __future__ import annotations

import shutil
from pathlib import Path

from lib.config import PROJECT_ROOT, load_profile
from lib.dataflow_engine import DataflowEngine
from lib.metadata_loader import load_metadata, select_dataflows


def test_prueba_acceso_writes_delta_sinks(spark):
    output_root = PROJECT_ROOT / "data" / "output"
    if output_root.exists():
        shutil.rmtree(output_root)

    profile = load_profile("local")
    metadata = load_metadata(profile.metadata_path)
    dataflows = select_dataflows(metadata, "prueba-acceso")

    engine = DataflowEngine(spark, profile)
    metrics = engine.run_dataflows(dataflows)

    assert metrics[0].records_in == 3
    ok_path = profile.resolve_data_path("output/events/person")
    ko_path = profile.resolve_data_path("output/discards/person")
    assert Path(ok_path).exists()
    assert Path(ko_path).exists()

    ok_count = spark.read.format("delta").load(ok_path).count()
    ko_count = spark.read.format("delta").load(ko_path).count()
    assert ok_count == 1
    assert ko_count == 2

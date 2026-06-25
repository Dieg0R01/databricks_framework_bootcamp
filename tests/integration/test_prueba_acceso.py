from __future__ import annotations

import shutil

from lib.config import PROJECT_ROOT, load_profile
from lib.dataflow_engine import DataflowEngine
from lib.metadata_loader import load_metadata, select_dataflows


def test_enunciado_ok_ko_split(spark):
    output_root = PROJECT_ROOT / "data" / "output"
    if output_root.exists():
        shutil.rmtree(output_root)

    profile = load_profile("local")
    metadata = load_metadata(profile.metadata_path)
    dataflows = select_dataflows(metadata, "prueba-acceso")
    metrics = DataflowEngine(spark, profile).run_dataflows(dataflows)

    assert metrics[0].records_ok == 1
    assert metrics[0].records_ko == 2

    ok_path = profile.resolve_data_path("output/events/person")
    ko_path = profile.resolve_data_path("output/discards/person")

    ok_rows = spark.read.format("delta").load(ok_path).collect()
    ko_rows = spark.read.format("delta").load(ko_path).collect()

    assert ok_rows[0]["name"] == "Fran"
    assert ok_rows[0]["dt"] is not None

    ko_by_name = {row["name"]: row for row in ko_rows}
    assert "validation_errors" in ko_by_name["Xabier"].asDict()
    assert "validation_errors" in ko_by_name["Miguel"].asDict()
    assert ko_by_name["Xabier"]["dt"] is not None
    assert ko_by_name["Miguel"]["dt"] is not None

    xabier_errors = ko_by_name["Xabier"]["validation_errors"]
    miguel_errors = ko_by_name["Miguel"]["validation_errors"]
    assert any(error.rule == "notEmpty" for error in xabier_errors)
    assert any(error.rule == "notNull" for error in miguel_errors)

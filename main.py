#!/usr/bin/env python3
"""Punto de entrada del framework de ingesta dirigido por metadatos.

Este script SOLO procesa archivos existentes. NO genera archivos.
Para generar archivos usa: python generate_data.py --records N

Ejecucion tipica:
    python main.py                                # usa data/input/sample.jsonl (default)
    python main.py --input data/input/sample_1000.jsonl
    python main.py --input /Volumes/dev/prueba_tecnica/input_files/sample_1000000.jsonl
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession

from engine import run_dataflow

# Detectar si estamos en Databricks o en local
try:
    PROJECT_ROOT = Path(__file__).resolve().parent
except NameError:
    # En Databricks, __file__ no existe. Usar el directorio actual del workspace.
    import os
    PROJECT_ROOT = Path(os.getcwd())

METADATA_PATH = PROJECT_ROOT / "dataflows.json"
DEFAULT_SAMPLE = PROJECT_ROOT / "data" / "input" / "sample.jsonl"

# Paquete Delta para ejecucion local. En Databricks Delta es nativo y esto se
# ignora, por lo que el mismo codigo sirve en ambos entornos.
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Framework de ingesta dirigido por metadatos (PySpark)"
    )
    parser.add_argument(
        "--input",
        type=str,
        default=None,
        help="Ruta al archivo JSONL de entrada (default: data/input/sample.jsonl)",
    )
    return parser


def resolve_input_path(input_arg: str | None) -> Path:
    """Resuelve la ruta del archivo de entrada.
    
    Si no se especifica --input, usa el sample.jsonl por defecto.
    El archivo DEBE existir, si no existe el script falla.
    """
    if input_arg is None:
        path = DEFAULT_SAMPLE
    else:
        path = Path(input_arg)
        # Si es relativa, hacerla relativa a PROJECT_ROOT
        if not path.is_absolute():
            path = PROJECT_ROOT / path

    if not path.exists():
        raise FileNotFoundError(
            f"❌ El archivo de entrada no existe: {path}\n"
            f"   Para generar archivos usa: python generate_data.py --records N"
        )

    return path


def build_spark_session() -> tuple[SparkSession, bool]:
    """Crea (o reutiliza) una SparkSession con Delta habilitado.

    Devuelve la sesion y un booleano que indica si la hemos creado nosotros.
    En Databricks usa DatabricksSession con serverless. En local construimos 
    una sesion tradicional con el paquete y las extensiones de Delta Lake.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active, False

    # Detectar si estamos en Databricks
    try:
        from databricks.connect import DatabricksSession
        # En Databricks, usar DatabricksSession con serverless
        spark = DatabricksSession.builder.serverless(True).getOrCreate()
        return spark, False
    except ImportError:
        # En local, crear sesión tradicional
        spark = (
            SparkSession.builder.appName("prueba-tecnica-casera")
            .master("local[*]")
            .config("spark.jars.packages", DELTA_PACKAGE)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .getOrCreate()
        )
        return spark, True


def load_dataflow(input_path: Path) -> dict:
    """Carga el metadata y fija la ruta de entrada elegida en la primera source."""
    with METADATA_PATH.open(encoding="utf-8") as handle:
        metadata = json.load(handle)

    dataflow = metadata["dataflows"][0]
    # Inyectamos el fichero resuelto para que el motor lea exactamente el que
    # ha especificado el usuario.
    dataflow["sources"][0]["path"] = str(input_path)
    return dataflow


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    # Resolver ruta de entrada (debe existir)
    input_path = resolve_input_path(args.input)
    print(f"[input] procesando {input_path}")

    dataflow = load_dataflow(input_path)

    spark, created_here = build_spark_session()
    try:
        run_dataflow(spark, dataflow)
    finally:
        # Solo detenemos la sesion si la hemos creado nosotros (ejecucion local).
        # En Databricks reutilizamos la sesion del cluster y no la paramos.
        if created_here:
            spark.stop()
    return 0


if __name__ == "__main__":
    # Configuración para Run File: usa el archivo por defecto o especifica uno relativo
    # main([])  # usa sample.jsonl por defecto
    # main(["--input", "data/input/sample_1000.jsonl"])  # ruta relativa al proyecto
    main(["--input", "/Volumes/dev/prueba_tecnica/input_files/sample_10000000.jsonl"])  # ruta UC Volume

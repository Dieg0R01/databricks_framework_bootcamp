#!/usr/bin/env python3
"""CLI entrypoint for metadata-driven ingestion framework."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

from lib.config import load_profile
from lib.dataflow_engine import DataflowEngine, DataflowExecutionError
from lib.metadata_loader import MetadataError, load_metadata, select_dataflows
from lib.spark_session import build_spark_session
from lib.tracing import configure_logging


def build_parser() -> argparse.ArgumentParser:
    """
    Crea y configura un parser de argumentos de línea de comandos para la herramienta principal.

    Este parser permite al usuario especificar:
      --metadata:     Ruta al archivo JSON de metadatos (opcional; si no se indica, se usa la ruta definida en el perfil de ejecución).
      --profile:      Perfil de ejecución ('local' por defecto o 'databricks'), determina la configuración de entorno.
      --dataflow:     Nombre concreto de un dataflow a ejecutar, si se desea lanzar solo uno.
      --conf:         Ruta a un archivo INI de configuración del perfil, opcional (por ejemplo para cargar ajustes avanzados).

    Devuelve:
        argparse.ArgumentParser: El parser listo para procesar los argumentos CLI.
    """
    parser = argparse.ArgumentParser(description="Metadata-driven PySpark ingestion framework")
    parser.add_argument(
        "--metadata",
        default=None,
        help="Path to metadata JSON (default: profile metadata_path)",
    )
    parser.add_argument(
        "--profile",
        default="local",
        choices=["local", "databricks"],
        help="Execution profile",
    )
    parser.add_argument(
        "--dataflow",
        default=None,
        help="Run a single dataflow by name",
    )
    parser.add_argument(
        "--conf",
        default=None,
        help="Optional INI profile config path",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)

    try:
        conf_path = Path(args.conf) if args.conf else None
        profile = load_profile(args.profile, conf_path)
        metadata_path = Path(args.metadata) if args.metadata else profile.metadata_path
        metadata = load_metadata(metadata_path)
        dataflows = select_dataflows(metadata, args.dataflow)
    except MetadataError as exc:
        print(f"METADATA_ERROR: {exc}", file=sys.stderr)
        if "not found" in str(exc).lower() and args.dataflow:
            return 3
        return 1
    except (FileNotFoundError, ValueError) as exc:
        print(f"CONFIG_ERROR: {exc}", file=sys.stderr)
        return 1

    spark = None
    try:
        spark = build_spark_session(profile)
        engine = DataflowEngine(spark, profile)
        engine.run_dataflows(dataflows)
        return 0
    except DataflowExecutionError as exc:
        print(f"EXECUTION_ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())

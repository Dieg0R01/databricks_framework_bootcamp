#!/usr/bin/env python3
"""Script independiente para generar ficheros JSONL sinteticos con Faker.

Este script NO esta ligado al engine de ingesta. Solo genera archivos que
luego pueden ser procesados por main.py.

Uso:
    python generate_data.py --records 1000                    # genera sample_1000.jsonl
    python generate_data.py --records 1000 --seed 42          # con semilla especifica
    python generate_data.py --records 1000 --output custom.jsonl  # nombre personalizado
    python generate_data.py --records 5000 --volume           # genera en UC Volume

El archivo se genera en:
  - Sin --volume: /Workspace/.../data/input/sample_{N}.jsonl (workspace)
  - Con --volume: /Volumes/dev/prueba_tecnica/input_files/sample_{N}.jsonl (UC Volume)

Si ya existe, se sobrescribe sin preguntar (para regenerar usa la misma llamada).
"""

from __future__ import annotations

import argparse
from pathlib import Path

from faker_gen import write_person_jsonl


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generador de archivos JSONL sinteticos con Faker"
    )
    parser.add_argument(
        "--records",
        type=int,
        required=True,
        help="Numero de registros a generar",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Semilla para reproducibilidad (default: 42)",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Nombre del archivo de salida (default: sample_{records}.jsonl)",
    )
    parser.add_argument(
        "--volume",
        action="store_true",
        help="Generar en UC Volume en lugar de workspace",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    # Determinar directorio base
    if args.volume:
        base_dir = Path("/Volumes/dev/prueba_tecnica/input_files")
        if not base_dir.exists():
            print(f"❌ ERROR: El UC Volume no existe: {base_dir}")
            print("   Ejecuta primero: spark.sql('CREATE VOLUME IF NOT EXISTS dev.prueba_tecnica.input_files')")
            return 1
    else:
        # Detectar directorio actual
        try:
            from pathlib import Path as P
            project_root = P(__file__).resolve().parent
        except NameError:
            import os
            project_root = Path(os.getcwd())
        base_dir = project_root / "data" / "input"

    # Determinar nombre del archivo
    if args.output:
        filename = args.output
    else:
        filename = f"sample_{args.records}.jsonl"

    output_path = base_dir / filename

    # Generar archivo
    print(f"🔄 Generando {args.records:,} registros...")
    print(f"   Seed: {args.seed}")
    print(f"   Destino: {output_path}")

    write_person_jsonl(args.records, args.seed, output_path)

    print(f"✅ Archivo generado exitosamente")
    print(f"   Tamaño: {output_path.stat().st_size:,} bytes")
    print(f"\n📋 Para procesar este archivo ejecuta:")
    print(f"   python main.py --input {output_path}")

    return 0


if __name__ == "__main__":
    import sys
    sys.exit(main())
    # sys.exit(main(["--records", "10000000", "--volume"]))

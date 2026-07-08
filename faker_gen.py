"""Generacion de ficheros JSONL sinteticos con Faker.

Este modulo concentra TODA la logica de datos sinteticos para que la puedan
reutilizar tanto `main.py` (generacion bajo demanda al pasar --records) como
`generate_data.py` (script independiente).

Convencion de ficheros:
  - data/input/sample.jsonl        -> ejemplo fijo del enunciado (3 registros).
  - data/input/sample_{N}.jsonl    -> fichero sintetico de N registros.
"""

from __future__ import annotations

import json
import random
from pathlib import Path

from faker import Faker

# Raiz del proyecto: la carpeta que contiene este fichero.
try:
    PROJECT_ROOT = Path(__file__).resolve().parent
except NameError:
    # En Databricks, __file__ no existe. Usar el directorio actual del workspace.
    import os
    PROJECT_ROOT = Path(os.getcwd())

# Carpeta base de entrada. Se centraliza aqui para poder cambiarla facilmente
# (por ejemplo, a una ruta de DBFS/Volumes al exportar a Databricks).
INPUT_DIR = PROJECT_ROOT / "data" / "input"

# Oficinas de ejemplo. Incluimos "" a proposito para generar registros que
# fallen la validacion notEmpty y asi tener casos KO realistas.
OFFICES = ["RIO", "MAD", "BCN", ""]


def sized_input_path(records: int) -> Path:
    """Devuelve la ruta del fichero sintetico para N registros."""
    return INPUT_DIR / f"sample_{records}.jsonl"


def generate_person_record(faker: Faker, index: int) -> dict:
    """Genera un solo registro de persona pseudoaleatorio.

    Introducimos a proposito valores invalidos (office vacio y age ausente)
    para que existan registros OK y KO.
    """
    record = {
        "name": faker.name(),
        "office": random.choice(OFFICES),
    }
    # Aproximadamente 1 de cada 17 registros no tendra 'age' (caso KO).
    if index % 17 != 0:
        record["age"] = random.randint(18, 65)
    return record


def write_person_jsonl(records: int, seed: int, output_path: Path) -> Path:
    """Escribe N registros sinteticos en formato JSONL con streaming.

    STREAMING: Genera y escribe cada registro inmediatamente sin acumular
    en memoria. Esto permite generar millones de registros sin consumir
    RAM proporcional al volumen (O(1) en lugar de O(n)).
    """
    # Inicializar generador con semilla
    faker = Faker()
    Faker.seed(seed)
    random.seed(seed)

    # Crear directorio si no existe
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # Escritura streaming: generar y escribir uno a uno
    with output_path.open("w", encoding="utf-8") as handle:
        for index in range(records):
            record = generate_person_record(faker, index)
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")

            # Progress cada 100k registros (opcional, solo para debug)
            if records >= 100000 and (index + 1) % 100000 == 0:
                print(f"  Generados: {index+1:,} / {records:,} ({(index+1)/records*100:.1f}%)")

    return output_path

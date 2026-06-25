# Framework de Ingesta Metadata-Driven (Prueba Técnica DE)

Framework PySpark dirigido por metadatos JSON: validación de esquema y campos, bifurcación OK/KO, sinks Delta y benchmarks con datos Faker.

Ubicación en el repo: `diego.ribes/prueba_tecnica/`

## Requisitos

- Python **3.10–3.12** (PySpark 3.5; evitar 3.13 en local)
- Java 8/11/17
- Dependencias: `pip install -r requirements.txt`

## Estructura

```text
diego.ribes/prueba_tecnica/
├── main.py              # CLI
├── conf/                # perfiles local / databricks
├── metadata/            # dataflows.json
├── schemas/             # JSON Schema (person, metadata)
├── lib/                 # motor metadata-driven
├── scripts/             # Faker + benchmark
├── tests/               # unit + integration
└── data/                # input/output
```

## Comandos

| Comando | Descripción |
|---------|-------------|
| `python main.py --profile local --dataflow prueba-acceso` | Caso del enunciado |
| `python main.py --profile local` | Ejecuta los 2 dataflows |
| `python scripts/generate_faker_data.py --records 50000 --seed 42` | Datos sintéticos |
| `python scripts/run_benchmark.py --profile local --volumes 50000` | Benchmark local |
| `pytest tests/ -v` | Suite de tests |

## Perfiles de ejecución

- **local**: Spark `local[*]`, rutas bajo `data/`
- **databricks**: mismo `main.py` con `--profile databricks`; subir carpeta a DBFS/Repos y ajustar `conf/databricks.conf`

Guía completa: [specs/001-metadata-ingestion-framework/quickstart.md](../../specs/001-metadata-ingestion-framework/quickstart.md)

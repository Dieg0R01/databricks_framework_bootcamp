"""Motor de ejecucion dirigido por metadatos.

La idea central del enunciado: el comportamiento NO esta hardcodeado, sino que
se lee de `dataflows.json` y se ejecuta dinamicamente. Este motor:

  1. Lee las fuentes declaradas (sources).
  2. Aplica las transformaciones en orden (transformations).
  3. Escribe los resultados (sinks) en formato Delta.

Cada transformacion produce uno o varios DataFrames "logicos" que se guardan en
un diccionario por nombre, de modo que una transformacion puede consumir la
salida de otra referenciandola por su nombre (input).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import (
    ArrayType,
    LongType,
    StringType,
    StructField,
    StructType,
)
import pandas as pd

from validators import validate_record

try:
    PROJECT_ROOT = Path(__file__).resolve().parent
except NameError:
    # En Databricks, __file__ no existe. Usar el directorio actual del workspace.
    import os
    PROJECT_ROOT = Path(os.getcwd())

# Esquema de los registros de persona de entrada. Lo declaramos de forma
# explicita para que 'age' sea siempre una columna (nullable) aunque falte en
# algunos JSON, y para que la separacion OK/KO sea estable.
PERSON_SCHEMA = StructType(
    [
        StructField("name", StringType(), True),
        StructField("office", StringType(), True),
        StructField("age", LongType(), True),
    ]
)

# Esquema del array de errores por campo (columna 'arraycoderrorbyfield').
ERROR_SCHEMA = ArrayType(
    StructType(
        [
            StructField("field", StringType(), False),
            StructField("code", StringType(), False),
        ]
    )
)

# Funciones disponibles para add_fields. El metadata elige cual usar por nombre.
FIELD_FUNCTIONS = {
    "current_timestamp": F.current_timestamp,
}


def _resolve_path(path: str) -> str:
    """Convierte rutas relativas del metadata en absolutas (respecto al proyecto).

    Asi el pipeline funciona igual sin importar desde donde se lance. Las rutas
    absolutas (p.ej. /Volumes/... en Databricks) o con esquemas (dbfs:, s3:, etc.)
    se respetan tal cual.
    """
    # Si tiene un esquema (dbfs:, s3:, etc.), devolverla tal cual
    if ":" in path and not path.startswith("/"):
        return path
    
    candidate = Path(path)
    if candidate.is_absolute():
        return str(candidate)
    return str(PROJECT_ROOT / candidate)


def _read_source(spark: SparkSession, source: dict[str, Any]) -> DataFrame:
    """Lee una fuente declarada en el metadata. De momento solo JSON/JSONL.
    
    OPTIMIZACIONES FASE 0:
    - Repartition estratégico para distribución uniforme
    - Cache para reutilización (count + transformaciones)
    """
    source_format = source["format"].upper()
    if source_format != "JSON":
        raise ValueError(f"Formato de origen no soportado: {source['format']}")

    path = _resolve_path(source["path"])
    df = spark.read.schema(PERSON_SCHEMA).json(path)
    
    # Repartition para distribución óptima en workers
    df = df.repartition(200)
    
    # Cache para reutilización (count + validaciones)
    # NOTA: cache() no funciona en Serverless, pero sí en clusters tradicionales
    # Para Serverless, Spark gestiona cache automáticamente
    try:
        return df.cache()
    except Exception:
        # Si falla cache (Serverless), devolver sin cache
        return df


def _create_validation_udf(validations):
    """Factory para crear Pandas UDF con validaciones.
    
    OPTIMIZACIONES FASE 0:
    - Pandas UDF (10-100x más rápido que UDF estándar)
    - Se crea una vez, no dentro de loops
    - Procesa batches vectorizados
    """
    @pandas_udf(ERROR_SCHEMA)
    def validate_pandas_udf(
        names: pd.Series, 
        offices: pd.Series, 
        ages: pd.Series
    ) -> pd.Series:
        """Procesa batches de registros de manera vectorizada."""
        def validate_row(name, office, age):
            record = {
                "name": name if pd.notna(name) else None,
                "office": office if pd.notna(office) else None,
                "age": int(age) if pd.notna(age) else None
            }
            return validate_record(record, validations)
        
        # Procesar batch completo (más eficiente que uno por uno)
        return pd.Series([
            validate_row(name, office, age)
            for name, office, age in zip(names, offices, ages)
        ])
    
    return validate_pandas_udf


def _apply_validate_fields(
    spark: SparkSession,
    frames: dict[str, DataFrame],
    params: dict[str, Any],
) -> None:
    """Separa el DataFrame de entrada en validation_ok / validation_ko.

    OPTIMIZACIONES FASE 0:
    - Usa Pandas UDF para validación vectorizada y distribuida
    - Evita collect() que trae todo al driver
    - Los registros sin errores van a 'validation_ok'
    - Los que fallan van a 'validation_ko' con arraycoderrorbyfield
    """
    input_df = frames[params["input"]]
    validations = params["validations"]

    # Crear Pandas UDF una sola vez (no dentro del loop)
    validate_udf = _create_validation_udf(validations)

    # Aplicar validación distribuida
    df_with_errors = input_df.withColumn(
        "_errors", 
        validate_udf(F.col("name"), F.col("office"), F.col("age"))
    )

    # Separar OK (sin errores) y KO (con errores)
    frames["validation_ok"] = df_with_errors.filter(
        F.size(F.col("_errors")) == 0
    ).drop("_errors")

    frames["validation_ko"] = df_with_errors.filter(
        F.size(F.col("_errors")) > 0
    ).withColumnRenamed("_errors", "arraycoderrorbyfield")


def _apply_add_fields(
    frames: dict[str, DataFrame],
    name: str,
    params: dict[str, Any],
) -> None:
    """Añade columnas calculadas (p.ej. dt = current_timestamp) al DataFrame.
    
    OPTIMIZACIONES FASE 0:
    - Usa withColumns() en lugar de loops de withColumn()
    - Evita nested plan (mejor performance)
    - Resuelve lint SCPAP004
    """
    result = frames[params["input"]]
    
    # Construir dict de nuevas columnas para aplicar todas a la vez
    new_columns = {}
    for field in params["addFields"]:
        function_name = field["function"]
        builder = FIELD_FUNCTIONS.get(function_name)
        if builder is None:
            raise ValueError(f"Funcion add_fields desconocida: {function_name}")
        new_columns[field["name"]] = builder()
    
    # Aplicar todas las columnas de una vez (evita nested plan)
    result = result.withColumns(new_columns)
    frames[name] = result


def _write_sink(frames: dict[str, DataFrame], sink: dict[str, Any]) -> str:
    """Escribe un DataFrame en formato Delta segun el metadata."""
    sink_format = sink["format"].upper()
    if sink_format != "DELTA":
        raise ValueError(f"Formato de destino no soportado: {sink['format']}")

    df = frames[sink["input"]]
    path = sink["path"]
    mode = sink.get("mode", "overwrite")
    
    # Si el path tiene el formato catalog.schema.table (sin rutas), es una tabla UC
    if "." in path and "/" not in path and ":" not in path:
        # Escribir como tabla Unity Catalog
        df.write.format("delta").mode(mode).saveAsTable(path)
        return f"tabla UC: {path}"
    else:
        # Escribir como archivo Delta en una ruta
        resolved_path = _resolve_path(path)
        df.write.format("delta").mode(mode).save(resolved_path)
        return resolved_path


def run_dataflow(spark: SparkSession, dataflow: dict[str, Any]) -> dict[str, Any]:
    """Ejecuta un dataflow completo (sources -> transformations -> sinks).

    OPTIMIZACIONES FASE 0:
    - Cache de DataFrames para reutilización
    - Counts optimizados (un pase por DataFrame)
    - Cleanup de cache al final

    Devuelve un pequeño resumen con metricas basicas para trazabilidad.
    """
    name = dataflow["name"]
    print(f"[dataflow] Ejecutando '{name}'")

    # DataFrames logicos indexados por nombre (source name / transformation name).
    frames: dict[str, DataFrame] = {}

    # 1. Sources (con cache para reutilización)
    for source in dataflow["sources"]:
        frames[source["name"]] = _read_source(spark, source)
    
    # Count de entrada (se beneficia del cache)
    records_in = sum(
        frames[source["name"]].count() for source in dataflow["sources"]
    )
    print(f"[read]  registros leidos: {records_in}")

    # 2. Transformations (en orden, cada tipo tiene su handler)
    for transformation in dataflow["transformations"]:
        t_type = transformation["type"]
        t_name = transformation["name"]
        params = transformation["params"]

        if t_type == "validate_fields":
            _apply_validate_fields(spark, frames, params)
        elif t_type == "add_fields":
            _apply_add_fields(frames, t_name, params)
        else:
            raise ValueError(f"Tipo de transformacion desconocido: {t_type}")

    # Counts optimizados: cachear antes de contar
    try:
        frames["validation_ok"] = frames["validation_ok"].cache()
        frames["validation_ko"] = frames["validation_ko"].cache()
    except Exception:
        pass  # Serverless no soporta cache explícito
    
    records_ok = frames["validation_ok"].count()
    records_ko = frames["validation_ko"].count()
    print(f"[validate]  ok: {records_ok}  ko: {records_ko}")

    # 3. Sinks
    written_paths: list[str] = []
    for sink in dataflow["sinks"]:
        path = _write_sink(frames, sink)
        written_paths.append(path)
        print(f"[write] '{sink['name']}' -> {path}")

    # Cleanup: liberar cache si se usó
    try:
        for frame_name in ["validation_ok", "validation_ko"]:
            if frame_name in frames:
                frames[frame_name].unpersist()
    except Exception:
        pass  # Serverless no requiere unpersist explícito

    summary = {
        "dataflow": name,
        "records_in": records_in,
        "records_ok": records_ok,
        "records_ko": records_ko,
        "paths": written_paths,
    }
    print(f"[resumen] {summary}")
    return summary

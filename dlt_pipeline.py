"""Declarative Pipeline (DLT) para ingesta y validacion de personas.

Este pipeline reemplaza main.py + engine.py con un enfoque declarativo:
- Bronze: datos raw sin transformar
- Silver: datos validados y enriquecidos (OK)
- Quarantine: datos rechazados (KO) con errores explicitos

DLT maneja automaticamente:
- Lineage de datos
- Metricas de calidad
- Optimizacion de performance
- Retry logic
- Checkpointing (incremental en Fase 2)
"""

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# Esquema de errores para tabla quarantine
ERROR_SCHEMA = ArrayType(
    StructType([
        StructField("field", StringType(), False),
        StructField("code", StringType(), False),
    ])
)


@dlt.table(
    name="person_bronze",
    comment="Raw person data - bronze layer sin validaciones"
)
def person_bronze():
    """Capa bronze: lee datos raw del volume.
    
    Configuracion del path viene del pipeline (spark.conf.get).
    """
    input_path = spark.conf.get("input_path")
    
    return (
        spark.read
        .schema("name STRING, office STRING, age LONG")
        .json(input_path)
    )


@dlt.table(
    name="person_ok",
    comment="Valid person records - silver layer con data quality"
)
@dlt.expect_all_or_drop({
    "valid_office": "office IS NOT NULL AND office != ''",
    "valid_age": "age IS NOT NULL"
})
def person_ok():
    """Capa silver: solo registros validos.
    
    DLT expectations:
    - expect_all_or_drop: Si falla alguna, se dropea el registro
    - Los registros dropeados se capturan automaticamente en metricas
    
    Enriquecimiento: añade timestamp de ingesta.
    """
    return (
        dlt.read("person_bronze")
        .withColumn("dt", F.current_timestamp())
    )


@dlt.table(
    name="person_ko",
    comment="Invalid person records - quarantine con detalles de errores"
)
def person_ko():
    """Tabla quarantine: registros que fallaron validacion.
    
    Captura la diferencia entre bronze y silver (lo que se dropeo),
    y añade columna 'arraycoderrorbyfield' con los errores especificos.
    """
    bronze = dlt.read("person_bronze")
    ok = dlt.read("person_ok").drop("dt")  # Drop dt para join limpio
    
    # Left anti join: registros en bronze que NO estan en ok
    ko_records = bronze.join(ok, ["name", "office", "age"], "left_anti")
    
    # Añadir columna de errores basada en validaciones
    ko_with_errors = ko_records.withColumn(
        "arraycoderrorbyfield",
        F.when(
            (F.col("office").isNull()) | (F.col("office") == ""),
            F.array(F.struct(F.lit("office").alias("field"), F.lit("notEmpty").alias("code")))
        ).when(
            F.col("age").isNull(),
            F.array(F.struct(F.lit("age").alias("field"), F.lit("notNull").alias("code")))
        ).otherwise(
            F.array()  # Shouldn't happen, pero por si acaso
        )
    )
    
    return ko_with_errors.withColumn("dt", F.current_timestamp())


@dlt.table(
    name="person_summary",
    comment="Agregaciones por oficina - analytics layer"
)
def person_summary():
    """Capa analytics: resumen por oficina.
    
    Ejemplo de como construir capas superiores sobre silver.
    """
    return (
        dlt.read("person_ok")
        .groupBy("office")
        .agg(
            F.count("*").alias("total_persons"),
            F.avg("age").alias("avg_age"),
            F.min("age").alias("min_age"),
            F.max("age").alias("max_age")
        )
    )

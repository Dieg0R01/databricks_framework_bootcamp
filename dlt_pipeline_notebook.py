# Databricks notebook source
# DBTITLE 1,Imports
import dlt
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Bronze Layer - person_bronze
@dlt.table(
    name="person_bronze",
    comment="Raw person data - streaming with Auto Loader"
)
def person_bronze():
    # Lee del directorio completo para procesar nuevos archivos incrementalmente
    input_dir = "/Volumes/dev/prueba_tecnica/input_files/"
    
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "/Volumes/dev/prueba_tecnica/_checkpoints/bronze_schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(input_dir)
        .select("name", "office", "age")  # Solo columnas esperadas
    )

# COMMAND ----------

# DBTITLE 1,Silver Layer - person_ok
@dlt.table(
    name="person_ok",
    comment="Valid person records - streaming"
)
@dlt.expect_all_or_drop({
    "valid_office": "office IS NOT NULL AND office != ''",
    "valid_age": "age IS NOT NULL"
})
def person_ok():
    return (
        dlt.read_stream("person_bronze")
        .withColumn("dt", F.current_timestamp())
    )

# COMMAND ----------

# DBTITLE 1,Quarantine Layer - person_ko
@dlt.table(
    name="person_ko",
    comment="Invalid records - streaming"
)
def person_ko():
    # Streaming bronze
    bronze = dlt.read_stream("person_bronze")
    
    # Batch person_ok (sin dt para join limpio)
    ok = dlt.read("person_ok").drop("dt")
    
    # Left anti join: registros en bronze que NO están en ok
    ko_records = bronze.join(ok, ["name", "office", "age"], "left_anti")
    
    # Usar withColumns() para evitar nested plan (fix SCPAP004)
    return ko_records.withColumns({
        "arraycoderrorbyfield": F.when(
            (F.col("office").isNull()) | (F.col("office") == ""), 
            F.array(F.struct(F.lit("office").alias("field"), F.lit("notEmpty").alias("code")))
        ).when(
            F.col("age").isNull(), 
            F.array(F.struct(F.lit("age").alias("field"), F.lit("notNull").alias("code")))
        ).otherwise(F.array()),
        "dt": F.current_timestamp()
    })

# COMMAND ----------

# DBTITLE 1,Analytics Layer - person_summary
@dlt.table(
    name="person_summary",
    comment="Agregaciones por oficina - batch incremental"
)
def person_summary():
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

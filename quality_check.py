# Databricks notebook source
# MAGIC %md
# MAGIC # Quality Check - Validación de Calidad de Datos
# MAGIC 
# MAGIC Valida que el rate de registros KO esté dentro del umbral aceptable.

# COMMAND ----------

# DBTITLE 1,Parámetros
# Widget para umbral de calidad
dbutils.widgets.text("threshold_ko", "0.35", "Umbral máximo de registros KO (0-1)")

threshold_ko = float(dbutils.widgets.get("threshold_ko"))

print(f"📋 Parámetro de calidad:")
print(f"   Umbral máximo KO: {threshold_ko*100:.1f}%")

# COMMAND ----------

# DBTITLE 1,Leer Métricas del Pipeline
# Leer tablas generadas por el pipeline DLT
print("📈 Leyendo resultados del pipeline...\n")

# Contar registros en cada tabla
records_bronze = spark.table("dev.prueba_tecnica.person_bronze").count()
records_ok = spark.table("dev.prueba_tecnica.person_ok").count()
records_ko = spark.table("dev.prueba_tecnica.person_ko").count()

print(f"🔵 Bronze (raw):          {records_bronze:,} registros")
print(f"✅ Silver OK (válidos):   {records_ok:,} registros")
print(f"❌ Quarantine KO:         {records_ko:,} registros")

# COMMAND ----------

# DBTITLE 1,Calcular Métricas de Calidad
# Calcular rate de registros KO
if records_bronze > 0:
    ko_rate = records_ko / records_bronze
    ok_rate = records_ok / records_bronze
else:
    ko_rate = 0
    ok_rate = 0

print(f"\n📊 Métricas de calidad:")
print(f"   Rate OK:  {ok_rate*100:.2f}%")
print(f"   Rate KO:  {ko_rate*100:.2f}%")
print(f"   Umbral:   {threshold_ko*100:.1f}%")

# COMMAND ----------

# DBTITLE 1,Validar Umbral de Calidad
# Validar si cumple con el umbral de calidad
if ko_rate > threshold_ko:
    error_msg = f"❌ QUALITY CHECK FAILED: KO rate {ko_rate*100:.2f}% supera el umbral de {threshold_ko*100:.1f}%"
    print(f"\n{error_msg}")
    
    # Mostrar ejemplos de registros KO
    print(f"\n🔍 Ejemplos de registros rechazados:")
    spark.table("dev.prueba_tecnica.person_ko").select(
        "name", "office", "age", "arraycoderrorbyfield"
    ).limit(5).show(truncate=False)
    
    # Fallar el task
    raise ValueError(error_msg)
else:
    print(f"\n✅ QUALITY CHECK PASSED: KO rate {ko_rate*100:.2f}% está dentro del umbral de {threshold_ko*100:.1f}%")

# COMMAND ----------

# DBTITLE 1,Generar Reporte Detallado
import json
from pyspark.sql import functions as F

# Analizar tipos de errores usando PySpark (no SQL)
print(f"\n📊 Análisis de errores por tipo:")

# Verificar si hay registros KO antes de analizar
if records_ko > 0:
    # Explotar el array y extraer field y code
    error_df = spark.table("dev.prueba_tecnica.person_ko") \
        .select(F.explode("arraycoderrorbyfield").alias("error")) \
        .select(
            F.col("error.field").alias("field"),
            F.col("error.code").alias("code")
        ) \
        .groupBy("field", "code") \
        .count() \
        .orderBy(F.desc("count"))
    
    error_analysis = error_df.collect()
    
    errors_by_type = {}
    for row in error_analysis:
        field = row['field']
        code = row['code']
        count = row['count']
        key = f"{field}.{code}"
        errors_by_type[key] = count
        print(f"   {key:20} {count:,} ocurrencias")
else:
    errors_by_type = {}
    print("   No hay registros KO para analizar")

# Resumen final
quality_report = {
    "records_bronze": records_bronze,
    "records_ok": records_ok,
    "records_ko": records_ko,
    "ok_rate": round(ok_rate, 4),
    "ko_rate": round(ko_rate, 4),
    "threshold_ko": threshold_ko,
    "quality_check_passed": ko_rate <= threshold_ko,
    "errors_by_type": errors_by_type
}

print(f"\n📊 Reporte de calidad:")
print(json.dumps(quality_report, indent=2))

# Retornar resultado para siguiente task
dbutils.notebook.exit(json.dumps(quality_report))


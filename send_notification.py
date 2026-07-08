# Databricks notebook source
# DBTITLE 1,Recopilar Resultados
import json
from datetime import datetime

print("📧 Preparando notificación de resultados...\n")

# Obtener métricas finales
records_bronze = spark.table("dev.prueba_tecnica.person_bronze").count()
records_ok = spark.table("dev.prueba_tecnica.person_ok").count()
records_ko = spark.table("dev.prueba_tecnica.person_ko").count()

ko_rate = records_ko / records_bronze if records_bronze > 0 else 0
ok_rate = records_ok / records_bronze if records_bronze > 0 else 0

print(f"📊 Resumen de la ejecución:")
print(f"   Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print(f"   Bronze: {records_bronze:,} registros")
print(f"   OK:     {records_ok:,} ({ok_rate*100:.1f}%)")
print(f"   KO:     {records_ko:,} ({ko_rate*100:.1f}%)")

# COMMAND ----------

# DBTITLE 1,Generar Mensaje de Notificación
# Generar mensaje formateado
message = f"""
✨ Pipeline de Validación - Ejecución Completada

📅 Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

📊 Resultados:
  • Total procesado: {records_bronze:,} registros
  • Válidos (OK):   {records_ok:,} ({ok_rate*100:.1f}%)
  • Rechazados (KO): {records_ko:,} ({ko_rate*100:.1f}%)

✅ Estado: {'EXITOSO' if ko_rate <= 0.35 else 'REVISAR'}

📁 Tablas generadas:
  • dev.prueba_tecnica.person_bronze
  • dev.prueba_tecnica.person_ok
  • dev.prueba_tecnica.person_ko
  • dev.prueba_tecnica.person_summary
"""

print(message)

# COMMAND ----------

# DBTITLE 1,Enviar Notificación (Simulado)
# En un entorno real, aquí se enviaría email/Slack/Teams
# Por ahora, solo lo simulamos

print("\n📧 Enviando notificación...")

# Simular envío de email
notification_payload = {
    "to": ["data-eng@company.com"],
    "subject": f"Pipeline Validación - {'EXITOSO' if ko_rate <= 0.35 else 'REVISAR'}",
    "body": message,
    "timestamp": datetime.now().isoformat()
}

print("\n✅ Notificación enviada (simulado)")
print(f"   Destinatarios: {', '.join(notification_payload['to'])}")
print(f"   Asunto: {notification_payload['subject']}")

# COMMAND ----------

# DBTITLE 1,Registrar en Tabla de Auditoría
# Crear registro de auditoría
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType
from pyspark.sql import Row

audit_record = Row(
    execution_date=datetime.now(),
    records_bronze=records_bronze,
    records_ok=records_ok,
    records_ko=records_ko,
    ok_rate=float(ok_rate),
    ko_rate=float(ko_rate),
    status='SUCCESS' if ko_rate <= 0.35 else 'WARNING'
)

# Crear DataFrame y guardar en tabla de auditoría
audit_df = spark.createDataFrame([audit_record])

# Escribir en tabla de auditoría (append mode)
try:
    audit_df.write.mode("append").saveAsTable("dev.prueba_tecnica.pipeline_audit")
    print("\n✅ Registro de auditoría guardado en dev.prueba_tecnica.pipeline_audit")
except Exception as e:
    print(f"\n⚠️  No se pudo guardar auditoría: {e}")
    print("   (Crear tabla manualmente si es la primera ejecución)")

# COMMAND ----------

# DBTITLE 1,Retornar Resultado Final
# Retornar resultado final para el job
final_result = {
    "execution_date": datetime.now().isoformat(),
    "records_bronze": records_bronze,
    "records_ok": records_ok,
    "records_ko": records_ko,
    "ok_rate": round(ok_rate, 4),
    "ko_rate": round(ko_rate, 4),
    "status": "SUCCESS",
    "notification_sent": True
}

print(f"\n🎯 Resultado final:")
print(json.dumps(final_result, indent=2))

dbutils.notebook.exit(json.dumps(final_result))

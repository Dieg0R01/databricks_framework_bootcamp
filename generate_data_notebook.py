# Databricks notebook source
# DBTITLE 1,Instalar Dependencias
# MAGIC %pip install faker

# COMMAND ----------

# DBTITLE 1,Parámetros (Widgets)
# Widgets para parametrización del job
dbutils.widgets.text("records", "1000000", "Número de registros")
dbutils.widgets.text("seed", "42", "Seed para reproducibilidad")

# Construir nombre del archivo basado en el número de registros
records_param = dbutils.widgets.get('records')
output_file = f"sample_{records_param}.jsonl"

print("📋 Parámetros configurados:")
print(f"  - records: {records_param}")
print(f"  - seed: {dbutils.widgets.get('seed')}")
print(f"  - output_file: {output_file} (auto-generado)")

# COMMAND ----------

# DBTITLE 1,Generar Datos Sintéticos
import json
import random
import os
from faker import Faker

# Obtener parámetros
records = int(dbutils.widgets.get("records"))
seed = int(dbutils.widgets.get("seed"))

# Verificar si el archivo ya existe
output_path = f"/Volumes/dev/prueba_tecnica/input_files/{output_file}"

if os.path.exists(output_path):
    file_size = os.path.getsize(output_path)
    print(f"✅ El archivo ya existe: {output_file}")
    print(f"   Tamaño: {file_size:,} bytes ({file_size/1024/1024:.2f} MB)")
    print(f"   Saltando generación (archivo reutilizado)")
    
    # Retornar info sin regenerar
    dbutils.notebook.exit(json.dumps({
        "output_file": output_file,
        "output_path": output_path,
        "records_generated": records,
        "file_size_mb": round(file_size/1024/1024, 2),
        "skipped": True
    }))
else:
    print(f"🚀 Generando {records:,} registros con seed {seed}...")
    print(f"⚠️  Modo: Escritura por LOTES (carga todos en memoria primero)")

# COMMAND ----------

# DBTITLE 1,Función de Generación
# Oficinas de ejemplo (incluye "" para generar registros con errores)
OFFICES = ["RIO", "MAD", "BCN", ""]

def generate_person_records(records: int, seed: int) -> list[dict]:
    """Genera TODOS los registros en memoria (escritura por lotes).
    
    Mismo algoritmo que faker_gen.py:
    - Carga todos los registros en memoria primero
    - Más eficiente en I/O (menos operaciones de escritura)
    - Consume O(n) memoria (puede fallar con volúmenes muy grandes)
    """
    faker = Faker()
    Faker.seed(seed)
    random.seed(seed)
    
    rows = []
    for index in range(records):
        record = {
            "name": faker.name(),
            "office": random.choice(OFFICES),
        }
        # Aproximadamente 1 de cada 17 registros no tendrá 'age' (caso KO)
        if index % 17 != 0:
            record["age"] = random.randint(18, 65)
        rows.append(record)
        
        # Progress cada 100k registros
        if records >= 100000 and (index + 1) % 100000 == 0:
            print(f"  Generados en memoria: {index+1:,} / {records:,} ({(index+1)/records*100:.1f}%)")
    
    return rows

# COMMAND ----------

# DBTITLE 1,Escribir Archivo JSONL
# Generar registros en memoria
print(f"📝 Generando registros en memoria...")
all_records = generate_person_records(records, seed)

print(f"💾 Escribiendo {len(all_records):,} registros en: {output_path}")

# Escritura por lotes: escribir todos los registros de una vez
with open(output_path, 'w') as f:
    for record in all_records:
        f.write(json.dumps(record) + '\n')

print(f"✅ Archivo generado exitosamente")
print(f"   Total registros: {records:,}")

# COMMAND ----------

# DBTITLE 1,Validar Archivo Generado
# Verificar el archivo generado
import os

file_size = os.path.getsize(output_path)
print(f"\n  Detalles del archivo:")
print(f"   Tamaño: {file_size:,} bytes ({file_size/1024/1024:.2f} MB)")

# Mostrar primeros 3 registros
print(f"\n  Primeros 3 registros:")
with open(output_path, 'r') as f:
    for i, line in enumerate(f):
        if i >= 3:
            break
        record = json.loads(line)
        print(f"  {i+1}. {record}")

# Retornar info para siguiente task
dbutils.notebook.exit(json.dumps({
    "output_file": output_file,
    "output_path": output_path,
    "records_generated": records,
    "file_size_mb": round(file_size/1024/1024, 2)
}))

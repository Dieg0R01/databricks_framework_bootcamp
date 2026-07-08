"""Script para crear el Declarative Pipeline en Databricks.

Ejecutar:
    python create_dlt_pipeline.py

Este script crea el pipeline en Databricks usando la SDK.
Alternativamente, puedes crear el pipeline desde la UI en:
  Workflows > Delta Live Tables > Create Pipeline
"""

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import PipelineLibrary, NotebookLibrary

# Configuracion del pipeline
PIPELINE_NAME = "Prueba Tecnica - DLT Pipeline"
NOTEBOOK_PATH = "/Users/diego.ribes@sdggroup.com/spark_bootcamp/diego.ribes/prueba_tecnica/dlt_pipeline.py"
CATALOG = "dev"
SCHEMA = "prueba_tecnica"
TARGET_SCHEMA = f"{CATALOG}.{SCHEMA}"

# Path de entrada (configurable via parametros)
INPUT_PATH = "/Volumes/dev/prueba_tecnica/input_files/sample_10000000.jsonl"


def create_pipeline():
    """Crea el DLT pipeline en Databricks."""
    w = WorkspaceClient()
    
    print(f"   Creando pipeline: {PIPELINE_NAME}")
    print(f"   Notebook: {NOTEBOOK_PATH}")
    print(f"   Catalog: {CATALOG}")
    print(f"   Target: {TARGET_SCHEMA}")
    print(f"   Storage: Managed by Unity Catalog")
    
    pipeline = w.pipelines.create(
        name=PIPELINE_NAME,
        
        # Catalog requerido para serverless
        catalog=CATALOG,
        
        # Donde se guardan las tablas
        target=SCHEMA,
        
        # NOTA: NO especificamos storage con UC, se maneja automaticamente
        
        # Notebook con las definiciones @dlt.table
        libraries=[
            PipelineLibrary(
                notebook=NotebookLibrary(path=NOTEBOOK_PATH)
            )
        ],
        
        # Configuracion que el pipeline puede leer con spark.conf.get()
        configuration={
            "input_path": INPUT_PATH
        },
        
        # Modo desarrollo: mas logs, sin optimizaciones agresivas
        development=True,
        
        # Continuous=False: modo batch (triggered)
        # Continuous=True: modo streaming (siempre corriendo)
        continuous=False,
        
        # Serverless compute (escalado automatico)
        serverless=True,
    )
    
    print(f"   Pipeline creado con ID: {pipeline.pipeline_id}")
    print(f"   Ve a Workflows > Delta Live Tables para verlo")
    print()
    print("Para ejecutar el pipeline:")
    print(f"  1. Ve a Workflows > Delta Live Tables")
    print(f"  2. Busca '{PIPELINE_NAME}'")
    print(f"  3. Click 'Start' o 'Refresh'")
    
    return pipeline


def main():
    try:
        pipeline = create_pipeline()
        print("\nPipeline creado exitosamente!")
        
    except Exception as e:
        print(f"Error creando pipeline: {e}")
        raise


if __name__ == "__main__":
    main()

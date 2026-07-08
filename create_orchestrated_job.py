"""Script para crear Job orquestado multi-task con dependencias.

Este job incluye:
1. Generación de datos sintéticos (notebook task con parámetros)
2. Ejecución del pipeline DLT (pipeline task)
3. Quality check (notebook task con validación)
4. Notificación de resultados (notebook task)

Con:
- Dependencias entre tasks (DAG)
- Schedule diario (2 AM Madrid)
- Alertas por email
- Retry logic
"""

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import (
    Task,
    TaskDependency,
    NotebookTask,
    PipelineTask,
    CronSchedule,
    JobEmailNotifications,
)
from databricks.sdk.service.compute import AutoScale

def create_orchestrated_job():
    """Crea el job orquestado completo."""
    
    w = WorkspaceClient()
    
    # IDs y paths
    PIPELINE_ID = "a063e2db-529f-4ad1-9f9d-4285278c819f"  # Pipeline DLT de Fase 2
    USER_PATH = "/Users/diego.ribes@sdggroup.com/spark_bootcamp/diego.ribes/prueba_tecnica"
    
    print("🚀 Creando job orquestado multi-task...")
    print(f"   Pipeline ID: {PIPELINE_ID}")
    print(f"   User path: {USER_PATH}\n")
    
    # Crear el job
    job = w.jobs.create(
        name="Prueba Técnica - Orquestación Completa",
        
        tasks=[
            # TASK 1: Generar datos sintéticos
            Task(
                task_key="generate_data",
                description="Genera 1M registros sintéticos con Faker",
                notebook_task=NotebookTask(
                    notebook_path=f"{USER_PATH}/generate_data_notebook",
                    base_parameters={
                        "records": "1000000",
                        "seed": "42",
                        "output_file": "sample_job_generated.jsonl"
                    }
                ),
                timeout_seconds=1800,  # 30 minutos max
            ),
            
            # TASK 2: Ejecutar pipeline DLT
            Task(
                task_key="run_pipeline",
                description="Ejecuta pipeline DLT con Auto Loader",
                pipeline_task=PipelineTask(
                    pipeline_id=PIPELINE_ID,
                    full_refresh=False  # Incremental
                ),
                depends_on=[TaskDependency(task_key="generate_data")],
                timeout_seconds=3600,  # 60 minutos max
            ),
            
            # TASK 3: Quality check
            Task(
                task_key="quality_check",
                description="Valida calidad de datos (threshold KO < 35%)",
                notebook_task=NotebookTask(
                    notebook_path=f"{USER_PATH}/quality_check",
                    base_parameters={
                        "threshold_ko": "0.35"  # Max 35% KO
                    }
                ),
                depends_on=[TaskDependency(task_key="run_pipeline")],
                timeout_seconds=900,  # 15 minutos max
            ),
            
            # TASK 4: Notificar resultados
            Task(
                task_key="notify",
                description="Envía notificación con resultados",
                notebook_task=NotebookTask(
                    notebook_path=f"{USER_PATH}/send_notification"
                ),
                depends_on=[TaskDependency(task_key="quality_check")],
                timeout_seconds=300,  # 5 minutos max
            )
        ],
        
        # Schedule: Diario a las 2 AM (Europe/Madrid)
        schedule=CronSchedule(
            quartz_cron_expression="0 0 2 * * ?",
            timezone_id="Europe/Madrid",
            pause_status="PAUSED"  # Iniciar pausado
        ),
        
        # Alertas por email
        email_notifications=JobEmailNotifications(
            on_failure=["diego.ribes@sdggroup.com"],
            on_success=["diego.ribes@sdggroup.com"],
        ),
        
        # Retry logic
        max_retries=2,
        retry_on_timeout=True,
        
        # Timeout global del job
        timeout_seconds=7200,  # 2 horas max
        
        # Tags
        tags={
            "project": "prueba_tecnica",
            "phase": "4",
            "environment": "dev"
        }
    )
    
    print(f"✅ Job creado exitosamente!")
    print(f"   Job ID: {job.job_id}")
    print(f"   Nombre: {job.settings.name}")
    print(f"\n📋 Tasks configurados:")
    for task in job.settings.tasks:
        deps = f" (depende de: {[d.task_key for d in task.depends_on]})" if task.depends_on else ""
        print(f"   {task.task_key:20} - {task.description}{deps}")
    
    print(f"\n⏰ Schedule:")
    print(f"   Expresión cron: {job.settings.schedule.quartz_cron_expression}")
    print(f"   Timezone: {job.settings.schedule.timezone_id}")
    print(f"   Estado inicial: PAUSED (activar manualmente)")
    
    print(f"\n📧 Alertas:")
    print(f"   On failure: {job.settings.email_notifications.on_failure}")
    print(f"   On success: {job.settings.email_notifications.on_success}")
    
    print(f"\n🔄 Retry:")
    print(f"   Max retries: {job.settings.max_retries}")
    print(f"   Retry on timeout: {job.settings.retry_on_timeout}")
    
    print(f"\n🎯 Para ejecutar el job:")
    print(f"   1. Ve a Workflows > Jobs")
    print(f"   2. Busca 'Prueba Técnica - Orquestación Completa'")
    print(f"   3. Click 'Run now' para ejecutar manualmente")
    print(f"   4. Click 'Schedule' > 'Resume' para activar schedule automático")
    
    return job.job_id


if __name__ == "__main__":
    job_id = create_orchestrated_job()
    print(f"\n✨ Job ID: {job_id}")

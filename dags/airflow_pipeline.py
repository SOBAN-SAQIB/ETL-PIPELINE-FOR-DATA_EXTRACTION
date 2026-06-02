from airflow.models.dag import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from docker.types import Mount
from datetime import datetime, timedelta
import requests
import logging
import os

logger = logging.getLogger(__name__)

# Change this to the exact host path on your Windows machine so the outer Docker engine can find it!
HOST_PROJECT_ROOT = "C:/Users/Soban Saqib/Desktop/Projects/data_orchestration_project"

# This is where Airflow itself sees the directory internally
CONTAINER_PROJECT_ROOT = "/home/airflow/job_market_project"

N8N_WEBHOOK_URL = Variable.get(
    "N8N_WEBHOOK_URL",
    "http://host.docker.internal:5678/webhook/pipeline-completed"
)

SHARED_MOUNT = Mount(
    source=HOST_PROJECT_ROOT,
    target="/app",
    type="bind"
)

IMAGE_NAME = "job-market-pipeline-runner:v1"

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

def create_local_directories():
    dirs = [
        f"{HOST_PROJECT_ROOT}/data/raw",
        f"{HOST_PROJECT_ROOT}/data/merged",
        f"{HOST_PROJECT_ROOT}/data/transformed",
        f"{HOST_PROJECT_ROOT}/data/processed",
        f"{HOST_PROJECT_ROOT}/data/archive"
    ]
    for d in dirs:
        os.makedirs(d, exist_ok=True)
        logger.info(f"Scaffolded Directory: {d}")

def send_n8n_notification():
    # Path where the Airflow Worker container reads files
    metrics_path = f"{CONTAINER_PROJECT_ROOT}/data/processed/metrics_summary.json"
    metrics_data = {}

    # Read the summary file if it exists
    if os.path.exists(metrics_path):
        try:
            with open(metrics_path, "r") as f:
                metrics_data = json.load(f)
            logger.info("Successfully loaded metrics summary for n8n payload.")
        except Exception as e:
            logger.error(f"Failed to read metrics file: {e}")
            metrics_data = {"error": "Could not parse metrics file"}
    else:
        logger.warning("Metrics summary file not found! Sending notification without metrics.")
        metrics_data = {"error": "Metrics file missing"}

    # Construct the complete payload
    payload = {
        "timestamp": datetime.now().isoformat(),
        "pipeline_status": "success",
        "message": "🚀 Job Market Pipeline completed successfully!",
        "source": "airflow",
        "metrics": metrics_data  # 👈 Your n8n workflow can now use this object directly!
    }
    
    response = requests.post(N8N_WEBHOOK_URL, json=payload, timeout=30)
    response.raise_for_status()
    logger.info(f"n8n webhook responded with status: {response.status_code}")

# Shared DockerOperator defaults — har operator mein repeat nahi karna
DOCKER_DEFAULTS = dict(
    image=IMAGE_NAME,
    api_version="auto",
    auto_remove="success",
    docker_url="unix://var/run/docker.sock",
    network_mode="bridge",
    mounts=[SHARED_MOUNT],          # ✅ always a list, Mount object
    environment={"PYTHONUNBUFFERED": "1"},
)

with DAG(
    dag_id="job_market_analytics_pipeline",
    default_args=default_args,
    description="Containerized Job Market Pipeline",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["job_market", "docker_isolated", "n8n", "production"],
) as dag:

    setup_directories = PythonOperator(
        task_id="setup_directories",
        python_callable=create_local_directories
    )

    extract_arbeitnow = DockerOperator(
        task_id="extract_arbeitnow",
        container_name=None,        # ✅ Docker auto-generates unique name
        command="python /app/scripts/extraction_arbeitnow.py",
        **DOCKER_DEFAULTS
    )

    extract_remoteok = DockerOperator(
        task_id="extract_remoteok",
        container_name=None,
        command="python /app/scripts/extract_remoteok.py",
        **DOCKER_DEFAULTS
    )

    extract_himalayas = DockerOperator(
        task_id="extract_himalayas",
        container_name=None,
        command="python /app/scripts/extract__himalayas.py",
        **DOCKER_DEFAULTS
    )

    extract_remotejobs = DockerOperator(
        task_id="extract_remotejobs",
        container_name=None,
        command="python /app/scripts/extract_remotejobs.py",
        **DOCKER_DEFAULTS
    )

    merge_raw_data = DockerOperator(
        task_id="merge_raw_data",
        container_name=None,
        command="python /app/scripts/merge_sources.py",
        **DOCKER_DEFAULTS
    )

    transform_data_script = DockerOperator(
        task_id="transform_data_script",
        container_name=None,
        command="python /app/scripts/transform_data.py",
        **DOCKER_DEFAULTS
    )

    metrics_calculation = DockerOperator(
        task_id="metrics_calculation",
        container_name=None,
        command="python /app/scripts/metrics_calculation.py",
        **DOCKER_DEFAULTS
    )

    validate_data = DockerOperator(
        task_id="validate_data",
        container_name=None,
        command="python /app/scripts/validate_outputs.py",
        **DOCKER_DEFAULTS
    )

    trigger_n8n_webhook = PythonOperator(
        task_id="trigger_n8n_webhook",
        python_callable=send_n8n_notification
    )

    setup_directories >> [extract_arbeitnow, extract_remoteok, extract_himalayas, extract_remotejobs]
    [extract_arbeitnow, extract_remoteok, extract_himalayas, extract_remotejobs] >> merge_raw_data
    merge_raw_data >> transform_data_script >> metrics_calculation >> validate_data >> trigger_n8n_webhook
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from medallion_tasks import aggregate_gold, ingest_bronze, transform_silver


DATA_DIR = Path(os.environ.get("ECOMMERCE_DATA_DIR", "/opt/airflow/data"))
ARCHIVE_PATH = DATA_DIR / "source" / "messy-e-commerce-sales-dataset-2026.zip"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_PATH = DATA_DIR / "silver" / "ecommerce_transactions_clean.csv"
QUARANTINE_PATH = DATA_DIR / "quarantine" / "ecommerce_transactions_quarantine.csv"
GOLD_PATH = DATA_DIR / "gold" / "ecommerce_sales_metrics.csv"
DATASET_URL = (
    "https://www.kaggle.com/api/v1/datasets/download/"
    "afaqkhan091/messy-e-commerce-sales-dataset-2026"
)


with DAG(
    dag_id="ecommerce_medallion_pipeline",
    description="Kaggle e-commerce transactions: Bronze, Silver, and Gold",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["ecommerce", "medallion"],
) as dag:
    download_dataset = BashOperator(
        task_id="download_dataset",
        bash_command=(
            "set -euo pipefail\n"
            f"mkdir -p '{ARCHIVE_PATH.parent}'\n"
            f"curl -fL --retry 3 --retry-delay 2 -o '{ARCHIVE_PATH}' '{DATASET_URL}'"
        ),
    )

    bronze_ingestion = PythonOperator(
        task_id="bronze_ingestion",
        python_callable=ingest_bronze,
        op_kwargs={
            "archive_path": str(ARCHIVE_PATH),
            "bronze_dir": str(BRONZE_DIR),
        },
    )

    silver_transformation = PythonOperator(
        task_id="silver_transformation",
        python_callable=transform_silver,
        op_kwargs={
            "raw_path": str(BRONZE_DIR / "ecommerce_retail_transactions_raw.csv"),
            "silver_path": str(SILVER_PATH),
            "quarantine_path": str(QUARANTINE_PATH),
        },
    )

    gold_aggregation = PythonOperator(
        task_id="gold_aggregation",
        python_callable=aggregate_gold,
        op_kwargs={
            "silver_path": str(SILVER_PATH),
            "gold_path": str(GOLD_PATH),
        },
    )

    download_dataset >> bronze_ingestion >> silver_transformation >> gold_aggregation

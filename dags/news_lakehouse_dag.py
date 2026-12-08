from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PROJECT_DIR = "/opt/airflow/project"

default_args = {
    "owner": "news-intelligence",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="news_lakehouse_pipeline",
    description="Orchestration Lambda : API -> CDC Kafka -> Silver/GE -> Gold/OLAP -> Spark ML & Sentiments",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 */6 * * *",  # Exécution automatique toutes les 6 heures
    catchup=False,
    max_active_tasks=1,       # Évite de lancer plusieurs JVM Spark simultanément
    tags=["lakehouse", "lambda", "spark", "mlflow"],
) as dag:

    fetch_news_api = BashOperator(
        task_id="fetch_news_api",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.fetch_news_api",
    )

    cdc_to_bronze = BashOperator(
        task_id="cdc_to_bronze",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.cdc_to_bronze",
    )

    build_lakehouse = BashOperator(
        task_id="build_lakehouse",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.build_lakehouse",
    )

    gold_cube = BashOperator(
        task_id="gold_cube",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.gold_cube",
    )

    gold_olap = BashOperator(
        task_id="gold_olap",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.gold_olap",
    )

    gold_ready = EmptyOperator(task_id="gold_ready")

    ml_train = BashOperator(
        task_id="ml_train",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.ml_train",
    )

    ml_sentiment = BashOperator(
        task_id="ml_sentiment",
        bash_command=f"cd {PROJECT_DIR} && python -m jobs.ml_sentiment",
    )

    # Définition du workflow complet
    fetch_news_api >> cdc_to_bronze >> build_lakehouse
    build_lakehouse >> [gold_cube, gold_olap] >> gold_ready
    gold_ready >> ml_train >> ml_sentiment
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_SUBMIT = "docker exec spark /opt/spark/bin/spark-submit"

default_args = {
    "owner": "fraud-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="fraud_pipeline",
    description="Pipeline complet détection de fraude (Bronze -> Silver -> Gold -> ML)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["fraud", "bigdata"],
) as dag:

    bronze_batch = BashOperator(
        task_id="bronze_batch",
        bash_command=f"{SPARK_SUBMIT} /opt/spark-apps/bronze_batch.py",
    )

    silver_batch = BashOperator(
        task_id="silver_batch",
        bash_command=f"{SPARK_SUBMIT} /opt/spark-apps/silver_batch.py",
    )

    gold_batch = BashOperator(
        task_id="gold_batch",
        bash_command=f"{SPARK_SUBMIT} /opt/spark-apps/gold_batch.py",
    )

    ml_train = BashOperator(
        task_id="ml_train",
        bash_command=f"{SPARK_SUBMIT} /opt/spark-apps/ml_train.py",
    )

    bronze_batch >> silver_batch >> gold_batch >> ml_train
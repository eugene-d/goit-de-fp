from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

dag = DAG(
    dag_id="final_project_batch_datalake",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["final_project"],
)

# Етап 1
landing_to_bronze = SparkSubmitOperator(
    task_id="landing_to_bronze",
    application="/opt/airflow/spark_jobs/landing_to_bronze.py",
    conn_id="spark_default",
    verbose=True,
    dag=dag,
)

# Етап 2
bronze_to_silver = SparkSubmitOperator(
    task_id="bronze_to_silver",
    application="/opt/airflow/spark_jobs/bronze_to_silver.py",
    conn_id="spark_default",
    verbose=True,
    dag=dag,
)

# Етап 3
silver_to_gold = SparkSubmitOperator(
    task_id="silver_to_gold",
    application="/opt/airflow/spark_jobs/silver_to_gold.py",
    conn_id="spark_default",
    verbose=True,
    dag=dag,
)

landing_to_bronze >> bronze_to_silver >> silver_to_gold

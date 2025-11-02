import logging
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 1
}

with DAG(
    dag_id="kafka_avro_to_postgres_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Runs Avro → Kafka → Postgres pipeline",
) as dag:

    produce_task = BashOperator(
        task_id="run_producer",
        bash_command="""
        echo "🔥 STARTING PRODUCER at $(date)"
        ls -l /opt/airflow/scripts
        echo "Running: producer_avro_to_kafka.py"
        python /opt/airflow/scripts/producer_avro_to_kafka.py
        EXIT_CODE=$?
        echo "Producer EXIT_CODE=$EXIT_CODE"
        exit $EXIT_CODE
        """,
        env={"PYTHONUNBUFFERED": "1"},
        append_env=True
    )

    consume_task = BashOperator(
        task_id="run_consumer",
        bash_command="""
        echo "🔥 STARTING CONSUMER at $(date)"
        ls -l /opt/airflow/scripts
        echo "Running: consumer_kafka_to_postgres.py"
        python /opt/airflow/scripts/consumer_kafka_to_postgres.py
        EXIT_CODE=$?
        echo "Consumer EXIT_CODE=$EXIT_CODE"
        exit $EXIT_CODE
        """,
        env={"PYTHONUNBUFFERED": "1"},
        append_env=True
    )

   # produce_task >> consume_task

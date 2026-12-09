from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task


@dag(
    dag_id="hello_world_30s",
    schedule=timedelta(seconds=30),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["test"],
)
def hello_world_30s():
    @task
    def hello():
        print("Hello world")

    hello()


hello_world_30s()
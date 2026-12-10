import os
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.timetables.trigger import DeltaTriggerTimetable

from ingestion.anfr_antennes import run as run_anfr_antennes
from ingestion.ign_altimetrie import grid_cells, run as run_ign_altimetrie
from ingestion.list_latest_raw import run as run_list_latest_raw
from ingestion.transfer_s3 import run as run_transfer_s3


def pipeline_timestamp() -> str:
    """Timestamp de déclenchement du run Airflow → dossier raw/<api>/<ts>/."""
    logical = get_current_context()["logical_date"]
    return logical.strftime("%Y%m%dT%H%M%SZ")


def env_flag(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


@dag(
    dag_id="offgrid_safety_datalake",
    schedule=DeltaTriggerTimetable(timedelta(days=1)),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=env_flag("DAG_PAUSED_UPON_CREATION", "false"),
)
def offgrid_safety_datalake():
    @task
    def ingestion_ign_altimetrie():
        # 50 km ≈ 230 cellules : assez pour un test sans saturer l'API IGN
        cells = grid_cells(50)
        return run_ign_altimetrie(cells=cells, pipeline_ts=pipeline_timestamp())

    @task
    def ingestion_anfr_antennes():
        # France entière, 2G/3G/4G/5G — raw/anfr/<timestamp>/
        return run_anfr_antennes(pipeline_ts=pipeline_timestamp())

    @task
    def transfer_to_s3(_ign, _anfr):
        # Après les deux ingestions : pousse le datalake local vers LocalStack
        return run_transfer_s3()

    @task
    def list_latest_raw(_transfer):
        # Vérifie / affiche les derniers fichiers raw/* présents sur S3
        return run_list_latest_raw()

    ign = ingestion_ign_altimetrie()
    anfr = ingestion_anfr_antennes()
    xfer = transfer_to_s3(ign, anfr)
    list_latest_raw(xfer)


offgrid_safety_datalake()

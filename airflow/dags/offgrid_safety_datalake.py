import os
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.timetables.trigger import DeltaTriggerTimetable

from combination.ign_relief import run as run_combine_ign_relief
from formatting.anfr_antennes import run as run_format_anfr
from formatting.ign_altimetrie import run as run_format_ign
from indexing.ign_relief import run as run_index_ign_relief
from ingestion.anfr_antennes import run as run_anfr_antennes
from ingestion.ign_altimetrie import grid_cells, run as run_ign_altimetrie
from ingestion.list_latest_raw import run as run_list_latest_raw
from ingestion.transfer_hdfs import run as run_transfer_hdfs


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
    def transfer_to_hdfs(_ign, _anfr):
        # Après les deux ingestions : pousse le datalake local vers HDFS
        return run_transfer_hdfs()

    @task
    def format_ign_delta(_transfer):
        return run_format_ign(ingest_ts=pipeline_timestamp())

    @task
    def format_anfr_delta(_transfer):
        return run_format_anfr(ingest_ts=pipeline_timestamp())

    @task
    def combine_ign_relief(_fmt_ign):
        # Usage : KPI relief par cellule (altimétrie seule, pas de jointure ANFR)
        return run_combine_ign_relief(ingest_ts=pipeline_timestamp())

    @task
    def index_ign_relief(_usage_ign):
        # Exposition métier : usage → Elasticsearch → Kibana
        return run_index_ign_relief(ingest_ts=pipeline_timestamp())

    @task
    def list_latest_raw(_fmt_anfr, _indexed):
        # Vérifie / affiche les derniers fichiers raw/* présents sur HDFS
        return run_list_latest_raw()

    ign = ingestion_ign_altimetrie()
    anfr = ingestion_anfr_antennes()
    xfer = transfer_to_hdfs(ign, anfr)
    fmt_ign = format_ign_delta(xfer)
    fmt_anfr = format_anfr_delta(xfer)
    usage_ign = combine_ign_relief(fmt_ign)
    indexed = index_ign_relief(usage_ign)
    list_latest_raw(fmt_anfr, indexed)


offgrid_safety_datalake()

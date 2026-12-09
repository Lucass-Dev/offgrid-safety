from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.trigger import DeltaTriggerTimetable

from ingestion.anfr_antennes import run as run_anfr_antennes
from ingestion.ign_altimetrie import grid_cells, run as run_ign_altimetrie
from ingestion.transfer_s3 import run as run_transfer_s3


@dag(
    dag_id="offgrid_safety_datalake",
    schedule=DeltaTriggerTimetable(timedelta(days=1)),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
)
def offgrid_safety_datalake():
    @task
    def ingestion_ign_altimetrie():
        # 50 km ≈ 230 cellules : assez pour un test sans saturer l'API IGN
        cells = grid_cells(50)
        return run_ign_altimetrie(cells=cells)

    @task
    def ingestion_anfr_antennes():
        # France entière, 2G/3G/4G/5G — écrit raw/anfr/antennes_mobiles/<date>/
        return run_anfr_antennes()

    @task
    def transfer_to_s3(_ign, _anfr):
        # Après les deux ingestions : pousse le datalake local vers LocalStack
        return run_transfer_s3()

    ign = ingestion_ign_altimetrie()
    anfr = ingestion_anfr_antennes()
    transfer_to_s3(ign, anfr)


offgrid_safety_datalake()

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from airflow.timetables.trigger import DeltaTriggerTimetable

from ingestion.anfr_antennes import run as run_anfr_antennes
from ingestion.ign_altimetrie import grid_cells, run as run_ign_altimetrie


@dag(
    dag_id="offgrid_safety_datalake",
    schedule=DeltaTriggerTimetable(timedelta(minutes=5)),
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

    # Indépendantes : Airflow peut les lancer en parallèle
    ingestion_ign_altimetrie()
    ingestion_anfr_antennes()


offgrid_safety_datalake()

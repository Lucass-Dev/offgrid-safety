from datetime import UTC, datetime

from airflow.sdk import dag, task
from airflow.timetables.trigger import DeltaTriggerTimetable
from datetime import timedelta

from ingestion.ign_altimetrie import grid_cells, read_cells, run


@dag(
    dag_id="offgrid_safety_datalake",
    schedule=DeltaTriggerTimetable(timedelta(minutes=5)),  # tous les jours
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
        # run_date omise → date du jour (UTC) dans ign_altimetrie.run
        return run(cells=cells)

    ingestion_ign_altimetrie()


offgrid_safety_datalake()

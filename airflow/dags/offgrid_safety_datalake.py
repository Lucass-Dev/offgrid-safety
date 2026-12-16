"""
DAG Beacon — Off-Grid Safety : ingestion quotidienne des 8 sources -> datalake local -> S3 (LocalStack).

Convention : raw/<api>/<timestamp du run>/ (timestamp = logical_date Airflow, ex. 20261216T053000Z),
identique pour toutes les tâches d'un même run.

Ordre :
    ANFR (antennes) ──> Open-Meteo (météo sur les zones blanches calculées depuis l'ANFR du run)
    IGN, Vigilance, ARCEP, VizieR, JPL, CelesTrak : indépendants, en parallèle
    toutes les ingestions ──> transfer_to_s3 ──> list_latest_raw

Données de référence (VizieR, JPL) et ARCEP (trimestriel) : si déjà ingérées lors d'un run précédent,
la tâche ne retélécharge rien et renvoie le manifeste existant. CelesTrak : pas plus d'un téléchargement
toutes les 2 h (règle du site).

Stockage : chaque ingestion écrit dans LOCAL_DATALAKE, puis transfer_s3 pousse tout vers S3.
Si le service S3 ne répond pas (LocalStack/MinIO arrêté), transfer_to_s3 et list_latest_raw sont
marqués « skipped » : les données restent dans le datalake local et le run reste un succès.
Les scripts écrivent directement sur S3 si S3_BUCKET est défini : local_datalake() le retire donc
pendant les ingestions (sinon Open-Meteo ne trouverait pas l'ANFR en local).
"""
import os
import socket
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.timetables.trigger import DeltaTriggerTimetable

try:                                           # Airflow 3
    from airflow.sdk.exceptions import AirflowSkipException
except ImportError:                            # compatibilité
    from airflow.exceptions import AirflowSkipException

from ingestion.anfr_antennes import run as run_anfr_antennes
from ingestion.arcep_couverture import run as run_arcep_couverture
from ingestion.celestrak_gp import run as run_celestrak_gp
from ingestion.ign_altimetrie import grid_cells, run as run_ign_altimetrie
from ingestion.jpl_de421 import run as run_jpl_de421
from ingestion.list_latest_raw import run as run_list_latest_raw
from ingestion.meteofrance_vigilance import run as run_meteofrance_vigilance
from ingestion.open_meteo import run as run_open_meteo
from ingestion.transfer_s3 import run as run_transfer_s3
from ingestion.vizier_hipparcos import run as run_vizier_hipparcos


def pipeline_timestamp() -> str:
    """Timestamp de déclenchement du run Airflow → dossier raw/<api>/<ts>/."""
    logical = get_current_context()["logical_date"]
    return logical.strftime("%Y%m%dT%H%M%SZ")


def env_flag(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


@contextmanager
def local_datalake():
    """Pendant une ingestion : écriture dans LOCAL_DATALAKE (le transfert S3 est fait à la fin)."""
    saved = os.environ.pop("S3_BUCKET", None)
    try:
        yield
    finally:
        if saved is not None:
            os.environ["S3_BUCKET"] = saved


def s3_reachable(timeout_s: float = 3.0) -> bool:
    """Le service S3 (LocalStack / MinIO) répond-il ? Sinon on garde les données en local."""
    from urllib.parse import urlparse
    url = urlparse(os.getenv("S3_ENDPOINT_URL", "http://s3:4566"))
    try:
        with socket.create_connection((url.hostname, url.port or 80), timeout=timeout_s):
            return True
    except OSError:
        return False


@dag(
    dag_id="offgrid_safety_datalake",
    schedule=DeltaTriggerTimetable(timedelta(days=1)),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=env_flag("DAG_PAUSED_UPON_CREATION", "false"),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["beacon", "ingestion"],
)
def offgrid_safety_datalake():

    # ------------------------------------------------------------------ réseau mobile
    @task(execution_timeout=timedelta(minutes=30))
    def ingestion_anfr_antennes():
        # France entière, 2G/3G/4G/5G (~800 000 lignes, ~3 min) — raw/anfr/<timestamp>/
        with local_datalake():
            return run_anfr_antennes(pipeline_ts=pipeline_timestamp())

    @task(execution_timeout=timedelta(minutes=30))
    def ingestion_arcep_couverture():
        # Couverture 4G data + 2G3G voix, 4 opérateurs, dernier trimestre (~2,2 Go une fois par trimestre)
        with local_datalake():
            return run_arcep_couverture(pipeline_ts=pipeline_timestamp())

    # ------------------------------------------------------------------ terrain et météo
    @task(execution_timeout=timedelta(minutes=30))
    def ingestion_ign_altimetrie():
        # 50 km ≈ 230 cellules : assez pour un test sans saturer l'API IGN
        with local_datalake():
            return run_ign_altimetrie(cells=grid_cells(50), pipeline_ts=pipeline_timestamp())

    @task(execution_timeout=timedelta(hours=2))
    def ingestion_open_meteo(_anfr):
        # Zones blanches calculées depuis l'ANFR de ce run (~1 800 cellules, ~3 600 appels, ~7 min)
        # Quota dépassé : les lots déjà écrits sont repris au nouvel essai
        with local_datalake():
            return run_open_meteo(pipeline_ts=pipeline_timestamp())

    @task(execution_timeout=timedelta(minutes=15))
    def ingestion_meteofrance_vigilance():
        # Carte de vigilance du matin (~05 h UTC), archive data.gouv sans clé
        with local_datalake():
            return run_meteofrance_vigilance(pipeline_ts=pipeline_timestamp())

    # ------------------------------------------------------------------ ciel
    @task(execution_timeout=timedelta(minutes=15))
    def ingestion_vizier_hipparcos():
        # Étoiles V < 3 + 33 repères de navigation (donnée de référence)
        with local_datalake():
            return run_vizier_hipparcos(pipeline_ts=pipeline_timestamp())

    @task(execution_timeout=timedelta(minutes=15))
    def ingestion_jpl_de421():
        # Éphéméride Soleil / Lune / Terre, 16,8 Mo (donnée de référence)
        with local_datalake():
            return run_jpl_de421(pipeline_ts=pipeline_timestamp())

    @task(execution_timeout=timedelta(minutes=15), retries=1, retry_delay=timedelta(hours=2))
    def ingestion_celestrak_gp():
        # Orbites Globalstar / Iridium / Inmarsat / Alphasat — un seul nouvel essai, 2 h après (règle CelesTrak)
        with local_datalake():
            return run_celestrak_gp(pipeline_ts=pipeline_timestamp())

    # ------------------------------------------------------------------ stockage
    @task(execution_timeout=timedelta(hours=1))
    def transfer_to_s3(_anfr, _meteo, _arcep, _ign, _vigilance, _vizier, _jpl, _celestrak):
        # Après toutes les ingestions : pousse le datalake local vers S3 (si le service répond)
        if not s3_reachable():
            raise AirflowSkipException(
                f"S3 injoignable ({os.getenv('S3_ENDPOINT_URL')}) : données conservées dans "
                f"{os.getenv('LOCAL_DATALAKE')}")
        return run_transfer_s3()

    @task
    def list_latest_raw(_transfer):
        # Vérifie / affiche les derniers fichiers raw/* présents sur S3
        return run_list_latest_raw()

    anfr = ingestion_anfr_antennes()
    meteo = ingestion_open_meteo(anfr)
    xfer = transfer_to_s3(
        anfr,
        meteo,
        ingestion_arcep_couverture(),
        ingestion_ign_altimetrie(),
        ingestion_meteofrance_vigilance(),
        ingestion_vizier_hipparcos(),
        ingestion_jpl_de421(),
        ingestion_celestrak_gp(),
    )
    list_latest_raw(xfer)


offgrid_safety_datalake()

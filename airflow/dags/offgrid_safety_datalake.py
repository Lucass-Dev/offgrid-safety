"""
DAG Beacon — Off-Grid Safety : ingestion des sources → datalake local → HDFS → format/usage → Kibana.

Convention : raw/<api>/<entité>/<timestamp du run>/ (timestamp = logical_date Airflow, ex. 20261216T053000Z),
identique pour toutes les tâches d'un même run.

Ordre :
    En parallèle dès le départ :
        ANFR, ARCEP, Vigilance, VizieR, JPL, CelesTrak
    Puis :
        ANFR ──> Open-Meteo et IGN (zones blanches calculées depuis l'ANFR du run)
    Fan-in :
        toutes les ingestions ──> transfer_to_hdfs
            ──> format_* (8 APIs, en parallèle)
            ──> quality_gate (contrôles bloquants : donnée fausse = run arrêté avant les croisements)
            ──> combine_ign_relief ──> index_ign_relief
            ──> combine_arcep_cells (zones blanches × couverture ARCEP)
                ──> ml_arcep_operateurs (MLlib : niveau ARCEP par opérateur, validation spatiale) ──> index_ml_arcep
            ──> combine_beacon (openmeteo + anfr + vigilance + celestrak + vizier + jpl + ign + arcep) ──> index_beacon
            ──> index_* (formatted → api-<api> pour chaque API)
            ──> index_manifests (toutes les APIs → api-*-runs)
            ──> quality_report (contrôles formatted + usage → data-quality)
            ──> pipeline_metrics (tâches, run, HDFS, ES → pipeline-metrics ; tourne même en cas d'échec,
                puis met le run en échec si une tâche n'a pas abouti)

Alerting : toute relance, tout échec de tâche et tout run en échec → index pipeline-alerts
(dashboard « Alertes du pipeline ») + webhook optionnel ALERT_WEBHOOK_URL.

Données de référence (VizieR, JPL) et ARCEP (trimestriel) : si déjà ingérées lors d'un run précédent,
la tâche ne retélécharge rien et renvoie le manifeste existant. CelesTrak : pas plus d'un téléchargement
toutes les 2 h (règle du site). Les format_* résolvent alors la dernière partition raw disponible.

Stockage : chaque ingestion écrit dans LOCAL_DATALAKE, puis transfer_hdfs pousse vers HDFS.
Les scripts peuvent aussi écrire sur S3 si S3_BUCKET est défini : local_datalake() le retire donc
pendant les ingestions (sinon Open-Meteo ne trouverait pas l'ANFR en local).
"""
import os
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.trigger import CronTriggerTimetable

from combination.arcep_cells import run as run_combine_arcep_cells
from combination.beacon import run as run_combine_beacon
from combination.ign_relief import run as run_combine_ign_relief
from formatting.anfr_antennes import run as run_format_anfr
from formatting.arcep import run as run_format_arcep
from formatting.celestrak import run as run_format_celestrak
from formatting.ign_altimetrie import run as run_format_ign
from formatting.jpl import run as run_format_jpl
from formatting.openmeteo import run as run_format_openmeteo
from export.web_runs import run as run_export_site
from formatting.vigilance import run as run_format_vigilance
from formatting.vizier import run as run_format_vizier
from indexing.anfr_antennes import run as run_index_anfr
from indexing.arcep import run as run_index_arcep
from indexing.beacon import run as run_index_beacon
from indexing.celestrak import run as run_index_celestrak
from indexing.ign_relief import run as run_index_ign_relief
from indexing.jpl import run as run_index_jpl
from indexing.manifests import run as run_index_manifests
from indexing.ml_arcep import run as run_index_ml_arcep
from indexing.openmeteo import run as run_index_openmeteo
from indexing.vigilance import run as run_index_vigilance
from indexing.vizier import run as run_index_vizier
from ingestion.anfr_antennes import run as run_anfr_antennes
from ingestion.arcep_couverture import run as run_arcep_couverture
from ingestion.celestrak_gp import run as run_celestrak_gp
from ingestion.ign_altimetrie import Cell as IGNCell, run as run_ign_altimetrie
from ingestion.jpl_de421 import run as run_jpl_de421
from ingestion.meteofrance_vigilance import run as run_meteofrance_vigilance
from ingestion.open_meteo import Storage as LakeStorage, run as run_open_meteo, zone_cells
from ingestion.transfer_hdfs import run as run_transfer_hdfs
from ingestion.vizier_hipparcos import run as run_vizier_hipparcos
from ml.arcep_operateurs import run as run_ml_arcep_operateurs
from monitoring.alerts import run_failed, task_failed, task_retry
from monitoring.metrics import run as run_pipeline_metrics
from quality.report import run as run_quality_report, run_gate as run_quality_gate


def run_moment(ctx=None) -> datetime:
    """Instant de référence du run : logical_date, ou run_after pour un run manuel
    (Airflow 3 : « airflow dags trigger » crée un run sans logical_date). Identique pour toutes les tâches du run."""
    ctx = ctx or get_current_context()
    moment = ctx.get("logical_date") or ctx["dag_run"].run_after
    return moment.astimezone(UTC)


def pipeline_timestamp() -> str:
    """Timestamp de déclenchement du run Airflow → dossier raw/<api>/<entité>/<ts>/."""
    return run_moment().strftime("%Y%m%dT%H%M%SZ")


def env_flag(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


@contextmanager
def local_datalake():
    """Pendant une ingestion : écriture dans LOCAL_DATALAKE (le transfert HDFS est fait à la fin)."""
    saved = os.environ.pop("S3_BUCKET", None)
    try:
        yield
    finally:
        if saved is not None:
            os.environ["S3_BUCKET"] = saved


@dag(
    dag_id="offgrid_safety_datalake",
    # Tous les jours à 8 h, heure de Paris (bulletin de vigilance du matin déjà publié).
    # Machine éteinte à 8 h : le run du jour part dès le redémarrage ; les jours manqués ne sont pas rejoués.
    schedule=CronTriggerTimetable("0 8 * * *", timezone="Europe/Paris"),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    # 2 tâches en parallèle (ingestions), mais une seule SparkSession à la fois :
    # pool « spark » à 1 place (créé par entrypoint.sh) → évite l'OOM JVM (exit 137)
    max_active_tasks=2,
    is_paused_upon_creation=env_flag("DAG_PAUSED_UPON_CREATION", "false"),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        # Alerting : échec définitif / relance → logs + index pipeline-alerts (+ webhook si ALERT_WEBHOOK_URL)
        "on_failure_callback": task_failed,
        "on_retry_callback": task_retry,
    },
    on_failure_callback=run_failed,
    tags=["beacon", "ingestion"],
)
def offgrid_safety_datalake():

    # ------------------------------------------------------------------ réseau mobile
    @task(execution_timeout=timedelta(minutes=30))
    def ingestion_anfr_antennes():
        # France entière, 2G/3G/4G/5G (~800 000 lignes, ~3 min) — raw/anfr/antennes/<timestamp>/
        with local_datalake():
            return run_anfr_antennes(pipeline_ts=pipeline_timestamp())

    @task(execution_timeout=timedelta(minutes=30))
    def ingestion_arcep_couverture():
        # Couverture 4G data + 2G3G voix, 4 opérateurs, dernier trimestre (~2,2 Go une fois par trimestre)
        with local_datalake():
            return run_arcep_couverture(pipeline_ts=pipeline_timestamp())

    # ------------------------------------------------------------------ terrain et météo
    @task(execution_timeout=timedelta(minutes=45))
    def ingestion_ign_altimetrie(_anfr):
        # Relief sur les MÊMES cellules zone blanche qu'Open-Meteo (cell_id identiques → jointure Beacon)
        # ~1 800 cellules x 324 points, 15 cellules / requête (5 000 points max), 5 req/s → quelques minutes
        with local_datalake():
            ts = pipeline_timestamp()
            cells, _ = zone_cells(LakeStorage(), ts)
            return run_ign_altimetrie(cells=[IGNCell(c.cell_id, c.lat, c.lon) for c in cells], pipeline_ts=ts)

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

    # ------------------------------------------------------------------ stockage HDFS + couches formatted / usage
    @task(execution_timeout=timedelta(hours=1))
    def transfer_to_hdfs(_ingestions: list):
        # Fan-in : attend la liste des ingestions (parallèles), puis pousse vers HDFS
        return run_transfer_hdfs(keep_run=pipeline_timestamp())

    # --- Formatage raw → Delta (parallèle après HDFS) ---
    @task(pool="spark")
    def format_ign_delta(_transfer):
        return run_format_ign(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_anfr_delta(_transfer):
        return run_format_anfr(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_openmeteo_delta(_transfer):
        return run_format_openmeteo(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_vigilance_delta(_transfer):
        return run_format_vigilance(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_arcep_delta(_transfer):
        # Inventaire des .gpkg.7z (binaire restant en raw)
        return run_format_arcep(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_celestrak_delta(_transfer):
        return run_format_celestrak(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_vizier_delta(_transfer):
        return run_format_vizier(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def format_jpl_delta(_transfer):
        # Métadonnées SPK (le .bsp reste binaire en raw)
        return run_format_jpl(ingest_ts=pipeline_timestamp())

    @task(pool="spark", execution_timeout=timedelta(minutes=20))
    def quality_gate(_fmt: list):
        # Barrière formatted → usage : une donnée fausse arrête le run ici, le résultat Beacon et le site gardent le dernier run valide
        result = run_quality_gate(ingest_ts=pipeline_timestamp())
        if result["blocking"]:
            # AirflowFailException : pas de relance, la même donnée échouerait encore
            raise AirflowFailException("donnée invalide : " + " ; ".join(result["blocking"]))
        return result

    @task(pool="spark")
    def combine_ign_relief(_gate):
        # Usage : KPI relief par cellule (altimétrie seule, pas de jointure ANFR)
        return run_combine_ign_relief(ingest_ts=pipeline_timestamp())

    @task(pool="spark", execution_timeout=timedelta(minutes=45))
    def combine_arcep_cells(_gate):
        # Croisement zones blanches (ANFR > 5 km) × couverture 4G officielle ARCEP des 4 opérateurs
        return run_combine_arcep_cells(ingest_ts=pipeline_timestamp())

    @task(pool="spark", execution_timeout=timedelta(minutes=30))
    def combine_beacon(_fmt: list):
        # Usage Beacon : 1 ligne / cellule zone blanche / heure → GO / PRUDENCE / NO_GO
        return run_combine_beacon(ingest_ts=pipeline_timestamp())

    @task(pool="spark", execution_timeout=timedelta(minutes=45))
    def ml_arcep_operateurs(_inputs: list):
        # ML : niveau de couverture 4G ARCEP par opérateur (ANFR + relief IGN → MLlib, baselines,
        # validation croisée spatiale par département) → usage/ml/arcep_operateurs
        return run_ml_arcep_operateurs(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_ml_arcep(_ml):
        # usage/ml/arcep_operateurs → ml-arcep-* (dashboard « ML couverture opérateurs »)
        return run_index_ml_arcep(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_beacon(_usage_beacon):
        # usage/beacon/cells_hourly → beacon-cells (carte Kibana GO / PRUDENCE / NO_GO)
        return run_index_beacon(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_ign_relief(_usage_ign):
        # Exposition métier : usage → Elasticsearch → Kibana
        return run_index_ign_relief(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_anfr_antennes(_fmt_anfr):
        # Détail ANFR formatted → api-anfr (échantillon plafonné)
        return run_index_anfr(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_openmeteo(_fmt):
        return run_index_openmeteo(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_vigilance(_fmt):
        return run_index_vigilance(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_arcep(_fmt):
        return run_index_arcep(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_celestrak(_fmt):
        return run_index_celestrak(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_vizier(_fmt):
        return run_index_vizier(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_jpl(_fmt):
        return run_index_jpl(ingest_ts=pipeline_timestamp())

    @task(pool="spark")
    def index_api_manifests(_xfer, _indexed: list):
        # Un doc run par API (manifest HDFS) → api-<api>-runs pour dashboards Kibana
        return run_index_manifests(ingest_ts=pipeline_timestamp())

    @task(pool="spark", execution_timeout=timedelta(minutes=30))
    def quality_report(_done: list):
        # Bonus qualité : règles par source sur formatted + usage → index data-quality (Kibana)
        return run_quality_report(ingest_ts=pipeline_timestamp())

    @task(pool="spark", execution_timeout=timedelta(minutes=20))
    def export_site(_done: list):
        # usage/ → usage/web/runs/<run>.json, lu par le site (service compose « web », http://localhost:8088)
        return run_export_site(ingest_ts=pipeline_timestamp())

    @task(trigger_rule="all_done", execution_timeout=timedelta(minutes=15), retries=0)
    def pipeline_metrics(_done: list):
        # Bonus monitoring : état / durée de chaque tâche, du run, de HDFS et d'ES → pipeline-metrics
        ctx = get_current_context()
        result = run_pipeline_metrics(
            ingest_ts=pipeline_timestamp(), run_id=ctx["run_id"], logical_date=run_moment(ctx)
        )
        # Airflow juge le run sur sa dernière tâche : sans cette erreur, un run incomplet serait « success »
        if result["tasks_failed"]:
            raise AirflowFailException(
                f"run incomplet : {result['tasks_failed']} tâche(s) en échec ou bloquée(s) en amont (métriques enregistrées)"
            )
        return result

    # --- Ingestions en parallèle (sauf Open-Meteo qui a besoin d'ANFR) ---
    anfr = ingestion_anfr_antennes()
    arcep = ingestion_arcep_couverture()
    ign = ingestion_ign_altimetrie(anfr)  # relief sur les zones blanches (calculées depuis l'ANFR)
    vigilance = ingestion_meteofrance_vigilance()
    vizier = ingestion_vizier_hipparcos()
    jpl = ingestion_jpl_de421()
    celestrak = ingestion_celestrak_gp()
    meteo = ingestion_open_meteo(anfr)  # dépend de l'ANFR (zones blanches)

    xfer = transfer_to_hdfs(
        [anfr, meteo, arcep, ign, vigilance, vizier, jpl, celestrak]
    )

    fmt_ign = format_ign_delta(xfer)
    fmt_anfr = format_anfr_delta(xfer)
    fmt_meteo = format_openmeteo_delta(xfer)
    fmt_vigilance = format_vigilance_delta(xfer)
    fmt_arcep = format_arcep_delta(xfer)
    fmt_celestrak = format_celestrak_delta(xfer)
    fmt_vizier = format_vizier_delta(xfer)
    fmt_jpl = format_jpl_delta(xfer)

    gate = quality_gate(
        [fmt_meteo, fmt_anfr, fmt_vigilance, fmt_arcep, fmt_celestrak, fmt_vizier, fmt_jpl, fmt_ign]
    )
    usage_ign = combine_ign_relief(gate)
    usage_arcep = combine_arcep_cells(gate)
    usage_beacon = combine_beacon([gate, usage_arcep])
    indexed_beacon = index_beacon(usage_beacon)
    indexed_ml = index_ml_arcep(ml_arcep_operateurs([usage_arcep]))
    indexed_ign = index_ign_relief(usage_ign)
    indexed_anfr = index_anfr_antennes(fmt_anfr)
    indexed_meteo = index_openmeteo(fmt_meteo)
    indexed_vigilance = index_vigilance(fmt_vigilance)
    indexed_arcep = index_arcep(fmt_arcep)
    indexed_celestrak = index_celestrak(fmt_celestrak)
    indexed_vizier = index_vizier(fmt_vizier)
    indexed_jpl = index_jpl(fmt_jpl)

    indexed_manifests = index_api_manifests(
        xfer,
        [
            indexed_ign,
            indexed_anfr,
            indexed_meteo,
            indexed_vigilance,
            indexed_arcep,
            indexed_celestrak,
            indexed_vizier,
            indexed_jpl,
        ],
    )
    quality = quality_report([indexed_manifests, indexed_beacon])
    site = export_site([quality, indexed_ml])
    pipeline_metrics([site])


offgrid_safety_datalake()

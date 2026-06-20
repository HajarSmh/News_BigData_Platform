from datetime import datetime, timedelta
import logging
import subprocess
import sys
import os

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow/scrapers")
sys.path.insert(0, "/opt/airflow/quality")

logger = logging.getLogger(__name__)

# ─── Configuration ────────────────────────────────────────────

MINIO_ENDPOINT      = os.getenv("MINIO_ENDPOINT",      "http://minio:9000")
MINIO_ROOT_USER     = os.getenv("MINIO_ROOT_USER",     "minioadmin")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET        = os.getenv("MINIO_BUCKET",        "news-lake")

default_args = {
    "owner": "data-engineer",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

dag = DAG(
    "news_full_pipeline",
    default_args=default_args,
    description="Pipeline complet : Scraping → Bronze → Silver → Gold → Qualité → Warehouse",
    schedule="0 */3 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["pipeline", "full", "production"],
)


# ─── Utilitaire Spark ─────────────────────────────────────────

def _run_spark_job(script_path: str, step_name: str) -> None:
    """
    Soumet un job Spark via docker exec sur spark-master.
    DOCKER_API_VERSION=1.44 force la compatibilité avec Docker Desktop 4.55+.
    """
    env = {
        **os.environ,
        # Aligner la version API client sur le minimum accepté par Docker Desktop
        "DOCKER_API_VERSION": "1.44",
        # Variables MinIO pour le job Spark
        "MINIO_ENDPOINT":      MINIO_ENDPOINT,
        "MINIO_ROOT_USER":     MINIO_ROOT_USER,
        "MINIO_ROOT_PASSWORD": MINIO_ROOT_PASSWORD,
        "MINIO_BUCKET":        MINIO_BUCKET,
    }

    result = subprocess.run(
        [
            "docker", "exec",
            "-e", f"MINIO_ENDPOINT={MINIO_ENDPOINT}",
            "-e", f"MINIO_ROOT_USER={MINIO_ROOT_USER}",
            "-e", f"MINIO_ROOT_PASSWORD={MINIO_ROOT_PASSWORD}",
            "-e", f"MINIO_BUCKET={MINIO_BUCKET}",
            "spark-master",
            "/opt/spark/bin/spark-submit",
            "--master", "spark://spark-master:7077",
            "--jars", "/opt/spark/jars/hadoop-aws-3.3.4.jar,/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar",
            script_path,
        ],
        capture_output=True,
        text=True,
        timeout=600,
        env=env,
    )

    if result.stdout:
        logger.info(f"[{step_name}] stdout:\n{result.stdout[-3000:]}")
    if result.stderr:
        logger.info(f"[{step_name}] stderr:\n{result.stderr[-3000:]}")

    if result.returncode != 0:
        raise Exception(
            f"{step_name} failed (exit code {result.returncode}). "
            f"Voir logs ci-dessus pour le détail."
        )

    logger.info(f"✓ {step_name} terminé")


# ─── ÉTAPE 1 : Scraping ──────────────────────────────────────

def run_scraping(**context):
    """Lancer tous les scrapers et uploader en couche Bronze."""
    from hespress_scraper import scrape_hespress
    from aljazeera_scraper import scrape_aljazeera
    from upload_minio import upload_articles_to_bronze

    results = {}

    try:
        articles = scrape_hespress(max_pages=3)
        upload_articles_to_bronze(articles, "hespress")
        results["hespress"] = len(articles)
        logger.info(f"Hespress: {len(articles)} articles uploadés")
    except Exception as e:
        logger.error(f"Erreur Hespress: {e}")
        results["hespress"] = 0

    try:
        articles = scrape_aljazeera(max_articles=20)
        upload_articles_to_bronze(articles, "aljazeera")
        results["aljazeera"] = len(articles)
        logger.info(f"Al Jazeera: {len(articles)} articles uploadés")
    except Exception as e:
        logger.error(f"Erreur Al Jazeera: {e}")
        results["aljazeera"] = 0

    total = sum(results.values())
    if total == 0:
        raise Exception("Aucun article scrapé — toutes les sources ont échoué")

    logger.info(f"Total scraping: {total} articles")
    context["task_instance"].xcom_push(key="scraping_results", value=results)
    return results


# ─── ÉTAPE 2 : Bronze → Silver ───────────────────────────────

def run_bronze_to_silver(**context):
    _run_spark_job(
        script_path="/opt/spark/work-dir/bronze_to_silver.py",
        step_name="Bronze → Silver",
    )
    return True


# ─── ÉTAPE 3 : Silver → Gold ─────────────────────────────────

def run_silver_to_gold(**context):
    _run_spark_job(
        script_path="/opt/spark/work-dir/silver_to_gold.py",
        step_name="Silver → Gold",
    )
    return True


# ─── ÉTAPE 4 : Contrôles qualité ─────────────────────────────

def run_quality(**context):
    """Exécuter les contrôles Great Expectations."""
    from run_expectations import run_quality_checks

    report = run_quality_checks()

    logger.info(f"Qualité: {'✅' if report['success'] else '❌'}")
    logger.info(
        f"  Règles: {report['expectations_passed']}/{report['expectations_run']} passées"
    )

    if not report["success"]:
        logger.warning("Contrôles qualité échoués — pipeline continue")
        for fc in report.get("failed_checks", []):
            logger.warning(f"  FAIL: {fc['column']} — {fc['expectation']}")

    context["task_instance"].xcom_push(key="quality_report", value=report)
    return report


# ─── ÉTAPE 5 : Chargement vers PostgreSQL ────────────────────

def run_warehouse_load(**context):
    """Charger les données Gold vers PostgreSQL."""
    result = subprocess.run(
        ["python", "/opt/airflow/warehouse/load_gold_to_pg.py"],
        capture_output=True,
        text=True,
        timeout=300,
        env={**os.environ},
    )

    if result.stdout:
        logger.info(f"[warehouse] stdout:\n{result.stdout[-1000:]}")
    if result.stderr:
        logger.info(f"[warehouse] stderr:\n{result.stderr[-1000:]}")

    if result.returncode != 0:
        raise Exception("Gold to PostgreSQL load failed — voir logs ci-dessus")

    logger.info("✓ Données Gold chargées dans PostgreSQL")
    return True


# ─── ÉTAPE 6 : Résumé final ──────────────────────────────────

def run_summary(**context):
    """Logger un résumé du pipeline complet."""
    ti = context["task_instance"]
    scraping_results = ti.xcom_pull(task_ids="scraping",       key="scraping_results") or {}
    quality_report   = ti.xcom_pull(task_ids="quality_checks", key="quality_report")   or {}

    logger.info("═" * 50)
    logger.info("PIPELINE TERMINÉ")
    logger.info("  Articles scrapés:")
    for src, cnt in scraping_results.items():
        logger.info(f"    {src}: {cnt}")
    logger.info(f"  Qualité: {'✅' if quality_report.get('success') else '⚠️'}")
    logger.info("═" * 50)
    return scraping_results


# ─── Définition des tâches ────────────────────────────────────

t1_scraping = PythonOperator(
    task_id="scraping",
    python_callable=run_scraping,
    dag=dag,
)

t2_bronze_silver = PythonOperator(
    task_id="bronze_to_silver",
    python_callable=run_bronze_to_silver,
    dag=dag,
)

t3_silver_gold = PythonOperator(
    task_id="silver_to_gold",
    python_callable=run_silver_to_gold,
    dag=dag,
)

t4_quality = PythonOperator(
    task_id="quality_checks",
    python_callable=run_quality,
    dag=dag,
)

t5_warehouse = PythonOperator(
    task_id="warehouse_load",
    python_callable=run_warehouse_load,
    dag=dag,
)

t6_summary = PythonOperator(
    task_id="summary",
    python_callable=run_summary,
    dag=dag,
    trigger_rule="all_done",
)

# ─── Ordre d'exécution ────────────────────────────────────────
t1_scraping >> t2_bronze_silver >> t3_silver_gold >> t4_quality >> t5_warehouse >> t6_summary
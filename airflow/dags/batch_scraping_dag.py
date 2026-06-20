from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import sys
import json
import logging

# Ajouter le chemin des scrapers
sys.path.insert(0, "/opt/airflow/scrapers")

logger = logging.getLogger(__name__)

default_args = {
    "owner": "data-engineer",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "news_batch_scraping",
    default_args=default_args,
    description="Scraping horaire des articles de presse",
    schedule_interval="0 * * * *",  # Toutes les heures
    catchup=False,
    max_active_runs=1,
    tags=["scraping", "batch", "bronze"],
)


def task_scrape_hespress(**context):
    """Scraper Hespress et uploader vers MinIO."""
    from hespress_scraper import scrape_hespress
    from upload_minio import upload_articles_to_bronze

    logger.info("Démarrage scraping Hespress...")
    articles = scrape_hespress(max_pages=3)

    if not articles:
        logger.warning("Aucun article Hespress scrापé")
        return {"count": 0, "path": None}

    path = upload_articles_to_bronze(articles, "hespress")
    logger.info(f"Hespress: {len(articles)} articles → {path}")

    # Passer les métadonnées à la tâche suivante via XCom
    return {"count": len(articles), "path": path, "source": "hespress"}


def task_scrape_aljazeera(**context):
    """Scraper Al Jazeera et uploader vers MinIO."""
    from aljazeera_scraper import scrape_aljazeera
    from upload_minio import upload_articles_to_bronze

    logger.info("Démarrage scraping Al Jazeera...")
    articles = scrape_aljazeera(max_articles=20)

    if not articles:
        logger.warning("Aucun article Al Jazeera scrापé")
        return {"count": 0, "path": None}

    path = upload_articles_to_bronze(articles, "aljazeera")
    logger.info(f"Al Jazeera: {len(articles)} articles → {path}")

    return {"count": len(articles), "path": path, "source": "aljazeera"}


def task_scrape_bbc(**context):
    """Lancer le spider Scrapy BBC."""
    import subprocess

    result = subprocess.run(
        ["python", "/opt/airflow/scrapers/bbc_scraper.py"],
        capture_output=True,
        text=True,
        timeout=300,
    )

    if result.returncode != 0:
        logger.error(f"Erreur BBC scraper: {result.stderr}")
        raise Exception(f"BBC scraping failed: {result.stderr}")

    # Lire le fichier de sortie et uploader
    from upload_minio import upload_articles_to_bronze

    with open("/tmp/bbc_articles.json", "r") as f:
        articles = json.load(f)

    if articles:
        path = upload_articles_to_bronze(articles, "bbc")
        return {"count": len(articles), "path": path, "source": "bbc"}

    return {"count": 0, "path": None}


def task_log_summary(**context):
    """Logger un résumé de la collecte."""
    ti = context["task_instance"]

    sources = ["scrape_hespress", "scrape_aljazeera", "scrape_bbc"]
    total = 0

    for src in sources:
        result = ti.xcom_pull(task_ids=src)
        if result and result.get("count"):
            total += result["count"]
            logger.info(f"  {src}: {result['count']} articles → {result['path']}")

    logger.info(f"TOTAL collecte: {total} articles")
    return {"total": total}


# Définition des tâches
scrape_hespress = PythonOperator(
    task_id="scrape_hespress",
    python_callable=task_scrape_hespress,
    dag=dag,
)

scrape_aljazeera = PythonOperator(
    task_id="scrape_aljazeera",
    python_callable=task_scrape_aljazeera,
    dag=dag,
)

scrape_bbc = PythonOperator(
    task_id="scrape_bbc",
    python_callable=task_scrape_bbc,
    dag=dag,
)

log_summary = PythonOperator(
    task_id="log_summary",
    python_callable=task_log_summary,
    dag=dag,
)

# Ordre d'exécution : scraping en parallèle, puis résumé
[scrape_hespress, scrape_aljazeera, scrape_bbc] >> log_summary
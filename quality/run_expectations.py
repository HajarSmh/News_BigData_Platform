# Colonnes Silver réelles : id, title, author, published_at, category,
#                           content, url, scraped_at, word_count

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
import pandas as pd
import json
import os
import io
import boto3
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",      "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER",     "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET",        "news-lake")


def load_silver_sample(n_rows: int = 5000) -> pd.DataFrame:
    """Charger un échantillon des données Silver depuis MinIO."""
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    response = s3.list_objects_v2(Bucket=MINIO_BUCKET, Prefix="silver/")
    parquet_files = [
        obj["Key"]
        for obj in response.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    ]

    if not parquet_files:
        logger.warning("Aucun fichier Parquet Silver trouvé")
        return pd.DataFrame()

    dfs = []
    for key in parquet_files[:5]:
        obj = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        dfs.append(df)

    df_all = pd.concat(dfs, ignore_index=True)
    logger.info(f"Données chargées: {len(df_all)} lignes, colonnes: {df_all.columns.tolist()}")
    return df_all.head(n_rows)


def build_context() -> gx.DataContext:
    """
    Contexte Great Expectations en mémoire avec datasource Pandas.
    Aucun fichier great_expectations.yml requis.
    """
    context = gx.get_context(mode="ephemeral")

    context.add_datasource(
        name="news_articles_datasource",
        class_name="Datasource",
        module_name="great_expectations.datasource",
        execution_engine={
            "class_name": "PandasExecutionEngine",
            "module_name": "great_expectations.execution_engine",
        },
        data_connectors={
            "runtime_connector": {
                "class_name": "RuntimeDataConnector",
                "module_name": "great_expectations.datasource.data_connector",
                "batch_identifiers": ["batch_id", "source"],
            }
        },
    )
    return context


def define_expectations(validator):
    """
    Règles qualité adaptées aux colonnes réelles du Silver :
    id, title, author, published_at, category, content, url, scraped_at, word_count
    """

    # ── COMPLÉTUDE ──────────────────────────────────────────────

    # id obligatoire et unique
    validator.expect_column_values_to_not_be_null(
        column="id",
        meta={"category": "completeness", "description": "L'identifiant est obligatoire"}
    )
    validator.expect_column_values_to_be_unique(
        column="id",
        meta={"category": "uniqueness", "description": "Pas de doublons d'id"}
    )

    # titre obligatoire, longueur valide
    validator.expect_column_values_to_not_be_null(
        column="title",
        meta={"category": "completeness", "description": "Le titre est obligatoire"}
    )
    validator.expect_column_value_lengths_to_be_between(
        column="title", min_value=5, max_value=500,
        meta={"category": "validity", "description": "Titre entre 5 et 500 caractères"}
    )

    # contenu obligatoire
    validator.expect_column_values_to_not_be_null(
        column="content",
        meta={"category": "completeness", "description": "Le contenu est obligatoire"}
    )

    # URL obligatoire et unique
    validator.expect_column_values_to_not_be_null(
        column="url",
        meta={"category": "completeness", "description": "L'URL est obligatoire"}
    )
    validator.expect_column_values_to_be_unique(
        column="url",
        meta={"category": "uniqueness", "description": "Pas de doublons d'URL"}
    )

    # date de publication obligatoire
    validator.expect_column_values_to_not_be_null(
        column="published_at",
        meta={"category": "completeness", "description": "Date de publication obligatoire"}
    )

    # date de scraping obligatoire
    validator.expect_column_values_to_not_be_null(
        column="scraped_at",
        meta={"category": "completeness", "description": "Date de scraping obligatoire"}
    )

    # ── VALIDITÉ ────────────────────────────────────────────────

    # word_count positif et minimum 10 mots
    validator.expect_column_values_to_be_between(
        column="word_count", min_value=1,
        meta={"category": "validity", "description": "Nombre de mots doit être positif"}
    )
    validator.expect_column_values_to_be_between(
        column="word_count", min_value=10,
        mostly=0.80,  # tolérance 20% pour les articles courts
        meta={"category": "validity", "description": "Minimum 10 mots dans 80% des articles"}
    )

    # ── COHÉRENCE ───────────────────────────────────────────────

    # catégorie présente dans 90% des cas
    validator.expect_column_values_to_not_be_null(
        column="category",
        mostly=0.90,
        meta={"category": "completeness", "description": "Catégorie présente dans 90% des cas"}
    )

    # auteur présent dans 80% des cas (peut être absent)
    validator.expect_column_values_to_not_be_null(
        column="author",
        mostly=0.80,
        meta={"category": "completeness", "description": "Auteur présent dans 80% des cas"}
    )

    # ── VOLUME ──────────────────────────────────────────────────

    validator.expect_table_row_count_to_be_between(
        min_value=1,
        meta={"category": "completeness", "description": "Au moins 1 article dans le dataset"}
    )

    # toutes les colonnes attendues sont présentes
    validator.expect_table_columns_to_match_set(
        column_set=["id", "title", "author", "published_at", "category",
                    "content", "url", "scraped_at", "word_count"],
        exact_match=False,  # accepte des colonnes supplémentaires
        meta={"category": "schema", "description": "Colonnes Silver attendues présentes"}
    )

    return validator


def run_quality_checks() -> dict:
    """Exécuter tous les contrôles qualité et retourner le rapport."""
    logger.info("Démarrage des contrôles qualité...")

    df = load_silver_sample()
    if df.empty:
        logger.error("Aucune donnée à valider")
        return {
            "success": False,
            "error": "No data",
            "timestamp": datetime.utcnow().isoformat(),
            "total_rows": 0,
            "expectations_run": 0,
            "expectations_passed": 0,
            "expectations_failed": 0,
            "failed_checks": [],
        }

    context = build_context()
    suite_name = "news_articles_quality_suite"

    try:
        suite = context.get_expectation_suite(suite_name)
    except Exception:
        suite = context.add_expectation_suite(suite_name)

    batch_request = RuntimeBatchRequest(
        datasource_name="news_articles_datasource",
        data_connector_name="runtime_connector",
        data_asset_name="silver_articles",
        runtime_parameters={"batch_data": df},
        batch_identifiers={
            "batch_id": datetime.utcnow().strftime("%Y%m%d_%H%M%S"),
            "source": "silver_layer",
        },
    )

    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite=suite,
    )

    validator = define_expectations(validator)
    validator.save_expectation_suite()

    results = validator.validate()

    report = {
        "timestamp": datetime.utcnow().isoformat(),
        "success": results.success,
        "total_rows": len(df),
        "expectations_run": 0,
        "expectations_passed": 0,
        "expectations_failed": 0,
        "failed_checks": [],
    }

    for result in results.results:

        report["expectations_run"] += 1

        if result.success:
            report["expectations_passed"] += 1
        else:
            report["expectations_failed"] += 1

            report["failed_checks"].append({
                "expectation": result.expectation_config.expectation_type,
                "column": result.expectation_config.kwargs.get("column", "N/A"),
                "details": str(result.result),
            })

    logger.info(f"\n{'═' * 50}")
    logger.info(f"RAPPORT QUALITÉ — {'✅ SUCCÈS' if report['success'] else '❌ ÉCHEC'}")
    logger.info(f"  Total lignes   : {report['total_rows']}")
    logger.info(f"  Règles testées : {report['expectations_run']}")
    logger.info(f"  Réussies       : {report['expectations_passed']}")
    logger.info(f"  Échouées       : {report['expectations_failed']}")

    if report["failed_checks"]:
        logger.warning("  Règles échouées :")
        for fc in report["failed_checks"]:
            logger.warning(f"    - {fc['column']} : {fc['expectation']}")

    return report


if __name__ == "__main__":
    report = run_quality_checks()
    print(json.dumps(report, indent=2, ensure_ascii=False))
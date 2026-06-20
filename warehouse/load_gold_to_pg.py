import os
import io
import logging
import psycopg2
import psycopg2.extras
import boto3
import pandas as pd
from datetime import datetime

# Configuration du Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration PostgreSQL
PG_CONFIG = {
    "host":     os.getenv("POSTGRES_HOST",     "postgres"),
    "port":     int(os.getenv("POSTGRES_PORT", 5432)),
    "user":     os.getenv("POSTGRES_USER",     "airflow"),
    "password": os.getenv("POSTGRES_PASSWORD", "airflow"),
    "dbname":   os.getenv("POSTGRES_DB",       "airflow"),
}

# Configuration MinIO
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "news-lake")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def read_parquet_from_minio(prefix: str) -> pd.DataFrame:
    """Lit tous les fichiers Parquet d'un dossier MinIO et gère les colonnes partitionnées."""
    s3 = get_s3_client()
    dfs = []

    response = s3.list_objects_v2(Bucket=MINIO_BUCKET, Prefix=prefix)
    files = [obj["Key"] for obj in response.get("Contents", [])
             if obj["Key"].endswith(".parquet")]

    if not files:
        logger.warning(f"⚠️ Aucun fichier Parquet trouvé dans le préfixe: {prefix}")
        return pd.DataFrame()

    for key in files:
        obj = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        
        # --- GESTION DES PARTITIONS (Source / Language) ---
        # Si Spark a partitionné par source=X/language=Y, ces colonnes sont dans le chemin (key)
        # mais peuvent être absentes ou NULL dans le contenu du fichier.
        if "source=" in key:
            source_val = key.split("source=")[1].split("/")[0]
            df["source"] = source_val
        if "language=" in key:
            lang_val = key.split("language=")[1].split("/")[0]
            df["language"] = lang_val

        dfs.append(df)
        logger.info(f"  Lu: {key} ({len(df)} lignes)")

    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


def get_pg_connection():
    return psycopg2.connect(**PG_CONFIG)


def load_fact_articles():
    """Charge les articles de Silver vers PostgreSQL (Fact Table)."""
    logger.info("🚀 Chargement Silver → fact_articles...")
    df = read_parquet_from_minio("silver/")
    
    if df.empty:
        logger.warning("⚠️ Layer Silver vide. Rien à charger.")
        return

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            sql = """
                INSERT INTO news_dw.fact_articles 
                (id, title, author, published_at, category, content, source, url, language, word_count)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (url) DO NOTHING;
            """
            data = []
            for _, row in df.iterrows():
                # Nettoyage final pour éviter les violations de contrainte NOT NULL
                source = row.get("source") if pd.notna(row.get("source")) else "unknown"
                lang = row.get("language") if pd.notna(row.get("language")) else "en"
                
                data.append((
                    str(row.get("id")),
                    row.get("title"),
                    row.get("author"),
                    str(row.get("published_at")) if pd.notna(row.get("published_at")) else None,
                    row.get("category"),
                    row.get("content"),
                    source,
                    row.get("url"),
                    lang,
                    int(row.get("word_count", 0)) if pd.notna(row.get("word_count")) else 0
                ))
            
            psycopg2.extras.execute_batch(cur, sql, data, page_size=500)
            conn.commit()
            logger.info(f"✅ {len(data)} articles synchronisés dans fact_articles.")
    except Exception as e:
        logger.error(f"❌ Erreur fact_articles: {e}")
    finally:
        conn.close()


def load_articles_per_day():
    """Charger les agrégations journalières → PostgreSQL."""
    logger.info("📊 Chargement articles_per_day...")
    df = read_parquet_from_minio("gold/articles_per_day_source/")
    if df.empty: return

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            sql = """
                INSERT INTO news_dw.agg_articles_per_day
                    (pub_date, source, article_count, avg_word_count, total_words)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (pub_date, source)
                DO UPDATE SET
                    article_count  = EXCLUDED.article_count,
                    avg_word_count = EXCLUDED.avg_word_count,
                    total_words    = EXCLUDED.total_words,
                    created_at     = NOW()
            """
            data = []
            for _, row in df.iterrows():
                data.append((
                    str(row.get("pub_date", "")),
                    str(row.get("source", "unknown")),
                    int(row.get("article_count", 0)),
                    float(row.get("avg_word_count", 0)) if pd.notna(row.get("avg_word_count")) else 0,
                    int(row.get("total_words", 0)) if pd.notna(row.get("total_words")) else 0,
                ))
            psycopg2.extras.execute_batch(cur, sql, data, page_size=500)
            conn.commit()
            logger.info(f"✓ articles_per_day: {len(data)} lignes insérées")
    finally:
        conn.close()


def load_keywords():
    """Charger les mots-clés → PostgreSQL."""
    logger.info("🔑 Chargement keywords...")
    df = read_parquet_from_minio("gold/top_keywords/")
    if df.empty: return

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM news_dw.agg_keywords") # On repart à neuf pour les keywords
            sql = "INSERT INTO news_dw.agg_keywords (word, source, frequency) VALUES (%s, %s, %s)"
            data = [(str(r.get("word")), str(r.get("source")), int(r.get("frequency"))) for _, r in df.iterrows()]
            psycopg2.extras.execute_batch(cur, sql, data[:1000], page_size=500)
            conn.commit()
            logger.info(f"✓ keywords: {len(data)} insérés")
    finally:
        conn.close()


def load_category_stats():
    """Charger les stats par catégorie → PostgreSQL."""
    logger.info("📁 Chargement category_stats...")
    df = read_parquet_from_minio("gold/articles_per_category/")
    if df.empty: return

    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            sql = """
                INSERT INTO news_dw.agg_articles_per_category
                    (category, source, language, article_count, avg_word_count, latest_date)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (category, source, language)
                DO UPDATE SET
                    article_count  = EXCLUDED.article_count,
                    avg_word_count = EXCLUDED.avg_word_count,
                    latest_date    = EXCLUDED.latest_date,
                    created_at     = NOW()
            """
            data = []
            for _, row in df.iterrows():
                data.append((
                    str(row.get("category", "general")),
                    str(row.get("source", "unknown")),
                    str(row.get("language", "en")),
                    int(row.get("article_count", 0)),
                    float(row.get("avg_word_count", 0)) if pd.notna(row.get("avg_word_count")) else 0,
                    str(row.get("latest_article_date")) if pd.notna(row.get("latest_article_date")) else None,
                ))
            psycopg2.extras.execute_batch(cur, sql, data, page_size=500)
            conn.commit()
            logger.info(f"✓ category_stats: {len(data)} lignes insérées")
    finally:
        conn.close()


def run_gold_to_warehouse():
    print("\n" + "═" * 50)
    print("  SYNCHRONISATION : MINIO ➔ POSTGRESQL")
    print("═" * 50)

    # Lancement des étapes
    load_fact_articles()   # Remplace load_silver_to_fact_table
    load_articles_per_day()
    load_keywords()
    load_category_stats()

    print("\n✅ Synchronisation terminée avec succès !")


if __name__ == "__main__":
    run_gold_to_warehouse()
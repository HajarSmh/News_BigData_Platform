import re
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, IntegerType
from pyspark.sql.functions import udf, col, trim, lower, regexp_replace, length, when
import sys

# ─── Configuration ────────────────────────────────────────────
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "news-lake")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["JAVA_TOOL_OPTIONS"] = "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED"



def create_spark_session() -> SparkSession:
    """Créer une session Spark configurée pour MinIO."""
    return (
        SparkSession.builder
        .appName("NewsTransform_Bronze_Silver")
        .master("local[*]")
        .config("spark.driver.extraJavaOptions", 
                "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED "
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED "
                "--add-opens=java.base/java.lang=ALL-UNNAMED "
                "--add-opens=java.base/java.util=ALL-UNNAMED")
        .config("spark.executor.extraJavaOptions", 
                "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED "
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


# ─── UDFs (User Defined Functions) ───────────────────────────

@udf(StringType())
def clean_html(text: str) -> str:
    """Supprimer les balises HTML et nettoyer le texte."""
    if not text:
        return ""
    # Supprimer les balises HTML
    text = re.sub(r"<[^>]+>", " ", text)
    # Décoder les entités HTML communes
    html_entities = {
        "&amp;": "&", "&lt;": "<", "&gt;": ">",
        "&nbsp;": " ", "&quot;": '"', "&#39;": "'",
        "&apos;": "'", "&hellip;": "...",
    }
    for entity, char in html_entities.items():
        text = text.replace(entity, char)
    # Supprimer les URLs
    text = re.sub(r"https?://\S+", "", text)
    # Supprimer les caractères spéciaux multiples
    text = re.sub(r"[^\w\s.,!?;:()\-\"'àâäéèêëïîôùûüç\u0600-\u06FF]", " ", text)
    # Normaliser les espaces
    text = re.sub(r"\s+", " ", text).strip()
    return text


@udf(StringType())
def normalize_date(date_str: str) -> str:
    """Normaliser les formats de date vers ISO 8601."""
    if not date_str:
        return None

    formats = [
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%fZ",
        "%Y-%m-%d %H:%M:%S",
        "%d/%m/%Y %H:%M",
        "%d-%m-%Y",
        "%Y-%m-%d",
    ]

    date_str = date_str.strip()
    for fmt in formats:
        try:
            dt = datetime.strptime(date_str, fmt)
            return dt.strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue

    # Dernière tentative : extraire une date depuis une chaîne mixte
    match = re.search(r"\d{4}-\d{2}-\d{2}", date_str)
    if match:
        return match.group(0) + " 00:00:00"

    return None


@udf(StringType())
def detect_language(text: str) -> str:
    """Détecter la langue du texte."""
    if not text or len(text) < 20:
        return "unknown"
    try:
        from langdetect import detect
        return detect(text)
    except Exception:
        # Détection basique par caractères arabes
        arabic_chars = sum(1 for c in text if "\u0600" <= c <= "\u06FF")
        if arabic_chars / max(len(text), 1) > 0.3:
            return "ar"
        return "en"


@udf(IntegerType())
def count_words(text: str) -> int:
    """Compter les mots dans un texte."""
    if not text:
        return 0
    return len(text.split())


def run_bronze_to_silver():
    """Pipeline principal Bronze → Silver."""
    spark = create_spark_session()

    print("═" * 60)
    print("  TRANSFORMATION : BRONZE → SILVER")
    print("═" * 60)

    # ── 1. Lire les données Bronze ────────────────────────────
    bronze_path = f"s3a://{MINIO_BUCKET}/bronze/"
    print(f"\n📂 Lecture Bronze: {bronze_path}")

    df_bronze = (
        spark.read
        .option("multiline", "true")
        .option("encoding", "UTF-8")
        .json(bronze_path)
    )

    print(f"  Articles Bronze lus: {df_bronze.count()}")
    df_bronze.printSchema()

    # ── 2. Déduplication ─────────────────────────────────────
    print("\n🔄 Déduplication...")
    df_dedup = df_bronze.dropDuplicates(["url"]).dropDuplicates(["id"])
    print(f"  Après dédup: {df_dedup.count()} articles")

    # ── 3. Filtrage des lignes nulles ─────────────────────────
    df_filtered = df_dedup.filter(
        col("title").isNotNull() &
        col("content").isNotNull() &
        col("url").isNotNull() &
        (length(col("title")) > 5) &
        (length(col("content")) > 50)
    )
    print(f"  Après filtrage: {df_filtered.count()} articles")

    # ── 4. Nettoyage HTML ─────────────────────────────────────
    print("\n🧹 Nettoyage HTML...")
    df_clean = df_filtered.withColumn("content_clean", clean_html(col("content")))
    df_clean = df_clean.withColumn("title_clean", clean_html(col("title")))

    # ── 5. Normalisation ──────────────────────────────────────
    print("\n📏 Normalisation...")
    df_normalized = (
        df_clean
        # Normaliser la source en minuscules
        .withColumn("source", lower(trim(col("source"))))
        # Normaliser la catégorie
        .withColumn("category", lower(trim(col("category"))))
        # Normaliser les dates
        .withColumn("published_at_norm", normalize_date(col("published_at")))
        # Nettoyer l'auteur
        .withColumn("author_clean", trim(col("author")))
        # Compter les mots du contenu nettoyé
        .withColumn("word_count_clean", count_words(col("content_clean")))
    )

    # ── 6. Détection de langue ────────────────────────────────
    print("\n🌍 Détection de langue...")
    # Utiliser la langue existante si disponible, sinon détecter
    df_lang = df_normalized.withColumn(
        "language_detected",
        when(col("language").isNotNull() & (length(col("language")) == 2), col("language"))
        .otherwise(detect_language(col("content_clean")))
    )

    # ── 7. Sélection et renommage final ───────────────────────
    df_silver = df_lang.select(
        col("id"),
        col("title_clean").alias("title"),
        col("author_clean").alias("author"),
        col("published_at_norm").alias("published_at"),
        col("category"),
        col("content_clean").alias("content"),
        col("source"),
        col("url"),
        col("scraped_at"),
        col("language_detected").alias("language"),
        col("word_count_clean").alias("word_count"),
    ).filter(col("published_at").isNotNull())

    print(f"\n✅ Articles Silver: {df_silver.count()}")

    # ── 8. Écrire en Silver ───────────────────────────────────
    silver_path = f"s3a://{MINIO_BUCKET}/silver/"
    print(f"\n💾 Écriture Silver: {silver_path}")

    (
        df_silver
        .repartition(4)
        .write
        .mode("append")
        .partitionBy("source", "language")
        .parquet(silver_path)
    )

    print(f"\n✅ Transformation Bronze → Silver terminée!")
    print(f"   Path: {silver_path}")
    spark.stop()


if __name__ == "__main__":
    run_bronze_to_silver()
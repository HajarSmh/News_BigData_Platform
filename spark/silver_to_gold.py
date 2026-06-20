import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, count, desc, explode, split, lower, trim, length

MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET     = os.getenv("MINIO_BUCKET", "news-lake")

# Mots vides (stop words) pour l'analyse des mots-clés
STOP_WORDS = {
    "the", "a", "an", "and", "or", "but", "in", "on", "at", "to",
    "for", "of", "with", "is", "are", "was", "were", "be", "been",
    "have", "has", "had", "do", "does", "did", "will", "would", "could",
    "should", "may", "might", "that", "this", "these", "those", "from",
    "by", "as", "it", "its", "not", "no", "so", "if", "when",
    # Mots arabes communs
    "في", "من", "على", "إلى", "أن", "هذا", "هذه", "التي", "الذي",
    "كان", "كانت", "قد", "لا", "ما", "عن", "مع",
}


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("NewsTransform_Silver_Gold")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def run_silver_to_gold():
    """Pipeline Silver → Gold : agrégations analytiques."""
    spark = create_spark_session()

    print("═" * 60)
    print("  TRANSFORMATION : SILVER → GOLD")
    print("═" * 60)

    # ── Lire les données Silver ───────────────────────────────
    silver_path = f"s3a://{MINIO_BUCKET}/silver/"
    df_silver = spark.read.parquet(silver_path)
    df_silver.cache()
    total = df_silver.count()
    print(f"\n📂 Articles Silver lus: {total}")

    # Ajouter des colonnes temporelles
    df = df_silver.withColumn(
        "pub_date", F.to_date(col("published_at"))
    ).withColumn(
        "pub_year", F.year(col("published_at"))
    ).withColumn(
        "pub_month", F.month(col("published_at"))
    ).withColumn(
        "pub_day", F.dayofmonth(col("published_at"))
    )

    gold_path = f"s3a://{MINIO_BUCKET}/gold/"

    # ── Table Gold 1: Articles par jour et par source ─────────
    print("\n📊 Calcul: articles_per_day_source...")
    df_per_day_source = (
        df.groupBy("pub_date", "source")
        .agg(
            count("id").alias("article_count"),
            F.avg("word_count").alias("avg_word_count"),
            F.sum("word_count").alias("total_words"),
        )
        .orderBy(desc("pub_date"), desc("article_count"))
    )

    (
        df_per_day_source.write
        .mode("overwrite")
        .parquet(f"{gold_path}articles_per_day_source/")
    )
    print(f"   ✓ Enregistrements: {df_per_day_source.count()}")

    # ── Table Gold 2: Articles par catégorie ──────────────────
    print("\n📊 Calcul: articles_per_category...")
    df_per_category = (
        df.groupBy("category", "source", "language")
        .agg(
            count("id").alias("article_count"),
            F.avg("word_count").alias("avg_word_count"),
            F.max("pub_date").alias("latest_article_date"),
        )
        .filter(col("category").isNotNull() & (length(col("category")) > 0))
        .orderBy(desc("article_count"))
    )

    (
        df_per_category.write
        .mode("overwrite")
        .parquet(f"{gold_path}articles_per_category/")
    )
    print(f"   ✓ Enregistrements: {df_per_category.count()}")

    # ── Table Gold 3: Top mots-clés (tendances) ───────────────
    print("\n📊 Calcul: top_keywords...")
    # Tokeniser le contenu
    df_words = (
        df.withColumn("word", explode(split(lower(col("content")), r"[\s\.,!?;:()\-\"]+")))
        .filter(
            (length(col("word")) > 3) &
            (~col("word").isin(list(STOP_WORDS)))
        )
    )

    df_keywords = (
        df_words.groupBy("word", "source")
        .agg(count("*").alias("frequency"))
        .filter(col("frequency") > 5)
        .orderBy(desc("frequency"))
        .limit(500)
    )

    (
        df_keywords.write
        .mode("overwrite")
        .parquet(f"{gold_path}top_keywords/")
    )
    print(f"   ✓ Mots-clés: {df_keywords.count()}")

    # ── Table Gold 4: Statistiques par langue ─────────────────
    print("\n📊 Calcul: stats_per_language...")
    df_per_lang = (
        df.groupBy("language", "pub_year", "pub_month")
        .agg(
            count("id").alias("article_count"),
            F.avg("word_count").alias("avg_word_count"),
        )
        .orderBy("pub_year", "pub_month", desc("article_count"))
    )

    (
        df_per_lang.write
        .mode("overwrite")
        .parquet(f"{gold_path}stats_per_language/")
    )

    # ── Table Gold 5: Tendances hebdomadaires ─────────────────
    print("\n📊 Calcul: weekly_trends...")
    df_weekly = (
        df.withColumn("week", F.weekofyear(col("pub_date")))
        .groupBy("pub_year", "week", "source", "category")
        .agg(count("id").alias("article_count"))
        .orderBy(desc("pub_year"), desc("week"), desc("article_count"))
    )

    (
        df_weekly.write
        .mode("overwrite")
        .parquet(f"{gold_path}weekly_trends/")
    )

    print(f"\n✅ Transformation Silver → Gold terminée!")
    print(f"   Tables Gold disponibles dans: {gold_path}")

    df_silver.unpersist()
    spark.stop()


if __name__ == "__main__":
    run_silver_to_gold()
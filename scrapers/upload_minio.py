import boto3
import json
import os
import logging
from datetime import datetime
from botocore.exceptions import ClientError
# Crucial pour la compatibilité Python 3.8
from typing import Union, List, Dict, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration MinIO
MINIO_ENDPOINT    = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY  = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY  = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET      = os.getenv("MINIO_BUCKET", "news-lake")


def get_s3_client():
    """Créer un client S3 compatible MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def upload_articles_to_bronze(articles: List[Dict], source: str) -> str:
    """Uploader les articles en couche Bronze du Data Lake."""
    client = get_s3_client()

    # Chemin partitionné par date (format Hive-compatible)
    now = datetime.utcnow()
    key = (
        f"bronze/source={source}/"
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"articles_{now.strftime('%H%M%S')}.json"
    )

    # Convertir en JSON
    payload = json.dumps(articles, ensure_ascii=False, indent=2)

    try:
        client.put_object(
            Bucket=MINIO_BUCKET,
            Key=key,
            Body=payload.encode("utf-8"),
            ContentType="application/json",
            Metadata={
                "source": source,
                "article_count": str(len(articles)),
                "ingestion_timestamp": now.isoformat(),
            },
        )
        logger.info(f"✓ Uploadé vers MinIO: s3://{MINIO_BUCKET}/{key}")
        return f"s3://{MINIO_BUCKET}/{key}"

    except ClientError as e:
        logger.error(f"Erreur upload MinIO: {e}")
        raise


def list_bronze_files(source: Optional[str] = None) -> List[str]:
    """Lister les fichiers dans la couche Bronze."""
    client = get_s3_client()
    prefix = f"bronze/source={source}/" if source else "bronze/"

    response = client.list_objects_v2(Bucket=MINIO_BUCKET, Prefix=prefix)
    files = [obj["Key"] for obj in response.get("Contents", [])]
    return files


def download_from_minio(key: str) -> Union[Dict, List]:
    """Télécharger et parser un fichier JSON depuis MinIO."""
    client = get_s3_client()
    obj = client.get_object(Bucket=MINIO_BUCKET, Key=key)
    return json.loads(obj["Body"].read().decode("utf-8"))


if __name__ == "__main__":
    # Test d'upload
    sample = [{
        "id": "test-001",
        "title": "Article de test",
        "author": "Auteur Test",
        "published_at": datetime.utcnow().isoformat(),
        "category": "test",
        "content": "Contenu de test pour valider l'upload vers MinIO.",
        "source": "test",
        "url": "https://example.com/article-test",
        "scraped_at": datetime.utcnow().isoformat(),
        "language": "fr",
        "word_count": 10,
    }]
    path = upload_articles_to_bronze(sample, "test")
    print(f"Test réussi: {path}")
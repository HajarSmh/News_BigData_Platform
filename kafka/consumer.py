import json
import os
import logging
import signal
import sys
from datetime import datetime
from collections import defaultdict
from kafka import KafkaConsumer
from kafka.errors import KafkaError

sys.path.insert(0, "../scrapers")
from upload_minio import upload_articles_to_bronze, get_s3_client

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BROKER    = os.getenv("KAFKA_BROKER", "localhost:29092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "news-articles")
CONSUMER_GROUP  = "news-consumer-group"
BATCH_SIZE      = 10   # Nombre d'articles avant flush vers MinIO
BATCH_TIMEOUT   = 60   # Secondes max avant flush forcé

# Flag pour arrêt propre
running = True

def signal_handler(sig, frame):
    global running
    logger.info("Signal reçu, arrêt propre...")
    running = False

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


def create_consumer() -> KafkaConsumer:
    """Créer un consumer Kafka."""
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        # Comportement de lecture
        auto_offset_reset="earliest",   # Lire depuis le début si nouveau groupe
        enable_auto_commit=False,        # Commit manuel pour garantir la livraison
        # Performance
        max_poll_records=50,
        fetch_max_bytes=5 * 1024 * 1024,  # 5 MB max par fetch
        session_timeout_ms=30000,
        heartbeat_interval_ms=10000,
    )


def flush_batch_to_minio(batch: dict[str, list]) -> None:
    """Envoyer un batch d'articles vers MinIO, groupés par source."""
    for source, articles in batch.items():
        if articles:
            try:
                path = upload_articles_to_bronze(articles, source)
                logger.info(f"Flushed {len(articles)} articles ({source}) → {path}")
            except Exception as e:
                logger.error(f"Erreur flush MinIO ({source}): {e}")


def run_consumer():
    """Boucle principale du consumer."""
    consumer = create_consumer()
    logger.info(f"Consumer démarré — topic: {KAFKA_TOPIC}, groupe: {CONSUMER_GROUP}")

    # Buffer d'articles groupés par source
    batch: dict[str, list] = defaultdict(list)
    total_count: int = 0
    last_flush = datetime.utcnow()

    try:
        while running:
            # Poll avec timeout de 1 seconde
            records = consumer.poll(timeout_ms=1000)

            for partition, messages in records.items():
                for message in messages:
                    article = message.value

                    if not article or not isinstance(article, dict):
                        logger.warning(f"Message invalide à l'offset {message.offset}")
                        continue

                    source = article.get("source", "unknown")
                    batch[source].append(article)
                    total_count += 1

                    logger.debug(
                        f"Message reçu: source={source}, "
                        f"offset={message.offset}, "
                        f"title={article.get('title', '')[:40]}"
                    )

            # Vérifier si on doit flusher le batch
            total_buffered = sum(len(v) for v in batch.values())
            elapsed = (datetime.utcnow() - last_flush).seconds

            if total_buffered >= BATCH_SIZE or (elapsed >= BATCH_TIMEOUT and total_buffered > 0):
                flush_batch_to_minio(batch)
                batch = defaultdict(list)
                last_flush = datetime.utcnow()

                # Commit des offsets après flush réussi
                consumer.commit()
                logger.info(f"Offsets committés. Total traité: {total_count}")

    except Exception as e:
        logger.error(f"Erreur consumer: {e}")
        raise
    finally:
        # Flush final avant fermeture
        if any(batch.values()):
            flush_batch_to_minio(batch)
            consumer.commit()

        consumer.close()
        logger.info(f"Consumer fermé. Total articles traités: {total_count}")


if __name__ == "__main__":
    run_consumer()
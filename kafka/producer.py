import json
import time
import uuid
import logging
import os
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:29092")
KAFKA_TOPIC  = os.getenv("KAFKA_TOPIC", "news-articles")


def create_producer() -> KafkaProducer:
    """Créer un producer Kafka avec sérialisation JSON."""
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        # Fiabilité
        acks="all",
        retries=3,
        retry_backoff_ms=500,
        # Performance
        batch_size=16384,
        linger_ms=10,
        compression_type="gzip",
    )


def send_article(producer: KafkaProducer, article: dict) -> bool:
    """Envoyer un article vers Kafka."""
    try:
        # Clé = source de l'article (pour partitionnement)
        key = article.get("source", "unknown")

        future = producer.send(
            KAFKA_TOPIC,
            key=key,
            value=article,
        )

        # Attendre la confirmation (optionnel, retire la confirmation pour plus de débit)
        record_metadata = future.get(timeout=10)

        logger.debug(
            f"Article envoyé: topic={record_metadata.topic} "
            f"partition={record_metadata.partition} "
            f"offset={record_metadata.offset}"
        )
        return True

    except KafkaError as e:
        logger.error(f"Erreur envoi Kafka: {e}")
        return False


def stream_articles_from_scraper(source: str = "hespress"):
    """Scraper et streamer les articles en continu."""
    producer = create_producer()

    logger.info(f"Démarrage du streaming depuis {source}...")

    try:
        while True:
            # Importer le scraper approprié
            if source == "hespress":
                import sys
                sys.path.insert(0, "../scrapers")
                from hespress_scraper import scrape_hespress
                articles = scrape_hespress(max_pages=1)

            elif source == "aljazeera":
                from aljazeera_scraper import scrape_aljazeera
                articles = scrape_aljazeera(max_articles=5)

            else:
                articles = []

            # Envoyer chaque article
            sent = 0
            for article in articles:
                # Ajouter l'horodatage de streaming
                article["streamed_at"] = datetime.utcnow().isoformat()
                if send_article(producer, article):
                    sent += 1

            logger.info(f"Batch streamé: {sent}/{len(articles)} articles")

            # Flush et attendre avant le prochain cycle
            producer.flush()
            time.sleep(60)  # 1 article par minute en mode streaming

    except KeyboardInterrupt:
        logger.info("Arrêt du producer...")
    finally:
        producer.close()


def send_single_article(article: dict):
    """Envoyer un seul article (pour les tests)."""
    producer = create_producer()
    success = send_article(producer, article)
    producer.flush()
    producer.close()
    return success


if __name__ == "__main__":
    # Test : envoyer un article de test
    test_article = {
        "id": str(uuid.uuid4()),
        "title": "Article de test Kafka",
        "author": "Test Author",
        "published_at": datetime.utcnow().isoformat(),
        "category": "tech",
        "content": "Ceci est un article de test pour valider le pipeline Kafka.",
        "source": "test",
        "url": "https://example.com/test",
        "scraped_at": datetime.utcnow().isoformat(),
        "language": "fr",
        "word_count": 15,
    }

    success = send_single_article(test_article)
    print(f"Article envoyé: {'✓' if success else '✗'}")

    # Lancer le streaming continu
    # stream_articles_from_scraper("hespress")
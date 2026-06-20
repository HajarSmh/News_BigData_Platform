import requests
from bs4 import BeautifulSoup
import json
import uuid
from datetime import datetime
import time
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    )
}

BASE_URL = "https://www.aljazeera.com"
SECTIONS = ["/news/", "/economy/", "/sports/", "/science-technology/"]


def scrape_aljazeera(max_articles: int = 20) -> list:
    articles = []

    for section in SECTIONS:
        url = BASE_URL + section
        logger.info(f"Scraping section: {url}")

        try:
            response = requests.get(url, headers=HEADERS, timeout=20)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "lxml")

            # Récupérer les liens d'articles (format /news/2026/...)
            links = set()
            for a in soup.find_all("a", href=True):
                href = a["href"]
                if (
                    "/2025/" in href or "/2026/" in href
                ) and "/video/" not in href:
                    full_url = BASE_URL + href if href.startswith("/") else href
                    links.add(full_url)

            logger.info(f"  {len(links)} articles trouvés")

            for link in list(links)[:8]:
                article = scrape_aljazeera_article(link, section)
                if article:
                    articles.append(article)
                    logger.info(f"  ✓ {article['title'][:60]}")
                    if len(articles) >= max_articles:
                        return articles
                time.sleep(1)

        except Exception as e:
            logger.error(f"Erreur section {section}: {e}")

        time.sleep(1.5)

    logger.info(f"Total Al Jazeera: {len(articles)} articles")
    return articles


def scrape_aljazeera_article(url: str, section: str = "") -> dict:
    try:
        response = requests.get(url, headers=HEADERS, timeout=20)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "lxml")

        # Titre
        title_tag = soup.find("h1")
        if not title_tag:
            return None
        title = title_tag.get_text(strip=True)
        if len(title) < 5:
            return None

        # Auteur
        author = "Al Jazeera"
        for sel in [
            "[data-testid='byline-name']",
            ".article-author-name",
            ".author-link",
        ]:
            tag = soup.select_one(sel)
            if tag:
                author = tag.get_text(strip=True)
                break

        # Date
        pub_date = datetime.utcnow().isoformat()
        time_tag = soup.find("time")
        if time_tag:
            pub_date = time_tag.get("datetime", pub_date)

        # Catégorie depuis l'URL
        category = "general"
        parts = url.split("/")
        if len(parts) > 3:
            category = parts[3]  # ex: "news", "economy", "sports"

        # Contenu
        content = ""
        for sel in [
            ".wysiwyg",
            "[data-component='text-block']",
            ".article__body",
            "article",
        ]:
            div = soup.select_one(sel)
            if div:
                for tag in div.find_all(["script", "style", "aside", "figure"]):
                    tag.decompose()
                content = div.get_text(separator=" ", strip=True)
                if len(content) > 80:
                    break

        if len(content) < 50:
            return None

        return {
            "id": str(uuid.uuid4()),
            "title": title,
            "author": author,
            "published_at": pub_date,
            "category": category,
            "content": content,
            "source": "aljazeera",
            "url": url,
            "scraped_at": datetime.utcnow().isoformat(),
            "language": "en",
            "word_count": len(content.split()),
        }

    except Exception as e:
        logger.error(f"Erreur article {url}: {e}")
        return None


if __name__ == "__main__":
    articles = scrape_aljazeera(max_articles=10)
    print(f"\nTotal: {len(articles)} articles")
    if articles:
        print(f"Exemple: {articles[0]['title']}")
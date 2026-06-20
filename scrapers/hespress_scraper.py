import requests
from bs4 import BeautifulSoup
import json
import uuid
from datetime import datetime
import time
import logging
import re

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ar,fr;q=0.9,en;q=0.8",
}


def is_article_url(url: str) -> bool:
    """Vérifier si une URL est un article Hespress (contient un ID numérique à la fin)."""
    # Format Hespress : https://www.hespress.com/slug-arabe-1743507.html
    return bool(re.search(r'-\d{5,7}\.html$', url))


def scrape_hespress(max_pages: int = 3) -> list:
    articles = []
    base_url = "https://www.hespress.com"

    for page in range(1, max_pages + 1):
        url = f"{base_url}/page/{page}/" if page > 1 else base_url
        logger.info(f"Scraping page {page}: {url}")

        try:
            response = requests.get(url, headers=HEADERS, timeout=20)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "lxml")

            # Récupérer uniquement les vrais liens d'articles
            links = set()
            for a in soup.find_all("a", href=True):
                href = a["href"]
                if is_article_url(href):
                    links.add(href)

            logger.info(f"  {len(links)} articles trouvés sur la page {page}")

            for link in list(links)[:15]:
                article_data = scrape_hespress_article(link)
                if article_data:
                    articles.append(article_data)
                    logger.info(f"  ✓ {article_data['title'][:60]}")
                time.sleep(0.8)

        except Exception as e:
            logger.error(f"Erreur page {page}: {e}")

        time.sleep(1.5)

    logger.info(f"Total articles scrapés: {len(articles)}")
    return articles


def scrape_hespress_article(url: str):
    try:
        response = requests.get(url, headers=HEADERS, timeout=20)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "lxml")

        # Titre
        title = None
        for sel in ["h1.post-title", "h1.single-post-title", "h1"]:
            tag = soup.select_one(sel)
            if tag and len(tag.get_text(strip=True)) > 5:
                title = tag.get_text(strip=True)
                break
        if not title:
            return None

        # Auteur
        author = "Hespress"
        for sel in [".author-name", ".post-author", "span.author", "a[rel='author']"]:
            tag = soup.select_one(sel)
            if tag:
                author = tag.get_text(strip=True)
                break

        # Date
        pub_date = datetime.utcnow().isoformat()
        tag = soup.select_one("time[datetime]")
        if tag:
            pub_date = tag.get("datetime", pub_date)

        # Catégorie depuis l'URL (ex: /politique, /economie)
        category = "general"
        parts = url.split("/")
        if len(parts) > 3:
            # L'avant-dernier segment contient parfois la catégorie
            slug = parts[-1].replace(".html", "")
            category = slug[:30]  # On garde le début du slug comme catégorie

        # Contenu
        content = ""
        for sel in ["div.post-content", "div.entry-content",
                    "div.article-content", "article"]:
            div = soup.select_one(sel)
            if div:
                for tag in div.find_all(["script", "style", "aside",
                                          "figure", "iframe"]):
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
            "source": "hespress",
            "url": url,
            "scraped_at": datetime.utcnow().isoformat(),
            "language": "ar",
            "word_count": len(content.split()),
        }

    except Exception as e:
        logger.error(f"Erreur article {url}: {e}")
        return None


def save_articles_json(articles: list, output_path: str) -> str:
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    filename = f"{output_path}/hespress_{timestamp}.json"
    with open(filename, "w", encoding="utf-8") as f:
        json.dump(articles, f, ensure_ascii=False, indent=2)
    logger.info(f"Articles sauvegardés: {filename}")
    return filename


if __name__ == "__main__":
    articles = scrape_hespress(max_pages=2)
    save_articles_json(articles, "/tmp")
    print(f"Scraping terminé: {len(articles)} articles")
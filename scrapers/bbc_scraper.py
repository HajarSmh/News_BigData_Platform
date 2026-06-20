import scrapy
from scrapy.crawler import CrawlerProcess
import json
import uuid
from datetime import datetime

class BBCSpider(scrapy.Spider):
    name = "bbc_news"
    allowed_domains = ["bbc.com"]
    start_urls = [
        "https://www.bbc.com/news",
        "https://www.bbc.com/news/world",
        "https://www.bbc.com/news/technology",
    ]

    custom_settings = {
        "USER_AGENT": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36"
        ),
        "ROBOTSTXT_OBEY": True,
        "DOWNLOAD_DELAY": 1,
        "CONCURRENT_REQUESTS": 4,
        "FEEDS": {
            "/tmp/bbc_articles.json": {
                "format": "json",
                "encoding": "utf8",
                "overwrite": True,
            }
        },
    }

    def parse(self, response):
        """Parser la page principale et suivre les liens d'articles."""
        # Sélecteurs BBC News
        article_links = response.css(
            "a[href*='/news/']::attr(href), "
            "a[data-testid*='anchor']::attr(href)"
        ).getall()

        for link in set(article_links):
            if link and "/news/" in link and len(link) > 10:
                full_url = response.urljoin(link)
                yield scrapy.Request(
                    full_url,
                    callback=self.parse_article,
                    meta={"source_page": response.url}
                )

    def parse_article(self, response):
        """Extraire les données d'un article BBC."""

        # Vérifier que c'est bien un article (pas une page de catégorie)
        title = (
            response.css("h1[id='main-heading']::text").get()
            or response.css("h1::text").get()
            or response.css("[data-testid='headline']::text").get()
        )

        if not title:
            return

        # Auteur
        author = (
            response.css("[data-testid='byline-name']::text").get()
            or response.css(".byline-name::text").get()
            or "BBC News"
        )

        # Date
        pub_date = (
            response.css("time::attr(datetime)").get()
            or response.css("[data-testid='timestamp']::attr(datetime)").get()
            or datetime.utcnow().isoformat()
        )

        # Catégorie (depuis l'URL)
        url_parts = response.url.split("/")
        category = url_parts[4] if len(url_parts) > 4 else "general"

        # Contenu
        paragraphs = response.css(
            "[data-component='text-block'] p::text, "
            ".article__body-content p::text, "
            "article p::text"
        ).getall()
        content = " ".join(p.strip() for p in paragraphs if p.strip())

        if len(content) < 50:
            return

        yield {
            "id": str(uuid.uuid4()),
            "title": title.strip(),
            "author": author.strip() if author else "BBC News",
            "published_at": pub_date,
            "category": category,
            "content": content,
            "source": "bbc",
            "url": response.url,
            "scraped_at": datetime.utcnow().isoformat(),
            "language": "en",
            "word_count": len(content.split()),
        }


def run_bbc_scraper():
    """Lancer le spider BBC."""
    process = CrawlerProcess()
    process.crawl(BBCSpider)
    process.start()


if __name__ == "__main__":
    run_bbc_scraper()
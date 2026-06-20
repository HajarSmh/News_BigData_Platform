
-- Schéma dédié au Data Warehouse
CREATE SCHEMA IF NOT EXISTS news_dw;

-- ── Table de faits : articles ──────────────────────────────
CREATE TABLE IF NOT EXISTS news_dw.fact_articles (
    id              UUID PRIMARY KEY,
    title           TEXT NOT NULL,
    author          VARCHAR(255),
    published_at    TIMESTAMP NOT NULL,
    category        VARCHAR(100),
    content         TEXT,
    source          VARCHAR(100) NOT NULL,
    url             TEXT UNIQUE NOT NULL,
    language        VARCHAR(10),
    word_count      INTEGER,
    scraped_at      TIMESTAMP DEFAULT NOW(),
    created_at      TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_articles_source      ON news_dw.fact_articles(source);
CREATE INDEX idx_articles_published   ON news_dw.fact_articles(published_at);
CREATE INDEX idx_articles_category    ON news_dw.fact_articles(category);
CREATE INDEX idx_articles_language    ON news_dw.fact_articles(language);

-- ── Table analytique : articles par jour et source ─────────
CREATE TABLE IF NOT EXISTS news_dw.agg_articles_per_day (
    pub_date        DATE NOT NULL,
    source          VARCHAR(100) NOT NULL,
    article_count   INTEGER NOT NULL,
    avg_word_count  DECIMAL(10,2),
    total_words     BIGINT,
    created_at      TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (pub_date, source)
);

-- ── Table analytique : articles par catégorie ──────────────
CREATE TABLE IF NOT EXISTS news_dw.agg_articles_per_category (
    category        VARCHAR(100) NOT NULL,
    source          VARCHAR(100) NOT NULL,
    language        VARCHAR(10),
    article_count   INTEGER NOT NULL,
    avg_word_count  DECIMAL(10,2),
    latest_date     DATE,
    created_at      TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (category, source, language)
);

-- ── Table analytique : mots-clés ───────────────────────────
CREATE TABLE IF NOT EXISTS news_dw.agg_keywords (
    id              SERIAL PRIMARY KEY,
    word            VARCHAR(200) NOT NULL,
    source          VARCHAR(100),
    frequency       INTEGER NOT NULL,
    computed_at     TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_keywords_word       ON news_dw.agg_keywords(word);
CREATE INDEX idx_keywords_frequency  ON news_dw.agg_keywords(frequency DESC);

-- ── Table analytique : tendances hebdomadaires ─────────────
CREATE TABLE IF NOT EXISTS news_dw.agg_weekly_trends (
    year            INTEGER NOT NULL,
    week            INTEGER NOT NULL,
    source          VARCHAR(100) NOT NULL,
    category        VARCHAR(100),
    article_count   INTEGER NOT NULL,
    PRIMARY KEY (year, week, source, category)
);

-- ── Vue : Vue globale pour Grafana ─────────────────────────
CREATE OR REPLACE VIEW news_dw.v_daily_overview AS
SELECT
    pub_date,
    SUM(article_count) AS total_articles,
    COUNT(DISTINCT source) AS active_sources,
    AVG(avg_word_count) AS global_avg_words
FROM news_dw.agg_articles_per_day
GROUP BY pub_date
ORDER BY pub_date DESC;

-- ── Vue : Top sources ──────────────────────────────────────
CREATE OR REPLACE VIEW news_dw.v_top_sources AS
SELECT
    source,
    SUM(article_count) AS total_articles,
    AVG(avg_word_count) AS avg_words
FROM news_dw.agg_articles_per_day
GROUP BY source
ORDER BY total_articles DESC;
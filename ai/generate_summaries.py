import psycopg2
from transformers import pipeline

# =========================
# CONNEXION POSTGRES
# =========================
conn = psycopg2.connect(
    host="localhost",
    database="news_warehouse",
    user="admin",
    password="admin123"
)

cursor = conn.cursor()

# =========================
# MODELE IA
# =========================
print("Chargement du modèle IA...")

summarizer = pipeline(
    "summarization",
    model="sshleifer/distilbart-cnn-12-6"
)

print("Modèle chargé.")

# =========================
# CREATION COLONNE SUMMARY
# =========================
cursor.execute("""
ALTER TABLE news_dw.fact_articles
ADD COLUMN IF NOT EXISTS summary TEXT;
""")

conn.commit()

# =========================
# RECUPERATION ARTICLES
# =========================
cursor.execute("""
SELECT id, content
FROM news_dw.fact_articles
WHERE summary IS NULL
LIMIT 10;
""")

articles = cursor.fetchall()

print(f"{len(articles)} articles trouvés.")

# =========================
# GENERATION RESUMES
# =========================
for article_id, content in articles:

    if not content:
        continue

    try:
        text = content[:1000]

        result = summarizer(
            text,
            max_length=60,
            min_length=20,
            do_sample=False
        )

        summary = result[0]["summary_text"]

        cursor.execute("""
        UPDATE news_dw.fact_articles
        SET summary = %s
        WHERE id = %s;
        """, (summary, article_id))

        conn.commit()

        print(f"Résumé généré pour article {article_id}")

    except Exception as e:
        print(f"Erreur article {article_id} :", e)

cursor.close()
conn.close()

print("Terminé.")
import psycopg2

conn = psycopg2.connect(
    host="localhost",
    database="news_warehouse",
    user="admin",
    password="admin123"
)

cur = conn.cursor()
cur.execute("SELECT title, summary FROM news_dw.fact_articles WHERE summary IS NOT NULL LIMIT 5;")

rows = cur.fetchall()
for title, summary in rows:
    print(f"\n📌 TITLE: {title}")
    print(f"📝 SUMMARY: {summary}")
    print("-" * 50)

cur.close()
conn.close()
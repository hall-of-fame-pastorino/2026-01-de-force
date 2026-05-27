import os
import json
import glob
import sqlite3

#!!!!!!!!!!!!!!
# install SQLite Viewer to see this db invs code it is vs code extension


JSON_FOLDER = "json"   
DB_NAME = "data.db"
conn = sqlite3.connect(DB_NAME)
cursor = conn.cursor()

#Create Tables

cursor.execute("""
CREATE TABLE IF NOT EXISTS institutional_summary (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT,
    total_institutional_holders INTEGER,
    total_institutional_shares INTEGER,
    holders_with_increased_holdings INTEGER,
    shares_with_increased_holdings INTEGER,
    holders_with_decreased_holdings INTEGER,
    shares_with_decreased_holdings INTEGER,
    holders_with_unchanged_holdings INTEGER,
    shares_with_unchanged_holdings INTEGER,
    total_institutional_ownership_percentage TEXT
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS institutional_holder_details (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT,
    holder_name TEXT,
    shares_held INTEGER,
    shares_changed INTEGER,
    shares_changed_percentage TEXT,
    change_type TEXT,
    last_reported TEXT
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS news_articles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    article_title TEXT,
    url TEXT,
    time_published TEXT,
    authors TEXT,
    summary TEXT,
    banner_image TEXT,
    source TEXT,
    category_within_source TEXT,
    source_domain TEXT,
    overall_sentiment_score REAL,
    overall_sentiment_label TEXT
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS article_ticker_sentiment (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id INTEGER,
    ticker TEXT,
    relevance_score REAL,
    ticker_sentiment_score REAL,
    ticker_sentiment_label TEXT,
    FOREIGN KEY (article_id) REFERENCES news_articles(id)
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS article_topics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id INTEGER,
    topic TEXT,
    relevance_score REAL,
    FOREIGN KEY (article_id) REFERENCES news_articles(id)
)
""")


conn.commit()


holding_files = glob.glob(os.path.join(JSON_FOLDER, "*_holding.json"))

for file_path in holding_files:
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    symbol = data["symbol"]

   
    cursor.execute("""
        INSERT INTO institutional_summary (
            symbol,
            total_institutional_holders,
            total_institutional_shares,
            holders_with_increased_holdings,
            shares_with_increased_holdings,
            holders_with_decreased_holdings,
            shares_with_decreased_holdings,
            holders_with_unchanged_holdings,
            shares_with_unchanged_holdings,
            total_institutional_ownership_percentage
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        symbol,
        int(data["total_institutional_holders"]),
        int(data["total_institutional_shares"]),
        int(data["holders_with_increased_holdings"]),
        int(data["shares_with_increased_holdings"]),
        int(data["holders_with_decreased_holdings"]),
        int(data["shares_with_decreased_holdings"]),
        int(data["holders_with_unchanged_holdings"]),
        int(data["shares_with_unchanged_holdings"]),
        data["total_institutional_ownership_percentage"]
    ))

   
    for holding in data["holdings"]:
        cursor.execute("""
            INSERT INTO institutional_holder_details (
                symbol,
                holder_name,
                shares_held,
                shares_changed,
                shares_changed_percentage,
                change_type,
                last_reported
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            symbol,
            holding["holder_name"],
            int(holding["shares_held"]),
            int(holding["shares_changed"]),
            holding["shares_changed_percentage"],
            holding["change_type"],
            holding["last_reported"]
        ))

conn.commit()


sentiment_files = glob.glob(os.path.join(JSON_FOLDER, "*_sentiment.json"))

for file_path in sentiment_files:
    with open(file_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    for article in data["feed"]:
        authors_str = ", ".join(article["authors"])

        # Insert into news_articles
        cursor.execute("""
            INSERT INTO news_articles (
                article_title,
                url,
                time_published,
                authors,
                summary,
                banner_image,
                source,
                category_within_source,
                source_domain,
                overall_sentiment_score,
                overall_sentiment_label
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            article["title"],
            article["url"],
            article["time_published"],
            authors_str,
            article["summary"],
            article["banner_image"],
            article["source"],
            article["category_within_source"],
            article["source_domain"],
            float(article["overall_sentiment_score"]),
            article["overall_sentiment_label"]
        ))

        article_id = cursor.lastrowid

        # Insert topics
        for topic in article["topics"]:
            cursor.execute("""
                INSERT INTO article_topics (
                    article_id,
                    topic,
                    relevance_score
                ) VALUES (?, ?, ?)
            """, (
                article_id,
                topic["topic"],
                float(topic["relevance_score"])
            ))

        # Insert ticker sentiments
        for ticker_item in article["ticker_sentiment"]:
            cursor.execute("""
                INSERT INTO article_ticker_sentiment (
                    article_id,
                    ticker,
                    relevance_score,
                    ticker_sentiment_score,
                    ticker_sentiment_label
                ) VALUES (?, ?, ?, ?, ?)
            """, (
                article_id,
                ticker_item["ticker"],
                float(ticker_item["relevance_score"]),
                float(ticker_item["ticker_sentiment_score"]),
                ticker_item["ticker_sentiment_label"]
            ))

conn.commit()

print("Database created.")

conn.close()
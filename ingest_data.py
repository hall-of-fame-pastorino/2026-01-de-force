#Author: Vinodhini Rajasekhar
from __future__ import annotations
import hashlib
import json
import logging
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

from airflow import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator



try:
    import config_retrieval as cfg
except Exception:
    cfg = None


ROOT_DIR = Path(__file__).resolve().parent
DEFAULT_SCHEMA_PATH = ROOT_DIR / "datatable.sql"
DEFAULT_POSTGRES_CONN_ID = os.getenv("FINANCE_POSTGRES_CONN_ID", "pg_conn")
DEFAULT_AWS_CONN_ID = os.getenv("FINANCE_AWS_CONN_ID", "minio_conn")
DEFAULT_S3_BUCKET = os.getenv(
    "FINANCE_S3_BUCKET",
    getattr(cfg, "S3_BUCKET", "retrievaldata"),
)
DEFAULT_PROCESSED_S3_BUCKET = os.getenv("FINANCE_PROCESSED_S3_BUCKET", "processed-jsons")
DEFAULT_S3_PREFIXES = [
    prefix.strip().strip("/")
    for prefix in os.getenv(
        "FINANCE_S3_PREFIXES",
        ",".join(
            [
                getattr(cfg, "S3_NEWS_PREFIX", "raw/news_sentiment"),
                getattr(cfg, "S3_ANALYTICS_PREFIX", "raw/analytics"),
                getattr(cfg, "S3_HOLDINGS_PREFIX", "raw/holdings"),
            ]
        ),
    ).split(",")
    if prefix.strip()
]
DEFAULT_SCHEDULE = os.getenv("FINANCE_INGEST_SCHEDULE", "*/5 * * * *")


def compact_json(payload: object) -> str:
    """Serialize a payload into a stable JSON string for hashing and storage."""

    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def sha256_text(value: str) -> str:
    """Return the SHA-256 hex digest for a UTF-8 string."""

    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def normalize_ticker(value: str | None) -> str | None:
    """Normalize a ticker symbol to uppercase and return `None` for blank values."""

    if value is None:
        return None
    ticker = value.strip().upper()
    return ticker or None


NULL_LIKE_STRINGS = {"", "-", "--", "n/a", "na", "none", "null"}


def normalize_scalar_text(value: object) -> str | None:
    """Convert a scalar value to stripped text while filtering null-like strings."""

    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in NULL_LIKE_STRINGS:
        return None
    return text


def parse_float(value: object) -> float | None:
    """Parse a numeric-like scalar into a float."""

    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = normalize_scalar_text(value)
    if not text:
        return None
    text = text.replace(",", "")
    if text.endswith("%"):
        text = text[:-1]
    return float(text)


def parse_int(value: object) -> int | None:
    """Parse a numeric-like scalar into an integer."""

    if value is None:
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    text = normalize_scalar_text(value)
    if not text:
        return None
    text = text.replace(",", "")
    if text.endswith("%"):
        text = text[:-1]
    return int(float(text))


def parse_timestamp(value: str | None) -> datetime | None:
    """Parse a timestamp string and normalize naive values to UTC."""

    text = normalize_scalar_text(value)
    if not text:
        return None

    if len(text) == 15 and text[8] == "T":
        return datetime.strptime(text, "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
    if len(text) == 13 and text[8] == "T":
        return datetime.strptime(text, "%Y%m%dT%H%M").replace(tzinfo=timezone.utc)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def parse_date(value: str | None) -> date | None:
    """Parse the leading ISO date component from a string value."""

    text = normalize_scalar_text(value)
    if not text:
        return None
    return date.fromisoformat(text[:10])


def detect_dataset_type(payload: dict[str, Any]) -> str | None:
    """Infer the dataset type from the JSON payload shape."""

    if not isinstance(payload, dict):
        return None
    if "articles" in payload and "article_count" in payload and "ingestion_timestamp" in payload:
        return "news_sentiment"
    if "batch_num" in payload and "tickers" in payload and isinstance(payload.get("data"), dict):
        return "analytics_fixed_window"
    holdings_data = payload.get("data")
    if (
        "ticker" in payload
        and "fetched_at" in payload
        and isinstance(holdings_data, dict)
        and isinstance(holdings_data.get("holdings"), list)
    ):
        return "institutional_holdings"
    return None


def iter_s3_documents(
    bucket: str, prefixes: Iterable[str], aws_conn_id: str
) -> Iterator[dict[str, Any]]:
    """Yield JSON documents and S3 metadata from the configured prefixes."""

    hook = S3Hook(aws_conn_id=aws_conn_id)
    client = hook.get_conn()

    for prefix in prefixes:
        keys = hook.list_keys(bucket_name=bucket, prefix=prefix) or []
        for key in sorted(keys):
            if not key.lower().endswith(".json"):
                continue
            response = client.head_object(Bucket=bucket, Key=key)
            payload_text = hook.read_key(key=key, bucket_name=bucket)
            yield {
                "bucket": bucket,
                "key": key,
                "source_uri": f"s3://{bucket}/{key}",
                "payload_text": payload_text,
                "last_modified": response.get("LastModified"),
            }


def upsert_company(cur: Any, ticker: str | None) -> int | None:
    """Insert or refresh a company row and return its primary key."""

    normalized = normalize_ticker(ticker)
    if normalized is None:
        return None

    cur.execute(
        """
        INSERT INTO companies (ticker, updated_at)
        VALUES (%s, NOW())
        ON CONFLICT (ticker)
        DO UPDATE SET updated_at = NOW()
        RETURNING company_id
        """,
        (normalized,),
    )
    return cur.fetchone()[0]


def unique_tickers(values: Iterable[str | None]) -> list[str]:
    """Return normalized tickers while preserving input order."""

    seen = set()
    ordered = []
    for value in values:
        ticker = normalize_ticker(value)
        if ticker is None or ticker in seen:
            continue
        seen.add(ticker)
        ordered.append(ticker)
    return ordered


def extract_requested_tickers(article_wrapper: dict[str, Any]) -> list[str]:
    """Extract the requested ticker list from a news article wrapper."""

    tickers = article_wrapper.get("fetched_for_tickers")
    if isinstance(tickers, list):
        return unique_tickers(tickers)

    ticker = article_wrapper.get("fetched_for_ticker")
    return unique_tickers([ticker])


def record_ingestion_file(
    cur: Any,
    dataset_type: str,
    bucket: str,
    key: str,
    source_uri: str,
    payload_sha256: str,
    payload: dict[str, Any],
    last_modified: datetime | None,
) -> tuple[int, bool]:
    """Insert an ingestion file record and report whether it was newly created."""

    cur.execute(
        """
        INSERT INTO ingestion_files (
            dataset_type,
            source_bucket,
            source_key,
            source_uri,
            payload_sha256,
            file_last_modified,
            raw_payload
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
        RETURNING ingestion_file_id
        """,
        (
            dataset_type,
            bucket,
            key,
            source_uri,
            payload_sha256,
            last_modified,
            compact_json(payload),
        ),
    )
    row = cur.fetchone()
    if row is not None:
        return row[0], True

    cur.execute(
        """
        SELECT ingestion_file_id
        FROM ingestion_files
        WHERE source_bucket = %s AND source_key = %s AND payload_sha256 = %s
        """,
        (bucket, key, payload_sha256),
    )
    row = cur.fetchone()
    if row is not None:
        return row[0], False

    cur.execute(
        """
        SELECT ingestion_file_id
        FROM ingestion_files
        WHERE dataset_type = %s AND payload_sha256 = %s
        ORDER BY ingestion_file_id DESC
        LIMIT 1
        """,
        (dataset_type, payload_sha256),
    )
    row = cur.fetchone()
    if row is not None:
        return row[0], False

    raise RuntimeError(
        "Unable to resolve ingestion_files row after insert attempt. "
        "The cluster database schema is likely out of sync with the current DAG code."
    )


def ensure_ingestion_file_constraints(cur: Any) -> None:
    """Align ingestion file uniqueness constraints with current dedupe rules."""

    logging.info("Ensuring ingestion_files dedupe constraints are aligned with current DAG logic")
    cur.execute(
        """
        ALTER TABLE ingestion_files
        DROP CONSTRAINT IF EXISTS ingestion_files_dataset_type_payload_sha256_key
        """
    )
    cur.execute(
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conrelid = 'ingestion_files'::regclass
                  AND conname = 'ingestion_files_source_bucket_source_key_payload_sha256_key'
            ) THEN
                ALTER TABLE ingestion_files
                ADD CONSTRAINT ingestion_files_source_bucket_source_key_payload_sha256_key
                UNIQUE (source_bucket, source_key, payload_sha256);
            END IF;
        END $$;
        """
    )


def ingest_news_payload(cur: Any, payload: dict[str, Any], ingestion_file_id: int) -> dict[str, int]:
    """Load a news sentiment payload into the relational model."""

    logging.info(
        "Loading news payload for ingestion_file_id=%s article_count=%s",
        ingestion_file_id,
        payload.get("article_count", 0),
    )
    cur.execute(
        """
        INSERT INTO news_batches (ingestion_file_id, ingestion_timestamp, article_count)
        VALUES (%s, %s, %s)
        ON CONFLICT (ingestion_file_id)
        DO UPDATE SET
            ingestion_timestamp = EXCLUDED.ingestion_timestamp,
            article_count = EXCLUDED.article_count
        RETURNING news_batch_id
        """,
        (
            ingestion_file_id,
            parse_timestamp(payload.get("ingestion_timestamp")),
            int(payload.get("article_count", 0)),
        ),
    )
    news_batch_id = cur.fetchone()[0]

    inserted_articles = 0
    article_versions = 0
    requested_tickers_inserted = 0
    ticker_sentiments = 0
    topics_seen = 0
    authors_seen = 0

    for index, article_wrapper in enumerate(payload.get("articles", []), start=1):
        article = article_wrapper.get("article") or {}
        article_key = article_wrapper.get("article_key") or article.get("url")
        version_hash = article_wrapper.get("version_hash")

        if not article_key or not version_hash:
            logging.warning(
                "Skipping malformed article row index=%s in ingestion_file_id=%s due to missing article_key/version_hash",
                index,
                ingestion_file_id,
            )
            continue

        logging.info(
            "Processing news article index=%s ingestion_file_id=%s article_key=%s title=%s",
            index,
            ingestion_file_id,
            article_key,
            article.get("title"),
        )

        cur.execute(
            """
            INSERT INTO news_articles (
                article_key,
                canonical_url,
                source_name,
                source_domain,
                category_within_source,
                banner_image,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (article_key)
            DO UPDATE SET
                canonical_url = EXCLUDED.canonical_url,
                source_name = EXCLUDED.source_name,
                source_domain = EXCLUDED.source_domain,
                category_within_source = EXCLUDED.category_within_source,
                banner_image = EXCLUDED.banner_image,
                updated_at = NOW()
            RETURNING news_article_id
            """,
            (
                article_key,
                article.get("url"),
                article.get("source"),
                article.get("source_domain"),
                article.get("category_within_source"),
                article.get("banner_image"),
            ),
        )
        news_article_id = cur.fetchone()[0]

        cur.execute(
            """
            INSERT INTO news_article_versions (
                news_article_id,
                version_hash,
                title,
                summary,
                time_published,
                overall_sentiment_label,
                overall_sentiment_score,
                is_update,
                ingestion_timestamp,
                raw_article,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (news_article_id, version_hash)
            DO UPDATE SET
                title = EXCLUDED.title,
                summary = EXCLUDED.summary,
                time_published = EXCLUDED.time_published,
                overall_sentiment_label = EXCLUDED.overall_sentiment_label,
                overall_sentiment_score = EXCLUDED.overall_sentiment_score,
                is_update = EXCLUDED.is_update,
                ingestion_timestamp = EXCLUDED.ingestion_timestamp,
                raw_article = EXCLUDED.raw_article,
                updated_at = NOW()
            RETURNING news_article_version_id
            """,
            (
                news_article_id,
                version_hash,
                article.get("title"),
                article.get("summary"),
                parse_timestamp(article.get("time_published")),
                article.get("overall_sentiment_label"),
                parse_float(article.get("overall_sentiment_score")),
                bool(article_wrapper.get("is_update")),
                parse_timestamp(article_wrapper.get("ingestion_timestamp")),
                compact_json(article),
            ),
        )
        news_article_version_id = cur.fetchone()[0]

        cur.execute(
            """
            INSERT INTO news_batch_articles (news_batch_id, news_article_version_id)
            VALUES (%s, %s)
            ON CONFLICT DO NOTHING
            """,
            (news_batch_id, news_article_version_id),
        )

        requested_tickers = extract_requested_tickers(article_wrapper)
        if not requested_tickers:
            logging.warning(
                "No requested tickers found for article_key=%s news_article_version_id=%s. Available keys=%s",
                article_key,
                news_article_version_id,
                sorted(article_wrapper.keys()),
            )
        else:
            logging.info(
                "Resolved requested tickers for article_key=%s news_article_version_id=%s: %s",
                article_key,
                news_article_version_id,
                requested_tickers,
            )

        for ticker in requested_tickers:
            company_id = upsert_company(cur, ticker)
            if company_id is None:
                continue
            cur.execute(
                """
                INSERT INTO news_article_requested_tickers (news_article_version_id, company_id)
                VALUES (%s, %s)
                ON CONFLICT DO NOTHING
                """,
                (news_article_version_id, company_id),
            )
            requested_tickers_inserted += 1

        for topic in article.get("topics", []):
            topic_name = (topic or {}).get("topic")
            if not topic_name:
                continue
            cur.execute(
                """
                INSERT INTO news_article_topics (news_article_version_id, topic_name, relevance_score)
                VALUES (%s, %s, %s)
                ON CONFLICT (news_article_version_id, topic_name)
                DO UPDATE SET relevance_score = EXCLUDED.relevance_score
                """,
                (
                    news_article_version_id,
                    topic_name,
                    parse_float((topic or {}).get("relevance_score")),
                ),
            )
            topics_seen += 1

        for author in article.get("authors", []):
            author_name = str(author).strip()
            if not author_name:
                continue
            cur.execute(
                """
                INSERT INTO news_article_authors (news_article_version_id, author_name)
                VALUES (%s, %s)
                ON CONFLICT DO NOTHING
                """,
                (news_article_version_id, author_name),
            )
            authors_seen += 1

        for ticker_sentiment in article.get("ticker_sentiment", []):
            company_id = upsert_company(cur, (ticker_sentiment or {}).get("ticker"))
            if company_id is None:
                continue
            cur.execute(
                """
                INSERT INTO news_article_ticker_sentiment (
                    news_article_version_id,
                    company_id,
                    relevance_score,
                    ticker_sentiment_label,
                    ticker_sentiment_score
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (news_article_version_id, company_id)
                DO UPDATE SET
                    relevance_score = EXCLUDED.relevance_score,
                    ticker_sentiment_label = EXCLUDED.ticker_sentiment_label,
                    ticker_sentiment_score = EXCLUDED.ticker_sentiment_score
                """,
                (
                    news_article_version_id,
                    company_id,
                    parse_float((ticker_sentiment or {}).get("relevance_score")),
                    (ticker_sentiment or {}).get("ticker_sentiment_label"),
                    parse_float((ticker_sentiment or {}).get("ticker_sentiment_score")),
                ),
            )
            ticker_sentiments += 1

        inserted_articles += 1
        article_versions += 1

    logging.info(
        "Completed news payload for ingestion_file_id=%s news_batch_id=%s "
        "articles=%s versions=%s requested_tickers=%s topics=%s authors=%s ticker_sentiments=%s",
        ingestion_file_id,
        news_batch_id,
        inserted_articles,
        article_versions,
        requested_tickers_inserted,
        topics_seen,
        authors_seen,
        ticker_sentiments,
    )

    return {
        "news_batches": 1,
        "news_articles_seen": inserted_articles,
        "news_article_versions_seen": article_versions,
        "news_requested_tickers_seen": requested_tickers_inserted,
        "news_ticker_sentiments_seen": ticker_sentiments,
    }


def ingest_analytics_payload(cur: Any, payload: dict[str, Any], ingestion_file_id: int) -> dict[str, int]:
    """Load an analytics batch payload into the relational model."""

    meta_data = (payload.get("data") or {}).get("meta_data") or {}
    metric_groups = (payload.get("data") or {}).get("payload") or {}
    cur.execute(
        """
        INSERT INTO analytics_batches (
            ingestion_file_id,
            batch_num,
            fetched_at,
            interval_name,
            requested_range_start,
            requested_range_end,
            ohlc_field,
            min_dt,
            max_dt,
            raw_data
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (ingestion_file_id)
        DO UPDATE SET
            batch_num = EXCLUDED.batch_num,
            fetched_at = EXCLUDED.fetched_at,
            interval_name = EXCLUDED.interval_name,
            requested_range_start = EXCLUDED.requested_range_start,
            requested_range_end = EXCLUDED.requested_range_end,
            ohlc_field = EXCLUDED.ohlc_field,
            min_dt = EXCLUDED.min_dt,
            max_dt = EXCLUDED.max_dt,
            raw_data = EXCLUDED.raw_data
        RETURNING analytics_batch_id
        """,
        (
            ingestion_file_id,
            int(payload.get("batch_num", 0)),
            parse_timestamp(payload.get("fetched_at")),
            payload.get("interval") or meta_data.get("interval"),
            payload.get("range_start"),
            payload.get("range_end"),
            meta_data.get("ohlc"),
            parse_date(meta_data.get("min_dt")),
            parse_date(meta_data.get("max_dt")),
            compact_json(payload.get("data") or {}),
        ),
    )
    analytics_batch_id = cur.fetchone()[0]

    requested_tickers = unique_tickers(payload.get("tickers", []) or [])
    logging.info(
        "Loading analytics payload for ingestion_file_id=%s batch_num=%s requested_tickers=%s",
        ingestion_file_id,
        payload.get("batch_num"),
        requested_tickers,
    )
    for ticker in requested_tickers:
        company_id = upsert_company(cur, ticker)
        if company_id is None:
            continue
        cur.execute(
            """
            INSERT INTO analytics_requested_tickers (analytics_batch_id, company_id)
            VALUES (%s, %s)
            ON CONFLICT DO NOTHING
            """,
            (analytics_batch_id, company_id),
        )

    metric_rows = 0
    for metric_group, metric_payload in metric_groups.items():
        if not isinstance(metric_payload, dict):
            continue
        for metric_name, metric_values in metric_payload.items():
            if not isinstance(metric_values, dict):
                continue
            for ticker, metric_value in metric_values.items():
                company_id = upsert_company(cur, ticker)
                if company_id is None:
                    continue
                cur.execute(
                    """
                    INSERT INTO analytics_metric_values (
                        analytics_batch_id,
                        company_id,
                        metric_group,
                        metric_name,
                        metric_value,
                        interval_name,
                        ohlc_field,
                        window_start_date,
                        window_end_date
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (analytics_batch_id, company_id, metric_group, metric_name)
                    DO UPDATE SET
                        metric_value = EXCLUDED.metric_value,
                        interval_name = EXCLUDED.interval_name,
                        ohlc_field = EXCLUDED.ohlc_field,
                        window_start_date = EXCLUDED.window_start_date,
                        window_end_date = EXCLUDED.window_end_date
                    """,
                    (
                        analytics_batch_id,
                        company_id,
                        metric_group,
                        metric_name,
                        parse_float(metric_value),
                        payload.get("interval") or meta_data.get("interval"),
                        meta_data.get("ohlc"),
                        parse_date(meta_data.get("min_dt")),
                        parse_date(meta_data.get("max_dt")),
                    ),
                )
                metric_rows += 1

    logging.info(
        "Completed analytics payload for ingestion_file_id=%s analytics_batch_id=%s metric_rows=%s",
        ingestion_file_id,
        analytics_batch_id,
        metric_rows,
    )

    return {
        "analytics_batches": 1,
        "analytics_metric_values_seen": metric_rows,
    }


def ingest_holdings_payload(cur: Any, payload: dict[str, Any], ingestion_file_id: int) -> dict[str, int]:
    """Load an institutional holdings payload into the relational model."""

    data = payload.get("data") or {}
    requested_ticker = payload.get("ticker") or data.get("symbol")
    logging.info(
        "Loading holdings payload for ingestion_file_id=%s ticker=%s holdings_rows=%s",
        ingestion_file_id,
        requested_ticker,
        len(data.get("holdings", [])),
    )
    company_id = upsert_company(cur, requested_ticker)
    if company_id is None:
        raise ValueError("Holdings payload is missing ticker/symbol")

    cur.execute(
        """
        INSERT INTO holdings_batches (
            ingestion_file_id,
            company_id,
            fetched_at,
            api_symbol,
            total_institutional_holders,
            total_institutional_shares,
            holders_with_increased_holdings,
            shares_with_increased_holdings,
            holders_with_decreased_holdings,
            shares_with_decreased_holdings,
            holders_with_unchanged_holdings,
            shares_with_unchanged_holdings,
            total_institutional_ownership_percentage,
            raw_data
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (ingestion_file_id)
        DO UPDATE SET
            company_id = EXCLUDED.company_id,
            fetched_at = EXCLUDED.fetched_at,
            api_symbol = EXCLUDED.api_symbol,
            total_institutional_holders = EXCLUDED.total_institutional_holders,
            total_institutional_shares = EXCLUDED.total_institutional_shares,
            holders_with_increased_holdings = EXCLUDED.holders_with_increased_holdings,
            shares_with_increased_holdings = EXCLUDED.shares_with_increased_holdings,
            holders_with_decreased_holdings = EXCLUDED.holders_with_decreased_holdings,
            shares_with_decreased_holdings = EXCLUDED.shares_with_decreased_holdings,
            holders_with_unchanged_holdings = EXCLUDED.holders_with_unchanged_holdings,
            shares_with_unchanged_holdings = EXCLUDED.shares_with_unchanged_holdings,
            total_institutional_ownership_percentage = EXCLUDED.total_institutional_ownership_percentage,
            raw_data = EXCLUDED.raw_data
        RETURNING holdings_batch_id
        """,
        (
            ingestion_file_id,
            company_id,
            parse_timestamp(payload.get("fetched_at")),
            data.get("symbol"),
            parse_int(data.get("total_institutional_holders")),
            parse_int(data.get("total_institutional_shares")),
            parse_int(data.get("holders_with_increased_holdings")),
            parse_int(data.get("shares_with_increased_holdings")),
            parse_int(data.get("holders_with_decreased_holdings")),
            parse_int(data.get("shares_with_decreased_holdings")),
            parse_int(data.get("holders_with_unchanged_holdings")),
            parse_int(data.get("shares_with_unchanged_holdings")),
            parse_float(data.get("total_institutional_ownership_percentage")),
            compact_json(data),
        ),
    )
    holdings_batch_id = cur.fetchone()[0]

    position_rows = 0
    for holding in data.get("holdings", []):
        if not isinstance(holding, dict):
            continue
        holder_name = str(holding.get("holder_name") or "").strip()
        if not holder_name:
            continue
        cur.execute(
            """
            INSERT INTO holdings_holder_positions (
                holdings_batch_id,
                holder_name,
                shares_held,
                shares_changed,
                shares_changed_percentage,
                change_type,
                last_reported,
                raw_holding
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (holdings_batch_id, holder_name, last_reported)
            DO UPDATE SET
                shares_held = EXCLUDED.shares_held,
                shares_changed = EXCLUDED.shares_changed,
                shares_changed_percentage = EXCLUDED.shares_changed_percentage,
                change_type = EXCLUDED.change_type,
                raw_holding = EXCLUDED.raw_holding
            """,
            (
                holdings_batch_id,
                holder_name,
                parse_int(holding.get("shares_held")),
                parse_int(holding.get("shares_changed")),
                parse_float(holding.get("shares_changed_percentage")),
                holding.get("change_type"),
                parse_date(holding.get("last_reported")),
                compact_json(holding),
            ),
        )
        position_rows += 1

    logging.info(
        "Completed holdings payload for ingestion_file_id=%s holdings_batch_id=%s position_rows=%s",
        ingestion_file_id,
        holdings_batch_id,
        position_rows,
    )

    return {
        "holdings_batches": 1,
        "holdings_positions_seen": position_rows,
    }


def create_tables(schema_path: str = str(DEFAULT_SCHEMA_PATH), postgres_conn_id: str = DEFAULT_POSTGRES_CONN_ID) -> None:
    """Create or verify the target PostgreSQL schema for ingestion."""

    schema_file = Path(schema_path)
    if not schema_file.exists():
        raise FileNotFoundError(f"Schema file not found: {schema_file}")

    logging.info("Creating/verifying tables from schema_path=%s postgres_conn_id=%s", schema_file, postgres_conn_id)
    sql_text = schema_file.read_text(encoding="utf-8")
    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = hook.get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(sql_text)
            ensure_ingestion_file_constraints(cur)
        conn.commit()
        logging.info("Schema verification completed successfully")
    finally:
        conn.close()


def ingest_s3_json(
    postgres_conn_id: str = DEFAULT_POSTGRES_CONN_ID,
    aws_conn_id: str = DEFAULT_AWS_CONN_ID,
    s3_bucket: str = DEFAULT_S3_BUCKET,
    s3_prefixes: Iterable[str] = tuple(DEFAULT_S3_PREFIXES),
) -> dict[str, int]:
    """Scan configured S3 prefixes, ingest new JSON files, and return load stats."""

    hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    conn = hook.get_conn()
    conn.autocommit = False

    stats = {
        "documents_scanned": 0,
        "documents_loaded": 0,
        "documents_skipped_duplicate": 0,
        "news_batches": 0,
        "news_articles_seen": 0,
        "news_article_versions_seen": 0,
        "news_requested_tickers_seen": 0,
        "news_ticker_sentiments_seen": 0,
        "analytics_batches": 0,
        "analytics_metric_values_seen": 0,
        "holdings_batches": 0,
        "holdings_positions_seen": 0,
    }

    try:
        with conn.cursor() as cur:
            logging.info(
                "Starting S3 ingestion postgres_conn_id=%s aws_conn_id=%s bucket=%s prefixes=%s",
                postgres_conn_id,
                aws_conn_id,
                s3_bucket,
                list(s3_prefixes),
            )
            for doc in iter_s3_documents(s3_bucket, s3_prefixes, aws_conn_id):
                stats["documents_scanned"] += 1
                payload = json.loads(doc["payload_text"])
                dataset_type = detect_dataset_type(payload)

                logging.info(
                    "Scanned document #%s key=%s last_modified=%s detected_dataset_type=%s",
                    stats["documents_scanned"],
                    doc["key"],
                    doc["last_modified"],
                    dataset_type,
                )

                if dataset_type is None:
                    logging.warning("Skipping unsupported JSON structure for key %s", doc["key"])
                    continue

                payload_sha256 = sha256_text(compact_json(payload))
                ingestion_file_id, is_new = record_ingestion_file(
                    cur=cur,
                    dataset_type=dataset_type,
                    bucket=doc["bucket"],
                    key=doc["key"],
                    source_uri=doc["source_uri"],
                    payload_sha256=payload_sha256,
                    payload=payload,
                    last_modified=doc["last_modified"],
                )

                if not is_new:
                    stats["documents_skipped_duplicate"] += 1
                    logging.info(
                        "Skipping duplicate document key=%s dataset_type=%s ingestion_file_id=%s",
                        doc["key"],
                        dataset_type,
                        ingestion_file_id,
                    )
                    continue

                logging.info(
                    "Accepted new document key=%s dataset_type=%s ingestion_file_id=%s",
                    doc["key"],
                    dataset_type,
                    ingestion_file_id,
                )

                if dataset_type == "news_sentiment":
                    result = ingest_news_payload(cur, payload, ingestion_file_id)
                elif dataset_type == "analytics_fixed_window":
                    result = ingest_analytics_payload(cur, payload, ingestion_file_id)
                elif dataset_type == "institutional_holdings":
                    result = ingest_holdings_payload(cur, payload, ingestion_file_id)
                else:
                    continue

                stats["documents_loaded"] += 1
                for key, value in result.items():
                    stats[key] += value
                logging.info("Document load complete key=%s result=%s", doc["key"], result)

        conn.commit()
        logging.info("Ingestion completed with stats: %s", stats)
        return stats
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def move_processed_files(
    postgres_conn_id: str = DEFAULT_POSTGRES_CONN_ID,
    aws_conn_id: str = DEFAULT_AWS_CONN_ID,
    source_bucket: str = DEFAULT_S3_BUCKET,
    processed_bucket: str = DEFAULT_PROCESSED_S3_BUCKET,
    s3_prefixes: Iterable[str] = tuple(DEFAULT_S3_PREFIXES),
    dag_run: Any = None,
) -> dict[str, int]:
    """Move already ingested JSON files from the source bucket to the processed bucket."""

    run_conf = getattr(dag_run, "conf", None) or {}
    source_bucket = run_conf.get("source_bucket", source_bucket)
    processed_bucket = run_conf.get("processed_bucket", processed_bucket)
    s3_prefixes = run_conf.get("s3_prefixes", list(s3_prefixes))

    if processed_bucket == source_bucket:
        raise ValueError("Processed bucket must be different from source bucket")

    pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    client = s3_hook.get_conn()

    try:
        client.head_bucket(Bucket=processed_bucket)
    except Exception:
        client.create_bucket(Bucket=processed_bucket)

    stats = {
        "documents_checked": 0,
        "documents_moved": 0,
        "documents_skipped_not_ingested": 0,
    }

    conn = pg_hook.get_conn()
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            logging.info(
                "Starting processed-file move postgres_conn_id=%s aws_conn_id=%s source_bucket=%s processed_bucket=%s prefixes=%s",
                postgres_conn_id,
                aws_conn_id,
                source_bucket,
                processed_bucket,
                list(s3_prefixes),
            )
            for prefix in s3_prefixes:
                keys = s3_hook.list_keys(bucket_name=source_bucket, prefix=prefix) or []
                logging.info("Found %s keys under source prefix=%s", len(keys), prefix)
                for key in sorted(keys):
                    if not key.lower().endswith(".json"):
                        continue

                    stats["documents_checked"] += 1
                    cur.execute(
                        """
                        SELECT 1
                        FROM ingestion_files
                        WHERE source_bucket = %s AND source_key = %s
                        LIMIT 1
                        """,
                        (source_bucket, key),
                    )
                    if cur.fetchone() is None:
                        stats["documents_skipped_not_ingested"] += 1
                        logging.info("Skipping move for key=%s because no ingestion_files row was found", key)
                        continue

                    client.copy_object(
                        Bucket=processed_bucket,
                        Key=key,
                        CopySource={"Bucket": source_bucket, "Key": key},
                    )
                    client.delete_object(Bucket=source_bucket, Key=key)
                    stats["documents_moved"] += 1
                    logging.info("Moved processed key=%s from bucket=%s to bucket=%s", key, source_bucket, processed_bucket)

        conn.commit()
        logging.info("Processed file move completed with stats: %s", stats)
        return stats
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


with DAG(
    dag_id="financial_intelligence_s3_ingest",
    start_date=datetime(2026, 4, 21),
    schedule=None,
    catchup=False,
    tags=["finance", "s3", "postgres", "ingestion"],
) as dag:
    create_tables_task = PythonOperator(
        task_id="create_tables",
        python_callable=create_tables,
        op_kwargs={
            "schema_path": str(DEFAULT_SCHEMA_PATH),
            "postgres_conn_id": DEFAULT_POSTGRES_CONN_ID,
        },
    )

    ingest_s3_json_task = PythonOperator(
        task_id="ingest_s3_json",
        python_callable=ingest_s3_json,
        op_kwargs={
            "postgres_conn_id": DEFAULT_POSTGRES_CONN_ID,
            "aws_conn_id": DEFAULT_AWS_CONN_ID,
            "s3_bucket": DEFAULT_S3_BUCKET,
            "s3_prefixes": DEFAULT_S3_PREFIXES,
        },
    )

    move_processed_files_task_inline = PythonOperator(
        task_id="move_processed_files",
        python_callable=move_processed_files,
        op_kwargs={
            "postgres_conn_id": DEFAULT_POSTGRES_CONN_ID,
            "aws_conn_id": DEFAULT_AWS_CONN_ID,
            "source_bucket": DEFAULT_S3_BUCKET,
            "processed_bucket": DEFAULT_PROCESSED_S3_BUCKET,
            "s3_prefixes": DEFAULT_S3_PREFIXES,
        },
    )

    create_tables_task >> ingest_s3_json_task >> move_processed_files_task_inline


with DAG(
    dag_id="move_processed_files",
    start_date=datetime(2026, 4, 22),
    schedule=None,
    catchup=False,
    tags=["finance", "s3", "processed-files"],
) as move_processed_files_dag:
    move_processed_files_task = PythonOperator(
        task_id="move_processed_files",
        python_callable=move_processed_files,
        op_kwargs={
            "postgres_conn_id": DEFAULT_POSTGRES_CONN_ID,
            "aws_conn_id": DEFAULT_AWS_CONN_ID,
            "source_bucket": DEFAULT_S3_BUCKET,
            "processed_bucket": DEFAULT_PROCESSED_S3_BUCKET,
            "s3_prefixes": DEFAULT_S3_PREFIXES,
        },
    )

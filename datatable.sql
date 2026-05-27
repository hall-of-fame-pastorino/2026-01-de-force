--Author: Vinodhini Rajasekhar
CREATE TABLE IF NOT EXISTS companies (
    company_id BIGSERIAL PRIMARY KEY,
    ticker TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (ticker = UPPER(BTRIM(ticker)))
);

CREATE TABLE IF NOT EXISTS ingestion_files (
    ingestion_file_id BIGSERIAL PRIMARY KEY,
    dataset_type TEXT NOT NULL,
    source_bucket TEXT NOT NULL,
    source_key TEXT NOT NULL,
    source_uri TEXT NOT NULL,
    payload_sha256 CHAR(64) NOT NULL,
    file_last_modified TIMESTAMPTZ NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw_payload TEXT NOT NULL,
    UNIQUE (source_bucket, source_key, payload_sha256)
);

CREATE INDEX IF NOT EXISTS idx_ingestion_files_source_key
    ON ingestion_files (source_key);

CREATE INDEX IF NOT EXISTS idx_ingestion_files_dataset_hash
    ON ingestion_files (dataset_type, payload_sha256);

ALTER TABLE ingestion_files
    DROP CONSTRAINT IF EXISTS ingestion_files_dataset_type_payload_sha256_key;

ALTER TABLE ingestion_files
    DROP CONSTRAINT IF EXISTS ingestion_files_source_bucket_source_key_payload_sha256_key;

ALTER TABLE ingestion_files
    ADD CONSTRAINT ingestion_files_source_bucket_source_key_payload_sha256_key
    UNIQUE (source_bucket, source_key, payload_sha256);

CREATE TABLE IF NOT EXISTS news_batches (
    news_batch_id BIGSERIAL PRIMARY KEY,
    ingestion_file_id BIGINT NOT NULL UNIQUE REFERENCES ingestion_files (ingestion_file_id) ON DELETE CASCADE,
    ingestion_timestamp TIMESTAMPTZ NOT NULL,
    article_count INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (article_count >= 0)
);

CREATE TABLE IF NOT EXISTS news_articles (
    news_article_id BIGSERIAL PRIMARY KEY,
    article_key TEXT NOT NULL UNIQUE,
    canonical_url TEXT NULL,
    source_name TEXT NULL,
    source_domain TEXT NULL,
    category_within_source TEXT NULL,
    banner_image TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS news_article_versions (
    news_article_version_id BIGSERIAL PRIMARY KEY,
    news_article_id BIGINT NOT NULL REFERENCES news_articles (news_article_id) ON DELETE CASCADE,
    version_hash CHAR(64) NOT NULL,
    title TEXT NULL,
    summary TEXT NULL,
    time_published TIMESTAMPTZ NULL,
    overall_sentiment_label TEXT NULL,
    overall_sentiment_score DOUBLE PRECISION NULL,
    is_update BOOLEAN NOT NULL DEFAULT FALSE,
    ingestion_timestamp TIMESTAMPTZ NULL,
    raw_article TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (news_article_id, version_hash)
);

CREATE INDEX IF NOT EXISTS idx_news_article_versions_time_published
    ON news_article_versions (time_published);

CREATE TABLE IF NOT EXISTS news_batch_articles (
    news_batch_id BIGINT NOT NULL REFERENCES news_batches (news_batch_id) ON DELETE CASCADE,
    news_article_version_id BIGINT NOT NULL REFERENCES news_article_versions (news_article_version_id) ON DELETE CASCADE,
    PRIMARY KEY (news_batch_id, news_article_version_id)
);

CREATE TABLE IF NOT EXISTS news_article_requested_tickers (
    news_article_version_id BIGINT NOT NULL REFERENCES news_article_versions (news_article_version_id) ON DELETE CASCADE,
    company_id BIGINT NOT NULL REFERENCES companies (company_id),
    PRIMARY KEY (news_article_version_id, company_id)
);

CREATE TABLE IF NOT EXISTS news_article_topics (
    news_article_version_id BIGINT NOT NULL REFERENCES news_article_versions (news_article_version_id) ON DELETE CASCADE,
    topic_name TEXT NOT NULL,
    relevance_score DOUBLE PRECISION NULL,
    PRIMARY KEY (news_article_version_id, topic_name)
);

CREATE TABLE IF NOT EXISTS news_article_authors (
    news_article_version_id BIGINT NOT NULL REFERENCES news_article_versions (news_article_version_id) ON DELETE CASCADE,
    author_name TEXT NOT NULL,
    PRIMARY KEY (news_article_version_id, author_name)
);

CREATE TABLE IF NOT EXISTS news_article_ticker_sentiment (
    news_article_version_id BIGINT NOT NULL REFERENCES news_article_versions (news_article_version_id) ON DELETE CASCADE,
    company_id BIGINT NOT NULL REFERENCES companies (company_id),
    relevance_score DOUBLE PRECISION NULL,
    ticker_sentiment_label TEXT NULL,
    ticker_sentiment_score DOUBLE PRECISION NULL,
    PRIMARY KEY (news_article_version_id, company_id)
);

CREATE INDEX IF NOT EXISTS idx_news_article_ticker_sentiment_company
    ON news_article_ticker_sentiment (company_id);

CREATE TABLE IF NOT EXISTS analytics_batches (
    analytics_batch_id BIGSERIAL PRIMARY KEY,
    ingestion_file_id BIGINT NOT NULL UNIQUE REFERENCES ingestion_files (ingestion_file_id) ON DELETE CASCADE,
    batch_num INTEGER NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    interval_name TEXT NULL,
    requested_range_start TEXT NULL,
    requested_range_end TEXT NULL,
    ohlc_field TEXT NULL,
    min_dt DATE NULL,
    max_dt DATE NULL,
    raw_data TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (batch_num, fetched_at)
);

CREATE TABLE IF NOT EXISTS analytics_requested_tickers (
    analytics_batch_id BIGINT NOT NULL REFERENCES analytics_batches (analytics_batch_id) ON DELETE CASCADE,
    company_id BIGINT NOT NULL REFERENCES companies (company_id),
    PRIMARY KEY (analytics_batch_id, company_id)
);

CREATE TABLE IF NOT EXISTS analytics_metric_values (
    analytics_metric_value_id BIGSERIAL PRIMARY KEY,
    analytics_batch_id BIGINT NOT NULL REFERENCES analytics_batches (analytics_batch_id) ON DELETE CASCADE,
    company_id BIGINT NOT NULL REFERENCES companies (company_id),
    metric_group TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    metric_value DOUBLE PRECISION NULL,
    interval_name TEXT NULL,
    ohlc_field TEXT NULL,
    window_start_date DATE NULL,
    window_end_date DATE NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (analytics_batch_id, company_id, metric_group, metric_name)
);

CREATE INDEX IF NOT EXISTS idx_analytics_metric_values_company_window
    ON analytics_metric_values (company_id, window_start_date, window_end_date);

CREATE TABLE IF NOT EXISTS holdings_batches (
    holdings_batch_id BIGSERIAL PRIMARY KEY,
    ingestion_file_id BIGINT NOT NULL UNIQUE REFERENCES ingestion_files (ingestion_file_id) ON DELETE CASCADE,
    company_id BIGINT NOT NULL REFERENCES companies (company_id),
    fetched_at TIMESTAMPTZ NOT NULL,
    api_symbol TEXT NULL,
    total_institutional_holders BIGINT NULL,
    total_institutional_shares BIGINT NULL,
    holders_with_increased_holdings BIGINT NULL,
    shares_with_increased_holdings BIGINT NULL,
    holders_with_decreased_holdings BIGINT NULL,
    shares_with_decreased_holdings BIGINT NULL,
    holders_with_unchanged_holdings BIGINT NULL,
    shares_with_unchanged_holdings BIGINT NULL,
    total_institutional_ownership_percentage DOUBLE PRECISION NULL,
    raw_data TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (company_id, fetched_at)
);

CREATE INDEX IF NOT EXISTS idx_holdings_batches_company_fetched_at
    ON holdings_batches (company_id, fetched_at);

CREATE TABLE IF NOT EXISTS holdings_holder_positions (
    holdings_holder_position_id BIGSERIAL PRIMARY KEY,
    holdings_batch_id BIGINT NOT NULL REFERENCES holdings_batches (holdings_batch_id) ON DELETE CASCADE,
    holder_name TEXT NOT NULL,
    shares_held BIGINT NULL,
    shares_changed BIGINT NULL,
    shares_changed_percentage DOUBLE PRECISION NULL,
    change_type TEXT NULL,
    last_reported DATE NULL,
    raw_holding TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (holdings_batch_id, holder_name, last_reported)
);

CREATE INDEX IF NOT EXISTS idx_holdings_holder_positions_batch
    ON holdings_holder_positions (holdings_batch_id);

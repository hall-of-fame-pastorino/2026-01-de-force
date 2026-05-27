#Author -astha (as1671)

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


PG_CONN_ID = "pg_conn"

# Config
DB_CONFIG = {
    'host':     'pg-service.postgres.svc.cluster.local',
    'port':     5432,
    'dbname':   'mydb',
    'user':     'postgres',
    'password': 'lab8',
}

SENTIMENT_THRESHOLD = 0.2

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# Helpers
def get_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


def ensure_tables(conn):
    base_ddl = """
        CREATE TABLE IF NOT EXISTS {table} (
            id                 SERIAL PRIMARY KEY,
            {date_col}         DATE    NOT NULL,
            ticker             TEXT    NOT NULL,

            -- Sentiment metrics (aggregated from news_article_versions via requested tickers)
            num_articles       INTEGER,          -- distinct article versions in window
            total_mentions     INTEGER,          -- total ticker mentions
            bullish_count      INTEGER,
            bearish_count      INTEGER,
            avg_sentiment      DOUBLE PRECISION,
            sentiment_momentum DOUBLE PRECISION, -- avg_sentiment vs prior period

            -- Analytics metrics (from analytics_metric_values)
            mean_return        DOUBLE PRECISION, -- MEAN close price return
            min_return         DOUBLE PRECISION, -- MIN close price return
            max_return         DOUBLE PRECISION, -- MAX close price return
            return_range       DOUBLE PRECISION, -- max_return - min_return

            -- Derived signals
            divergence_flag    INTEGER,          -- 1 if sentiment and return diverge
            composite_score    DOUBLE PRECISION, -- 0.5*avg_sentiment + 0.5*norm(mean_return)

            created_at         TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
            UNIQUE ({date_col}, ticker)
        )
    """
    with conn.cursor() as cur:
        cur.execute(base_ddl.format(table='daily_sentiment_summary',   date_col='calc_date'))
        cur.execute(base_ddl.format(table='weekly_sentiment_summary',  date_col='week_start'))
        cur.execute(base_ddl.format(table='monthly_sentiment_summary', date_col='month_start'))
    conn.commit()


def build_date_filters(date_col, date_val):
    """
    Returns (news_filter, analytics_filter) SQL fragments for the given window.

    news_filter      — filters on nav.time_published (news_article_versions)
    analytics_filter — filters on amv.window_start_date / amv.window_end_date
                       (analytics_metric_values)
    """
    if date_col == 'calc_date':
        return (
            f"nav.time_published::date = '{date_val}'::date",
            f"amv.window_start_date <= '{date_val}'::date AND amv.window_end_date >= '{date_val}'::date",
        )

    if date_col == 'week_start':
        end_dt  = datetime.strptime(date_val, '%Y-%m-%d') + timedelta(days=6)
        iso_end = end_dt.strftime('%Y-%m-%d')
        return (
            f"nav.time_published::date BETWEEN '{date_val}'::date AND '{iso_end}'::date",
            f"amv.window_start_date <= '{iso_end}'::date AND amv.window_end_date >= '{date_val}'::date",
        )

    # month_start
    end_of_month = (
        datetime.strptime(date_val, '%Y-%m-%d').replace(day=28) + timedelta(days=4)
    ).replace(day=1) - timedelta(days=1)
    iso_end = end_of_month.strftime('%Y-%m-%d')
    return (
        f"DATE_TRUNC('month', nav.time_published) = '{date_val}'::date",
        f"amv.window_start_date <= '{iso_end}'::date AND amv.window_end_date >= '{date_val}'::date",
    )


def upsert_summary(conn, table, date_col, date_val):
    news_filter, analytics_filter = build_date_filters(date_col, date_val)
    st = SENTIMENT_THRESHOLD

    all_cols = (
        f"{date_col}, ticker, "
        "num_articles, total_mentions, bullish_count, bearish_count, avg_sentiment, "
        "mean_return, min_return, max_return, return_range, "
        "divergence_flag, composite_score"
    )

    update_cols = [
        'num_articles', 'total_mentions', 'bullish_count', 'bearish_count', 'avg_sentiment',
        'mean_return', 'min_return', 'max_return', 'return_range',
        'divergence_flag', 'composite_score',
    ]
    update_set = ', '.join(f'{c} = EXCLUDED.{c}' for c in update_cols)

    sql = f"""
    WITH
    sentiment_agg AS (
        -- Aggregate news sentiment from the normalized schema:
        --   news_article_versions          -> overall_sentiment_score / label / time_published
        --   news_article_requested_tickers -> maps article version to company
        --   companies                      -> ticker name
        SELECT
            c.ticker                                                                              AS ticker,
            COUNT(DISTINCT nav.news_article_version_id)                                          AS num_articles,
            COUNT(nav.news_article_version_id)                                                   AS total_mentions,
            AVG(nav.overall_sentiment_score)                                                     AS avg_sentiment,
            COUNT(DISTINCT CASE WHEN nav.overall_sentiment_label IN ('Bullish','Somewhat-Bullish')
                THEN nav.news_article_version_id END)                                            AS bullish_count,
            COUNT(DISTINCT CASE WHEN nav.overall_sentiment_label IN ('Bearish','Somewhat-Bearish')
                THEN nav.news_article_version_id END)                                            AS bearish_count
        FROM  news_article_versions nav
        JOIN  news_article_requested_tickers nart
              ON nart.news_article_version_id = nav.news_article_version_id
        JOIN  companies c ON c.company_id = nart.company_id
        WHERE {news_filter}
        GROUP BY c.ticker
    ),
    analytics_agg AS (
        -- Pivot analytics_metric_values rows (one row per metric) into
        -- MEAN / MIN / MAX columns using conditional aggregation.
        SELECT
            c.ticker,
            AVG(CASE WHEN amv.metric_name = 'MEAN' THEN amv.metric_value END) AS mean_return,
            MIN(CASE WHEN amv.metric_name = 'MIN'  THEN amv.metric_value END) AS min_return,
            MAX(CASE WHEN amv.metric_name = 'MAX'  THEN amv.metric_value END) AS max_return
        FROM  analytics_metric_values amv
        JOIN  analytics_batches ab ON ab.analytics_batch_id = amv.analytics_batch_id
        JOIN  companies c ON c.company_id = amv.company_id
        WHERE {analytics_filter}
        GROUP BY c.ticker
    ),
    combined AS (
        SELECT
            sa.ticker,
            sa.num_articles,
            sa.total_mentions,
            sa.bullish_count,
            sa.bearish_count,
            sa.avg_sentiment,
            COALESCE(aa.mean_return, 0)                                                          AS mean_return,
            COALESCE(aa.min_return,  0)                                                          AS min_return,
            COALESCE(aa.max_return,  0)                                                          AS max_return,
            COALESCE(aa.max_return, 0) - COALESCE(aa.min_return, 0)                             AS return_range,
            CASE
                WHEN sa.avg_sentiment >  {st} AND COALESCE(aa.mean_return, 0) < 0 THEN 1
                WHEN sa.avg_sentiment < -{st} AND COALESCE(aa.mean_return, 0) > 0 THEN 1
                ELSE 0
            END                                                                                  AS divergence_flag,
            ROUND((
                COALESCE(sa.avg_sentiment, 0) * 0.5
                + CASE
                    WHEN aa.mean_return IS NULL     THEN  0.0
                    WHEN aa.mean_return >  0.5      THEN  0.5
                    WHEN aa.mean_return < -0.5      THEN -0.5
                    ELSE aa.mean_return
                  END * 0.5
            )::numeric, 4)                                                                       AS composite_score
        FROM  sentiment_agg sa
        LEFT JOIN analytics_agg aa ON aa.ticker = sa.ticker
    )
    INSERT INTO {table} ({all_cols})
    SELECT '{date_val}', ticker,
        num_articles, total_mentions, bullish_count, bearish_count, avg_sentiment,
        mean_return, min_return, max_return, return_range,
        divergence_flag, composite_score
    FROM combined
    ON CONFLICT ({date_col}, ticker) DO UPDATE SET {update_set}, created_at = NOW()
    """

    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def apply_momentum(conn, table, date_col, date_val, prior_val):
    sql = f"""
        UPDATE {table} AS cur
        SET    sentiment_momentum = ROUND((cur.avg_sentiment - COALESCE(prv.avg_sentiment, 0))::numeric, 4)
        FROM   {table} prv
        WHERE  prv.ticker     = cur.ticker
        AND    prv.{date_col} = '{prior_val}'
        AND    cur.{date_col} = '{date_val}'
    """
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


# Task functions
def create_tables(**context):
    with get_conn() as conn:
        ensure_tables(conn)


def compute_daily(**context):
    today = context['logical_date']
    for i in range(1, 8):  # yesterday back to 7 days ago
        calc_date = (today - timedelta(days=i)).strftime('%Y-%m-%d')
        prior     = (today - timedelta(days=i+1)).strftime('%Y-%m-%d')
        with get_conn() as conn:
            upsert_summary(conn, 'daily_sentiment_summary', 'calc_date', calc_date)
            apply_momentum(conn, 'daily_sentiment_summary', 'calc_date', calc_date, prior)


def is_monday(**context):
    return context['logical_date'].weekday() == 0


def compute_weekly(**context):
    today      = context['logical_date']
    week_start = (today - timedelta(days=today.weekday())).strftime('%Y-%m-%d')
    prior      = (datetime.strptime(week_start, '%Y-%m-%d') - timedelta(weeks=1)).strftime('%Y-%m-%d')
    with get_conn() as conn:
        upsert_summary(conn, 'weekly_sentiment_summary', 'week_start', week_start)
        apply_momentum(conn, 'weekly_sentiment_summary', 'week_start', week_start, prior)


def is_first_of_month(**context):
    return context['logical_date'].day == 1


def compute_monthly(**context):
    today       = context['logical_date']
    month_start = today.strftime('%Y-%m-01')
    prior       = (today.replace(day=1) - timedelta(days=1)).replace(day=1).strftime('%Y-%m-01')
    with get_conn() as conn:
        upsert_summary(conn, 'monthly_sentiment_summary', 'month_start', month_start)
        apply_momentum(conn, 'monthly_sentiment_summary', 'month_start', month_start, prior)


# DAG
with DAG(
    'calculations_dag',
    default_args=default_args,
    description='Build daily / weekly / monthly sentiment + analytics summaries',
    schedule=None,  # 8am every day — summarises yesterday before markets open
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['calculations', 'sentiment', 'analytics'],
) as dag:

    t_create  = PythonOperator(task_id='create_tables',           python_callable=create_tables)
    t_daily   = PythonOperator(task_id='compute_daily',           python_callable=compute_daily)
    t_mon_chk = ShortCircuitOperator(task_id='is_monday',         python_callable=is_monday)
    t_weekly  = PythonOperator(task_id='compute_weekly',          python_callable=compute_weekly)
    t_fom_chk = ShortCircuitOperator(task_id='is_first_of_month', python_callable=is_first_of_month)
    t_monthly = PythonOperator(task_id='compute_monthly',         python_callable=compute_monthly)

    t_create >> t_daily
    t_create >> t_mon_chk >> t_weekly
    t_create >> t_fom_chk >> t_monthly
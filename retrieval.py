#Aurthors : Ananya Singh, Tim Force
import json
import hashlib
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Optional
import requests
from airflow.models.dag import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import config_retrieval as cfg
from airflow.models import Variable
from typing import Any, Dict, List, Optional, Tuple

MINIO_CONN  = "minio_conn"
BUCKET      = cfg.S3_BUCKET


def read_state() -> dict:
    '''
    Reads pipeline state JSON from minio.
    Returns:
        dict: existing pipeline state, or {}
    '''
    hook = S3Hook(aws_conn_id=MINIO_CONN)

    if not hook.check_for_bucket(bucket_name=BUCKET):
        hook.create_bucket(bucket_name=BUCKET)
        logging.info(f"Bucket does not exist. Creating Bucket: {BUCKET}")

    if not hook.check_for_key(cfg.S3_STATE_KEY, bucket_name=BUCKET):
        logging.info("No pipeline state file found.")
        return {}

    content = hook.read_key(cfg.S3_STATE_KEY, bucket_name=BUCKET)
    state = json.loads(content)
    logging.info(f"Loaded pipeline state")
    return state


def write_state(state: dict) -> None:
    '''
    Writes pipeline state JSON to minio
    Args:
        state (dict): current piepline state
    '''
    hook = S3Hook(aws_conn_id=MINIO_CONN)
    if not hook.check_for_bucket(bucket_name=BUCKET):
        hook.create_bucket(bucket_name=BUCKET)
        logging.info(f"Bucket does not exist. Creating Bucket: {BUCKET}")
    hook.load_string(string_data=json.dumps(state, indent=2),key=cfg.S3_STATE_KEY,bucket_name=BUCKET,replace=True,)
    logging.info(f"saved pipeline state")


def read_seen_articles() -> dict:
    """
    Loads seen article metadata from minio
    Returns:
        dict: Seen article metadata or {} 
    """
    hook = S3Hook(aws_conn_id=MINIO_CONN)
    if not hook.check_for_bucket(bucket_name=BUCKET):
        hook.create_bucket(bucket_name=BUCKET)
        logging.info(f"Bucket does not exist. Creating Bucket: {BUCKET}")
    if not hook.check_for_key(cfg.S3_SEEN_IDS_KEY, bucket_name=BUCKET):
        logging.info("No seen-articles file found.")
        return {}

    content = hook.read_key(cfg.S3_SEEN_IDS_KEY, bucket_name=BUCKET)
    seen_articles = json.loads(content)
    logging.info(f"Loaded seen article state with {len(seen_articles)} entries")
    return seen_articles


def write_seen_articles(seen_articles: dict) -> None:
    '''
    Saves seen article metadata to minio
    Args:
        seen_articles (dict): Seen article metadata
    '''
    hook = S3Hook(aws_conn_id=MINIO_CONN)
    if not hook.check_for_bucket(bucket_name=BUCKET):
        hook.create_bucket(bucket_name=BUCKET)
        logging.info(f"Bucket does not exist. Creating Bucket: {BUCKET}")
    hook.load_string(string_data=json.dumps(seen_articles, indent=2),key=cfg.S3_SEEN_IDS_KEY,bucket_name=BUCKET,replace=True,)
    logging.info(f"Saved seen article state with {len(seen_articles)} entries")


#--
def get_ticker_state(state: Dict[str, Any], ticker:str)->Dict[str, Any]:
    '''
    Returns the per-ticker state dictionary and creates it if it does't exist yet.
    '''
    if "tickers" not in state:
        state["tickers"] = {}

    if ticker not in state["tickers"]:
        state["tickers"][ticker] = {
            "initial_news_bootstrap_complete": False,
            "news_last_fetched_to": None,
            "analytics_last_run_date": None,
            "holdings_last_run_date": None,
        }

    return state["tickers"][ticker]


def safe_log_params(params: Dict[str, Any])->str:
    '''Helper function
    Args: 
        params: parameters from request
    '''
    clean_params = params.copy()
    clean_params.pop("apikey", None)
    return str(clean_params)


def api_get(params: dict[str, Any]) -> dict[str, Any]:
    ''' 
    to send api request and get json
    Args:
        params: parameters from request
    Returns:
        dict: JSON response
    '''
    session = requests.Session()
    params = {**params, "apikey": cfg.ALPHA_VANTAGE_API_KEY}
    last_error = None

    for attempt in range(1, cfg.API_RETRY_ATTEMPTS + 1):
        try:
            logging.info(f"API call attempt {attempt}: {safe_log_params(params)}")
            response = session.get(cfg.BASE_URL, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()

            if "error" in data:
                raise ValueError(f"API error: {data['error']}")

            if "Note" in data or "Information" in data:
                logging.info(f"API rate limit hit or other notice: {data.get('Note') or data.get('Information')}.")
                logging.error("Rate limit hit!")
                time.sleep(60)
                break
            return data
        
        except Exception as e:
            last_error = e
            logging.error(f"Attempt {attempt} failed: {e}")
            time.sleep(2)

    raise RuntimeError(f"All API attempts failed. Last error: {last_error}")

#--


def get_article_key(article: Dict[str, Any]) -> str:
    '''
    Helper Returns a stable identity for an article.
    '''
    if article.get("url"):
        return article["url"]
    return f"{article.get('title', '')}|{article.get('source', '')}"


def get_version_hash(article: Dict[str, Any]) -> str:
    '''
    helper returns a hash representing the version/content of an article.
    '''
    payload = {
        "title": article.get("title", ""),
        "summary": article.get("summary", ""),
        "time_published": article.get("time_published", ""),
    }
    payload_str = json.dumps(payload, sort_keys=True)
    return hashlib.sha256(payload_str.encode("utf-8")).hexdigest()


def is_new_or_updated(article:Dict[str,Any], seen_articles:Dict[str,Any])->Tuple:
    '''
    Checks whether an article is new, updated, already seen unchanged
    Returns:
        (article_key, version_hash, is_new, is_update)
    '''
    article_key = get_article_key(article)
    version_hash = get_version_hash(article)

    existing = seen_articles.get(article_key)

    if existing is None:
        return article_key, version_hash, True, False
    if existing.get("latest_version_hash") != version_hash:
        return article_key, version_hash, False, True

    return article_key, version_hash, False, False


def update_seen_articles(article_key:str, version_hash:str, seen_articles:Dict[str,Any], seen_at:str)->None:
    '''
    Updates the seen_articles dictionary after accepting a new or updated article.
    '''
    existing = seen_articles.get(article_key)

    if existing is None:
        seen_articles[article_key] = {
            "latest_version_hash": version_hash,
            "first_seen": seen_at,
            "last_seen": seen_at,
            "version_count": 1,
        }
        return

    existing["latest_version_hash"] = version_hash
    existing["last_seen"] = seen_at
    existing["version_count"] = existing.get("version_count", 1) + 1


def build_enriched_article(article: Dict[str,Any], ticker:str, article_key:str, version_hash:str, is_update:bool, retrieval_timestamp:str)->Dict:
    '''
    Wraps the raw article with metadata for storage.
    '''
    return {
        "article_key": article_key,
        "version_hash": version_hash,
        "is_update": is_update,
        "fetched_for_ticker": ticker,
        "retrieval_timestamp": retrieval_timestamp,
        "article": article,
    }

#--


def fetch_news_for_ticker(ticker:str, time_from=None, time_to=None, sort="LATEST"):
    '''
    Fetches news for a single ticker from Alpha Vantage.If time_from/time_to are provided, fetches within that window.
    else fetches the latest available news.
    '''
    params = {
        "function": "NEWS_SENTIMENT",
        "tickers": ticker,
        "sort": sort,
        "limit": cfg.NEWS_LIMIT,
    }

    if time_from is not None:
        params["time_from"] = time_from

    if time_to is not None:
        params["time_to"] = time_to

    if getattr(cfg, "NEWS_TOPICS", None):
        params["topics"] = ",".join(cfg.NEWS_TOPICS)

    logging.info(f"Fetching news for ticker {ticker}: {params}")
    time.sleep(cfg.INTER_CALL_SLEEP_SECONDS)

    data = api_get(params)
    articles = data.get("feed", [])

    logging.info(f"{ticker}: fetched {len(articles)} raw articles")
    return articles


def collect_articles(raw_articles, ticker:str, seen_articles, articles_by_ticker, ingestion_timestamp)->None:
    '''
    Processes raw articles for one ticker and stores only new/updated ones
    inside articles_by_ticker[ticker].
    '''
    if ticker not in articles_by_ticker:
        articles_by_ticker[ticker] = []

    combined_for_ticker = {}

    for article in raw_articles:
        article_key, version_hash, is_new, is_update = is_new_or_updated(article, seen_articles)

        if not is_new and not is_update:
            continue

        update_seen_articles(article_key, version_hash, seen_articles, ingestion_timestamp)

        combined_key = f"{article_key}::{version_hash}"

        if combined_key not in combined_for_ticker:
            combined_for_ticker[combined_key] = {
                "article_key": article_key,
                "version_hash": version_hash,
                "is_update": is_update,
                "fetched_for_ticker": ticker,
                "ingestion_timestamp": ingestion_timestamp,
                "article": article,
            }

    articles_by_ticker[ticker].extend(combined_for_ticker.values())



def fetch_news_pipeline(ti:Any, state:Dict[str,Any])->Tuple:
    """
    Contains the logic for fetching news through two modes Incremental and bootstrap
    Bootstrap is responsibile to run the first time the piepline see's a ticker and it will work towards pulling a history whereas
    incremental will be used for subsequent pulls so unessary data is not pulled.
    """
    seen_articles = read_seen_articles()
    articles_by_ticker = {}
    now_str = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M")
    ingestion_timestamp = datetime.now(timezone.utc).isoformat()
    tickers = json.loads(ti.xcom_pull(task_ids="load_state", key="tickers"))
    logging.info(f"Tickers pulled from XCom: {tickers}")
    if not tickers:
        tickers = cfg.TICKERS
    for ticker in tickers:
        logging.info(f"Processing ticker: {ticker}")
        ticker_state = get_ticker_state(state, ticker)

        if not ticker_state.get("initial_news_bootstrap_complete", False):
            logging.info(f"{ticker}: running bootstrap")
            raw_articles = fetch_news_for_ticker(
                ticker=ticker,
                time_from=None,
                time_to=None,
                sort="LATEST",
            )
            ticker_state["initial_news_bootstrap_complete"] = True
            ticker_state["news_last_fetched_to"] = now_str
        else:
            time_from = ticker_state.get("news_last_fetched_to", cfg.NEWS_BACKFILL_START)
            logging.info(f"{ticker}: running incremental from {time_from} to {now_str}")
            raw_articles = fetch_news_for_ticker(
                ticker=ticker,
                time_from=time_from,
                time_to=now_str,
                sort="LATEST",
            )
            ticker_state["news_last_fetched_to"] = now_str

        collect_articles(
            raw_articles=raw_articles,
            ticker=ticker,
            seen_articles=seen_articles,
            articles_by_ticker=articles_by_ticker,
            ingestion_timestamp=ingestion_timestamp,
        )

    write_seen_articles(seen_articles)
    return articles_by_ticker, state

def batch_tickers(tickers:str, batch_size:int)->List:
    '''
    Splits tickers into batches.
    '''
    return [tickers[i:i + batch_size] for i in range(0, len(tickers), batch_size)]


def fetch_analytics_batch(tickers, batch_num:int)->Dict:
    """
    Fetches analytics data for one batch of tickers.
    """
    calculations = ",".join(cfg.ANALYTICS_CALCULATIONS)

    if cfg.ANALYTICS_RANGE_START and cfg.ANALYTICS_RANGE_END:
        params = {
            "function": "ANALYTICS_FIXED_WINDOW",
            "SYMBOLS": ",".join(tickers),
            "RANGE": cfg.ANALYTICS_RANGE_START,
            "INTERVAL": cfg.ANALYTICS_INTERVAL,
            "OHLC": cfg.ANALYTICS_OHLC,
            "CALCULATIONS": calculations,
        }
    else:
        params = {
            "function": "ANALYTICS_FIXED_WINDOW",
            "SYMBOLS": ",".join(tickers),
            "RANGE": cfg.ANALYTICS_RANGE_PRESET,
            "INTERVAL": cfg.ANALYTICS_INTERVAL,
            "OHLC": cfg.ANALYTICS_OHLC,
            "CALCULATIONS": calculations,
        }

    logging.info(f"Fetching analytics batch {batch_num}: {tickers}")
    time.sleep(cfg.INTER_CALL_SLEEP_SECONDS)

    data = api_get(params)

    return {
        "batch_num": batch_num,
        "tickers": tickers,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "range_start": cfg.ANALYTICS_RANGE_START or cfg.ANALYTICS_RANGE_PRESET,
        "range_end": cfg.ANALYTICS_RANGE_END,
        "interval": cfg.ANALYTICS_INTERVAL,
        "data": data,
    }


def fetch_analytics_pipeline(ti:Any, state:dict)->Tuple:
    """
    Fetches analytics per ticker.
    Each ticker has its own analytics_last_run_date.
    """
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    batch_results = []
    tickers = json.loads(ti.xcom_pull(task_ids="load_state", key="tickers"))
    logging.info(f"Tickers pulled from XCom: {tickers}")
    if not tickers:
        tickers = cfg.TICKERS

    for ticker in tickers:
        logging.info(f"Processing analytics for ticker: {ticker}")
        ticker_state = get_ticker_state(state, ticker)

        if ticker_state.get("analytics_last_run_date") == today:
            logging.info(f"{ticker}: analytics already ran today, skipping.")
            continue

        result = fetch_analytics_batch([ticker], batch_num=len(batch_results) + 1)
        batch_results.append(result)
        ticker_state["analytics_last_run_date"] = today

    logging.info(f"Fetched {len(batch_results)} analytics batch(es)")
    return batch_results, state

def fetch_holdings_for_ticker(ticker:str):
    """
    Fetches institutional holdings for a single ticker.
    """
    params = {
        "function": "INSTITUTIONAL_HOLDINGS",
        "symbol": ticker,
    }

    logging.info(f"Fetching holdings for ticker {ticker}: {params}")
    time.sleep(cfg.INTER_CALL_SLEEP_SECONDS)

    data = api_get(params)
    logging.info(f"{ticker}: fetched holdings data")
    return data

def fetch_holdings_pipeline(ti:Any, state:dict)->Tuple:
    """
    Fetches institutional holdings per ticker.
    Each ticker has its own holdings_last_run_date.
    """
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    holdings_results = []

    tickers = json.loads(ti.xcom_pull(task_ids="load_state", key="tickers"))
    logging.info(f"Tickers pulled from XCom: {tickers}")
    if not tickers:
        tickers = cfg.TICKERS

    for ticker in tickers:
        logging.info(f"Processing holdings for ticker: {ticker}")
        ticker_state = get_ticker_state(state, ticker)

        if ticker_state.get("holdings_last_run_date") == today:
            logging.info(f"{ticker}: holdings already ran today, skipping.")
            continue

        result = fetch_holdings_for_ticker(ticker)

        holdings_results.append({
            "ticker": ticker,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "data": result,
        })

        ticker_state["holdings_last_run_date"] = today

    logging.info(f"Fetched holdings for {len(holdings_results)} ticker(s)")
    return holdings_results, state


def write_json_to_s3(key, data)->None:
    """
    Writes JSON data to MinIO/S3.
    """
    hook = S3Hook(aws_conn_id=MINIO_CONN)
    if not hook.check_for_bucket(bucket_name=BUCKET):
        hook.create_bucket(bucket_name=BUCKET)
        logging.info(f"Bucket does not exist. Creating Bucket: {BUCKET}")
        
    hook.load_string(string_data=json.dumps(data, indent=2, default=str),key=key,bucket_name=BUCKET,replace=True,)
    logging.info(f"Uploaded file to s3://{BUCKET}/{key}")


def build_news_key(ticker:str, run_ts)->str:
    return f"{cfg.S3_NEWS_PREFIX}/news_{ticker}_{run_ts.strftime('%Y%m%dT%H%M%S')}.json"


def build_analytics_key(ticker:str, run_ts)->str:
    return f"{cfg.S3_ANALYTICS_PREFIX}/analytics_{ticker}_{run_ts.strftime('%Y%m%dT%H%M%S')}.json"

def build_holdings_key(ticker:str, run_ts)->str:
    return f"{cfg.S3_HOLDINGS_PREFIX}/holdings_{ticker}_{run_ts.strftime('%Y%m%dT%H%M%S')}.json"

def write_news_files(articles_by_ticker, run_ts):
    """
    Writes one news file per ticker.
    Returns dict of ticker -> s3 key.
    """
    if not articles_by_ticker:
        logging.info("No news articles to write.")
        return {}

    written_keys = {}

    for ticker, articles in articles_by_ticker.items():
        if not articles:
            continue

        key = build_news_key(ticker, run_ts)

        payload = {
            "ticker": ticker,
            "ingestion_timestamp": run_ts.isoformat(),
            "article_count": len(articles),
            "articles": articles,
        }

        write_json_to_s3(key, payload)
        written_keys[ticker] = key

    logging.info(f"Wrote {len(written_keys)} news file(s)")
    return written_keys

def write_analytics_files(batch_results, run_ts):
    '''Dag task for writing analytics to bucket'''
    if not batch_results:
        logging.info("No analytics batch results to write.")
        return {}

    written_keys = {}

    for batch in batch_results:
        ticker = batch["tickers"][0]   
        key = build_analytics_key(ticker, run_ts)
        write_json_to_s3(key, batch)
        written_keys[ticker] = key

    logging.info(f"Wrote {len(written_keys)} analytics file(s)")
    return written_keys

def write_holdings_files(holdings_results, run_ts):
    '''
    Dag task for writing holdings to bucket
    '''
    if not holdings_results:
        logging.info("No holdings results to write.")
        return {}

    written_keys = {}

    for result in holdings_results:
        ticker = result["ticker"]
        key = build_holdings_key(ticker, run_ts)
        write_json_to_s3(key, result)
        written_keys[ticker] = key

    logging.info(f"Wrote {len(written_keys)} holdings file(s)")
    return written_keys

def task_load_state(ti:Any)->None:
    '''
    Dag task for loading state frm bucket
    '''
    logging.info("Task: load_state")
    state = read_state()
    db_conn = Variable.get("PG_CONN", default_var="pg_conn")

    hook = PostgresHook(postgres_conn_id=db_conn)
    try:
        tickers = hook.get_records("select distinct ticker from email_ticker_subscription")
    except Exception as e:
        logging.error(f"Error fetching tickers from Postgres: {e}")
        tickers = []
    if not tickers:
        logging.info("No tickers found in Postgres. Using default config tickers.")
        tickers = [(ticker,) for ticker in cfg.TICKERS]
    ticker_json = json.dumps([row[0] for row in tickers])
    logging.info(f"Loaded tickers from Postgres: {ticker_json}")
    ti.xcom_push(key="tickers", value=ticker_json)
    ti.xcom_push(key="pipeline_state", value=state)
    logging.info(f"Pushed pipeline_state to XCom: {state}")


def task_fetch_news(ti:Any)->None:
    '''
    Dag task defining the fetching news task
    '''
    logging.info("Task: fetch_news")

    state = ti.xcom_pull(task_ids="load_state", key="pipeline_state") or {}
    articles_by_ticker, updated_state = fetch_news_pipeline(ti, state)

    tickers = json.loads(ti.xcom_pull(task_ids="load_state", key="tickers"))
    if not tickers:
        tickers = cfg.TICKERS

    news_patch = {}
    for ticker in tickers:
        ticker_state = updated_state.get("tickers", {}).get(ticker, {})
        news_patch[ticker] = {
            "initial_news_bootstrap_complete": ticker_state.get("initial_news_bootstrap_complete"),
            "news_last_fetched_to": ticker_state.get("news_last_fetched_to"),
        }

    ti.xcom_push(key="articles_by_ticker", value=articles_by_ticker)
    ti.xcom_push(key="news_state_patch", value=news_patch)

    total_articles = sum(len(v) for v in articles_by_ticker.values())
    logging.info(f"fetch_news pushed {total_articles} articles across {len(articles_by_ticker)} ticker(s)")

def task_fetch_analytics(ti:Any)->None:
    '''
    Dag task defining the fetching analytics task
    '''
    logging.info("Task: fetch_analytics")

    state = ti.xcom_pull(task_ids="load_state", key="pipeline_state") or {}
    batch_results, updated_state = fetch_analytics_pipeline(ti, state)

    tickers = json.loads(ti.xcom_pull(task_ids="load_state", key="tickers"))
    if not tickers:
        tickers = cfg.TICKERS

    analytics_patch = {}
    for ticker in tickers:
        ticker_state = updated_state.get("tickers", {}).get(ticker, {})
        analytics_patch[ticker] = {
            "analytics_last_run_date": ticker_state.get("analytics_last_run_date"),
        }

    ti.xcom_push(key="batch_results", value=batch_results)
    ti.xcom_push(key="analytics_state_patch", value=analytics_patch)

    logging.info(f"fetch_analytics pushed {len(batch_results)} batch(es) to XCom")

def task_fetch_holdings(ti:Any)->None:
    '''
    Dag task defining the fetching holdings task
    '''
    logging.info("Task: fetch_holdings")

    state = ti.xcom_pull(task_ids="load_state", key="pipeline_state") or {}
    holdings_results, updated_state = fetch_holdings_pipeline(ti, state)

    tickers = json.loads(ti.xcom_pull(task_ids="load_state", key="tickers"))
    if not tickers:
        tickers = cfg.TICKERS

    holdings_patch = {}
    for ticker in tickers:
        ticker_state = updated_state.get("tickers", {}).get(ticker, {})
        holdings_patch[ticker] = {
            "holdings_last_run_date": ticker_state.get("holdings_last_run_date"),
        }

    ti.xcom_push(key="holdings_results", value=holdings_results)
    ti.xcom_push(key="holdings_state_patch", value=holdings_patch)

    logging.info(f"fetch_holdings pushed {len(holdings_results)} result(s)")

def task_write_holdings(ti:Any)->None:
    '''
    Dag task defining the writing holdings task
    '''
    logging.info("Task: write_holdings")

    holdings_results = ti.xcom_pull(task_ids="fetch_holdings", key="holdings_results") or []

    run_ts = datetime.now(timezone.utc)
    keys = write_holdings_files(holdings_results, run_ts)

    ti.xcom_push(key="holdings_s3_keys", value=keys)
    logging.info(f"write_holdings complete → {len(keys)} file(s)")


def task_write_news(ti:Any)->None:
    '''
    Dag task defining the writing news task
    '''
    logging.info("Task: write_news")

    articles_by_ticker = ti.xcom_pull(task_ids="fetch_news", key="articles_by_ticker") or {}

    run_ts = datetime.now(timezone.utc)
    keys = write_news_files(articles_by_ticker, run_ts)

    ti.xcom_push(key="news_s3_keys", value=keys)
    logging.info(f"write_news complete → {len(keys)} file(s)")

def task_write_analytics(ti:Any)->None:
    '''
    Dag task defining the writing analytics task
    '''
    logging.info("Task: write_analytics")

    batch_results = ti.xcom_pull(task_ids="fetch_analytics", key="batch_results") or []

    run_ts = datetime.now(timezone.utc)
    keys = write_analytics_files(batch_results, run_ts)

    ti.xcom_push(key="analytics_s3_keys", value=keys)
    logging.info(f"write_analytics complete → {len(keys)} file(s) written")

def task_save_state(ti:Any)->None:
    '''
    Dag task defining the saving state task
    '''
    logging.info("Task: save_state")

    base_state = ti.xcom_pull(task_ids="load_state", key="pipeline_state") or {}
    news_patch = ti.xcom_pull(task_ids="fetch_news", key="news_state_patch") or {}
    analytics_patch = ti.xcom_pull(task_ids="fetch_analytics", key="analytics_state_patch") or {}
    holdings_patch = ti.xcom_pull(task_ids="fetch_holdings", key="holdings_state_patch") or {}

    if "tickers" not in base_state:
        base_state["tickers"] = {}

    for ticker, ticker_state in news_patch.items():
        if ticker not in base_state["tickers"]:
            base_state["tickers"][ticker] = {}
        base_state["tickers"][ticker].update(ticker_state)

    for ticker, ticker_state in analytics_patch.items():
        if ticker not in base_state["tickers"]:
            base_state["tickers"][ticker] = {}
        base_state["tickers"][ticker].update(ticker_state)

    for ticker, ticker_state in holdings_patch.items():
        if ticker not in base_state["tickers"]:
            base_state["tickers"][ticker] = {}
        base_state["tickers"][ticker].update(ticker_state)

    write_state(base_state)

    summary = {
        "news_articles_written": sum(len(v) for v in (ti.xcom_pull(task_ids="fetch_news", key="articles_by_ticker") or {}).values()),
        "news_s3_keys": ti.xcom_pull(task_ids="write_news", key="news_s3_keys") or {},
        "analytics_batches_written": len(
            ti.xcom_pull(task_ids="fetch_analytics", key="batch_results") or []
        ),
        "analytics_s3_keys": ti.xcom_pull(task_ids="write_analytics", key="analytics_s3_keys") or {},
        "holdings_files_written": len(
            ti.xcom_pull(task_ids="fetch_holdings", key="holdings_results") or []
        ),
        "holdings_s3_keys": ti.xcom_pull(task_ids="write_holdings", key="holdings_s3_keys") or {},
        "tickers": base_state.get("tickers", {}),
    }

    logging.info(f"Run summary: {summary}")

#--

dag_default_args = {
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="alpha_vantage_retrieval",
    default_args=dag_default_args,
    description="Retrieves data from API, and stores jsons in minio",
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 4, 1),
    tags=["API", "minio"],
) as dag:

    t1 = PythonOperator(
        task_id="load_state",
        python_callable=task_load_state,
    )

    t2 = PythonOperator(
        task_id="fetch_news",
        python_callable=task_fetch_news,
    )

    t3 = PythonOperator(
        task_id="fetch_analytics",
        python_callable=task_fetch_analytics,
    )

    t6 = PythonOperator(
        task_id="write_news",
        python_callable=task_write_news,
    )

    t5 = PythonOperator(
        task_id="write_analytics",
        python_callable=task_write_analytics,
    )

    t8 = PythonOperator(
        task_id="save_state",
        python_callable=task_save_state,
    )
    t4 = PythonOperator(
        task_id="fetch_holdings",
        python_callable=task_fetch_holdings,
    )

    t7 = PythonOperator(
        task_id="write_holdings",
        python_callable=task_write_holdings,
    )

    t1 >> t2 >> t3 >> t4
    t2 >> t6
    t3 >> t5
    t4 >> t7
    [t6, t5, t7] >> t8
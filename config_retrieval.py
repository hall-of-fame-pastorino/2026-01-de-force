#Aurthor: Ananya Singh
import os
S3_BUCKET_NAME="retrievaldata"


ALPHA_VANTAGE_API_KEY = os.getenv("ALPHA_VANTAGE_KEY", "No_Key_Found")
BASE_URL = "https://www.alphavantage.co/query"

# The ticker list is a hard coded default if pull from database fails.
TICKERS=["NVDA"]


# Parameters for News Setting 
NEWS_TOPICS = ["financial_markets","earnings"]
NEWS_LIMIT = 1000 
NEWS_BACKFILL_START = "20240101T0000"
NEWS_BACKFILL_WINDOW_DAYS = 30



# Parameters for Analytics settings.
ANALYTICS_INTERVAL = "DAILY"       # 1min|5min|15min|30min|60min|DAILY|WEEKLY|MONTHLY
ANALYTICS_OHLC     = "close"       # open | high | low | close
ANALYTICS_RANGE_PRESET = "1year"   # full | {N}day | {N}week | {N}month | {N}year
ANALYTICS_RANGE_START = None      
ANALYTICS_RANGE_END   = None  
ANALYTICS_CALCULATIONS = ["MIN","MAX","MEAN"] # This can be chnaged based on low_level use case
ANALYTICS_BATCH_SIZE = 5


# S3 SETTINGS - this is used to make saw folder adress and names
S3_BUCKET            = os.getenv("S3_BUCKET", S3_BUCKET_NAME)
S3_NEWS_PREFIX       = "raw/news_sentiment"
S3_ANALYTICS_PREFIX  = "raw/analytics"
S3_HOLDINGS_PREFIX   = "raw/holdings"
S3_STATE_KEY         = "_state/pipeline_state.json"
S3_SEEN_IDS_KEY      = "_state/seen_article_ids.json"



INTER_CALL_SLEEP_SECONDS = 15
API_RETRY_ATTEMPTS     = 3
SEEN_IDS_MAX_SIZE = 50_000 # to avoid making it too big
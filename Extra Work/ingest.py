#aSTHA
import os
import json
import time
import requests
from datetime import datetime
from dotenv import load_dotenv

# Load API Key from .env file
load_dotenv()
API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
BASE_URL = "https://www.alphavantage.co/query"

class AlphaVantageIngestor:
    def __init__(self, api_key, storage_dir="data/bronze"):
        self.api_key = api_key
        self.storage_dir = storage_dir
        # Create storage directory if it doesn't exist
        os.makedirs(storage_dir, exist_ok=True)

    def _save_to_json(self, data, ticker, function_name):
        """Saves raw API response to a JSON file with a timestamp."""
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"{ticker}_{function_name}_{timestamp}.json"
        filepath = os.path.join(self.storage_dir, filename)
        
        with open(filepath, 'w') as f:
            json.dump(data, f, indent=4)
        print(f"Successfully saved raw data to {filepath}")

    def get_news_sentiment(self, ticker):
        """Fetches news sentiment for a specific ticker."""
        params = {
            "function": "NEWS_SENTIMENT",
            "tickers": ticker,
            "apikey": self.api_key
        }
        
        print(f"Fetching news sentiment for {ticker}...")
        response = requests.get(BASE_URL, params=params)
        
        if response.status_code == 200:
            data = response.json()
            # Alpha Vantage returns 'Note' if rate limited
            if "Note" in data:
                print("Rate limit hit! Sleeping for 60 seconds...")
                time.sleep(60)
                return self.get_news_sentiment(ticker)
            
            self._save_to_json(data, ticker, "news_sentiment")
            return data
        else:
            print(f"Error fetching news: {response.status_code}")
            return None

    def get_insider_transactions(self, ticker):
        """Fetches insider transactions for a specific ticker."""
        params = {
            "function": "INSIDER_TRANSACTIONS",
            "symbol": ticker,
            "apikey": self.api_key
        }
        
        print(f"Fetching insider transactions for {ticker}...")
        response = requests.get(BASE_URL, params=params)
        
        if response.status_code == 200:
            data = response.json()
            if "Note" in data:
                print("Rate limit hit! Sleeping for 60 seconds...")
                time.sleep(60)
                return self.get_insider_transactions(ticker)
            
            self._save_to_json(data, ticker, "insider_transactions")
            return data
        else:
            print(f"Error fetching ownership: {response.status_code}")
            return None

# --- Main Execution Block ---
if __name__ == "__main__":
    if not API_KEY:
        print("Error: Please set ALPHA_VANTAGE_API_KEY in your .env file.")
    else:
        ingestor = AlphaVantageIngestor(API_KEY)
        
        # List of tickers to track
        target_tickers = ["AAPL", "TSLA", "MSFT"]
        
        for ticker in target_tickers:
            # 1. Get News
            ingestor.get_news_sentiment(ticker)
            
            # Simple "Polite" Delay between calls to avoid hitting limits immediately
            time.sleep(1) 
            
            # 2. Get Ownership/Insider data
            ingestor.get_insider_transactions(ticker)
            
            # Additional buffer between different tickers
            print(f"Finished {ticker}. Cooling down...")
            time.sleep(5)
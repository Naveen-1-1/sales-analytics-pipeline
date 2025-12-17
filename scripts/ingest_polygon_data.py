"""
Ingest high-frequency stock market data from Polygon.io API (Minute-level)
Handles rate limiting (5 requests/min) and caches responses
"""
import requests
import json
import time
import sys
import os
from datetime import datetime, timedelta
from pathlib import Path

# Add parent directory to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.config import config

class PolygonAPIClient:
    """Client for Polygon.io API with rate limiting"""
    
    def __init__(self, api_key):
        self.api_key = api_key
        self.base_url = config.POLYGON_BASE_URL
        self.requests_made = []
        self.rate_limit = config.API_REQUESTS_PER_MINUTE
        
    def _wait_if_needed(self):
        """Wait if we're about to hit rate limit"""
        now = datetime.now()
        one_minute_ago = now - timedelta(minutes=1)
        
        # Remove requests older than 1 minute
        self.requests_made = [r for r in self.requests_made if r > one_minute_ago]
        
        # If we've made 5 requests in the last minute, wait
        if len(self.requests_made) >= self.rate_limit:
            sleep_time = 60 - (now - self.requests_made[0]).total_seconds()
            if sleep_time > 0:
                print(f"⏳ Rate limit reached. Waiting {sleep_time:.1f} seconds...")
                time.sleep(sleep_time + 1)  # Add 1 second buffer
                
    def fetch_intraday_aggregates(self, ticker, start_date, end_date, timespan='minute', multiplier=1):
        """
        Fetch INTRADAY aggregate bars for a stock ticker
        
        Args:
            ticker: Stock symbol (e.g., 'AAPL')
            start_date: Start date (YYYY-MM-DD)
            end_date: End date (YYYY-MM-DD)
            timespan: 'minute', 'hour' (default: minute)
            multiplier: Size of timespan (default: 1)
        
        Returns:
            dict: API response with high-frequency stock data
        """
        self._wait_if_needed()
        
        url = f"{self.base_url}/v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{start_date}/{end_date}"
        params = {
            'apiKey': self.api_key,
            'adjusted': 'true',
            'sort': 'asc',
            'limit': 50000  # Max results per request
        }
        
        print(f"📊 Fetching {ticker} MINUTE-LEVEL data from {start_date} to {end_date}...")
        
        try:
            response = requests.get(url, params=params, timeout=30)
            self.requests_made.append(datetime.now())
            
            if response.status_code == 200:
                data = response.json()
                if data.get('resultsCount', 0) > 0:
                    print(f"✓ {ticker}: Retrieved {data['resultsCount']:,} MINUTE-LEVEL records")
                    return data
                else:
                    print(f"⚠ {ticker}: No data available for date range")
                    return None
                    
            elif response.status_code == 429:
                print(f"⚠ Rate limit hit for {ticker}, waiting 60 seconds...")
                time.sleep(60)
                return self.fetch_intraday_aggregates(ticker, start_date, end_date, timespan, multiplier)
                
            else:
                print(f"✗ {ticker}: API error {response.status_code} - {response.text}")
                return None
                
        except requests.exceptions.RequestException as e:
            print(f"✗ {ticker}: Network error - {str(e)}")
            return None

def save_response(ticker, data, output_dir, start_date, end_date):
    """Save API response to JSON file"""
    if data is None:
        return
        
    filename = f"{ticker}_minute_{start_date}_{end_date}.json"
    filepath = Path(output_dir) / filename
    
    with open(filepath, 'w') as f:
        json.dump(data, f, indent=2)
    
    print(f"💾 Saved {ticker} data to {filepath}")

def ingest_intraday_data():
    """Main function to ingest high-frequency stock data from Polygon.io"""
    
    print("=" * 70)
    print("High-Frequency Stock Market Data Ingestion - Polygon.io API")
    print("=" * 70)
    print()
    
    # Ensure directories exist
    config.ensure_dirs()
    
    # Validate API key
    try:
        config.validate_api_key()
    except ValueError as e:
        print(f"❌ {str(e)}")
        return False
    
    # Initialize API client
    client = PolygonAPIClient(config.POLYGON_API_KEY)
    
    print(f"Configuration:")
    print(f"  Tickers: {len(config.STOCK_TICKERS)}")
    print(f"  Date Range: {config.START_DATE} to {config.END_DATE}")
    print(f"  Frequency: MINUTE-LEVEL (high-frequency data)")
    print(f"  Rate Limit: {config.API_REQUESTS_PER_MINUTE} requests/minute")
    print(f"  Output: {config.POLYGON_RESPONSES_PATH}")
    print()
    
    # Calculate estimated time
    num_tickers = len(config.STOCK_TICKERS)
    estimated_minutes = (num_tickers / config.API_REQUESTS_PER_MINUTE)
    print(f"⏱️  Estimated time: {estimated_minutes:.1f} minutes for {num_tickers} tickers")
    print()
    
    print("📈 IMPORTANT: Minute-level data provides:")
    print(f"   • ~390 minutes per trading day")
    print(f"   • For 3-month period: ~25,000 records per stock")
    print(f"   • Total: ~{25000 * num_tickers:,} records across all tickers")
    print(f"   • This is HIGH-FREQUENCY market data!")
    print()
    
    # Fetch data for each ticker
    successful = 0
    failed = 0
    start_time = time.time()
    
    for i, ticker in enumerate(config.STOCK_TICKERS, 1):
        print(f"[{i}/{num_tickers}] Processing {ticker}...")
        
        # Fetch intraday (minute-level) data
        data = client.fetch_intraday_aggregates(
            ticker=ticker,
            start_date=config.START_DATE,
            end_date=config.END_DATE,
            timespan='minute'  # HIGH-FREQUENCY: minute-by-minute
        )
        
        if data:
            save_response(ticker, data, config.POLYGON_RESPONSES_PATH, 
                         config.START_DATE, config.END_DATE)
            successful += 1
        else:
            failed += 1
        
        print()
    
    elapsed_time = time.time() - start_time
    
    # Summary
    print("=" * 70)
    print("Ingestion Complete!")
    print("=" * 70)
    print(f"✓ Successful: {successful} tickers")
    print(f"✗ Failed: {failed} tickers")
    print(f"⏱️  Time elapsed: {elapsed_time/60:.2f} minutes")
    print(f"📁 Data saved to: {config.POLYGON_RESPONSES_PATH}")
    print()
    print("📊 Data Statistics (Estimated):")
    print(f"   • Minute-level records per stock: ~25,000")
    print(f"   • Total records: ~{successful * 25000:,}")
    print(f"   • This is LARGE-SCALE data requiring distributed processing!")
    print("=" * 70)
    
    return successful > 0

if __name__ == '__main__':
    success = ingest_intraday_data()
    sys.exit(0 if success else 1)

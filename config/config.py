"""
Configuration file for Stock Market Analytics Pipeline
"""
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

class Config:
    """Configuration class for the pipeline"""
    
    POLYGON_API_KEY = os.getenv('POLYGON_API_KEY', 'YOUR_POLYGON_API_KEY_HERE')
    POLYGON_BASE_URL = 'https://api.polygon.io'
    
    API_REQUESTS_PER_MINUTE = int(os.getenv('API_REQUESTS_PER_MINUTE', '5'))
    API_RETRY_ATTEMPTS = int(os.getenv('API_RETRY_ATTEMPTS', '3'))
    
    STOCK_TICKERS = os.getenv('STOCK_TICKERS', 
        'AAPL,GOOGL,MSFT,AMZN,TSLA,META,NVDA,AMD,NFLX,JPM,BAC,V,MA,WMT,HD,DIS,INTC,CSCO,PYPL,ADBE'
    ).split(',')
    
    START_DATE = os.getenv('START_DATE', '2024-09-01')
    END_DATE = os.getenv('END_DATE', '2024-12-15')
    
    DB_HOST = os.getenv('DB_HOST', 'postgres')
    DB_PORT = os.getenv('DB_PORT', '5432')
    DB_NAME = os.getenv('DB_NAME', 'stock_market_db')
    DB_USER = os.getenv('DB_USER', 'postgres')
    DB_PASSWORD = os.getenv('DB_PASSWORD', 'postgres')
    
    @classmethod
    def get_db_url(cls):
        """Get PostgreSQL connection URL"""
        return f"postgresql://{cls.DB_USER}:{cls.DB_PASSWORD}@{cls.DB_HOST}:{cls.DB_PORT}/{cls.DB_NAME}"
    
    SPARK_MASTER = os.getenv('SPARK_MASTER', 'local[*]')
    SPARK_APP_NAME = os.getenv('SPARK_APP_NAME', 'StockMarketAnalytics')
    
    BASE_DIR = Path(__file__).parent.parent
    RAW_DATA_PATH = os.getenv('RAW_DATA_PATH', str(BASE_DIR / 'data' / 'raw'))
    PROCESSED_DATA_PATH = os.getenv('PROCESSED_DATA_PATH', str(BASE_DIR / 'data' / 'processed'))
    
    POLYGON_RESPONSES_PATH = str(Path(RAW_DATA_PATH) / 'polygon_responses')
    
    BATCH_SIZE = int(os.getenv('BATCH_SIZE', '10000'))
    NUM_PARTITIONS = int(os.getenv('NUM_PARTITIONS', '8'))
    
    DAILY_STOCK_PRICES_TABLE = 'daily_stock_prices'
    STOCK_PERFORMANCE_TABLE = 'stock_performance'
    MARKET_TRENDS_TABLE = 'market_trends'
    
    @classmethod
    def ensure_dirs(cls):
        """Create necessary directories"""
        Path(cls.RAW_DATA_PATH).mkdir(parents=True, exist_ok=True)
        Path(cls.PROCESSED_DATA_PATH).mkdir(parents=True, exist_ok=True)
        Path(cls.POLYGON_RESPONSES_PATH).mkdir(parents=True, exist_ok=True)
    
    @classmethod
    def validate_api_key(cls):
        """Validate that API key is set"""
        if cls.POLYGON_API_KEY == 'YOUR_POLYGON_API_KEY_HERE':
            raise ValueError(
                "Polygon API key not set! Please:\n"
                "1. Get your free API key from https://polygon.io/\n"
                "2. Copy .env.example to .env\n"
                "3. Add your API key to .env file"
            )
        return True

config = Config()

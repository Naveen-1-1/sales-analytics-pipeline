"""
Initialize PostgreSQL database schema for HIGH-FREQUENCY Stock Market Analytics
Includes minute-level intraday data tables
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sqlalchemy import create_engine, text
from config.config import config

def init_database():
    """Initialize database schema for high-frequency stock market analytics"""
    
    print("Connecting to PostgreSQL...")
    print(f"Database: {config.DB_NAME}")
    
    engine = create_engine(config.get_db_url())
    
    with engine.begin() as conn:
        print("\nDropping existing tables if they exist...")
        drop_tables = """
        DROP TABLE IF EXISTS intraday_stock_data CASCADE;
        DROP TABLE IF EXISTS daily_stock_prices CASCADE;
        DROP TABLE IF EXISTS stock_performance CASCADE;
        DROP TABLE IF EXISTS market_trends CASCADE;
        """
        conn.execute(text(drop_tables))
        print("✓ Dropped old tables")
        
        print(f"\nCreating intraday_stock_data table (MINUTE-LEVEL)...")
        create_intraday = """
        CREATE TABLE intraday_stock_data (
            ticker VARCHAR(10) NOT NULL,
            timestamp TIMESTAMP NOT NULL,
            date DATE NOT NULL,
            open DECIMAL(15, 4),
            high DECIMAL(15, 4),
            low DECIMAL(15, 4),
            close DECIMAL(15, 4),
            volume BIGINT,
            vwap DECIMAL(15, 4),
            transactions INTEGER,
            minute_return DECIMAL(10, 6),
            price_change DECIMAL(15, 6),
            volatility_30min DECIMAL(10, 6),
            moving_avg_30min DECIMAL(15, 4),
            moving_avg_60min DECIMAL(15, 4),
            momentum_10min DECIMAL(10, 6),
            volume_ma_30min BIGINT,
            relative_volume DECIMAL(10, 4),
            hour INTEGER,
            minute_of_day INTEGER,
            market_session VARCHAR(20),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (ticker, timestamp)
        );
        
        CREATE INDEX idx_intraday_timestamp ON intraday_stock_data(timestamp);
        CREATE INDEX idx_intraday_ticker_date ON intraday_stock_data(ticker, date);
        CREATE INDEX idx_intraday_session ON intraday_stock_data(market_session);
        """
        conn.execute(text(create_intraday))
        print(f"✓ Created intraday_stock_data table")
        
        print(f"\nCreating daily_stock_prices table...")
        create_daily_prices = """
        CREATE TABLE daily_stock_prices (
            ticker VARCHAR(10) NOT NULL,
            date DATE NOT NULL,
            daily_open DECIMAL(15, 4),
            daily_high DECIMAL(15, 4),
            daily_low DECIMAL(15, 4),
            daily_close DECIMAL(15, 4),
            total_volume BIGINT,
            avg_minute_volume BIGINT,
            intraday_volatility DECIMAL(10, 4),
            max_minute_gain DECIMAL(10, 4),
            max_minute_loss DECIMAL(10, 4),
            trading_minutes INTEGER,
            opening_avg_volume BIGINT,
            closing_avg_volume BIGINT,
            daily_return DECIMAL(10, 4),
            intraday_range DECIMAL(15, 4),
            intraday_range_pct DECIMAL(10, 4),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (ticker, date)
        );
        
        CREATE INDEX idx_daily_prices_date ON daily_stock_prices(date);
        CREATE INDEX idx_daily_prices_ticker ON daily_stock_prices(ticker);
        CREATE INDEX idx_daily_prices_return ON daily_stock_prices(daily_return DESC);
        """
        conn.execute(text(create_daily_prices))
        print(f"✓ Created daily_stock_prices table")
        
        print(f"\nCreating stock_performance table...")
        create_performance = """
        CREATE TABLE stock_performance (
            ticker VARCHAR(10) PRIMARY KEY,
            period_open DECIMAL(15, 4),
            period_close DECIMAL(15, 4),
            period_low DECIMAL(15, 4),
            period_high DECIMAL(15, 4),
            avg_daily_return DECIMAL(10, 4),
            return_volatility DECIMAL(10, 4),
            avg_intraday_volatility DECIMAL(10, 4),
            best_minute DECIMAL(10, 4),
            worst_minute DECIMAL(10, 4),
            avg_daily_volume BIGINT,
            total_period_volume BIGINT,
            first_date DATE,
            last_date DATE,
            trading_days INTEGER,
            total_return_pct DECIMAL(10, 4),
            annualized_return_pct DECIMAL(10, 4),
            sharpe_ratio DECIMAL(10, 4),
            return_rank INTEGER,
            volatility_rank INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE INDEX idx_performance_return ON stock_performance(total_return_pct DESC);
        CREATE INDEX idx_performance_return_rank ON stock_performance(return_rank);
        CREATE INDEX idx_performance_volatility ON stock_performance(avg_intraday_volatility DESC);
        """
        conn.execute(text(create_performance))
        print(f"✓ Created stock_performance table")
        
        print(f"\nCreating market_trends table...")
        create_trends = """
        CREATE TABLE market_trends (
            date DATE PRIMARY KEY,
            total_market_volume BIGINT,
            avg_stock_volume BIGINT,
            avg_market_return DECIMAL(10, 4),
            market_volatility DECIMAL(10, 4),
            avg_intraday_volatility DECIMAL(10, 4),
            avg_intraday_range DECIMAL(10, 4),
            stocks_up INTEGER,
            stocks_down INTEGER,
            stocks_unchanged INTEGER,
            total_stocks INTEGER,
            breadth_ratio DECIMAL(5, 4),
            market_sentiment VARCHAR(20),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        
        CREATE INDEX idx_trends_date ON market_trends(date DESC);
        CREATE INDEX idx_trends_sentiment ON market_trends(market_sentiment);
        CREATE INDEX idx_trends_return ON market_trends(avg_market_return DESC);
        """
        conn.execute(text(create_trends))
        print(f"✓ Created market_trends table")
        
    print("\n" + "="*70)
    print("✓ Database schema created successfully!")
    print("="*70)
    print("\nCreated tables for HIGH-FREQUENCY data:")
    print(f"  1. intraday_stock_data")
    print(f"     - MINUTE-LEVEL tick data with technical indicators")
    print(f"     - Primary key: (ticker, timestamp)")
    print(f"  2. daily_stock_prices")
    print(f"     - Daily aggregates from minute data")
    print(f"     - Primary key: (ticker, date)")
    print(f"  3. stock_performance")
    print(f"     - Stock performance metrics and rankings")
    print(f"     - Primary key: ticker")
    print(f"  4. market_trends")
    print(f"     - Market-wide daily trends and sentiment")
    print(f"     - Primary key: date")
    print("="*70)

if __name__ == '__main__':
    try:
        init_database()
    except Exception as e:
        print(f"\n❌ Error: {str(e)}")
        print("\nMake sure:")
        print("  1. PostgreSQL is running")
        print("  2. Database credentials in .env are correct")
        print("  3. You can connect to the database")
        sys.exit(1)

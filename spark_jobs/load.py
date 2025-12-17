"""
Load job: Load transformed HIGH-FREQUENCY stock data into PostgreSQL
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from config.config import config
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Create Spark session with PostgreSQL JDBC driver"""
    return SparkSession.builder \
        .appName(config.SPARK_APP_NAME + "_Load") \
        .master(config.SPARK_MASTER) \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.1") \
        .getOrCreate()

def load_to_postgres(df, table_name, mode="overwrite"):
    """
    Load DataFrame to PostgreSQL
    
    Args:
        df: Spark DataFrame to load
        table_name: Target PostgreSQL table name
        mode: Write mode ('overwrite', 'append')
    """
    logger.info(f"Loading data to PostgreSQL table: {table_name}")
    
    jdbc_url = f"jdbc:postgresql://{config.DB_HOST}:{config.DB_PORT}/{config.DB_NAME}"
    
    # Configure properties for better performance
    properties = {
        "user": config.DB_USER,
        "password": config.DB_PASSWORD,
        "driver": "org.postgresql.Driver",
        "batchsize": str(config.BATCH_SIZE),
        "truncate": "true" if mode == "overwrite" else "false"
    }
    
    try:
        df.write \
            .jdbc(
                url=jdbc_url,
                table=table_name,
                mode=mode,
                properties=properties
            )
        
        record_count = df.count()
        logger.info(f"✓ Successfully loaded {record_count:,} records to {table_name}")
        return record_count
        
    except Exception as e:
        logger.error(f"✗ Error loading to {table_name}: {str(e)}")
        raise

def load_data():
    """Main load function for HIGH-FREQUENCY data"""
    logger.info("Starting HIGH-FREQUENCY data load to PostgreSQL...")
    
    spark = create_spark_session()
    
    try:
        # Load transformed data from Parquet
        logger.info("Reading transformed data from Parquet...")
        
        # Load minute-level intraday data
        logger.info("Loading MINUTE-LEVEL intraday data...")
        intraday_df = spark.read.parquet(
            os.path.join(config.PROCESSED_DATA_PATH, "intraday_stock_data")
        )
        
        # Load daily aggregates
        daily_prices_df = spark.read.parquet(
            os.path.join(config.PROCESSED_DATA_PATH, "daily_stock_prices")
        )
        
        # Load stock performance
        stock_performance_df = spark.read.parquet(
            os.path.join(config.PROCESSED_DATA_PATH, "stock_performance")
        )
        
        # Load market trends
        market_trends_df = spark.read.parquet(
            os.path.join(config.PROCESSED_DATA_PATH, "market_trends")
        )
        
        logger.info("✓ All transformed data loaded from Parquet")
        
        # Load to PostgreSQL
        logger.info("\n" + "="*70)
        logger.info("Loading to PostgreSQL...")
        logger.info("="*70)
        
        # Load intraday data (minute-level)
        logger.info("\n1/4: Loading MINUTE-LEVEL intraday data...")
        intraday_count = load_to_postgres(
            intraday_df, 
            "intraday_stock_data",
            mode="overwrite"
        )
        
        # Load daily stock prices
        logger.info("\n2/4: Loading daily aggregates...")
        daily_count = load_to_postgres(
            daily_prices_df, 
            config.DAILY_STOCK_PRICES_TABLE,
            mode="overwrite"
        )
        
        # Load stock performance
        logger.info("\n3/4: Loading stock performance...")
        performance_count = load_to_postgres(
            stock_performance_df,
            config.STOCK_PERFORMANCE_TABLE,
            mode="overwrite"
        )
        
        # Load market trends
        logger.info("\n4/4: Loading market trends...")
        trends_count = load_to_postgres(
            market_trends_df,
            config.MARKET_TRENDS_TABLE,
            mode="overwrite"
        )
        
        # Summary
        logger.info("\n" + "="*70)
        logger.info("Data Load Complete!")
        logger.info("="*70)
        logger.info(f"Tables loaded:")
        logger.info(f"  • intraday_stock_data (MINUTE-LEVEL): {intraday_count:,} records")
        logger.info(f"  • {config.DAILY_STOCK_PRICES_TABLE}: {daily_count:,} records")
        logger.info(f"  • {config.STOCK_PERFORMANCE_TABLE}: {performance_count:,} records")
        logger.info(f"  • {config.MARKET_TRENDS_TABLE}: {trends_count:,} records")
        logger.info(f"Total records: {intraday_count + daily_count + performance_count + trends_count:,}")
        logger.info("="*70)
        
        # Show sample queries
        logger.info("\nSample queries you can run:")
        logger.info(f"  • SELECT * FROM intraday_stock_data WHERE ticker = 'AAPL' AND date = '2024-12-01' ORDER BY timestamp LIMIT 100;")
        logger.info(f"  • SELECT * FROM {config.STOCK_PERFORMANCE_TABLE} ORDER BY total_return_pct DESC LIMIT 10;")
        logger.info(f"  • SELECT * FROM {config.MARKET_TRENDS_TABLE} WHERE market_sentiment = 'Bullish';")
        logger.info(f"  • SELECT ticker, date, daily_return FROM {config.DAILY_STOCK_PRICES_TABLE} WHERE ticker = 'AAPL' ORDER BY date DESC LIMIT 30;")
        
        return True
        
    except Exception as e:
        logger.error(f"Error during load: {str(e)}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        spark.stop()

if __name__ == '__main__':
    success = load_data()
    sys.exit(0 if success else 1)

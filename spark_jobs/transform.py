"""
Transform job: Apply PySpark transformations for HIGH-FREQUENCY stock market analytics
Processes minute-level intraday data
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import *
from config.config import config
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Create and configure Spark session with optimizations"""
    return SparkSession.builder \
        .appName(config.SPARK_APP_NAME + "_Transform") \
        .master(config.SPARK_MASTER) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.shuffle.partitions", str(config.NUM_PARTITIONS)) \
        .config("spark.default.parallelism", str(config.NUM_PARTITIONS)) \
        .getOrCreate()

def load_extracted_data(spark):
    """Load extracted stock data from Parquet"""
    logger.info("Loading extracted high-frequency stock data...")
    
    stock_df = spark.read.parquet(
        os.path.join(config.PROCESSED_DATA_PATH, "extracted_stock_data")
    )
    
    logger.info(f"Loaded {stock_df.count():,} minute-level records")
    return stock_df

def clean_and_validate_data(stock_df):
    """Clean and validate stock data"""
    logger.info("Cleaning and validating data...")
    
    # Remove records with null critical fields
    stock_df = stock_df.filter(
        (col("ticker").isNotNull()) & 
        (col("date").isNotNull()) &
        (col("timestamp").isNotNull()) &
        (col("close").isNotNull()) &
        (col("close") > 0) &
        (col("volume") > 0)
    )
    
    # Remove potential duplicates
    stock_df = stock_df.dropDuplicates(["ticker", "timestamp"])
    
    logger.info(f"✓ Data after cleaning: {stock_df.count():,} records")
    return stock_df

def transform_intraday_metrics(stock_df):
    """
    Transform 1: Calculate intraday metrics for HIGH-FREQUENCY data
    
    Calculates:
    - Minute-by-minute returns
    - Intraday volatility
    - Volume patterns
    - Price momentum indicators
    """
    logger.info("Calculating intraday high-frequency metrics...")
    
    # Define window for each ticker ordered by timestamp
    ticker_window = Window.partitionBy("ticker").orderBy("timestamp")
    
    # Calculate previous minute's close
    stock_df = stock_df.withColumn(
        "prev_close",
        lag("close", 1).over(ticker_window)
    )
    
    # Calculate minute-by-minute return (percentage change)
    stock_df = stock_df.withColumn(
        "minute_return",
        when(
            col("prev_close").isNotNull(),
            ((col("close") - col("prev_close")) / col("prev_close") * 100)
        ).otherwise(0.0)
    )
    
    # Calculate price change (absolute)
    stock_df = stock_df.withColumn(
        "price_change",
        when(
            col("prev_close").isNotNull(),
            col("close") - col("prev_close")
        ).otherwise(0.0)
    )
    
    # Calculate rolling volatility (30-minute window)
    volatility_window = ticker_window.rowsBetween(-29, 0)
    stock_df = stock_df.withColumn(
        "volatility_30min",
        stddev("minute_return").over(volatility_window)
    )
    
    # Calculate 30-minute moving average
    ma_30_window = ticker_window.rowsBetween(-29, 0)
    stock_df = stock_df.withColumn(
        "moving_avg_30min",
        avg("close").over(ma_30_window)
    )
    
    # Calculate 60-minute moving average
    ma_60_window = ticker_window.rowsBetween(-59, 0)
    stock_df = stock_df.withColumn(
        "moving_avg_60min",
        avg("close").over(ma_60_window)
    )
    
    # Calculate price momentum (sum of last 10 minute returns)
    momentum_window = ticker_window.rowsBetween(-9, 0)
    stock_df = stock_df.withColumn(
        "momentum_10min",
        sum("minute_return").over(momentum_window)
    )
    
    # Volume moving average (30-minute)
    stock_df = stock_df.withColumn(
        "volume_ma_30min",
        avg("volume").over(volatility_window)
    )
    
    # Relative volume (current vs 30-min avg)
    stock_df = stock_df.withColumn(
        "relative_volume",
        when(col("volume_ma_30min") > 0,
             col("volume") / col("volume_ma_30min")
        ).otherwise(1.0)
    )
    
    # Extract hour and minute for time-of-day analysis
    stock_df = stock_df.withColumn("hour", hour(col("timestamp")))
    stock_df = stock_df.withColumn("minute_of_day", 
                                    hour(col("timestamp")) * 60 + minute(col("timestamp")))
    
    # Identify market session (market hours: 9:30 AM - 4:00 PM ET)
    stock_df = stock_df.withColumn(
        "market_session",
        when((col("hour") == 9) & (minute(col("timestamp")) >= 30), "Opening")
        .when((col("hour") >= 10) & (col("hour") < 12), "Morning")
        .when((col("hour") >= 12) & (col("hour") < 14), "Midday")
        .when((col("hour") >= 14) & (col("hour") < 16), "Afternoon")
        .otherwise("Extended")
    )
    
    # Round decimal values
    decimal_columns = [
        "minute_return", "price_change", "volatility_30min",
        "moving_avg_30min", "moving_avg_60min", "momentum_10min", "relative_volume"
    ]
    
    for col_name in decimal_columns:
        stock_df = stock_df.withColumn(col_name, round(col(col_name), 6))
    
    # Drop intermediate columns
    stock_df = stock_df.drop("prev_close")
    
    logger.info(f"✓ Intraday metrics calculated: {stock_df.count():,} records")
    return stock_df

def transform_daily_aggregates(intraday_df):
    """
    Transform 2: Aggregate minute-level data to daily summaries
    
    Calculates daily:
    - OHLC from intraday data
    - Daily returns
    - Intraday volatility
    - Trading patterns
    """
    logger.info("Aggregating high-frequency data to daily metrics...")
    
    # Group by ticker and date
    daily_df = intraday_df.groupBy("ticker", "date").agg(
        # OHLC
        first("open").alias("daily_open"),
        max("high").alias("daily_high"),
        min("low").alias("daily_low"),
        last("close").alias("daily_close"),
        
        # Volume
        sum("volume").alias("total_volume"),
        avg("volume").alias("avg_minute_volume"),
        
        # Volatility metrics
        stddev("minute_return").alias("intraday_volatility"),
        max("minute_return").alias("max_minute_gain"),
        min("minute_return").alias("max_minute_loss"),
        
        # Count metrics
        count("*").alias("trading_minutes"),
        
        # Time of day patterns
        avg(when(col("market_session") == "Opening", col("volume"))).alias("opening_avg_volume"),
        avg(when(col("market_session") == "Afternoon", col("volume"))).alias("closing_avg_volume")
    )
    
    # Calculate daily return
    daily_df = daily_df.withColumn(
        "daily_return",
        ((col("daily_close") - col("daily_open")) / col("daily_open")) * 100
    )
    
    # Calculate intraday range
    daily_df = daily_df.withColumn(
        "intraday_range",
        col("daily_high") - col("daily_low")
    )
    
    # Calculate intraday range percentage
    daily_df = daily_df.withColumn(
        "intraday_range_pct",
        (col("intraday_range") / col("daily_open")) * 100
    )
    
    # Round values
    decimal_cols = [
        "daily_return", "intraday_volatility", "max_minute_gain",
        "max_minute_loss", "intraday_range", "intraday_range_pct"
    ]
    for col_name in decimal_cols:
        daily_df = daily_df.withColumn(col_name, round(col(col_name), 4))
    
    logger.info(f"✓ Daily aggregates calculated: {daily_df.count():,} days")
    return daily_df

def transform_stock_performance(daily_df):
    """
    Transform 3: Calculate stock performance metrics from daily aggregates
    """
    logger.info("Calculating stock performance metrics...")
    
    # Calculate metrics per ticker
    performance_df = daily_df.groupBy("ticker").agg(
        # Price metrics
        first("daily_open").alias("period_open"),
        last("daily_close").alias("period_close"),
        min("daily_low").alias("period_low"),
        max("daily_high").alias("period_high"),
        
        # Return metrics
        avg("daily_return").alias("avg_daily_return"),
        stddev("daily_return").alias("return_volatility"),
        
        # Intraday metrics
        avg("intraday_volatility").alias("avg_intraday_volatility"),
        max("max_minute_gain").alias("best_minute"),
        min("max_minute_loss").alias("worst_minute"),
        
        # Volume metrics
        avg("total_volume").alias("avg_daily_volume"),
        sum("total_volume").alias("total_period_volume"),
        
        # Date range
        min("date").alias("first_date"),
        max("date").alias("last_date"),
        count("*").alias("trading_days")
    )
    
    # Calculate total return percentage
    performance_df = performance_df.withColumn(
        "total_return_pct",
        ((col("period_close") - col("period_open")) / col("period_open")) * 100
    )
    
    # Calculate annualized return (approximate)
    performance_df = performance_df.withColumn(
        "annualized_return_pct",
        col("avg_daily_return") * 252  # 252 trading days per year
    )
    
    # Calculate Sharpe ratio (simplified - assuming risk-free rate = 0)
    performance_df = performance_df.withColumn(
        "sharpe_ratio",
        when(
            col("return_volatility") > 0,
            col("avg_daily_return") / col("return_volatility")
        ).otherwise(0.0)
    )
    
    # Add performance rankings
    return_rank_window = Window.orderBy(col("total_return_pct").desc())
    volatility_rank_window = Window.orderBy(col("avg_intraday_volatility").desc())
    
    performance_df = performance_df.withColumn(
        "return_rank",
        row_number().over(return_rank_window)
    )
    
    performance_df = performance_df.withColumn(
        "volatility_rank",
        row_number().over(volatility_rank_window)
    )
    
    # Round decimal values
    decimal_columns = [
        "avg_daily_return", "return_volatility", "total_return_pct",
        "annualized_return_pct", "sharpe_ratio", "avg_intraday_volatility",
        "best_minute", "worst_minute"
    ]
    
    for col_name in decimal_columns:
        performance_df = performance_df.withColumn(col_name, round(col(col_name), 4))
    
    logger.info(f"✓ Stock performance calculated: {performance_df.count():,} tickers")
    return performance_df

def transform_market_trends(daily_df):
    """
    Transform 4: Calculate market-wide trends from daily aggregates
    """
    logger.info("Calculating market-wide trends...")
    
    # Daily market aggregates
    market_trends_df = daily_df.groupBy("date").agg(
        # Volume metrics
        sum("total_volume").alias("total_market_volume"),
        avg("total_volume").alias("avg_stock_volume"),
        
        # Return metrics
        avg("daily_return").alias("avg_market_return"),
        stddev("daily_return").alias("market_volatility"),
        
        # Intraday metrics
        avg("intraday_volatility").alias("avg_intraday_volatility"),
        avg("intraday_range_pct").alias("avg_intraday_range"),
        
        # Breadth indicators
        sum(when(col("daily_return") > 0, 1).otherwise(0)).alias("stocks_up"),
        sum(when(col("daily_return") < 0, 1).otherwise(0)).alias("stocks_down"),
        sum(when(col("daily_return") == 0, 1).otherwise(0)).alias("stocks_unchanged"),
        count("*").alias("total_stocks")
    )
    
    # Calculate market breadth ratio
    market_trends_df = market_trends_df.withColumn(
        "breadth_ratio",
        col("stocks_up") / col("total_stocks")
    )
    
    # Identify market sentiment
    market_trends_df = market_trends_df.withColumn(
        "market_sentiment",
        when(col("breadth_ratio") >= 0.6, "Bullish")
        .when(col("breadth_ratio") <= 0.4, "Bearish")
        .otherwise("Neutral")
    )
    
    # Round decimal values
    decimal_columns = [
        "avg_market_return", "market_volatility",
        "avg_intraday_volatility", "avg_intraday_range", "breadth_ratio"
    ]
    
    for col_name in decimal_columns:
        market_trends_df = market_trends_df.withColumn(col_name, round(col(col_name), 4))
    
    # Sort by date
    market_trends_df = market_trends_df.orderBy("date")
    
    logger.info(f"✓ Market trends calculated: {market_trends_df.count():,} days")
    return market_trends_df

def save_transformed_data(intraday_df, daily_df, performance_df, market_trends_df):
    """Save transformed data to Parquet with partitioning"""
    logger.info("Saving transformed data to Parquet...")
    
    # Save minute-level intraday data (partitioned by ticker and date)
    intraday_df.write \
        .mode("overwrite") \
        .partitionBy("ticker", "date") \
        .parquet(os.path.join(config.PROCESSED_DATA_PATH, "intraday_stock_data"))
    
    # Save daily aggregates (partitioned by ticker)
    daily_df.write \
        .mode("overwrite") \
        .partitionBy("ticker") \
        .parquet(os.path.join(config.PROCESSED_DATA_PATH, "daily_stock_prices"))
    
    # Save stock performance
    performance_df.write \
        .mode("overwrite") \
        .parquet(os.path.join(config.PROCESSED_DATA_PATH, "stock_performance"))
    
    # Save market trends (partitioned by date)
    market_trends_df.write \
        .mode("overwrite") \
        .partitionBy("date") \
        .parquet(os.path.join(config.PROCESSED_DATA_PATH, "market_trends"))
    
    logger.info("✓ Transformed data saved successfully!")

def transform_data():
    """Main transformation function"""
    logger.info("Starting HIGH-FREQUENCY data transformation...")
    
    spark = create_spark_session()
    
    try:
        # Load extracted data
        stock_df = load_extracted_data(spark)
        
        # Clean and validate
        stock_df = clean_and_validate_data(stock_df)
        
        # Cache for multiple operations
        logger.info("Caching stock data for optimization...")
        stock_df.cache()
        stock_df.count()  # Force cache
        
        # Transform 1: Intraday high-frequency metrics
        intraday_df = transform_intraday_metrics(stock_df)
        
        # Transform 2: Daily aggregates from minute data
        daily_df = transform_daily_aggregates(intraday_df)
        
        # Transform 3: Stock performance metrics
        performance_df = transform_stock_performance(daily_df)
        
        # Transform 4: Market-wide trends
        market_trends_df = transform_market_trends(daily_df)
        
        # Save all transformed data
        save_transformed_data(intraday_df, daily_df, performance_df, market_trends_df)
        
        # Show summary statistics
        logger.info("\n" + "="*70)
        logger.info("Transformation Complete!")
        logger.info("="*70)
        logger.info(f"Intraday Records (minute-level): {intraday_df.count():,}")
        logger.info(f"Daily Aggregates: {daily_df.count():,}")
        logger.info(f"Stock Performance: {performance_df.count():,} tickers")
        logger.info(f"Market Trends: {market_trends_df.count():,} days")
        logger.info("="*70)
        
        # Show top performers
        logger.info("\nTop 5 Performing Stocks:")
        performance_df.orderBy(col("total_return_pct").desc()) \
            .select("ticker", "total_return_pct", "return_rank", "avg_intraday_volatility") \
            .show(5, truncate=False)
        
        return True
        
    except Exception as e:
        logger.error(f"Error during transformation: {str(e)}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        spark.stop()

if __name__ == '__main__':
    success = transform_data()
    sys.exit(0 if success else 1)

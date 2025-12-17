"""
Extract job: Read HIGH-FREQUENCY stock data from Polygon.io JSON responses
Processes MINUTE-LEVEL intraday data
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *
from config.config import config
import logging
import glob
import json

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Create and configure Spark session"""
    return SparkSession.builder \
        .appName(config.SPARK_APP_NAME + "_Extract") \
        .master(config.SPARK_MASTER) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

def get_intraday_data_schema():
    """
    Define schema for Polygon.io MINUTE-LEVEL aggregate data
    
    Polygon response format for minute data:
    {
      "results": [
        {
          "v": 1234567,       # Volume
          "vw": 150.25,       # Volume Weighted Average Price
          "o": 150.50,        # Open
          "c": 150.75,        # Close
          "h": 151.00,        # High
          "l": 150.25,        # Low
          "t": 1639593600000, # Timestamp (milliseconds) - MINUTE precision
          "n": 500            # Number of transactions
        }
      ]
    }
    """
    return StructType([
        StructField("ticker", StringType(), False),
        StructField("timestamp_ms", LongType(), False),  # Unix timestamp in milliseconds
        StructField("open", DoubleType(), True),
        StructField("high", DoubleType(), True),
        StructField("low", DoubleType(), True),
        StructField("close", DoubleType(), True),
        StructField("volume", LongType(), True),
        StructField("vwap", DoubleType(), True),
        StructField("transactions", IntegerType(), True)
    ])

def parse_polygon_json_file(filepath):
    """
    Parse a single Polygon API JSON response file (MINUTE-LEVEL data)
    
    Args:
        filepath: Path to JSON file
        
    Returns:
        list: List of dictionaries with parsed stock data
    """
    try:
        with open(filepath, 'r') as f:
            data = json.load(f)
        
        # Extract ticker from filename (format: TICKER_minute_START_END.json)
        filename = os.path.basename(filepath)
        ticker = filename.split('_')[0]
        
        results = data.get('results', [])
        
        # Transform Polygon format to our schema
        parsed_data = []
        for record in results:
            parsed_data.append({
                'ticker': ticker,
                'timestamp_ms': record.get('t'),  # Milliseconds since epoch
                'open': float(record.get('o')) if record.get('o') is not None else None,
                'high': float(record.get('h')) if record.get('h') is not None else None,
                'low': float(record.get('l')) if record.get('l') is not None else None,
                'close': float(record.get('c')) if record.get('c') is not None else None,
                'volume': int(record.get('v')) if record.get('v') is not None else None,
                'vwap': float(record.get('vw')) if record.get('vw') is not None else None,
                'transactions': int(record.get('n')) if record.get('n') is not None else None
            })
        
        return parsed_data
        
    except Exception as e:
        logger.error(f"Error parsing {filepath}: {str(e)}")
        return []

def extract_data():
    """Extract HIGH-FREQUENCY stock data from Polygon JSON files"""
    logger.info("Starting extraction of MINUTE-LEVEL intraday data...")
    
    spark = create_spark_session()
    
    try:
        # Find all JSON files
        json_pattern = os.path.join(config.POLYGON_RESPONSES_PATH, "*_minute_*.json")
        json_files = glob.glob(json_pattern)
        
        # Also try without "_minute_" for backwards compatibility
        if not json_files:
            json_pattern = os.path.join(config.POLYGON_RESPONSES_PATH, "*.json")
            json_files = glob.glob(json_pattern)
        
        if not json_files:
            logger.error(f"No JSON files found in {config.POLYGON_RESPONSES_PATH}")
            logger.error("Please run scripts/ingest_polygon_data.py first!")
            return False
        
        logger.info(f"Found {len(json_files)} JSON files to process")
        
        # Parse all JSON files
        all_data = []
        for json_file in json_files:
            logger.info(f"Processing {os.path.basename(json_file)}...")
            data = parse_polygon_json_file(json_file)
            all_data.extend(data)
        
        if not all_data:
            logger.error("No data extracted from JSON files!")
            return False
        
        logger.info(f"Total MINUTE-LEVEL records extracted: {len(all_data):,}")
        
        # Create DataFrame from parsed data
        schema = get_intraday_data_schema()
        stock_df = spark.createDataFrame(all_data, schema=schema)
        
        # Convert timestamp from milliseconds to proper timestamp
        stock_df = stock_df.withColumn(
            "timestamp",
            from_unixtime(col("timestamp_ms") / 1000).cast(TimestampType())
        )
        
        # Extract date for partitioning
        stock_df = stock_df.withColumn(
            "date",
            to_date(col("timestamp"))
        )
        
        # Drop the milliseconds column (we have timestamp now)
        stock_df = stock_df.drop("timestamp_ms")
        
        # Reorder columns
        stock_df = stock_df.select(
            "ticker", "timestamp", "date", "open", "high", "low", "close", 
            "volume", "vwap", "transactions"
        )
        
        # Data validation
        logger.info("Validating data...")
        
        # Check for nulls in critical columns
        null_counts = stock_df.select(
            [count(when(col(c).isNull(), c)).alias(c) for c in stock_df.columns]
        ).collect()[0].asDict()
        
        critical_nulls = {k: v for k, v in null_counts.items() 
                         if v > 0 and k in ['ticker', 'timestamp', 'close']}
        if critical_nulls:
            logger.warning(f"Found null values in critical columns: {critical_nulls}")
        
        # Show sample data
        logger.info("\nSample extracted HIGH-FREQUENCY data:")
        stock_df.show(10, truncate=False)
        
        # Show statistics
        logger.info("\nData statistics:")
        logger.info(f"  Total records: {stock_df.count():,}")
        logger.info(f"  Unique tickers: {stock_df.select('ticker').distinct().count()}")
        
        date_range = stock_df.agg(min('timestamp'), max('timestamp')).collect()[0]
        logger.info(f"  Timestamp range: {date_range[0]} to {date_range[1]}")
        
        # Calculate average records per ticker
        records_per_ticker = stock_df.groupBy('ticker').count()
        avg_records = records_per_ticker.agg(avg('count')).collect()[0][0]
        logger.info(f"  Avg records per ticker: {avg_records:,.0f}")
        
        # Save to parquet (partitioned by ticker for efficient processing)
        output_path = os.path.join(config.PROCESSED_DATA_PATH, "extracted_stock_data")
        logger.info(f"\nSaving extracted data to {output_path}...")
        
        stock_df.write \
            .mode("overwrite") \
            .partitionBy("ticker") \
            .parquet(output_path)
        
        logger.info("✓ HIGH-FREQUENCY data extraction completed successfully!")
        logger.info(f"✓ Data saved to: {output_path}")
        logger.info(f"✓ This is LARGE-SCALE data requiring distributed processing!")
        
        return True
        
    except Exception as e:
        logger.error(f"Error during extraction: {str(e)}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        spark.stop()

if __name__ == '__main__':
    success = extract_data()
    sys.exit(0 if success else 1)

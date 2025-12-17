"""
Airflow DAG for Stock Market Analytics Pipeline
Orchestrates: Ingest → Extract → Transform → Load with PySpark
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import sys
import os

# Add project paths
sys.path.append('/opt/airflow')
sys.path.append('/opt/airflow/spark_jobs')
sys.path.append('/opt/airflow/config')

# Default arguments
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Create DAG
dag = DAG(
    'stock_market_analytics_pipeline',
    default_args=default_args,
    description='Stock Market Analytics Pipeline with PySpark and Polygon.io API',
    schedule_interval='@daily',  # Run daily after market close
    catchup=False,
    tags=['stocks', 'finance', 'pyspark', 'polygon', 'etl'],
)

# Task 1: Ingest data from Polygon.io API
ingest_task = BashOperator(
    task_id='ingest_polygon_data',
    bash_command='cd /opt/airflow && python scripts/ingest_polygon_data.py',
    dag=dag,
)

# Task 2: Extract data (JSON → Parquet)
extract_task = BashOperator(
    task_id='extract_stock_data',
    bash_command='cd /opt/airflow && python spark_jobs/extract.py',
    dag=dag,
)

# Task 3: Transform data with PySpark
transform_task = BashOperator(
    task_id='transform_stock_data',
    bash_command='cd /opt/airflow && python spark_jobs/transform.py',
    dag=dag,
)

# Task 4: Load data to PostgreSQL
load_task = BashOperator(
    task_id='load_to_postgres',
    bash_command='cd /opt/airflow && python spark_jobs/load.py',
    dag=dag,
)

# Task 5: Data quality checks
def data_quality_checks():
    """Verify data quality after load"""
    from sqlalchemy import create_engine, text
    import sys
    sys.path.append('/opt/airflow/config')
    from config import config
    
    print("Running data quality checks...")
    engine = create_engine(config.get_db_url())
    
    with engine.connect() as conn:
        # Check 1: Record counts
        print("\n" + "="*60)
        print("Record Counts:")
        print("="*60)
        
        tables = [
            config.DAILY_STOCK_PRICES_TABLE,
            config.STOCK_PERFORMANCE_TABLE,
            config.MARKET_TRENDS_TABLE
        ]
        
        for table in tables:
            result = conn.execute(text(f"SELECT COUNT(*) FROM {table}"))
            count = result.scalar()
            print(f"✓ {table}: {count:,} records")
            
            if count == 0:
                raise ValueError(f"Data quality check failed: {table} is empty!")
        
        # Check 2: Date ranges
        print("\n" + "="*60)
        print("Date Ranges:")
        print("="*60)
        
        result = conn.execute(text(f"""
            SELECT 
                MIN(date) as earliest_date,
                MAX(date) as latest_date,
                COUNT(DISTINCT date) as trading_days
            FROM {config.DAILY_STOCK_PRICES_TABLE}
        """))
        row = result.fetchone()
        print(f"✓ Earliest date: {row[0]}")
        print(f"✓ Latest date: {row[1]}")
        print(f"✓ Trading days: {row[2]:,}")
        
        # Check 3: Ticker counts
        result = conn.execute(text(f"""
            SELECT COUNT(DISTINCT ticker) as num_tickers
            FROM {config.DAILY_STOCK_PRICES_TABLE}
        """))
        num_tickers = result.scalar()
        print(f"\n✓ Unique tickers: {num_tickers}")
        
        if num_tickers == 0:
            raise ValueError("Data quality check failed: No tickers found!")
        
        # Check 4: Top performers
        print("\n" + "="*60)
        print("Top 5 Performing Stocks:")
        print("="*60)
        
        result = conn.execute(text(f"""
            SELECT ticker, total_return_pct, return_rank
            FROM {config.STOCK_PERFORMANCE_TABLE}
            ORDER BY total_return_pct DESC
            LIMIT 5
        """))
        
        for row in result:
            print(f"  {row[0]}: {row[1]:.2f}% (Rank #{row[2]})")
        
        # Check 5: Market sentiment distribution
        print("\n" + "="*60)
        print("Market Sentiment Distribution:")
        print("="*60)
        
        result = conn.execute(text(f"""
            SELECT 
                market_sentiment,
                COUNT(*) as days,
                ROUND(AVG(avg_market_return), 4) as avg_return
            FROM {config.MARKET_TRENDS_TABLE}
            GROUP BY market_sentiment
            ORDER BY days DESC
        """))
        
        for row in result:
            print(f"  {row[0]}: {row[1]} days (Avg return: {row[2]}%)")
    
    print("\n" + "="*60)
    print("✓ All data quality checks passed!")
    print("="*60)

quality_check_task = PythonOperator(
    task_id='data_quality_checks',
    python_callable=data_quality_checks,
    dag=dag,
)

# Define task dependencies
ingest_task >> extract_task >> transform_task >> load_task >> quality_check_task

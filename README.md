# High-Frequency Stock Market Analytics Pipeline

Production-ready data pipeline processing 793K+ minute-level financial market records using PySpark, Apache Airflow, and PostgreSQL. Demonstrates distributed computing, API integration, and performance optimization for large-scale data processing.

[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![PySpark 3.5](https://img.shields.io/badge/PySpark-3.5-orange.svg)](https://spark.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Airflow-2.8+-green.svg)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue.svg)](https://www.postgresql.org/)

---

## Overview

Scalable batch data pipeline that processes high-frequency financial market data from Polygon.io API. Features distributed PySpark transformations, technical indicator calculations, and automated orchestration.

**Key Metrics:**
- 793,024 minute-level stock records processed
- 20 stocks analyzed across 79 trading days
- 79% storage reduction (128MB → 27MB with Parquet)
- ~5 minutes total processing time

---

## Technology Stack

- **Apache Spark (PySpark)** - Distributed data processing
- **Apache Airflow** - Workflow orchestration
- **Polygon.io API** - Professional financial market data
- **PostgreSQL** - Analytics database
- **Docker** - Containerization
- **Parquet** - Columnar storage format

---

## Architecture

```
Polygon.io API → Rate-Limited Ingestion → JSON Cache
    ↓
PySpark Extract (JSON → Parquet)
    ↓
PySpark Transform (Technical Indicators)
    ↓
PostgreSQL (Analytics Tables)

Orchestrated by Apache Airflow
```

---

## Features

**Data Processing:**
- Minute-level intraday stock prices (OHLC)
- 30/60-minute moving averages
- Rolling volatility calculations
- Momentum indicators
- Market sentiment analysis

**Engineering:**
- Distributed computing with PySpark
- API rate limiting (5 requests/min)
- Data partitioning by ticker and date
- Automated workflow orchestration
- Data quality validation

**Output:**
- 4 PostgreSQL analytics tables
- Daily aggregated metrics
- Stock performance rankings
- Market-wide trend analysis

---

## Quick Start

**Prerequisites:** Docker Desktop, Polygon.io API key (free at https://polygon.io/)

```bash
git clone https://github.com/Naveen-1-1/stock-market-analytics-pipeline.git
cd stock-market-analytics-pipeline

cp .env.example .env
nano .env
```

Add your Polygon.io API key to `.env`.

```bash
docker-compose up -d && sleep 20
docker-compose exec airflow python /opt/airflow/spark_jobs/init_db.py
docker-compose exec airflow python /opt/airflow/scripts/ingest_polygon_data.py

docker-compose exec airflow python /opt/airflow/spark_jobs/extract.py && \
docker-compose exec airflow python /opt/airflow/spark_jobs/transform.py && \
docker-compose exec airflow python /opt/airflow/spark_jobs/load.py
```

**Airflow UI:** http://localhost:8081 (admin/admin)

---

## Sample Analytics

**Connect to database:**

```bash
docker-compose exec postgres psql -U postgres -d stock_market_db
```

**Top performing stocks:**

```sql
SELECT ticker, total_return_pct, sharpe_ratio
FROM stock_performance
ORDER BY total_return_pct DESC
LIMIT 10;
```

**Minute-level price data:**

```sql
SELECT ticker, timestamp, close, minute_return, volatility_30min
FROM intraday_stock_data
WHERE ticker = 'AAPL' AND date = '2024-12-10'
ORDER BY timestamp
LIMIT 20;
```

---

## Project Structure

```
├── config/                    # Configuration
├── scripts/                   # API ingestion & utilities
├── spark_jobs/                # PySpark ETL jobs
│   ├── extract.py            # JSON → Parquet
│   ├── transform.py          # Financial analytics
│   └── load.py               # Parquet → PostgreSQL
├── airflow/dags/             # Workflow orchestration
└── data/
    ├── raw/                  # API responses (JSON)
    └── processed/            # Transformed data (Parquet)
```

---

## Technical Highlights

**PySpark Transformations:**
- Window functions for rolling calculations
- Data partitioning for performance
- Complex aggregations and joins
- Caching strategies

**Pipeline Design:**
- Separation of ingestion and processing
- Rate-limited API client
- Idempotent operations
- Automated data quality checks

**Storage Optimization:**
- Parquet columnar format
- 79% compression ratio
- Partitioned by ticker and date

---

## Database Schema

**intraday_stock_data** (793,024 records)
- Minute-level OHLC prices with technical indicators

**daily_stock_prices** (1,480 records)
- Daily aggregates from minute data

**stock_performance** (20 records)
- Stock performance metrics and rankings

**market_trends** (79 records)
- Market-wide daily trends and sentiment

---

## License

MIT License

---
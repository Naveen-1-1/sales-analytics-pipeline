#!/bin/bash

# Manual Pipeline Execution Script
# Use this to run pipeline steps manually (useful for testing)

echo "=========================================="
echo "Stock Market Analytics Pipeline - Manual Runner"
echo "=========================================="
echo ""

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

print_info() {
    echo -e "${YELLOW}→ $1${NC}"
}

# Check if running in Docker or locally
if [ "$1" == "docker" ]; then
    MODE="docker"
    print_info "Running in Docker mode"
else
    MODE="local"
    print_info "Running in local mode"
fi

echo ""

# Step 1: Ingest
echo "Step 1/4: Ingest Data from Polygon.io API"
print_info "Fetching stock data with rate limiting (5 requests/min)..."
print_info "This will take approximately 10 minutes for 50 stocks"
if [ "$MODE" == "docker" ]; then
    docker-compose exec -T airflow python /opt/airflow/scripts/ingest_polygon_data.py
else
    python scripts/ingest_polygon_data.py
fi

if [ $? -eq 0 ]; then
    print_success "Ingest completed"
else
    print_error "Ingest failed"
    exit 1
fi

echo ""

# Step 2: Extract
echo "Step 2/4: Extract Data (JSON → Parquet)"
print_info "Reading JSON files and converting to Parquet..."
if [ "$MODE" == "docker" ]; then
    docker-compose exec -T airflow python /opt/airflow/spark_jobs/extract.py
else
    python spark_jobs/extract.py
fi

if [ $? -eq 0 ]; then
    print_success "Extract completed"
else
    print_error "Extract failed"
    exit 1
fi

echo ""

# Step 3: Transform
echo "Step 3/4: Transform Data with PySpark"
print_info "Applying financial analytics transformations..."
if [ "$MODE" == "docker" ]; then
    docker-compose exec -T airflow python /opt/airflow/spark_jobs/transform.py
else
    python spark_jobs/transform.py
fi

if [ $? -eq 0 ]; then
    print_success "Transform completed"
else
    print_error "Transform failed"
    exit 1
fi

echo ""

# Step 4: Load
echo "Step 4/4: Load Data to PostgreSQL"
print_info "Loading data to PostgreSQL..."
if [ "$MODE" == "docker" ]; then
    docker-compose exec -T airflow python /opt/airflow/spark_jobs/load.py
else
    python spark_jobs/load.py
fi

if [ $? -eq 0 ]; then
    print_success "Load completed"
else
    print_error "Load failed"
    exit 1
fi

echo ""
echo "=========================================="
print_success "Pipeline Execution Complete! 🎉"
echo "=========================================="
echo ""

# Show record counts
echo "Record counts in PostgreSQL:"
if [ "$MODE" == "docker" ]; then
    docker-compose exec -T postgres psql -U postgres -d stock_market_db -c "
    SELECT 'daily_stock_prices' as table_name, COUNT(*) as records FROM daily_stock_prices
    UNION ALL
    SELECT 'stock_performance', COUNT(*) FROM stock_performance
    UNION ALL
    SELECT 'market_trends', COUNT(*) FROM market_trends;
    "
fi

echo ""
print_info "Query the data using:"
echo "  docker-compose exec postgres psql -U postgres -d stock_market_db"
echo ""
print_info "Or use the sample queries in:"
echo "  scripts/sample_queries.sql"
echo ""
print_info "Top performing stocks:"
if [ "$MODE" == "docker" ]; then
    docker-compose exec -T postgres psql -U postgres -d stock_market_db -c "
    SELECT ticker, total_return_pct, return_rank
    FROM stock_performance
    ORDER BY total_return_pct DESC
    LIMIT 5;
    "
fi

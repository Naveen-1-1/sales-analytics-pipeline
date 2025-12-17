#!/bin/bash

# Quick Start Script for Stock Market Analytics Pipeline
# This script automates the setup and execution of the pipeline

echo "=========================================="
echo "Stock Market Analytics Pipeline - Quick Start"
echo "=========================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Function to print colored output
print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    print_error "Docker is not running. Please start Docker Desktop and try again."
    exit 1
fi

print_success "Docker is running"

# Check if .env exists
if [ ! -f .env ]; then
    print_warning ".env file not found. Creating from .env.example..."
    cp .env.example .env
    print_success "Created .env file"
    echo ""
    print_warning "IMPORTANT: You need to add your Polygon.io API key to .env"
    echo "1. Sign up at https://polygon.io/ (free tier)"
    echo "2. Copy your API key"
    echo "3. Edit .env and replace YOUR_POLYGON_API_KEY_HERE with your actual key"
    echo ""
    read -p "Press Enter once you've added your API key to .env..."
else
    print_success ".env file exists"
fi

# Check if API key is set
if grep -q "YOUR_POLYGON_API_KEY_HERE" .env; then
    print_error "Polygon.io API key not set in .env file!"
    echo ""
    echo "Please:"
    echo "1. Sign up at https://polygon.io/ (free tier, no credit card)"
    echo "2. Get your API key from the dashboard"
    echo "3. Edit .env file and replace YOUR_POLYGON_API_KEY_HERE with your key"
    echo ""
    exit 1
fi

print_success "API key is configured"

echo ""
echo "Starting Docker containers..."
echo "This may take a few minutes on first run..."
docker-compose up -d

echo ""
echo "Waiting for services to be ready..."
sleep 10

# Wait for PostgreSQL to be ready
echo "Waiting for PostgreSQL..."
until docker-compose exec -T postgres pg_isready -U postgres > /dev/null 2>&1; do
    echo -n "."
    sleep 2
done
print_success "PostgreSQL is ready"

# Wait for Airflow to be ready
echo "Waiting for Airflow..."
sleep 5
print_success "Airflow is ready"

echo ""
echo "Initializing database schema..."
docker-compose exec -T airflow python /opt/airflow/spark_jobs/init_db.py

echo ""
echo "=========================================="
print_success "Setup Complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo ""
echo "1. INGEST DATA FROM POLYGON.IO:"
echo "   docker-compose exec airflow python /opt/airflow/scripts/ingest_polygon_data.py"
echo "   (This will take ~10 minutes for 50 stocks with rate limiting)"
echo ""
echo "2. Open Airflow UI: http://localhost:8081"
echo "   Login: admin / admin"
echo ""
echo "3. Find 'stock_market_analytics_pipeline' DAG"
echo ""
echo "4. Toggle it ON and click the play button to run"
echo ""
echo "5. Monitor execution in the Airflow UI"
echo ""
echo "6. Query results in PostgreSQL:"
echo "   docker-compose exec postgres psql -U postgres -d stock_market_db"
echo ""
echo "Useful commands:"
echo "  View logs:        docker-compose logs -f airflow"
echo "  Stop services:    docker-compose down"
echo "  Restart:          docker-compose restart"
echo ""
print_success "Happy Data Engineering! 🚀"

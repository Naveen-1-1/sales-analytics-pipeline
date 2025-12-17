-- Sample Analytics Queries for Stock Market Analytics Pipeline
-- Run these queries in PostgreSQL after the pipeline completes

-- ============================================================
-- STOCK PERFORMANCE ANALYTICS
-- ============================================================

-- Top 10 Best Performing Stocks
SELECT 
    ticker,
    total_return_pct,
    annualized_return_pct,
    return_rank,
    sharpe_ratio
FROM stock_performance
ORDER BY total_return_pct DESC
LIMIT 10;

-- Bottom 10 Worst Performing Stocks
SELECT 
    ticker,
    total_return_pct,
    annualized_return_pct,
    return_rank
FROM stock_performance
ORDER BY total_return_pct ASC
LIMIT 10;

-- Most Volatile Stocks
SELECT 
    ticker,
    return_volatility,
    total_return_pct,
    sharpe_ratio
FROM stock_performance
ORDER BY return_volatility DESC
LIMIT 10;

-- Most Stable Stocks (Low Volatility, High Returns)
SELECT 
    ticker,
    return_volatility,
    total_return_pct,
    sharpe_ratio,
    stability_rank
FROM stock_performance
WHERE sharpe_ratio > 0
ORDER BY stability_rank
LIMIT 10;

-- Highest Volume Stocks
SELECT 
    ticker,
    avg_volume,
    total_volume,
    volume_rank
FROM stock_performance
ORDER BY avg_volume DESC
LIMIT 10;

-- ============================================================
-- DAILY PRICE ANALYSIS
-- ============================================================

-- Recent Performance for Specific Stock (e.g., AAPL)
SELECT 
    date,
    open,
    high,
    low,
    close,
    volume,
    daily_return,
    volatility_30d
FROM daily_stock_prices
WHERE ticker = 'AAPL'
ORDER BY date DESC
LIMIT 30;

-- Stocks with Biggest Daily Gains Today
SELECT 
    ticker,
    date,
    close,
    daily_return,
    volume
FROM daily_stock_prices
WHERE date = (SELECT MAX(date) FROM daily_stock_prices)
ORDER BY daily_return DESC
LIMIT 10;

-- Stocks with Biggest Daily Losses Today
SELECT 
    ticker,
    date,
    close,
    daily_return,
    volume
FROM daily_stock_prices
WHERE date = (SELECT MAX(date) FROM daily_stock_prices)
ORDER BY daily_return ASC
LIMIT 10;

-- Moving Average Analysis (Golden Cross - 50-day above 200-day)
SELECT 
    ticker,
    date,
    close,
    moving_avg_50,
    moving_avg_200,
    daily_return
FROM daily_stock_prices
WHERE moving_avg_50 > moving_avg_200
  AND date = (SELECT MAX(date) FROM daily_stock_prices)
ORDER BY daily_return DESC;

-- High Volatility Days for a Stock
SELECT 
    ticker,
    date,
    close,
    daily_return,
    volatility_30d,
    daily_range_pct
FROM daily_stock_prices
WHERE ticker = 'TSLA'
  AND volatility_30d > 3.0
ORDER BY date DESC
LIMIT 20;

-- ============================================================
-- MARKET TRENDS ANALYSIS
-- ============================================================

-- Recent Market Performance (Last 30 Days)
SELECT 
    date,
    avg_market_return,
    market_volatility,
    total_volume,
    stocks_up,
    stocks_down,
    market_sentiment
FROM market_trends
ORDER BY date DESC
LIMIT 30;

-- Bullish Days (Strong Market Performance)
SELECT 
    date,
    avg_market_return,
    breadth_ratio,
    stocks_up,
    stocks_down,
    market_sentiment
FROM market_trends
WHERE market_sentiment = 'Bullish'
ORDER BY avg_market_return DESC
LIMIT 20;

-- Bearish Days (Weak Market Performance)
SELECT 
    date,
    avg_market_return,
    breadth_ratio,
    stocks_up,
    stocks_down,
    market_sentiment
FROM market_trends
WHERE market_sentiment = 'Bearish'
ORDER BY avg_market_return ASC
LIMIT 20;

-- Market Sentiment Distribution
SELECT 
    market_sentiment,
    COUNT(*) as num_days,
    ROUND(AVG(avg_market_return), 4) as avg_daily_return,
    ROUND(AVG(market_volatility), 4) as avg_volatility,
    ROUND(AVG(breadth_ratio), 4) as avg_breadth
FROM market_trends
GROUP BY market_sentiment
ORDER BY num_days DESC;

-- High Volume Trading Days
SELECT 
    date,
    total_volume,
    avg_market_return,
    stocks_up,
    stocks_down,
    market_sentiment
FROM market_trends
ORDER BY total_volume DESC
LIMIT 20;

-- Most Volatile Market Days
SELECT 
    date,
    market_volatility,
    avg_market_return,
    stocks_up,
    stocks_down,
    market_sentiment
FROM market_trends
ORDER BY market_volatility DESC
LIMIT 20;

-- ============================================================
-- COMPARATIVE ANALYSIS
-- ============================================================

-- Compare Multiple Stocks Performance
SELECT 
    ticker,
    total_return_pct,
    return_volatility,
    avg_volume,
    sharpe_ratio,
    return_rank
FROM stock_performance
WHERE ticker IN ('AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA')
ORDER BY total_return_pct DESC;

-- Correlation Analysis (Stocks Moving Together)
WITH stock_returns AS (
    SELECT 
        a.date,
        a.ticker as ticker_a,
        a.daily_return as return_a,
        b.ticker as ticker_b,
        b.daily_return as return_b
    FROM daily_stock_prices a
    JOIN daily_stock_prices b ON a.date = b.date
    WHERE a.ticker = 'AAPL' AND b.ticker = 'MSFT'
)
SELECT 
    ticker_a,
    ticker_b,
    ROUND(CORR(return_a, return_b)::numeric, 4) as correlation,
    COUNT(*) as trading_days
FROM stock_returns
GROUP BY ticker_a, ticker_b;

-- Risk-Return Profile
SELECT 
    ticker,
    total_return_pct as return,
    return_volatility as risk,
    sharpe_ratio,
    CASE 
        WHEN total_return_pct > 20 AND return_volatility < 2 THEN 'High Return, Low Risk'
        WHEN total_return_pct > 20 AND return_volatility >= 2 THEN 'High Return, High Risk'
        WHEN total_return_pct <= 20 AND return_volatility < 2 THEN 'Low Return, Low Risk'
        ELSE 'Low Return, High Risk'
    END as risk_category
FROM stock_performance
ORDER BY sharpe_ratio DESC;

-- ============================================================
-- TIME SERIES ANALYSIS
-- ============================================================

-- Monthly Performance Summary
SELECT 
    DATE_TRUNC('month', date) as month,
    COUNT(DISTINCT ticker) as num_stocks,
    ROUND(AVG(daily_return), 4) as avg_daily_return,
    ROUND(AVG(volatility_30d), 4) as avg_volatility,
    SUM(volume) as total_volume
FROM daily_stock_prices
GROUP BY month
ORDER BY month DESC;

-- Day of Week Analysis
SELECT 
    TO_CHAR(date, 'Day') as day_of_week,
    EXTRACT(DOW FROM date) as day_num,
    COUNT(*) as num_observations,
    ROUND(AVG(avg_market_return), 4) as avg_return,
    ROUND(AVG(market_volatility), 4) as avg_volatility
FROM market_trends
GROUP BY day_of_week, day_num
ORDER BY day_num;

-- Price Momentum (Stocks Consistently Gaining)
SELECT 
    ticker,
    COUNT(*) as positive_days,
    ROUND(AVG(daily_return), 4) as avg_gain,
    MAX(daily_return) as max_gain
FROM daily_stock_prices
WHERE daily_return > 0
  AND date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY ticker
HAVING COUNT(*) >= 20
ORDER BY positive_days DESC, avg_gain DESC;

-- ============================================================
-- ADVANCED ANALYTICS
-- ============================================================

-- Value at Risk (VaR) - 5th Percentile Returns
SELECT 
    ticker,
    PERCENTILE_CONT(0.05) WITHIN GROUP (ORDER BY daily_return) as var_5pct,
    ROUND(AVG(daily_return), 4) as avg_return,
    ROUND(STDDEV(daily_return), 4) as volatility
FROM daily_stock_prices
GROUP BY ticker
ORDER BY var_5pct ASC
LIMIT 10;

-- Winning vs Losing Streaks
WITH daily_direction AS (
    SELECT 
        ticker,
        date,
        daily_return,
        CASE WHEN daily_return > 0 THEN 1 ELSE -1 END as direction
    FROM daily_stock_prices
    WHERE ticker = 'AAPL'
)
SELECT 
    ticker,
    AVG(CASE WHEN direction = 1 THEN 1.0 ELSE 0.0 END) * 100 as win_rate,
    COUNT(*) as total_days
FROM daily_direction
GROUP BY ticker;

-- Stocks Near 52-Week High
WITH price_ranges AS (
    SELECT 
        ticker,
        MAX(high) as week_52_high,
        (SELECT close FROM daily_stock_prices dp2 
         WHERE dp2.ticker = dp1.ticker 
         ORDER BY date DESC LIMIT 1) as current_price
    FROM daily_stock_prices dp1
    WHERE date >= CURRENT_DATE - INTERVAL '365 days'
    GROUP BY ticker
)
SELECT 
    ticker,
    current_price,
    week_52_high,
    ROUND(((current_price / week_52_high) * 100), 2) as pct_of_52week_high
FROM price_ranges
WHERE ((current_price / week_52_high) * 100) >= 95
ORDER BY pct_of_52week_high DESC;

-- ============================================================
-- DATA QUALITY CHECKS
-- ============================================================

-- Record Counts by Table
SELECT 'daily_stock_prices' as table_name, COUNT(*) as records FROM daily_stock_prices
UNION ALL
SELECT 'stock_performance', COUNT(*) FROM stock_performance
UNION ALL
SELECT 'market_trends', COUNT(*) FROM market_trends;

-- Date Coverage
SELECT 
    MIN(date) as earliest_date,
    MAX(date) as latest_date,
    MAX(date) - MIN(date) as days_span,
    COUNT(DISTINCT date) as trading_days
FROM daily_stock_prices;

-- Missing Data Analysis
SELECT 
    ticker,
    COUNT(*) as records,
    SUM(CASE WHEN close IS NULL THEN 1 ELSE 0 END) as null_close,
    SUM(CASE WHEN volume IS NULL THEN 1 ELSE 0 END) as null_volume
FROM daily_stock_prices
GROUP BY ticker
HAVING SUM(CASE WHEN close IS NULL THEN 1 ELSE 0 END) > 0
   OR SUM(CASE WHEN volume IS NULL THEN 1 ELSE 0 END) > 0;

-- Stocks with Complete Data
SELECT 
    ticker,
    COUNT(*) as total_records,
    MIN(date) as first_date,
    MAX(date) as last_date
FROM daily_stock_prices
GROUP BY ticker
ORDER BY total_records DESC;

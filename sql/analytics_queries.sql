-- BigQuery Standard SQL Analytics Queries
-- Target table: `gcp-airflow-etl-demo.raw_market_data.nbp_fx_rates`
-- Partitioned by: effective_date (DAY), Clustered by: currency_code

-- 1. Latest available exchange rates for major currencies (CTE + ROW_NUMBER)
WITH ranked_rates AS (
    SELECT
        effective_date,
        currency_code,
        currency_name,
        mid_rate_pln,
        ROW_NUMBER() OVER (
            PARTITION BY currency_code
            ORDER BY effective_date DESC
        ) AS recency_rank
    FROM `gcp-airflow-etl-demo.raw_market_data.nbp_fx_rates`
    WHERE effective_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
)
SELECT
    effective_date,
    currency_code,
    currency_name,
    mid_rate_pln
FROM ranked_rates
WHERE recency_rank = 1
  AND currency_code IN ('EUR', 'USD', 'GBP', 'CHF')
ORDER BY currency_code;


-- 2. Daily change vs. 7-day rolling average (Window Functions: LAG + AVG OVER)
WITH major_currencies AS (
    SELECT
        effective_date,
        currency_code,
        mid_rate_pln
    FROM `gcp-airflow-etl-demo.raw_market_data.nbp_fx_rates`
    WHERE currency_code IN ('EUR', 'USD', 'GBP', 'CHF')
      AND effective_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 60 DAY)
)
SELECT
    effective_date,
    currency_code,
    mid_rate_pln,
    LAG(mid_rate_pln) OVER (
        PARTITION BY currency_code
        ORDER BY effective_date
    ) AS prev_day_rate,
    ROUND(
        AVG(mid_rate_pln) OVER (
            PARTITION BY currency_code
            ORDER BY effective_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ),
        4
    ) AS rolling_7d_avg
FROM major_currencies
ORDER BY currency_code, effective_date DESC;


-- 3. Data Quality Check: verify row count and non-positive rates per partition
SELECT
    effective_date,
    COUNT(*) AS total_currencies,
    COUNTIF(mid_rate_pln <= 0 OR mid_rate_pln IS NULL) AS invalid_rate_rows
FROM `gcp-airflow-etl-demo.raw_market_data.nbp_fx_rates`
GROUP BY effective_date
ORDER BY effective_date DESC;

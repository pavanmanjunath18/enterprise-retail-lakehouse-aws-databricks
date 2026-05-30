-- Incremental load for Parent Company fact_orders
-- Uses Databricks COPY INTO for idempotent file-based ingestion
-- Source: Unity Catalog Volume at /Volumes/fmcg/gold/parent_incremental_data/

COPY INTO fmcg.gold.fact_orders
FROM (
  SELECT
    CAST(date AS DATE)            AS date,
    product_code,
    customer_code,
    CAST(sold_quantity AS BIGINT) AS sold_quantity
  FROM '/Volumes/fmcg/gold/parent_incremental_data/fact_orders.csv'
)
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true');

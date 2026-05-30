# Architecture

## Overview

The pipeline follows a Medallion Architecture pattern implemented on Databricks with Delta Lake, using AWS S3 as the landing zone for Child Company source data and Databricks Unity Catalog for data governance across all layers.

---

## Layer Definitions

### AWS S3 — Landing Zone

AWS S3 serves as the entry point for all Child Company operational data. A Databricks External Location is configured to provide the Databricks runtime with secure, governed access to the S3 bucket without requiring credential management inside notebooks.

The orders path implements a landing/processed directory pattern:

```
s3://[bucket]/
├── orders/
│   ├── landing/        ← new daily CSVs drop here
│   └── processed/      ← files are moved here post-ingestion
├── customers/          ← full-load dimension file
├── products/           ← full-load dimension file
└── gross_price/        ← full-load dimension file
```

After each ingestion run, `dbutils.fs.mv()` archives all files from `landing/` to `processed/`, guaranteeing that no file is read twice.

---

### Bronze Layer — `fmcg.bronze.*`

**Purpose:** Raw ingestion. No business transformations.

Every source file is read as-is into a Delta table. Two metadata columns are captured at read time using Spark's `_metadata` struct:

- `_metadata.file_name` — source file name for lineage tracking
- `_metadata.file_size` — source file size in bytes
- `read_timestamp` — `current_timestamp()` at ingestion time

Bronze tables use `mode("append")` for orders (to accumulate all daily files) and `mode("overwrite")` for dimension files (idempotent full reload).

Change Data Feed is enabled on all Bronze tables (`delta.enableChangeDataFeed = true`).

**Tables:**
- `fmcg.bronze.customers`
- `fmcg.bronze.products`
- `fmcg.bronze.gross_price`
- `fmcg.bronze.orders`
- `fmcg.bronze.staging_orders` *(temporary — incremental runs only, dropped post-processing)*

---

### Silver Layer — `fmcg.silver.*`

**Purpose:** Data cleaning, standardization, and schema harmonization.

Silver transforms Bronze data through a documented set of quality operations for each entity. The Silver layer also resolves referential integrity: `gross_price` records are enriched with `product_code` via an inner join against `fmcg.silver.products`, and `orders` records are enriched with `product_code` via a join against the products dimension.

For the orders entity, a staging table (`fmcg.silver.staging_orders`) isolates incremental data so that only newly arrived records are processed through the full Silver transformation chain.

Writes use `DeltaTable.merge()` (MERGE INTO) on composite natural keys to ensure idempotency:

```
orders MERGE key: order_placement_date + order_id + product_code + customer_id
```

**Tables:**
- `fmcg.silver.customers`
- `fmcg.silver.products`
- `fmcg.silver.gross_price`
- `fmcg.silver.orders`
- `fmcg.silver.staging_orders` *(temporary — incremental runs only, dropped post-processing)*

---

### Gold Layer — `fmcg.gold.*`

**Purpose:** Business-ready analytics datasets. Two sets of tables exist:

**Child Company staging tables** (prefixed `sb_`) — isolate the Child Company's cleaned records before merging into consolidated parent tables:

- `fmcg.gold.sb_dim_customers`
- `fmcg.gold.sb_dim_products`
- `fmcg.gold.sb_dim_gross_price`
- `fmcg.gold.sb_fact_orders`

**Consolidated enterprise tables** — the unified reporting layer shared across both organizations:

- `fmcg.gold.dim_customers` — merged via `customer_code` MERGE key
- `fmcg.gold.dim_products` — merged via `product_code` MERGE key
- `fmcg.gold.dim_gross_price` — merged via `product_code` MERGE key
- `fmcg.gold.fact_orders` — merged via `date + product_code + customer_code` composite key
- `fmcg.gold.dim_date` — static monthly date dimension (2024–2025)

**Analytics view:**

- `fmcg.gold.vw_fact_orders_enriched` — fully denormalized star schema joining all four gold dimensions against `fact_orders`, with computed `total_amount_inr` metric

---

## Data Flow Diagram

```
Child Company CSVs (daily)
         │
         ▼
   AWS S3 Landing
  (orders/landing/)
         │
         │  spark.read.csv()
         │  + _metadata capture
         ▼
  fmcg.bronze.orders          fmcg.bronze.customers
  fmcg.bronze.staging_orders  fmcg.bronze.products
                              fmcg.bronze.gross_price
         │                          │
         │  Transformations         │  Transformations
         ▼                          ▼
  fmcg.silver.orders          fmcg.silver.customers
  fmcg.silver.staging_orders  fmcg.silver.products
                              fmcg.silver.gross_price
         │                          │
         │  Select final cols       │  Select final cols
         │  Daily → Monthly agg     │  + MERGE into parent
         ▼                          ▼
  fmcg.gold.sb_fact_orders    fmcg.gold.sb_dim_customers
         │                    fmcg.gold.sb_dim_products
         │  DeltaTable.merge()fmcg.gold.sb_dim_gross_price
         ▼
  fmcg.gold.fact_orders ◄──── Parent Company fact_orders
  fmcg.gold.dim_customers ◄── Parent Company dim_customers
  fmcg.gold.dim_products ◄─── Parent Company dim_products
  fmcg.gold.dim_gross_price ◄ Parent Company dim_gross_price
  fmcg.gold.dim_date
         │
         │  CREATE VIEW
         ▼
  fmcg.gold.vw_fact_orders_enriched
         │
         ▼
  Databricks Dashboard
```

---

## Unity Catalog Governance

All tables are registered in the `fmcg` Unity Catalog, providing:

- Centralized access control at catalog / schema / table level
- Full data lineage tracking across Bronze → Silver → Gold
- External Location configuration for secure S3 access
- Cross-workspace table sharing capability

---

## Delta Lake Guarantees

All tables are stored in Delta Lake format, providing:

- **ACID transactions** — concurrent reads and writes are safe
- **Schema enforcement** — prevents malformed data from corrupting tables
- **Time travel** — full version history for audit and rollback
- **MERGE (upsert)** — idempotent pipeline re-runs without duplicates
- **Change Data Feed** — row-level change tracking for downstream consumers

# Data Model

## Overview

The Gold layer implements a star schema with one central fact table, four dimension tables, and a denormalized analytics view that joins all entities for dashboard consumption.

---

## Gold Layer Tables

### `fmcg.gold.fact_orders`

Central fact table. Monthly grain. Consolidated across both Parent and Child Company.

| Column | Type | Description |
|---|---|---|
| `date` | DATE | First day of month (e.g., `2025-07-01`) |
| `product_code` | STRING | SHA-256 hash of product name (Child Co.) or hex code (Parent Co.) |
| `customer_code` | STRING | Numeric customer ID (Child Co.) or alphanumeric code (Parent Co.) |
| `sold_quantity` | DOUBLE / BIGINT | Total units sold in the month |

**MERGE key:** `date + product_code + customer_code`

---

### `fmcg.gold.dim_customers`

Customer dimension. Unified across both organizations.

| Column | Type | Description |
|---|---|---|
| `customer_code` | STRING | Unique customer identifier |
| `customer` | STRING | Composite key: `"CustomerName-City"` |
| `market` | STRING | Geographic market (e.g., `India`) |
| `platform` | STRING | Sales platform (e.g., `Brick & Mortar`, `E-Commerce`, `Sports Bar`) |
| `channel` | STRING | Trade channel (e.g., `Retailer`, `Acquisition`) |

**MERGE key:** `customer_code`

**Schema harmonization note:** Child Company customers have `customer_name` and `city` stored separately. During Silver processing, these are concatenated into `"CustomerName-City"` format and enriched with `market = "India"`, `platform = "Sports Bar"`, and `channel = "Acquisition"` to align with the Parent Company schema.

---

### `fmcg.gold.dim_products`

Product dimension. Unified across both organizations.

| Column | Type | Description |
|---|---|---|
| `product_code` | STRING | SHA-256 hash of `product_name` (deterministic surrogate key) |
| `division` | STRING | Business division (e.g., `Nutrition Bars`, `Dairy & Recovery`) |
| `category` | STRING | Product category (e.g., `Energy Bars`, `Protein Bars`) |
| `product` | STRING | Full product name |
| `variant` | STRING | Weight/size variant extracted from product name (e.g., `60g`, `45g`) |

**MERGE key:** `product_code`

**Schema harmonization note:** The Child Company's `product_id` (integer) is not a stable natural key — invalid IDs exist. A deterministic SHA-256 hash of the `product_name` column is used as `product_code` to guarantee uniqueness and enable reliable joins. A `division` taxonomy mapping is applied programmatically during Silver processing.

**Division mapping:**

| Category | Division |
|---|---|
| Energy Bars | Nutrition Bars |
| Protein Bars | Nutrition Bars |
| Granola & Cereals | Breakfast Foods |
| Recovery Dairy | Dairy & Recovery |
| Healthy Snacks | Healthy Snacks |
| Electrolyte Mix | Hydration & Electrolytes |

---

### `fmcg.gold.dim_gross_price`

Gross price dimension. Year-grain per product.

| Column | Type | Description |
|---|---|---|
| `product_code` | STRING | FK to `dim_products` |
| `price_inr` | DOUBLE | Gross price in Indian Rupees |
| `year` | STRING | Pricing year |

**MERGE key:** `product_code`

**Derivation note:** Source pricing data is at monthly grain with multiple prices per product per year. For each `(product_code, year)` partition, the most recent non-zero price is selected using a window function ranked by `is_zero ASC, month DESC`. Zero-price rows (from `"unknown"` source values) are deprioritized.

---

### `fmcg.gold.dim_date`

Monthly date dimension. Static reference table.

| Column | Type | Description |
|---|---|---|
| `month_start_date` | DATE | First day of month |
| `date_key` | INT | Surrogate key in `yyyyMM` format |
| `year` | INT | Calendar year |
| `month_name` | STRING | Full month name (e.g., `January`) |
| `month_short_name` | STRING | Abbreviated month (e.g., `Jan`) |
| `quarter` | STRING | Quarter label (e.g., `Q1`) |
| `year_quarter` | STRING | Year-quarter (e.g., `2025-Q1`) |

**Range:** 2024-01-01 through 2025-12-01 (24 months)

---

## Analytics View

### `fmcg.gold.vw_fact_orders_enriched`

Fully denormalized view joining `fact_orders` with all four dimensions. Intended as the single source of truth for dashboard queries.

```sql
SELECT
    fo.date,
    fo.product_code,
    fo.customer_code,

    -- Date attributes
    dd.date_key, dd.year, dd.month_name, dd.month_short_name,
    dd.quarter, dd.year_quarter,

    -- Customer attributes
    dc.customer, dc.market, dc.platform, dc.channel,

    -- Product attributes
    dp.division, dp.category, dp.product, dp.variant,

    -- Metrics
    fo.sold_quantity,
    gp.price_inr,

    -- Derived metric
    (fo.sold_quantity * gp.price_inr) AS total_amount_inr

FROM fmcg.gold.fact_orders fo
LEFT JOIN fmcg.gold.dim_date dd     ON fo.date = dd.month_start_date
LEFT JOIN fmcg.gold.dim_customers dc ON fo.customer_code = dc.customer_code
LEFT JOIN fmcg.gold.dim_products dp  ON fo.product_code = dp.product_code
LEFT JOIN fmcg.gold.dim_gross_price gp
    ON fo.product_code = gp.product_code
    AND YEAR(fo.date) = gp.year
```

---

## Sentinel / Fallback Values

To maintain referential integrity without losing fact records, the following sentinel values are assigned to invalid source identifiers:

| Field | Invalid Source Pattern | Sentinel Value | Rationale |
|---|---|---|---|
| `customer_id` | Non-numeric strings (`INVALID`, `ABC987`) | `999999` | Preserves fact row; marks unresolvable customer |
| `product_id` | Non-numeric strings | `999999` | Consistent fallback; filtered at join |
| `gross_price` | `"unknown"` string | `0.0` | Numeric type preserved; deprioritized in price window |

---

## Entity Relationship

```
dim_date ──────────────────────────┐
(month_start_date)                 │
                                   ▼
dim_customers ─────────────── fact_orders ──────── dim_products
(customer_code)    customer_code  │  product_code  (product_code)
                                  │
                            dim_gross_price
                             (product_code, year)
```

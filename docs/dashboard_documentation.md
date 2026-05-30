# Dashboard Documentation

## Overview

The analytics layer is delivered via a Databricks Dashboard built on top of `fmcg.gold.vw_fact_orders_enriched` — a fully denormalized view that joins `fact_orders` with all four gold dimensions and computes `total_amount_inr = sold_quantity × price_inr`.

The dashboard consolidates reporting across both the Parent Company and the acquired Child Company into a single unified view.

---

## Data Source

**View:** `fmcg.gold.vw_fact_orders_enriched`

**Key metrics available:**
- `sold_quantity` — units sold
- `price_inr` — unit price in Indian Rupees
- `total_amount_inr` — derived revenue metric (`sold_quantity × price_inr`)

**Dimensions available for slicing:**
- `year`, `quarter`, `year_quarter`, `month_name` (from `dim_date`)
- `customer`, `market`, `platform`, `channel` (from `dim_customers`)
- `division`, `category`, `product`, `variant` (from `dim_products`)

---

## Dashboard Panels

### 1. Monthly Revenue Trend

**Chart type:** Line chart  
**X-axis:** `month_name` / `year_quarter`  
**Y-axis:** `SUM(total_amount_inr)`  
**Purpose:** Tracks consolidated revenue trajectory across both organizations over time. Reveals seasonal patterns, post-acquisition ramp-up, and month-over-month growth rates.

![Monthly Revenue Trend](../dashboards/monthly_revenue_trend.png)

---

### 2. Revenue by Channel

**Chart type:** Bar chart or pie chart  
**Dimension:** `channel`  
**Metric:** `SUM(total_amount_inr)`  
**Purpose:** Compares revenue contribution by trade channel — separating the Parent Company's `Retailer` channels from the Child Company's `Acquisition` channel. Quantifies the revenue impact of the acquisition.

![Revenue by Channel](../dashboards/revenue_by_channel.png)

---

### 3. Top 10 Products by Revenue

**Chart type:** Horizontal bar chart  
**Dimension:** `product`  
**Metric:** `SUM(total_amount_inr)`  
**Filter:** Top 10  
**Purpose:** Identifies highest-revenue products across the consolidated portfolio. Enables assortment rationalization decisions post-acquisition.

![Top 10 Products by Revenue](../dashboards/top_10_products_by_revenue.png)

---

### 4. Top 10 Variants by Revenue

**Chart type:** Horizontal bar chart  
**Dimension:** `variant`  
**Metric:** `SUM(total_amount_inr)`  
**Filter:** Top 10  
**Purpose:** Revenue breakdown by product variant (weight/size, e.g., `60g`, `45g`). Informs packaging and SKU prioritization decisions.

![Top 10 Variants by Revenue](../dashboards/top_10_variants_by_revenue.png)

---

### 5. All Customers by Revenue

**Chart type:** Bar chart (ranked)  
**Dimension:** `customer`  
**Metric:** `SUM(total_amount_inr)`  
**Purpose:** Full customer revenue ranking across both organizations. Supports customer segmentation, account prioritization, and identification of high-value accounts acquired through the transaction.

![All Customers by Revenue](../dashboards/all_customers_by_revenue.png)

---

### 6. Product Price vs. Quantity

**Chart type:** Scatter plot  
**X-axis:** `price_inr`  
**Y-axis:** `sold_quantity`  
**Purpose:** Visualizes the price-volume relationship across the product portfolio. Identifies price-elastic products, premium SKUs with low volume, and high-volume commodity items.

![Product Price vs Quantity](../dashboards/product_price_vs_quantity.png)

---

## Dashboard SQL (Denormalized View)

The view underpinning all dashboard panels is defined in [`sql/denormalized_view.sql`](../sql/denormalized_view.sql):

```sql
CREATE OR REPLACE VIEW fmcg.gold.vw_fact_orders_enriched AS (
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
    LEFT JOIN fmcg.gold.dim_date dd
           ON fo.date = dd.month_start_date
    LEFT JOIN fmcg.gold.dim_customers dc
           ON fo.customer_code = dc.customer_code
    LEFT JOIN fmcg.gold.dim_products dp
           ON fo.product_code = dp.product_code
    LEFT JOIN fmcg.gold.dim_gross_price gp
           ON fo.product_code = gp.product_code
          AND YEAR(fo.date) = gp.year
);
```

# Enterprise Data Integration Pipeline
### Post-Acquisition Analytics Consolidation | Databricks · PySpark · Delta Lake · AWS S3

[![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621?logo=databricks)](https://databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID%20Transactions-003366)](https://delta.io)
[![AWS S3](https://img.shields.io/badge/AWS-S3%20Landing%20Zone-FF9900?logo=amazonaws)](https://aws.amazon.com/s3)
[![PySpark](https://img.shields.io/badge/PySpark-3.x-E25A1C)](https://spark.apache.org)

---

## Business Problem

Following a corporate acquisition, leadership required a unified analytics platform to consolidate operational data across two organizations operating on incompatible systems.

**Parent Company (Company A)** — Mature lakehouse ecosystem with established dimensional data model, monthly-grain order history, and enterprise reporting infrastructure.

**Acquired Company (Company B)** — Fragmented operational systems: raw CSV exports, daily-grain order files, manual reporting workflows, inconsistent schemas, and no standardized data quality controls.

The integration challenge involved six documented data quality failure modes across all source entities — city name typos, product spelling errors, multiple date formats, negative prices, non-numeric identifiers, and missing dimensional attributes — all requiring programmatic remediation before data could be merged into the consolidated reporting layer.

---

## Architecture

```mermaid
flowchart TD
    subgraph SOURCES["&nbsp;&nbsp;&nbsp;Operational Data Sources&nbsp;&nbsp;&nbsp;"]
        direction LR
        PA["🏢 Parent Company A\n─────────────────\ndim_customers.csv\ndim_products.csv\ndim_gross_price.csv\nfact_orders.csv"]
        CB["🏭 Child Company B\n─────────────────\ncustomers.csv\nproducts.csv\ngross_price.csv\norders/ ✦ 155 daily CSVs"]
    end

    subgraph S3["&nbsp;&nbsp;&nbsp;AWS S3 Landing Zone&nbsp;&nbsp;&nbsp;"]
        direction LR
        LAND["📂 orders/landing/\n orders_2025_07_01.csv … \norders_2025_12_31.csv"]
        PROC["📦 orders/processed/\n archived after ingestion"]
        DIMS3["📂 customers/  products/\ngross_price/"]
    end

    subgraph DATABRICKS["&nbsp;&nbsp;&nbsp;Databricks — Unity Catalog: fmcg&nbsp;&nbsp;&nbsp;"]
        direction TB

        subgraph BRONZE["🥉 Bronze Layer — fmcg.bronze.*"]
            B1["bronze.customers\nbronze.products\nbronze.gross_price"]
            B2["bronze.orders\n+ staging_orders"]
        end

        subgraph SILVER["🥈 Silver Layer — fmcg.silver.*"]
            S1["Deduplication · Typo correction\nDate normalization · Spelling fix\nSchema harmonization\nProduct code enrichment"]
        end

        subgraph GOLD["🥇 Gold Layer — fmcg.gold.*"]
            direction LR
            G1["Child staging\nsb_dim_customers\nsb_dim_products\nsb_dim_gross_price\nsb_fact_orders"]
            G2["Unified enterprise\ndim_customers\ndim_products\ndim_gross_price\ndim_date\nfact_orders"]
        end

        VIEW["📊 vw_fact_orders_enriched\nStar schema · total_amount_inr"]
    end

    DASH["📈 Databricks Dashboard\nRevenue · Customers · Products\nChannels · Variants · Price-Volume"]

    CB -->|"CSV exports"| LAND
    LAND -->|"spark.read.csv + _metadata"| B2
    LAND -->|"dbutils.fs.mv after ingest"| PROC
    DIMS3 -->|"spark.read.csv + _metadata"| B1
    PA -->|"COPY INTO / seed load"| G2

    B1 --> S1
    B2 --> S1
    S1 -->|"Delta MERGE"| G1
    G1 -->|"DeltaTable.merge()"| G2
    G2 --> VIEW
    VIEW --> DASH

    style SOURCES fill:#1e2a3a,stroke:#4a90d9,color:#e0e0e0
    style S3 fill:#1a2a1a,stroke:#f90,color:#e0e0e0
    style DATABRICKS fill:#1e1e2e,stroke:#FF3621,color:#e0e0e0
    style BRONZE fill:#2a2010,stroke:#cd7f32,color:#e0e0e0
    style SILVER fill:#1a2020,stroke:#aaa,color:#e0e0e0
    style GOLD fill:#2a2510,stroke:#ffd700,color:#e0e0e0
    style DASH fill:#1a1a2e,stroke:#7b68ee,color:#e0e0e0
    style VIEW fill:#252535,stroke:#7b68ee,color:#e0e0e0
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Compute | Databricks (PySpark) |
| Storage Format | Delta Lake (ACID, CDF, MERGE) |
| Cloud Storage | AWS S3 |
| Data Governance | Databricks Unity Catalog |
| Catalog | `fmcg` with bronze / silver / gold schemas |
| Visualization | Databricks Dashboards + SQL |
| Language | Python 3 / PySpark / Spark SQL |

---

## Key Features

- **Medallion Architecture** — full Bronze → Silver → Gold implementation with Delta Lake at every layer
- **Delta MERGE (Upsert)** — idempotent upserts on all dimension and fact tables using composite business keys
- **Change Data Feed** — enabled on every Delta table for downstream change tracking
- **Landing Zone Pattern** — files move from `landing/` to `processed/` after ingestion, preventing reprocessing
- **Historical Backfill** — 124 daily order files (July–November 2025) processed as a full historical load
- **Incremental Processing** — 31 daily order files (December 2025) processed via a staging table pattern; only affected months are recalculated before merging to the parent fact table
- **Grain Alignment** — Child Company daily-grain orders aggregated to monthly grain to match the Parent Company's established data model
- **Data Quality Remediation** — six documented failure modes resolved programmatically (see [`docs/etl_pipeline.md`](docs/etl_pipeline.md))
- **Schema Harmonization** — Child Company attributes mapped to Parent Company data model with SHA-256 `product_code` generated for referential integrity
- **Star Schema Analytics View** — `vw_fact_orders_enriched` denormalizes all four gold dimensions against `fact_orders` for direct dashboard consumption

---

## Dashboard

The consolidated analytics dashboard is built on `fmcg.gold.vw_fact_orders_enriched` and spans both organizations in a single unified view.

### Full Dashboard

![Performance Overview Dashboard](dashboards/dashboard_full.png)

---

### KPI Summary

| Metric | Value |
|---|---|
| Total Revenue | **119.93B** |
| Unique Customers | **54** |
| Total Quantity Sold | **39.05M** |
| Average Selling Price | **3,071.36** |

---

### Dashboard Part 1 — KPIs · Top Products · Revenue by Channel · Monthly Trend

![Dashboard Part 1](dashboards/dashboard_part1.png)

---

### Dashboard Part 2 — Customer Revenue · Variants · Price vs Quantity

![Dashboard Part 2](dashboards/dashboard_part2.png)

---

### Individual Charts

<table>
  <tr>
    <td width="50%">
      <b>Monthly Revenue Trend</b><br/>
      Revenue trajectory across the consolidated entity, showing growth from acquisition through end of period.
      <br/><br/>
      <img src="dashboards/monthly_revenue_trend.png" width="100%"/>
    </td>
    <td width="50%">
      <b>Revenue by Channel</b><br/>
      Breakdown by trade channel — separating the Parent Company's Retailer / Direct channels from the Child Company's Acquisition channel.
      <br/><br/>
      <img src="dashboards/revenue_by_channel.png" width="100%"/>
    </td>
  </tr>
  <tr>
    <td width="50%">
      <b>Top 10 Products by Revenue</b><br/>
      Highest-revenue products across the unified portfolio — enables post-acquisition assortment rationalization.
      <br/><br/>
      <img src="dashboards/top_10_products_by_revenue.png" width="100%"/>
    </td>
    <td width="50%">
      <b>Top 10 Variants by Revenue</b><br/>
      Revenue by product variant (size/weight), informing SKU prioritization across both product catalogues.
      <br/><br/>
      <img src="dashboards/top_10_variants_by_revenue.png" width="100%"/>
    </td>
  </tr>
  <tr>
    <td width="50%">
      <b>All Customers by Revenue</b><br/>
      Full customer revenue ranking across both organizations — supports account segmentation and prioritization.
      <br/><br/>
      <img src="dashboards/all_customers_by_revenue.png" width="100%"/>
    </td>
    <td width="50%">
      <b>Product Price vs. Quantity</b><br/>
      Scatter plot surfacing price-volume relationships — identifies price-elastic SKUs and premium / commodity segments.
      <br/><br/>
      <img src="dashboards/product_price_vs_quantity.png" width="100%"/>
    </td>
  </tr>
</table>

---

## Project Structure

```
.
├── notebooks/
│   ├── 1_setup/
│   │   ├── setup_catalog.ipynb              # Unity Catalog + schema creation
│   │   ├── utilities.ipynb                  # Shared schema variable definitions
│   │   └── dim_date_table_creation.ipynb    # Monthly date dimension (2024–2025)
│   ├── 2_dimension_processing/
│   │   ├── 1_customers_data_processing.ipynb  # Bronze → Silver → Gold → MERGE
│   │   ├── 2_products_data_processing.ipynb   # Bronze → Silver → Gold → MERGE
│   │   └── 3_pricing_data_processing.ipynb    # Bronze → Silver → Gold → MERGE
│   └── 3_fact_processing/
│       ├── 1_full_load_fact.ipynb             # Historical backfill (Jul–Nov 2025)
│       └── 2_incremental_load_fact.ipynb      # Incremental + staging (Dec 2025)
├── sql/
│   ├── denormalized_view.sql                # vw_fact_orders_enriched (dashboard layer)
│   └── parent_company_incremental_load.sql  # COPY INTO for parent fact table updates
├── samples/
│   ├── parent_company/                      # dim_customers, dim_products, dim_gross_price, fact_orders
│   └── child_company/                       # customers, products, gross_price + sample order files
├── dashboards/                              # Databricks Dashboard screenshot exports
├── docs/
│   ├── business_problem.md
│   ├── architecture.md
│   ├── data_model.md
│   ├── aws_integration.md
│   ├── etl_pipeline.md
│   ├── incremental_processing.md
│   ├── dashboard_documentation.md
│   ├── interview_questions.md
│   └── resume_bullets.md
├── resources/                               # Architecture diagrams (Excalidraw + PNG)
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Execution Order

```
1. notebooks/1_setup/setup_catalog.ipynb
2. notebooks/1_setup/utilities.ipynb
3. notebooks/1_setup/dim_date_table_creation.ipynb
4. notebooks/2_dimension_processing/1_customers_data_processing.ipynb
5. notebooks/2_dimension_processing/2_products_data_processing.ipynb
6. notebooks/2_dimension_processing/3_pricing_data_processing.ipynb
7. notebooks/3_fact_processing/1_full_load_fact.ipynb
8. notebooks/3_fact_processing/2_incremental_load_fact.ipynb
9. sql/denormalized_view.sql    (run in Databricks SQL Editor)
```

---

## Prerequisites

- Databricks workspace with Unity Catalog enabled
- AWS S3 bucket configured as a Databricks External Location
- Databricks cluster with Delta Lake runtime (DBR 12.x or later recommended)
- Child Company source files uploaded to S3 landing paths (see [`docs/aws_integration.md`](docs/aws_integration.md))
- Parent Company seed data loaded to Unity Catalog volumes or gold schema

---

## Outcomes

- Unified `fmcg.gold.fact_orders` consolidating both companies at monthly grain
- Fully harmonized dimension tables: `dim_customers`, `dim_products`, `dim_gross_price`, `dim_date`
- Analytics-ready denormalized view with computed `total_amount_inr` metric
- Idempotent pipeline — any notebook can be re-run safely due to Delta MERGE semantics
- File archive pattern prevents double-processing of historical order files

---

## Documentation

| Document | Description |
|---|---|
| [`docs/business_problem.md`](docs/business_problem.md) | M&A integration context and all 8 data challenges |
| [`docs/architecture.md`](docs/architecture.md) | Layer-by-layer breakdown with full data flow diagram |
| [`docs/data_model.md`](docs/data_model.md) | All Gold tables, columns, types, MERGE keys, ERD |
| [`docs/aws_integration.md`](docs/aws_integration.md) | S3 setup, External Location, landing zone pattern |
| [`docs/etl_pipeline.md`](docs/etl_pipeline.md) | Per-entity transformation tables with exact code references |
| [`docs/incremental_processing.md`](docs/incremental_processing.md) | Staging pattern, monthly recalculation, full vs incremental comparison |
| [`docs/dashboard_documentation.md`](docs/dashboard_documentation.md) | Chart descriptions and underlying SQL |
| [`docs/interview_questions.md`](docs/interview_questions.md) | 15 Q&As covering recruiter, technical, Delta Lake, and AWS angles |
| [`docs/resume_bullets.md`](docs/resume_bullets.md) | ATS-optimized bullets for Data Engineer, Analytics Engineer, and Cloud Engineer roles |

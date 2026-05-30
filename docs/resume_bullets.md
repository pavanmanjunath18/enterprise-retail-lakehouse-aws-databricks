# Resume Bullets

ATS-optimized resume bullets for this project. Use the **Role** section that best matches the position you are targeting.

---

## Project Title Options

- **Enterprise Data Integration Pipeline | Databricks · PySpark · Delta Lake · AWS S3**
- **Post-Acquisition Data Consolidation Platform | Medallion Architecture · Unity Catalog**

---

## Core Bullets (use across all roles)

- Architected and implemented a production-grade Medallion Architecture (Bronze → Silver → Gold) on Databricks to consolidate operational data across two organizations post-acquisition, unifying 155+ daily source files into a single analytics layer
- Engineered PySpark ETL pipelines using Delta Lake MERGE (upsert) operations with composite natural keys to ensure idempotent data consolidation across dimension and fact tables without duplicates
- Designed an AWS S3 landing zone with a landing/processed archive pattern integrated via Databricks Unity Catalog External Locations, preventing duplicate file ingestion across historical and incremental pipeline runs
- Resolved six documented data quality failure modes programmatically in the Silver layer — including multi-format date normalization (6 formats), city typo correction (7 variants → 3 canonical values), negative price remediation, and invalid identifier handling — ensuring clean data reaching the Gold layer
- Implemented a grain alignment transformation aggregating daily-grain Child Company order data to monthly grain using PySpark window functions and `trunc()` before merging into the Parent Company's monthly fact table
- Built an incremental processing pattern using a staging table strategy that isolates newly arrived data and performs targeted monthly recalculation — processing only affected months rather than re-aggregating the full historical dataset on each run
- Enabled Delta Lake Change Data Feed on all tables to support downstream incremental consumption; applied `mergeSchema = true` for schema evolution compatibility during harmonization writes
- Generated deterministic SHA-256 surrogate keys (`product_code`) for Child Company products using PySpark's `F.sha2()` to establish a stable, collision-resistant natural key compatible with the Parent Company's dimensional model
- Developed `fmcg.gold.vw_fact_orders_enriched` — a fully denormalized star schema view joining four Gold dimensions against `fact_orders` with a computed revenue metric (`sold_quantity × price_inr`) — serving as the single source of truth for Databricks Dashboard reporting

---

## Data Engineer Bullets

- Designed end-to-end PySpark ETL pipeline on Databricks processing 60,000+ raw order records through Bronze, Silver, and Gold layers with Delta Lake ACID guarantees, Change Data Feed, and idempotent MERGE operations on composite business keys
- Implemented AWS S3 as a structured landing zone with Databricks Unity Catalog External Location integration; automated file archival from `landing/` to `processed/` via `dbutils.fs.mv()` after each successful ingestion run
- Built modular, parameterized Databricks notebooks using `dbutils.widgets` and shared utilities via `%run`, enabling orchestration with dynamic catalog and data source parameters across 8 pipeline stages
- Applied window function-based price deduplication (`ROW_NUMBER() OVER PARTITION BY product_code, year ORDER BY is_zero ASC, month DESC`) to derive the most recent non-zero price per product per year from monthly pricing data
- Processed 124-file historical backfill (51,810 rows) and 31-file incremental batch (8,834 rows) through identical Silver transformation logic, reducing to 3,060 and 612 monthly aggregated rows respectively before parent fact table merge

---

## Data Analyst / Analytics Engineer Bullets

- Designed and implemented a star schema data model in Databricks Unity Catalog (`fmcg` catalog) with four conformed dimension tables and a central monthly-grain fact table consolidated across two organizations
- Built `vw_fact_orders_enriched` — a production analytics view joining `fact_orders` against date, customer, product, and pricing dimensions — powering six Databricks Dashboard panels including revenue trend, channel analysis, and customer ranking
- Standardized heterogeneous source schemas into a unified dimensional model: derived `division` taxonomy from raw `category` strings, extracted product `variant` from parenthetical product names using regex, and harmonized customer identifiers into `"CustomerName-City"` composite keys
- Implemented data quality validation and remediation at Silver layer: detected and corrected title-case inconsistencies, spelling errors (`Protien` → `Protein`), and missing dimensional attributes via business-confirmed lookup tables

---

## Cloud / Platform Engineer Bullets

- Configured AWS S3 as a governed data landing zone using Databricks Unity Catalog External Locations and storage credentials; eliminated credential embedding in notebooks by managing IAM-role-based access at the catalog level
- Designed a two-tier S3 directory structure (`landing/`, `processed/`) enabling safe, idempotent file ingestion across historical (124 files) and incremental (31 files) delivery batches
- Registered Unity Catalog schemas (`bronze`, `silver`, `gold`) with Change Data Feed enabled on all Delta tables, supporting ACID transactions, schema evolution, and time travel across the full data platform

---

## One-Liner Options (for skills section or summary)

- Built post-acquisition data consolidation pipeline: Databricks · PySpark · Delta Lake · AWS S3 · Unity Catalog · Medallion Architecture · 60K+ records · MERGE upserts · incremental processing
- Designed Medallion Architecture ETL consolidating 155+ daily CSVs from AWS S3 into unified Gold analytics layer via PySpark, Delta Lake MERGE, and Databricks Unity Catalog

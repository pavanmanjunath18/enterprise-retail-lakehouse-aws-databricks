# ETL Pipeline

## Overview

The pipeline processes Child Company source data through three medallion layers — Bronze, Silver, Gold — for each of four entities: customers, products, gross price, and orders. Each notebook handles one entity end-to-end: ingestion from S3 → Bronze → Silver (with quality remediation) → Gold → MERGE into the consolidated parent table.

---

## Notebook Execution Map

| Notebook | Entity | Layers | MERGE Target |
|---|---|---|---|
| `01_customers_processing.ipynb` | Customers | Bronze → Silver → Gold | `fmcg.gold.dim_customers` |
| `02_products_processing.ipynb` | Products | Bronze → Silver → Gold | `fmcg.gold.dim_products` |
| `03_pricing_processing.ipynb` | Gross Price | Bronze → Silver → Gold | `fmcg.gold.dim_gross_price` |
| `01_full_load_fact_orders.ipynb` | Orders | Bronze → Silver → Gold | `fmcg.gold.fact_orders` |
| `02_incremental_load_fact_orders.ipynb` | Orders | Bronze → Silver → Gold | `fmcg.gold.fact_orders` |

---

## Entity Pipeline Details

### 1. Customers (`01_customers_processing.ipynb`)

**Source:** `s3://[bucket]/customers/*.csv`

**Bronze:** Full-load overwrite. Captures `read_timestamp`, `file_name`, `file_size` metadata.

**Silver — Quality Operations:**

| Step | Operation | Details |
|---|---|---|
| 1 | Deduplication | Drop duplicates on `customer_id`. 39 → 35 rows. |
| 2 | Whitespace trim | `F.trim("customer_name")` — removes leading/trailing spaces |
| 3 | City typo correction | `DataFrame.replace()` maps 7 misspellings to 3 canonical cities |
| 4 | City allowlist filter | Any city not in `{Bengaluru, Hyderabad, New Delhi}` → `NULL` |
| 5 | Title-case fix | `F.initcap("customer_name")` normalizes mixed-case names |
| 6 | Missing city imputation | 4 customers with NULL city corrected via business-confirmed lookup table |
| 7 | Type cast | `customer_id` cast from `integer` to `string` |
| 8 | Schema harmonization | `customer` = concat(`customer_name`, `-`, `city`); adds `market`, `platform`, `channel` static columns |

**City typo mapping (verified from code):**

| Source Value | Corrected To |
|---|---|
| `Bengalore` | `Bengaluru` |
| `Bengaluruu` | `Bengaluru` |
| `Hyderabadd` | `Hyderabad` |
| `Hyderbad` | `Hyderabad` |
| `NewDelhi` | `New Delhi` |
| `NewDheli` | `New Delhi` |
| `NewDelhee` | `New Delhi` |

**Business-confirmed city fixes (verified from code):**

| customer_id | Customer Name | Assigned City |
|---|---|---|
| 789403 | Sprintx Nutrition | New Delhi |
| 789420 | Zenathlete Foods | Bengaluru |
| 789521 | Primefuel Nutrition | Hyderabad |
| 789603 | Recovery Lane | Hyderabad |

**Gold:** Select `customer_id`, `customer_name`, `city`, `customer`, `market`, `platform`, `channel`.

**MERGE into `fmcg.gold.dim_customers`:** On `customer_code`. `whenMatchedUpdateAll`, `whenNotMatchedInsertAll`.

---

### 2. Products (`02_products_processing.ipynb`)

**Source:** `s3://[bucket]/products/*.csv`

**Bronze:** Full-load overwrite. Captures metadata columns.

**Silver — Quality Operations:**

| Step | Operation | Details |
|---|---|---|
| 1 | Deduplication | Drop duplicates on `product_id`. 20 → 18 rows. |
| 2 | Title-case fix | `F.initcap("category")` normalizes lowercase categories |
| 3 | Spelling correction | `F.regexp_replace()` — `Protien` → `Protein` in both `category` and `product_name` |
| 4 | Division mapping | Derives `division` from `category` using `when/otherwise` conditional |
| 5 | Variant extraction | `F.regexp_extract()` extracts weight from parentheses, e.g. `(60g)` → `60g` |
| 6 | Product code generation | `F.sha2("product_name", 256)` — deterministic SHA-256 surrogate key |
| 7 | Product ID validation | Non-numeric `product_id` values → sentinel `999999` |
| 8 | Column rename | `product_name` → `product` |

**Gold:** Select `product_code`, `product_id`, `division`, `category`, `product`, `variant`.

**MERGE into `fmcg.gold.dim_products`:** On `product_code`. Explicit field-level update/insert.

---

### 3. Gross Price (`03_pricing_processing.ipynb`)

**Source:** `s3://[bucket]/gross_price/*.csv`

**Bronze:** Full-load overwrite. Captures metadata columns.

**Silver — Quality Operations:**

| Step | Operation | Details |
|---|---|---|
| 1 | Date normalization | `F.coalesce(F.try_to_date(...))` across 4 formats: `yyyy/MM/dd`, `dd/MM/yyyy`, `yyyy-MM-dd`, `dd-MM-yyyy` |
| 2 | Price validation | `rlike('^-?\\d+(\\.\\d+)?$')` tests numeric; negative values → absolute value; non-numeric → `0.0` |
| 3 | Product code enrichment | Inner join with `fmcg.silver.products` on `product_id` to attach `product_code` |

**Gold — Price aggregation:**

Because the source provides monthly prices but the dimension needs a single price per `(product_code, year)`, a window function selects the most recent non-zero price:

```python
w = Window.partitionBy("product_code", "year").orderBy(
    F.col("is_zero"),       # 0 = non-zero price (ranked first)
    F.col("month").desc()   # most recent month first
)
df = df.withColumn("rnk", F.row_number().over(w)).filter(F.col("rnk") == 1)
```

**MERGE into `fmcg.gold.dim_gross_price`:** On `product_code`. Updates `price_inr` and `year`.

---

### 4. Orders — Full Load (`01_full_load_fact_orders.ipynb`)

**Source:** `s3://[bucket]/orders/landing/*.csv` (124 daily files, Jul–Nov 2025)

**Bronze:** `mode("append")` — all historical files accumulated into `fmcg.bronze.orders`. Files moved to `processed/` post-write.

**Silver — Quality Operations:**

| Step | Operation | Details |
|---|---|---|
| 1 | Null quantity filter | Rows where `order_qty IS NULL` are dropped |
| 2 | Customer ID validation | Non-numeric `customer_id` → sentinel `"999999"` |
| 3 | Weekday prefix removal | `regexp_replace("^[A-Za-z]+,\\s*", "")` strips `"Tuesday, "` from natural-language dates |
| 4 | Date normalization | `F.coalesce(F.try_to_date(...))` across 4 formats |
| 5 | Deduplication | Drop duplicates on `(order_id, order_placement_date, customer_id, product_id, order_qty)` |
| 6 | Product code enrichment | Inner join with `fmcg.silver.products` on `product_id` |

MERGE into `fmcg.silver.orders` on `(order_placement_date, order_id, product_code, customer_id)`.

**Gold:** Select and rename to match parent schema: `date`, `customer_code`, `product_code`, `product_id`, `sold_quantity`. MERGE into `fmcg.gold.sb_fact_orders`.

**Grain alignment — daily to monthly:**

```python
df_monthly = (
    df_child
    .withColumn("month_start", F.trunc("date", "MM"))
    .groupBy("month_start", "product_code", "customer_code")
    .agg(F.sum("sold_quantity").alias("sold_quantity"))
    .withColumnRenamed("month_start", "date")
)
```

51,810 raw daily rows → 40,811 after deduplication → 3,060 monthly aggregated rows.

**MERGE into `fmcg.gold.fact_orders`:** On `(date, product_code, customer_code)`.

---

### 5. Orders — Incremental Load (`02_incremental_load_fact_orders.ipynb`)

**Source:** `s3://[bucket]/orders/landing/*.csv` (31 daily files, Dec 2025)

The incremental pipeline uses a staging table pattern to isolate newly arrived data and perform a targeted recalculation of only affected months.

**Key difference from full load:**

After Bronze write, a staging table is created from only the new arrivals:
```python
df.write.mode("overwrite").saveAsTable(f"{catalog}.{bronze_schema}.staging_orders")
```

**Incremental month identification:**
```python
incremental_month_df = df_child.select(
    F.trunc("date", "MM").alias("start_month")
).distinct()
```

**Partial recalculation:** Rather than re-aggregating the entire history, only fact rows belonging to the affected months are pulled from `sb_fact_orders`, re-aggregated at monthly grain, and merged into `fact_orders`:

```python
monthly_table = spark.sql(f"""
    SELECT date, product_code, customer_code, sold_quantity
    FROM fmcg.gold.sb_fact_orders sbf
    INNER JOIN incremental_months m
        ON trunc(sbf.date, 'MM') = m.start_month
""")
```

8,834 raw incremental rows → 6,947 after deduplication → 612 monthly aggregated rows → MERGE into parent.

**Staging table cleanup:**
```sql
DROP TABLE fmcg.bronze.staging_orders;
DROP TABLE fmcg.silver.staging_orders;
```

---

## Shared Utilities

`notebooks/1_setup/02_utilities.ipynb` defines shared schema variable references:

```python
bronze_schema = "bronze"
silver_schema = "silver"
gold_schema   = "gold"
```

All processing notebooks call `%run /Workspace/.../utilities` at the top to inherit these variables. This ensures that schema names are maintained in a single location.

Catalog and data source names are parameterized via Databricks Widgets, making each notebook runnable from a parent job orchestrator with dynamic parameters:

```python
dbutils.widgets.text("catalog", "fmcg", "Catalog")
dbutils.widgets.text("data_source", "customers", "Data Source")
```

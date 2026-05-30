# Incremental Processing

## Overview

The pipeline supports two distinct processing modes for the orders entity: a **full historical load** for the initial backfill and an **incremental load** for ongoing daily delivery. Both modes produce output that merges safely into the consolidated parent fact table using identical MERGE semantics.

---

## Full Load (Historical Backfill)

### Scope
- 124 daily CSV files covering July 1 – November 30, 2025
- ~51,810 raw order line items

### Execution Pattern

1. All landing files are read in a single Spark job using a wildcard path: `s3://[bucket]/orders/landing/*.csv`
2. The entire dataset is written to `fmcg.bronze.orders` with `mode("append")`
3. All 124 source files are moved from `landing/` to `processed/` via `dbutils.fs.mv()`
4. Silver transformations applied to the full Bronze dataset
5. Product code enrichment via inner join with `fmcg.silver.products`
6. Silver MERGE: `DeltaTable.merge()` on `(order_placement_date, order_id, product_code, customer_id)`
7. Gold: Daily rows aggregated to monthly grain via `F.trunc("date", "MM")` + `groupBy` + `F.sum()`
8. Gold MERGE: `DeltaTable.merge()` on `(date, product_code, customer_code)` into `sb_fact_orders`
9. Parent MERGE: Monthly-aggregated child data merged into `fmcg.gold.fact_orders`

### Result
- 40,811 unique order records after deduplication
- 3,060 monthly aggregated rows merged to `fact_orders`

---

## Incremental Load (Ongoing Daily Delivery)

### Scope
- 31 daily CSV files covering December 1–31, 2025
- ~8,834 raw order line items

### Key Design Decisions

#### Staging Table Pattern
Instead of processing the full `fmcg.bronze.orders` table (which includes all historical data), the incremental pipeline writes only the newly arrived batch to a dedicated staging table:

```python
# Isolation: only this batch's data
df.write.mode("overwrite").saveAsTable("fmcg.bronze.staging_orders")
```

Silver transformations operate on `staging_orders` rather than the full `orders` table. This prevents reprocessing historical data on every incremental run.

#### Targeted Month Recalculation
For the parent fact table merge, the pipeline does not re-aggregate all historical months. It identifies which months are present in the new batch and recalculates only those months from the child gold table:

```python
# Step 1: Identify affected months from the staging data
incremental_month_df = df_child.select(
    F.trunc("date", "MM").alias("start_month")
).distinct()

# Step 2: Pull existing child records for those months only
monthly_table = spark.sql("""
    SELECT date, product_code, customer_code, sold_quantity
    FROM fmcg.gold.sb_fact_orders sbf
    INNER JOIN incremental_months m
        ON trunc(sbf.date, 'MM') = m.start_month
""")

# Step 3: Re-aggregate at monthly grain
df_monthly_recalc = (
    monthly_table
    .withColumn("month_start", F.trunc("date", "MM"))
    .groupBy("month_start", "product_code", "customer_code")
    .agg(F.sum("sold_quantity").alias("sold_quantity"))
    .withColumnRenamed("month_start", "date")
)
```

This pattern handles mid-month delivery correctly: if December files arrive in two batches (Dec 1–15, then Dec 16–31), the second run will recalculate the December monthly total across all December data in `sb_fact_orders`, ensuring the parent fact table always reflects the complete month.

#### Staging Table Cleanup
After all processing is complete, staging tables are dropped:

```sql
DROP TABLE fmcg.bronze.staging_orders;
DROP TABLE fmcg.silver.staging_orders;
```

### Result
- 6,947 unique incremental order records after deduplication
- 612 monthly aggregated rows merged to `fmcg.gold.fact_orders`

---

## MERGE Semantics

All fact and dimension upserts use Delta Lake `DeltaTable.merge()`. The operation is idempotent — running the same notebook twice produces the same result because matched rows are updated (not duplicated) and unmatched rows are inserted.

### Fact Orders MERGE (parent table)

```python
gold_parent_delta = DeltaTable.forName(spark, "fmcg.gold.fact_orders")

gold_parent_delta.alias("parent_gold").merge(
    source=df_monthly_recalc.alias("child_gold"),
    condition="""
        parent_gold.date = child_gold.date
        AND parent_gold.product_code = child_gold.product_code
        AND parent_gold.customer_code = child_gold.customer_code
    """
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
```

For the monthly recalculation pattern, `whenMatchedUpdateAll()` ensures that if a month's total is revised (because mid-month data arrived after the first batch), the parent fact table reflects the corrected value.

---

## Parent Company Incremental Load

The Parent Company's own `fact_orders` table receives incremental updates via Databricks SQL using `COPY INTO`:

```sql
COPY INTO fmcg.gold.fact_orders
FROM (
  SELECT
    CAST(date AS DATE) AS date,
    product_code,
    customer_code,
    CAST(sold_quantity AS BIGINT) AS sold_quantity
  FROM '/Volumes/fmcg/gold/parent_incremental_data/fact_orders.csv'
)
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true');
```

`COPY INTO` is idempotent by default — it tracks which files have already been loaded and skips them on subsequent runs.

---

## Comparison: Full Load vs. Incremental Load

| Aspect | Full Load | Incremental Load |
|---|---|---|
| Source file count | 124 files (Jul–Nov 2025) | 31 files (Dec 2025) |
| Raw rows | ~51,810 | ~8,834 |
| Bronze write mode | `append` to `orders` | `append` to `orders` + `overwrite` to `staging_orders` |
| Silver processing scope | Full Bronze table | Staging table only |
| Grain aggregation scope | All child history | Affected months only |
| Monthly rows to parent | 3,060 | 612 |
| Staging table lifecycle | Not used | Created → used → dropped |
| Idempotent? | Yes (MERGE) | Yes (MERGE + re-aggregation) |

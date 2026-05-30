# Interview Questions & Answers

Prepared for technical screening, hiring manager reviews, and data engineering interviews covering this project.

---

## Recruiter / Behavioral Questions

**Q: Walk me through this project at a high level.**

A: After a corporate acquisition, I built a data integration pipeline to consolidate operational data from the acquired company into the parent company's analytics platform. The acquired company had no data engineering infrastructure — just raw daily CSV exports. I built a full Medallion Architecture on Databricks using PySpark and Delta Lake, connected to AWS S3 as a landing zone, and produced a unified analytics layer that both organizations can report against. The pipeline handles historical backfill, ongoing incremental delivery, and programmatic remediation of six documented data quality failure modes in the source data.

---

**Q: What was the most technically challenging part of this project?**

A: The grain alignment problem. The acquired company delivered order data at daily grain, but the parent company's fact table operates at monthly grain. I couldn't just insert daily rows — it would corrupt the parent's aggregation model. The solution was to aggregate daily data to monthly totals using `F.trunc("date", "MM")` and `F.sum("sold_quantity")` before merging into the parent. The incremental version added another layer of complexity: if December data arrived in two batches, I needed to re-aggregate the full month's worth of records from the child gold table, not just the new batch. I solved this with a targeted month recalculation pattern using a temp view of affected months joined against the existing child fact table.

---

**Q: How did you handle data quality issues?**

A: Every quality issue was resolved in the Silver layer with a documented transformation. For the customers entity alone: 39 source rows contained 4 duplicate customer IDs, 7 city name variants mapping to 3 canonical cities, mixed title casing, 4 records with NULL cities (corrected via a business-confirmed lookup), and non-numeric customer IDs in the orders table. I documented every issue and fix in code with comments tying back to business decisions. For the pricing data, I had to handle negative prices, the string `"unknown"`, and six different date formats in the same column.

---

**Q: Why did you use Delta Lake instead of plain Parquet?**

A: Three reasons specific to this project. First, MERGE operations — I needed idempotent upserts into dimension and fact tables so the pipeline could be re-run safely. Parquet has no native MERGE. Second, Change Data Feed — enabling CDF on every table provides a row-level change history that downstream consumers can use without re-reading full tables. Third, ACID transactions — with multiple notebooks writing to shared tables (e.g., both companies contributing to `dim_customers`), I needed write isolation guarantees.

---

## Technical Questions

**Q: Explain your MERGE strategy for the fact table.**

A: The composite merge key is `(date, product_code, customer_code)`. Since `date` represents the first day of the month after grain alignment, and `(product_code, customer_code)` identifies a unique product-customer pair, this three-column key uniquely identifies each monthly aggregated row. `whenMatchedUpdateAll()` handles the re-aggregation case — if a month's total changes because more daily data arrived, the matched row's `sold_quantity` is updated in place. `whenNotMatchedInsertAll()` handles new months.

---

**Q: What is the staging table pattern you used, and why?**

A: For incremental loads, I write only the newly arrived batch to a separate staging table (`fmcg.bronze.staging_orders`, `fmcg.silver.staging_orders`) rather than operating on the full historical orders table. This serves two purposes: it limits the scope of Silver transformations to only new data (avoiding reprocessing 50K+ rows every day), and it creates an isolated reference for identifying which months are affected by the new batch. After all processing is complete, the staging tables are dropped — they're purely transient.

---

**Q: How does your pipeline prevent duplicate ingestion of the same file?**

A: Through the landing/processed directory pattern in S3. After a successful Bronze write, every file in `s3://[bucket]/orders/landing/` is moved to `s3://[bucket]/orders/processed/` via `dbutils.fs.mv()`. The next pipeline run reads from `landing/`, which will only contain new files. Combined with Delta Lake's MERGE semantics, even if the move step failed partially, re-running the pipeline would not produce duplicates — matched rows update in place.

---

**Q: How does the incremental load handle a month that arrives in partial batches?**

A: The incremental pipeline re-aggregates the entire affected month from the child gold table rather than summing only the new batch. It identifies the affected month(s) from the staging data, queries `sb_fact_orders` for all rows in those months, re-sums to monthly grain, and merges into `fact_orders`. This means the second batch for December will overwrite the first batch's December total with the correct full-month total.

---

**Q: How did you resolve the product identifier problem across both companies?**

A: The Parent Company uses opaque hex-style product codes as primary keys. The Child Company uses integer `product_id` values that are unreliable — some are invalid (non-existent IDs like `88888888`). Rather than try to reconcile the two identifier systems, I generated a deterministic SHA-256 hash of the `product_name` column as the `product_code` for Child Company products. This is stable across pipeline runs (same input always produces the same hash), unique per distinct product, and collision-resistant at this data scale. Invalid `product_id` values in the orders table are caught by the inner join against `fmcg.silver.products` — orders referencing non-existent product IDs simply don't join and are excluded from the output.

---

**Q: Explain the price window function logic.**

A: The gross price source data has one row per `(product_id, month)`. I needed a single `(product_code, year)` price for the dimension table. The complication is that some months have `gross_price = 0.0` (from `"unknown"` source values). To avoid selecting a zero price when a valid price exists, I used `ROW_NUMBER()` with a partition on `(product_code, year)` ordered by `is_zero ASC, month DESC`. `is_zero` is 0 for non-zero prices and 1 for zero prices — so non-zero prices sort first, and the most recent non-zero month is picked.

---

## Architecture Questions

**Q: Why did you put child-company-specific tables (sb_dim_*) in the Gold layer rather than Silver?**

A: The `sb_` prefix tables serve as a staging area within Gold — they hold the fully cleaned, harmonized Child Company records in the parent company's schema before the MERGE into the consolidated parent tables. If I put them in Silver, the Silver layer would have mixed semantics: some tables are entity-specific cleaned data, others are pre-merge staging. Keeping the `sb_` tables in Gold preserves the layer contract: Silver = cleaned source data, Gold = business-model-ready data.

---

**Q: How does Unity Catalog governance work in this project?**

A: All tables are registered in the `fmcg` Unity Catalog with `bronze`, `silver`, and `gold` schemas. Unity Catalog provides column-level access control, data lineage tracking, and audit logs. The AWS S3 connection is managed as an External Location in Unity Catalog — notebooks don't hold IAM credentials, they inherit permissions from the catalog's storage credential. This means access to raw S3 data can be revoked at the catalog level without touching notebook code.

---

## Delta Lake Questions

**Q: What is Change Data Feed and why did you enable it on every table?**

A: Change Data Feed (CDF) records row-level inserts, updates, and deletes with metadata (`_change_type`, `_commit_version`, `_commit_timestamp`). Enabling it on every table means downstream consumers — reporting jobs, ML pipelines, or audit processes — can read only the rows that changed since their last run, rather than re-reading full tables. In this project I enabled CDF proactively on all tables (`delta.enableChangeDataFeed = true`) to support future incremental downstream consumers.

---

**Q: What does `mergeSchema = true` do in your writes?**

A: `mergeSchema = true` allows the write to add new columns to the target Delta table's schema rather than throwing an error when a new column is encountered. I used this in Silver writes that add harmonization columns (`customer`, `market`, `platform`, `channel`) which don't exist in the Bronze schema — those additional columns need to be accepted by the Silver table schema on first write.

---

## AWS Questions

**Q: What is a Databricks External Location and how did you use it?**

A: An External Location is a Unity Catalog object that grants Databricks governed access to a specific cloud storage path. It binds a storage credential (IAM role for AWS) to an S3 path prefix. Notebooks then read and write to S3 using `s3://` URIs directly — Databricks resolves the credentials transparently. In this project, the External Location enables the Spark reader to access all four S3 paths (customers, products, gross_price, orders) without embedding credentials in notebook code.

---

**Q: Why split S3 into `landing/` and `processed/` rather than just using a single path?**

A: The single-path approach creates a reprocessing risk: if the pipeline reads all files in a directory, it will re-read files from previous runs unless you track state externally. The landing/processed split externalizes that state into the filesystem itself — landing is always the "work to do" queue. It also creates a natural audit log: every file that has been successfully processed is preserved in `processed/` with its original name and timestamp. If you need to replay a specific date's data, you know exactly which file to move back to `landing/`.

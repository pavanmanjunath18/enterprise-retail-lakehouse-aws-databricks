# AWS Integration

## Overview

AWS S3 serves as the landing zone for all Child Company operational data. Databricks connects to S3 via a Unity Catalog External Location, providing governed, credential-free access to the bucket from any notebook or SQL editor in the workspace.

---

## S3 Bucket Structure

The S3 bucket is organized by data entity, with orders using a two-level landing/processed pattern to support safe incremental ingestion:

```
s3://[bucket-name]/
│
├── orders/
│   ├── landing/                     ← Active drop zone
│   │   ├── orders_2025_07_01.csv
│   │   ├── orders_2025_07_02.csv
│   │   └── ...                      (daily files)
│   └── processed/                   ← Archive after ingestion
│       ├── orders_2025_07_01.csv
│       └── ...
│
├── customers/
│   └── customers.csv                ← Full-load dimension file
│
├── products/
│   └── products.csv                 ← Full-load dimension file
│
└── gross_price/
    └── gross_price.csv              ← Full-load dimension file
```

---

## Databricks External Location

Databricks accesses S3 using an External Location registered in Unity Catalog. This configuration provides:

- **Centralized credential management** — IAM role credentials are managed at the Unity Catalog level, not embedded in notebooks
- **Fine-grained access control** — access to specific S3 paths can be granted or revoked per user, group, or service principal
- **Audit logging** — all S3 access is logged through Unity Catalog's governance layer

The External Location maps the S3 path to a Databricks-governed URI, allowing notebooks to reference S3 paths directly using `s3://` URIs:

```python
base_path = f's3://[bucket-name]/{data_source}/*.csv'
df = spark.read.format("csv").option("header", True).load(base_path)
```

---

## File Ingestion Pattern

### Dimension Files (Customers, Products, Gross Price)

Dimension files are full-load CSVs. The ingestion path uses a wildcard glob pattern to pick up any CSV in the entity directory:

```python
base_path = f's3://[bucket-name]/{data_source}/*.csv'

df = (
    spark.read.format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .load(base_path)
        .withColumn("read_timestamp", F.current_timestamp())
        .select("*", "_metadata.file_name", "_metadata.file_size")
)
```

The `_metadata` struct is used to capture per-file provenance (source file name, file size) for every row — enabling data lineage auditing at the record level.

Dimension Bronze tables use `mode("overwrite")` — a full reload on each run.

---

### Order Files (Daily CSVs — Landing Zone Pattern)

Order files are delivered as individual daily CSVs to `s3://[bucket]/orders/landing/`. The ingestion reads all files currently in the landing directory with a wildcard:

```python
landing_path = f's3://[bucket]/orders/landing/'

df = (
    spark.read
        .options(header=True, inferSchema=True)
        .csv(f"{landing_path}/*.csv")
        .withColumn("read_timestamp", F.current_timestamp())
        .select("*", "_metadata.file_name", "_metadata.file_size")
)
```

**After a successful Bronze write, all landing files are moved to `processed/`:**

```python
processed_path = f's3://[bucket]/orders/processed/'

files = dbutils.fs.ls(landing_path)
for file_info in files:
    dbutils.fs.mv(
        file_info.path,
        f"{processed_path}/{file_info.name}",
        True
    )
```

This file archival guarantees:
- No file is ingested twice (idempotency at the source layer)
- A complete audit trail of all processed files is retained in `processed/`
- The next pipeline run only ingests files that have arrived since the last run

---

## Data Volumes

### Historical (Full) Load
- **Orders:** 124 daily files (July 1 – November 30, 2025)
- **Total rows ingested:** ~51,810 raw order line items

### Incremental Load
- **Orders:** 31 daily files (December 1–31, 2025)
- **Total rows ingested:** ~8,834 raw order line items

### Dimension Files
- **Customers:** 1 file, 39 raw rows (35 after deduplication)
- **Products:** 1 file, 20 raw rows (18 after deduplication)
- **Gross Price:** 1 file, multiple rows across 6 products × 6 months

---

## File Naming Convention

Order files follow a consistent naming pattern that encodes the order date:

```
orders_YYYY_MM_DD.csv
```

Examples:
- `orders_2025_07_01.csv` — July 1, 2025
- `orders_2025_12_31.csv` — December 31, 2025

This naming convention allows date-range filtering without reading file contents, and enables monitoring of expected vs. received daily file counts.

---

## Setup Checklist

To replicate the S3 integration in a new environment:

1. **Create S3 bucket** with the directory structure above
2. **Create IAM role** with `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` permissions on the bucket
3. **Configure Databricks Unity Catalog External Location** pointing to the S3 bucket root, using the IAM role
4. **Verify access** from a Databricks notebook:
   ```python
   dbutils.fs.ls("s3://[your-bucket]/")
   ```
5. **Upload Child Company source files** to the appropriate S3 paths before running notebooks

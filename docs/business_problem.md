# Business Problem

## Context

Following a corporate acquisition, leadership required a unified analytics platform capable of consolidating operational data from two organizations — a Parent Company with a mature lakehouse ecosystem and a newly acquired Child Company operating fragmented legacy systems.

The consolidation had to be achieved without disrupting the Parent Company's existing reporting pipelines, and without requiring changes to the Child Company's source system outputs.

---

## Organizational Landscape

### Parent Company (Company A)

The Parent Company operates a well-established data platform built on a Lakehouse architecture. Its analytics layer stores data at monthly grain, uses standardized dimensional models, and supports consolidated enterprise reporting. Key entities are represented as:

- **`dim_customers`** — customer dimension with `customer_code`, `customer`, `market`, `platform`, and `channel` attributes
- **`dim_products`** — product dimension with `product_code`, `division`, `category`, `product`, and `variant` attributes
- **`dim_gross_price`** — pricing dimension at `product_code` × `year` grain
- **`fact_orders`** — monthly-grain sales fact with `date`, `product_code`, `customer_code`, `sold_quantity`

### Child Company (Company B)

The Child Company — a sports nutrition brand selling energy bars, protein bars, granola, recovery dairy, healthy snacks, and electrolyte mixes — operated entirely on manual processes prior to acquisition:

- Order data exported as individual daily CSV files (one file per calendar day)
- Customer master data stored in a single flat CSV with no data quality controls
- Product catalogue in a flat CSV with inconsistent category naming and spelling errors
- Gross price data in a single CSV mixing multiple date formats and invalid price values
- No consistent identifier strategy linking customers or products across source files
- No historical analytics capability — data existed only as raw exports

---

## Integration Challenges

### 1. Schema Mismatch
The Child Company's source schema does not match the Parent Company's dimensional model. For example, customers are identified by a numeric `customer_id` and city, whereas the Parent Company uses a composite `customer` string (`"CustomerName-City"`) as the human-readable identifier.

### 2. Inconsistent Date Formats
Order placement dates and pricing month fields appeared in at least six distinct formats within the same dataset: `yyyy/MM/dd`, `dd/MM/yyyy`, `yyyy-MM-dd`, `dd-MM-yyyy`, and long-form natural language strings such as `"Tuesday, September 30, 2025"`.

### 3. City Name Typos
Customer city values contained at least seven misspellings across three valid cities (Bengaluru, Hyderabad, New Delhi): `Bengalore`, `Bengaluruu`, `Hyderabadd`, `Hyderbad`, `NewDelhi`, `NewDheli`, `NewDelhee`.

### 4. Invalid Identifiers
Order files contained non-numeric `customer_id` values (`"INVALID"`, `"ABC987"`) and phantom `product_id` values (`88888888`, `77777777`) with no corresponding dimension records.

### 5. Data Integrity Issues in Pricing
Gross price values included negative numbers (data entry errors), the string `"unknown"`, and records referencing non-existent product IDs.

### 6. Daily vs. Monthly Grain Mismatch
The Child Company captured orders at daily grain; the Parent Company's `fact_orders` table operates at monthly grain (`date` = first day of the month). Direct insertion of child data would corrupt the parent fact table's aggregation model.

### 7. Missing Values
Four customers had NULL city values in the source file — requiring manual business confirmation of the correct city before loading.

### 8. Spelling Errors in Product Catalogue
The product category `"protien bars"` (misspelled) appeared in both `category` and `product_name` fields, causing joins and filters to fail against the correct `"Protein Bars"` category name.

---

## Solution Objectives

1. Ingest all Child Company source files into AWS S3 without modifying source systems
2. Process raw data through a Medallion Architecture (Bronze → Silver → Gold) with documented quality gates at each layer
3. Remediate all identified data quality issues programmatically within the Silver layer
4. Harmonize the Child Company schema to align with the Parent Company's established dimensional model
5. Aggregate Child Company daily-grain orders to monthly grain before merging into the parent fact table
6. Produce a unified analytics dataset supporting enterprise-wide reporting across both organizations
7. Support ongoing incremental data delivery from the Child Company without pipeline restructuring

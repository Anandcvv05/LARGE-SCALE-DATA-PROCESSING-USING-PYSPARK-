# Member 2 → Member 3 Handover Document

**Project:** QuickCart – Large-Scale Data Processing Using PySpark (Day 05 Hackathon)  
**From:** Member 2 – Data Integration Engineer (Mission 3)  
**To:** Member 3 – Analytics & Transformations Engineer (Missions 4 & 5)  
**Pipeline Entrypoint:** `src/member2_integration.py`  
**Last Verified Run (UTC):** `2026-12-25 04:10:50 UTC` (`joins=PASS`, `reconciliation=PASS`, Parquet read-back verified, 7/7 tests `OK`)

---

## 1. Input Dataset Locations (from Member 1)

All five cleaned Parquet datasets produced by Member 1 were read from `data/clean/`:

| Dataset | Input Path | Row Count | Business Key (PK) | Duplicate PKs | Order-Level Grain Note |
|---|---|---:|---|---:|---|
| `orders_clean` | `data/clean/orders_clean/` | 105,150 | `(order_id, product_id)` | 0 | 89,834 distinct `order_id`s (1–3 lines/order) |
| `customers_clean` | `data/clean/customers_clean/` | 10,000 | `customer_id` | 0 | Dimension table (broadcast join) |
| `products_clean` | `data/clean/products_clean/` | 500 | `product_id` | 0 | Dimension table (broadcast join) |
| `payments_clean` | `data/clean/payments_clean/` | 88,673 | `payment_id` | 0 | 87,393 distinct `order_id`s (1,280 split orders) |
| `deliveries_clean` | `data/clean/deliveries_clean/` | 85,468 | `delivery_id` | 0 | 85,468 distinct `order_id`s (0 multi-delivery in this batch) |

> **Data Materialization Note:** Because `data/raw/*.csv`, `data/clean/`, and `data/rejected/` are excluded by `.gitignore` in the GitHub repository, the five cleaned Parquet datasets were reproduced locally prior to integration using Member 1's committed deterministic scripts (`src/generate_sample_data.py --seed 42` and `src/member1_ingestion.py` with `--reports-dir` redirected so Member 1's committed reports remained untouched) and verified for exact count parity against `reports/member1_reconciliation_report.csv`.

---

## 2. Integrated & Exception Output Locations

Total output size across all 7 Parquet folders: **5.48 MB** (Snappy-compressed Parquet, excluding `.crc` checksums).

| Output Dataset | Folder Path | Format | Rows | Purpose |
|---|---|---|---:|---|
| **Integrated Orders** | `outputs/integration/integrated_orders/` | Parquet (4 parts) | **105,150** | Primary input for Member 3 (39 columns) |
| Unmatched Customers | `outputs/integration/unmatched_customers/` | Parquet (1 part) | 75 | Order-lines with `customer_id` missing from `customers_clean` |
| Unmatched Products | `outputs/integration/unmatched_products/` | Parquet (1 part) | 75 | Order-lines with `product_id` missing from `products_clean` |
| Unmatched Payments | `outputs/integration/unmatched_payments/` | Parquet (1 part) | 120 | Payment rows with `order_id` missing from `orders_clean` |
| Unmatched Deliveries | `outputs/integration/unmatched_deliveries/` | Parquet (1 part) | 90 | Delivery rows with `order_id` missing from `orders_clean` |
| Multiple Payment Orders | `outputs/integration/multiple_payment_orders/` | Parquet (1 part) | 2,560 | Original payment rows for 1,280 orders with >1 payment |
| Multiple Delivery Orders | `outputs/integration/multiple_delivery_orders/` | Parquet (1 part) | 0 | Schema-preserved empty folder (0 multi-delivery orders in this batch) |

### Validation & Reconciliation Reports (CSV)

- `reports/member2_join_summary.csv` — Input/output counts, `INNER JOIN` matches, `LEFT ANTI JOIN` unmatched counts, duplicate key checks, broadcast flags, and join rationales.
- `reports/member2_unmatched_records.csv` — All unmatched, multi-record, and payment-status exception counts with preservation paths.
- `reports/member2_reconciliation_report.csv` — 12 `PASS` reconciliation checks (counts, gross/discount/net revenue, payment amounts, deliveries) plus 2 `INFO` rows quantifying the naive 1:N join overstatement avoided.
- `reports/member2_execution.log` — Timestamped run log.

---

## 3. Integrated Dataset Schema (`outputs/integration/integrated_orders/`)

**Grain:** **1 row per order-line `(order_id, product_id)`** — strictly **105,150 rows**, **105,150 distinct `(order_id, product_id)`**, **39 columns**.

### Required Business Columns (Columns 1–25)

| # | Column | Type | Source | Nullable | Notes |
|---:|---|---|---|---|---|
| 1 | `order_id` | `string` | `orders_clean` | no NULLs | Order identifier (89,834 distinct) |
| 2 | `order_date` | `date` | `orders_clean` | no NULLs | Valid calendar date (UTC) |
| 3 | `customer_id` | `string` | `orders_clean` | no NULLs | Foreign key to customers (75 unmatched retained) |
| 4 | `product_id` | `string` | `orders_clean` | no NULLs | Foreign key to products (75 unmatched retained) |
| 5 | `quantity` | `int` | `orders_clean` | no NULLs | Strictly positive integer |
| 6 | `unit_price` | `double` | `orders_clean` | no NULLs | Strictly positive unit selling price |
| 7 | `discount` | `double` | `orders_clean` | no NULLs | Line-level discount (`0 <= discount <= qty * unit_price`) |
| 8 | `channel` | `string` | `orders_clean` | no NULLs | `Website`, `Mobile App`, `In-Store` |
| 9 | `city` | `string` | `orders_clean` | no NULLs | Order shipping city (`customers.city` intentionally excluded) |
| 10 | `customer_name` | `string` | `customers_clean` | 75 NULLs | NULL when `customer_matched = false` |
| 11 | `email` | `string` | `customers_clean` | 75 NULLs | Lowercased email |
| 12 | `customer_segment` | `string` | `customers_clean` | 75 NULLs | `Regular`, `Premium`, `VIP`, `New`, `Corporate` |
| 13 | `registration_date` | `date` | `customers_clean` | 75 NULLs | Customer signup date |
| 14 | `product_name` | `string` | `products_clean` | 75 NULLs | NULL when `product_matched = false` |
| 15 | `category` | `string` | `products_clean` | 75 NULLs | 8 standardized categories |
| 16 | `brand` | `string` | `products_clean` | 75 NULLs | Product brand |
| 17 | `list_price` | `double` | `products_clean` | 75 NULLs | Catalog list price |
| 18 | `active_flag` | `boolean` | `products_clean` | 75 NULLs | Product active status |
| 19 | `payment_status` | `string` | `payments_clean` (agg) | 2,998 NULLs | Single status (`SUCCESS`/`PENDING`/`FAILED`/`REFUNDED`) or `MIXED` if multiple distinct statuses |
| 20 | `payment_method` | `string` | `payments_clean` (agg) | 2,998 NULLs | Single method or `MULTIPLE` for split payments |
| 21 | `payment_amount` | `double` | `payments_clean` (agg) | 2,998 NULLs | **Order-level** sum of all payments for `order_id` — **do NOT sum across order-lines!** |
| 22 | `delivery_status` | `string` | `deliveries_clean` (1:1) | 5,199 NULLs | Latest delivery status per `order_id` |
| 23 | `dispatch_date` | `date` | `deliveries_clean` (1:1) | 5,199 NULLs | Latest dispatch date |
| 24 | `delivery_date` | `date` | `deliveries_clean` (1:1) | nullable | Validly NULL for non-delivered statuses (`IN_TRANSIT`, `DISPATCHED`, `CANCELLED`, `FAILED`) and unmatched orders |
| 25 | `courier_partner` | `string` | `deliveries_clean` (1:1) | 5,199 NULLs | Latest courier partner |

### Integration Lineage & Safety Metadata Columns (Columns 26–39)

| # | Column | Type | Notes |
|---:|---|---|---|
| 26 | `payment_date` | `date` | Latest payment date per `order_id` (`max(payment_date)`) |
| 27 | `payment_count` | `int` | Number of payment records for `order_id` (`0` if unmatched) |
| 28 | `payment_success_amount` | `double` | Order-level sum of `SUCCESS` payments only (NULL if no payment) |
| 29 | `payment_methods_all` | `string` | Sorted distinct methods joined by ` \| ` (e.g., `UPI \| Wallet`) |
| 30 | `payment_statuses_all` | `string` | Sorted distinct statuses joined by ` \| ` |
| 31 | `delivery_count` | `int` | Number of delivery records for `order_id` (`0` if unmatched) |
| 32 | `order_line_count` | `int` | Total number of order-lines sharing this `order_id` (1–3) |
| 33 | `customer_matched` | `boolean` | `true` iff `customer_id` matched `customers_clean` |
| 34 | `product_matched` | `boolean` | `true` iff `product_id` matched `products_clean` |
| 35 | `payment_matched` | `boolean` | `true` iff `order_id` matched `payments_clean` |
| 36 | `delivery_matched` | `boolean` | `true` iff `order_id` matched `deliveries_clean` |
| 37 | `has_multiple_payments` | `boolean` | `true` iff `payment_count > 1` |
| 38 | `has_multiple_deliveries` | `boolean` | `true` iff `delivery_count > 1` |
| 39 | `integration_timestamp` | `timestamp` | UTC execution timestamp of Member 2 pipeline |

---

## 4. Join Strategy, Validation Counts & Grain Decisions

| Join | Key | Join Type | Left In | Right In | Right Joined | Output | Delta | Inner Match | Left Unmatched | Right Unmatched | Status |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `orders_customers` | `customer_id` | `LEFT JOIN (broadcast)` | 105,150 | 10,000 | 10,000 | 105,150 | 0 | 105,075 | 75 | 0 | **PASS** |
| `orders_products` | `product_id` | `LEFT JOIN (broadcast)` | 105,150 | 500 | 500 | 105,150 | 0 | 105,075 | 75 | 0 | **PASS** |
| `orders_payments` | `order_id` | `LEFT JOIN (pre-agg 1:1)` | 105,150 | 88,673 | 87,393 | 105,150 | 0 | 102,152 | 2,998 | 120 | **PASS** |
| `orders_deliveries` | `order_id` | `LEFT JOIN (latest 1:1)` | 105,150 | 85,468 | 85,468 | 105,150 | 0 | 99,951 | 5,199 | 90 | **PASS** |

### Why Pre-Aggregation Prevented Major Revenue Corruption

- **Safe Integrated Join (`integrated_orders`):** `105,150` rows | Gross = `1,629,830,483.93` | Discount = `116,774,477.52` | **Net Revenue = `1,513,056,006.41`** (`diff = 0.00`).
- **Naive Direct `orders LEFT JOIN payments`:** `106,642` rows (**+1,492** duplicate rows) | Net Revenue = `1,534,351,615.85` (**+21,295,609.44** revenue overstatement avoided!).

### Exception & Multi-Record Summary

| Exception / Category | Record Count | Distinct Keys / Orders | Preserved Location |
|---|---:|---:|---|
| Unmatched customers | 75 | 75 `customer_id` / 75 orders | `outputs/integration/unmatched_customers/` |
| Unmatched products | 75 | 75 `product_id` / 75 orders | `outputs/integration/unmatched_products/` |
| Orders without payments | 2,998 lines | 2,561 distinct `order_id` | `integrated_orders/` (`payment_matched = false`) |
| Unmatched payments | 120 | 120 `order_id` (`181,832.53`) | `outputs/integration/unmatched_payments/` |
| Orders without deliveries | 5,199 lines | 4,456 distinct `order_id` | `integrated_orders/` (`delivery_matched = false`) |
| Unmatched deliveries | 90 | 90 `order_id` | `outputs/integration/unmatched_deliveries/` |
| Multiple payment orders | 2,560 rows | 1,280 distinct `order_id` (all `SUCCESS` split) | `outputs/integration/multiple_payment_orders/` |
| Multiple delivery orders | 0 rows | 0 distinct `order_id` | `outputs/integration/multiple_delivery_orders/` |

### Payment Status Distribution (`payments_clean` = 88,673 rows, `1,472,385,529.86`)

| `payment_status` | Rows | Distinct Orders | Total Amount | Matched to Orders | Unmatched |
|---|---:|---:|---:|---:|---:|
| `SUCCESS` | 77,519 | 76,239 | `1,285,854,127.91` | 77,399 | 120 |
| `PENDING` | 4,354 | 4,354 | `73,482,499.93` | 4,354 | 0 |
| `FAILED` | 4,240 | 4,240 | `70,754,564.09` | 4,240 | 0 |
| `REFUNDED` | 2,560 | 2,560 | `42,294,337.93` | 2,560 | 0 |

---

## 5. Known Limitations & Critical Guidance for Member 3

1. **Order-line revenue vs. order-level payment totals (READ CAREFULLY):**
   - `quantity * unit_price - discount` IS strictly additive across all `105,150` rows (exact net revenue = `1,513,056,006.41`).
   - `payment_amount` and `payment_success_amount` are **order-level aggregates** attached to every line of a multi-line order (`order_line_count > 1`: 12,619 multi-line orders). **Do NOT run `sum(payment_amount)` directly on `integrated_orders`.** For cash-flow/payment totals, either deduplicate first (`df.dropDuplicates(["order_id"])`) or read `data/clean/payments_clean/`.
2. **NULL dimension fields on unmatched keys:** 75 rows have NULL customer attributes (`customer_matched = false`) and 75 rows have NULL product attributes (`product_matched = false`). Filter explicitly when computing segment/category rankings (or group NULLs into `"Unknown"` explicitly).
3. **Payment status semantics:** Remember `integrated_orders` includes `PENDING`, `FAILED`, `REFUNDED`, and unpaid orders (`payment_matched = false`). Decide explicitly whether net revenue KPIs should include all placed orders or only `payment_status == 'SUCCESS'`.
4. **Multiple delivery records in current batch:** This dataset contains `0` orders with multiple delivery records, so `multiple_delivery_orders/` is validly empty with full schema. The deduplication & preservation logic IS implemented and verified via synthetic fixtures in `tests/test_member2_integration.py` (`test_04_deliveries_multiple_resolution_and_unmatched`).
5. **Re-run safety:** All outputs are written using `.mode("overwrite")` and Spark UTC session settings.

---

## 6. How Member 3 Loads the Integrated Dataset

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("QuickCart-Member3-Analytics")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.ansi.enabled", "false")
    .getOrCreate()
)

df = spark.read.parquet("outputs/integration/integrated_orders")
print(f"Loaded integrated_orders: {df.count():,} rows, {len(df.columns)} cols")
df.printSchema()

# 1. Exact line-level net revenue (NO duplication!)
line_df = df.withColumn("line_gross", F.col("quantity") * F.col("unit_price")) \
            .withColumn("line_net_revenue", F.col("quantity") * F.col("unit_price") - F.col("discount"))

# 2. Example: Revenue by category (filter matched products explicitly)
category_rev = (
    line_df.filter(F.col("product_matched"))
    .groupBy("category")
    .agg(F.round(F.sum("line_net_revenue"), 2).alias("net_revenue"))
    .orderBy(F.desc("net_revenue"))
)
category_rev.show(truncate=False)

# 3. Example: Safe order-level payment total (deduplicate to order_id grain first!)
order_payments_df = df.select("order_id", "payment_status", "payment_amount", "payment_success_amount") \
                      .dropDuplicates(["order_id"]) \
                      .filter(F.col("payment_amount").isNotNull())
order_payments_df.groupBy("payment_status").agg(
    F.count("*").alias("orders"),
    F.round(F.sum("payment_amount"), 2).alias("total_payment_amount"),
).show()

# 4. Inspect preserved exceptions when needed
multi_pay_df = spark.read.parquet("outputs/integration/multiple_payment_orders")
unmatched_cust_df = spark.read.parquet("outputs/integration/unmatched_customers")
unmatched_prod_df = spark.read.parquet("outputs/integration/unmatched_products")
unmatched_pay_df = spark.read.parquet("outputs/integration/unmatched_payments")
unmatched_del_df = spark.read.parquet("outputs/integration/unmatched_deliveries")
```

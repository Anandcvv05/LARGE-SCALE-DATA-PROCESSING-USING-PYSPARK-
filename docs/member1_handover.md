# Member 1 → Member 2 Handover Document

**Project:** QuickCart – Large-Scale Data Processing Using PySpark (Day 05 Hackathon)  
**From:** Member 1 – Data Ingestion and Data Quality Engineer (Missions 1 & 2)  
**To:** Member 2 – Multi-Source Integration Engineer (Mission 3)  
**Pipeline Entrypoint:** `src/member1_ingestion.py`  
**Last Verified Run (UTC):** `2026-12-25 03:06:01 UTC` (`reconciliation_status = PASS`, Parquet read-back verified)

---

## 1. Input Datasets Processed

All five source CSV files were read from `data/raw/` using explicit lossless staging schemas (`StringType` + `_corrupt_record` in `PERMISSIVE` mode) and validated into strictly typed Parquet outputs.

| Input Dataset | Source Path | Source Rows | Business Key (Dedup) | Required Non-Null Keys |
|---|---|---:|---|---|
| `orders.csv` | `data/raw/orders.csv` | 106,800 | `(order_id, product_id)` | `order_id`, `customer_id`, `product_id` |
| `customers.csv` | `data/raw/customers.csv` | 10,140 | `customer_id` | `customer_id` |
| `products.csv` | `data/raw/products.csv` | 531 | `product_id` | `product_id` |
| `payments.csv` | `data/raw/payments.csv` | 89,703 | `payment_id` | `payment_id`, `order_id` |
| `deliveries.csv` | `data/raw/deliveries.csv` | 86,268 | `delivery_id` | `delivery_id`, `order_id` |
| **Total** | | **293,442** | | |

---

## 2. Output Dataset Locations & Record Counts

### Clean Datasets (Parquet — Ready for Member 2 Integration)

| Dataset | Output Folder | Format | Part Files | Accepted Records | Rejected Records | Reconciliation Diff |
|---|---|---|---:|---:|---:|---:|
| Orders | `data/clean/orders_clean/` | Parquet | 4 | **105,150** | 1,650 | 0 (`PASS`) |
| Customers | `data/clean/customers_clean/` | Parquet | 1 | **10,000** | 140 | 0 (`PASS`) |
| Products | `data/clean/products_clean/` | Parquet | 1 | **500** | 31 | 0 (`PASS`) |
| Payments | `data/clean/payments_clean/` | Parquet | 4 | **88,673** | 1,030 | 0 (`PASS`) |
| Deliveries | `data/clean/deliveries_clean/` | Parquet | 4 | **85,468** | 800 | 0 (`PASS`) |
| **Total** | | | | **289,791** | **3,651** | **0 (`PASS`)** |

### Rejected / Quarantine Datasets (Parquet — Investigation & Audit)

| Dataset | Output Folder | Rejected Records | Extra Audit Columns |
|---|---|---:|---|
| Orders | `data/rejected/orders_rejected/` | 1,650 | `business_key`, `quality_issue`, `rejection_reason`, `all_issues`, `ingestion_timestamp` |
| Customers | `data/rejected/customers_rejected/` | 140 | same |
| Products | `data/rejected/products_rejected/` | 31 | same |
| Payments | `data/rejected/payments_rejected/` | 1,030 | same |
| Deliveries | `data/rejected/deliveries_rejected/` | 800 | same |

All rejected outputs preserve the **exact original raw string values** (e.g., `"2025-02-30"`, `"CarrierPigeon"`, `"1.5"`, `"-499.00"`) so root-cause investigation never loses malformed source values.

### Summary Reports (CSV)

- `reports/member1_data_quality_report.csv` — Primary (mutually exclusive) and informational any-occurrence issue counts per dataset and issue type.
- `reports/member1_reconciliation_report.csv` — Source, accepted, rejected, primary issue breakdown, `sum_primary_issues`, `reconciliation_diff`, and `reconciliation_status` per dataset plus `TOTAL`.
- `reports/member1_execution.log` — Timestamped run log.

---

## 3. Clean Output Schemas (Columns & Data Types)

### `orders_clean` (`data/clean/orders_clean/`)
| Column | Data Type | Nullable | Notes |
|---|---|---|---|
| `order_id` | `string` | `false` | Trimmed order identifier |
| `order_date` | `date` | `false` | Parsed ISO/regional format under `CORRECTED` policy |
| `customer_id` | `string` | `false` | Trimmed foreign key to `customers_clean` |
| `product_id` | `string` | `false` | Trimmed foreign key to `products_clean` |
| `quantity` | `int` | `false` | Strictly positive integer (`> 0`) |
| `unit_price` | `double` | `false` | Strictly positive (`> 0`) |
| `discount` | `double` | `false` | `0 <= discount <= quantity * unit_price` |
| `channel` | `string` | `false` | Standardised: `Website`, `Mobile App`, `In-Store` |
| `city` | `string` | `false` | Standardised canonical city name |
| `ingestion_timestamp` | `timestamp` | `false` | UTC pipeline run timestamp |

### `customers_clean` (`data/clean/customers_clean/`)
| Column | Data Type | Nullable | Notes |
|---|---|---|---|
| `customer_id` | `string` | `false` | Unique primary business key |
| `customer_name` | `string` | `false` | Trimmed, non-blank |
| `email` | `string` | `false` | Trimmed & lowercased, non-blank |
| `city` | `string` | `false` | Standardised canonical city name |
| `customer_segment` | `string` | `false` | Standardised: `Regular`, `Premium`, `VIP`, `New`, `Corporate` |
| `registration_date` | `date` | `false` | Valid calendar date (`2010-01-01` to `2030-12-31`) |
| `ingestion_timestamp` | `timestamp` | `false` | UTC pipeline run timestamp |

### `products_clean` (`data/clean/products_clean/`)
| Column | Data Type | Nullable | Notes |
|---|---|---|---|
| `product_id` | `string` | `false` | Unique primary business key |
| `product_name` | `string` | `false` | Trimmed, non-blank |
| `category` | `string` | `false` | Standardised: `Electronics`, `Fashion`, `Home & Kitchen`, `Beauty`, `Sports`, `Grocery`, `Books`, `Toys` |
| `brand` | `string` | `false` | Trimmed, non-blank |
| `list_price` | `double` | `false` | Strictly positive (`> 0`) |
| `active_flag` | `boolean` | `false` | Normalised from `Y/YES/TRUE/1` → `true`, `N/NO/FALSE/0` → `false` |
| `ingestion_timestamp` | `timestamp` | `false` | UTC pipeline run timestamp |

### `payments_clean` (`data/clean/payments_clean/`)
| Column | Data Type | Nullable | Notes |
|---|---|---|---|
| `payment_id` | `string` | `false` | Unique primary business key |
| `order_id` | `string` | `false` | Foreign key to `orders_clean` (may be 1:N for split/retry payments) |
| `payment_date` | `date` | `false` | Valid calendar date |
| `payment_method` | `string` | `false` | Standardised: `UPI`, `Credit Card`, `Debit Card`, `Net Banking`, `Cash on Delivery`, `Wallet` |
| `payment_amount` | `double` | `false` | Strictly positive (`> 0`) |
| `payment_status` | `string` | `false` | Standardised: `SUCCESS`, `FAILED`, `PENDING`, `REFUNDED` |
| `ingestion_timestamp` | `timestamp` | `false` | UTC pipeline run timestamp |

### `deliveries_clean` (`data/clean/deliveries_clean/`)
| Column | Data Type | Nullable | Notes |
|---|---|---|---|
| `delivery_id` | `string` | `false` | Unique primary business key |
| `order_id` | `string` | `false` | Foreign key to `orders_clean` |
| `dispatch_date` | `date` | `false` | Valid calendar date |
| `delivery_date` | `date` | `true` | Nullable for non-`DELIVERED` statuses (`IN_TRANSIT`, `DISPATCHED`, `CANCELLED`, `FAILED`); guaranteed `>= dispatch_date` when present |
| `delivery_status` | `string` | `false` | Standardised: `DELIVERED`, `IN_TRANSIT`, `DISPATCHED`, `CANCELLED`, `RETURNED`, `FAILED` |
| `courier_partner` | `string` | `false` | Trimmed, non-blank |
| `ingestion_timestamp` | `timestamp` | `false` | UTC pipeline run timestamp |

---

## 4. Validation Rules Applied

1. **Required business keys:** All key columns must be non-null and non-blank after trimming (`order_id`, `customer_id`, `product_id`, `payment_id`, `delivery_id`, and `order_id` on payments/deliveries).
2. **Numeric rules:**
   - `orders.quantity`: strict integer regex `^[+-]?\d+$` (decimals like `1.5` rejected) and `> 0`.
   - `orders.unit_price`, `products.list_price`, `payments.payment_amount`: strict finite numeric regex and `> 0`.
   - `orders.discount`: `>= 0` and `<= quantity * unit_price`.
3. **Date rules (`spark.sql.legacy.timeParserPolicy=CORRECTED`, UTC):**
   - Supported input formats: `yyyy-MM-dd`, `yyyy/MM/dd`, `dd-MM-yyyy`, `dd/MM/yyyy`.
   - Rejects impossible dates (e.g., `2025-02-30`, `2025-13-45`) and out-of-range dates outside `[2010-01-01, 2030-12-31]`.
   - `deliveries`: rejects blank `delivery_date` when `delivery_status == 'DELIVERED'` and rejects `delivery_date < dispatch_date`.
4. **Duplicate detection (never blindly dropped):**
   - Deterministic `Window.partitionBy(*business_keys).orderBy(has_row_error ASC, sha2_row_hash ASC)`.
   - Valid records are prioritized over row-error records sharing the same business key.
   - First row kept in `clean`; subsequent rows routed to `rejected` with `quality_issue = 'duplicate_record'`.
5. **Category / domain standardisation & validation:**
   - Case/whitespace/synonym normalisation (e.g., `"bangalore"` → `"Bengaluru"`, `"web"` → `"Website"`, `"elec"` → `"Electronics"`, `"cod"` → `"Cash on Delivery"`).
   - Unrecognised or blank category/status values quarantined as `unexpected_category` with original raw value preserved.
6. **Zero double-counting policy:**
   - Each rejected row receives exactly one primary `quality_issue` based on priority:
     `corrupt_record > missing_business_key > invalid_numeric > invalid_date > unexpected_category > null_required_field > duplicate_record`.
   - All co-occurring errors are concatenated in `rejection_reason` (semicolon-separated) and listed in `all_issues` (comma-separated).

---

## 5. Key Assumptions & Integration Notes for Member 2

1. **No cross-table filtering was done in Member 1:** Intentionally preserved syntactically valid orphan keys so **Member 2 (Mission 3)** can detect and report them during multi-source joins:
   - Some `orders_clean` rows reference `customer_id` / `product_id` absent from `customers_clean` / `products_clean` (e.g., `CUST-99xxxx`, `PROD-99xxx`).
   - Some `orders_clean` rows have **no matching** payment or delivery record.
   - Some `payments_clean` (`ORD-999xxxx`) and `deliveries_clean` (`ORD-888xxxx`) rows have **no matching** order.
2. **Multiple payments per `order_id`:** `payments_clean` deduplicates by `payment_id`, **not** `order_id`. Split payments (e.g., partial UPI + Wallet) share the same `order_id` and are preserved. **Aggregate payments by `order_id` before joining to order-lines** to avoid row multiplication (T03/T07)!
3. **Order-line grain:** `orders_clean` is at **`(order_id, product_id)`** grain (1 to 3 lines per order). Note that `payments_clean` and `deliveries_clean` are at `order_id` grain. Joining order-lines directly to unaggregated payments/deliveries will multiply revenue across lines of the same order.
4. **Broadcast join candidates:** `customers_clean` (10,000 rows) and `products_clean` (500 rows) are stored as single Parquet files and are ideal candidates for `F.broadcast(...)` in Mission 3/7.
5. **Re-run safety:** All outputs are written with `.mode("overwrite")`; rerunning Member 1 never appends duplicate rows.
6. **Note on `ingestion_timestamp`:** All five clean tables carry `ingestion_timestamp`. Select or alias it explicitly when joining to avoid ambiguous column names.

---

## 6. How Member 2 Loads the Cleaned Datasets

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("QuickCart-Member2-Integration")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

orders_df     = spark.read.parquet("data/clean/orders_clean")
customers_df  = spark.read.parquet("data/clean/customers_clean")
products_df   = spark.read.parquet("data/clean/products_clean")
payments_df   = spark.read.parquet("data/clean/payments_clean")
deliveries_df = spark.read.parquet("data/clean/deliveries_clean")

# Quick sanity check
for name, df in [
    ("orders", orders_df),
    ("customers", customers_df),
    ("products", products_df),
    ("payments", payments_df),
    ("deliveries", deliveries_df),
]:
    print(f"{name}: {df.count():,} rows")
    df.printSchema()
```

To inspect quarantined records for audit/reconciliation reporting:

```python
orders_rejected = spark.read.parquet("data/rejected/orders_rejected")
orders_rejected.groupBy("quality_issue").count().orderBy(F.desc("count")).show()
```

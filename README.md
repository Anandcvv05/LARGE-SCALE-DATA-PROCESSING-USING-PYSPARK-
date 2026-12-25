# QuickCart – Large-Scale Data Processing Using PySpark

**Day 05 Real-Time Model Hackathon**  
End-to-end scalable PySpark data engineering pipeline replacing legacy single-node Pandas processing for QuickCart's multi-channel e-commerce datasets (`orders`, `customers`, `products`, `payments`, and `deliveries`).

---

## Team Ownership & Progress

| Member | Name | Role | Assigned Missions | Status | Handover Doc |
|---|---|---|---|---|---|
| **Member 1** | Lokeshwar | Data Ingestion & Data Quality Engineer | Missions 1 & 2 | **Completed** (`main`) | [docs/member1_handover.md](docs/member1_handover.md) |
| **Member 2** | Jabi | Data Integration Engineer | Mission 3 | **Completed** (`main`) | [docs/member2_handover.md](docs/member2_handover.md) |
| **Member 3** | Tanya | Data Transformation & Analytics Engineer | Missions 4 & 5 | **Completed** (`member3-analytics-transformations`) | [docs/member3_handover.md](docs/member3_handover.md) |
| **Member 4** | Anand | Performance, Storage & Pipeline Engineer | Missions 6, 7, 8 & 9 | Next (Final integration) | — |

---

## End-to-End Pipeline Architecture (Members 1–3)

```mermaid
flowchart LR
    subgraph M1["Member 1: Ingestion & DQ (Missions 1–2)"]
        RAW["5 Raw CSVs<br/>293,442 rows"] --> ING["src/member1_ingestion.py<br/>Schema + DQ + Dedup"]
        ING --> CLEAN["data/clean/*_clean/<br/>289,791 rows (Parquet)"]
        ING --> REJ["data/rejected/*_rejected/<br/>3,651 rows (Parquet)"]
    end

    subgraph M2["Member 2: Multi-Source Integration (Mission 3)"]
        CLEAN --> INT["src/member2_integration.py<br/>Broadcast + 1:1 Pre-Agg Joins"]
        INT --> MASTER["outputs/integration/integrated_orders/<br/>105,150 rows x 39 cols"]
        INT --> EXC["6 Exception Parquet Folders<br/>Unmatched & Multi-Record"]
    end

    subgraph M3["Member 3: Analytics & Windows (Missions 4–5)"]
        MASTER --> ANA["src/member3_analytics.py<br/>KPIs, Aggregations & Windows"]
        ANA --> OUT["outputs/analytics/<br/>13 Curated Parquet Datasets"]
        ANA --> REP["reports/member3_*.csv<br/>12/12 Reconciliation PASS"]
    end
```

---

## Repository Structure

```text
LARGE-SCALE-DATA-PROCESSING-USING-PYSPARK-/
├── data/
│   ├── raw/                                  # Synthetic CSV inputs (gitignored; seed=42)
│   ├── clean/                                # Member 1 validated Parquet datasets (gitignored)
│   └── rejected/                             # Member 1 quarantined rows + rejection_reason
├── outputs/
│   ├── integration/                          # Member 2 Parquet outputs (5.48 MB)
│   │   ├── integrated_orders/                # 105,150 rows × 39 cols (order-line grain)
│   │   ├── unmatched_customers/              #      75 rows
│   │   ├── unmatched_products/               #      75 rows
│   │   ├── unmatched_payments/               #     120 rows
│   │   ├── unmatched_deliveries/             #      90 rows
│   │   ├── multiple_payment_orders/          #   2,560 rows (1,280 split orders)
│   │   └── multiple_delivery_orders/         #       0 rows (schema preserved)
│   └── analytics/                            # Member 3 Parquet outputs (9.70 MB, 13 folders)
│       ├── order_line_sales/                 # 105,150 rows (gross, discount, net_sales)
│       ├── daily_revenue/                    #     700 rows
│       ├── monthly_revenue/                  #      24 rows (incl. MoM growth %)
│       ├── category_revenue/                 #       9 rows (8 categories + Unknown)
│       ├── channel_revenue/                  #       3 rows
│       ├── customer_lifetime_spend/          #  10,075 rows
│       ├── repeat_customers/                 #   9,984 rows (total_orders > 1)
│       ├── delivery_duration/                #  89,834 rows (order_id grain)
│       ├── delivery_duration_summary/        #      37 rows
│       ├── top_10_products_by_category/      #      80 rows (Window ranked)
│       ├── top_10_customers_by_city/         #     100 rows (Window ranked)
│       ├── customer_latest_order/            #  10,075 rows (Window row_number)
│       └── running_daily_revenue/            #     700 rows (Window cumulative + lag)
├── src/
│   ├── __init__.py
│   ├── generate_sample_data.py               # Reproducible synthetic data generator (seed=42)
│   ├── member1_ingestion.py                  # Member 1 pipeline (Missions 1 & 2)
│   ├── member2_integration.py                # Member 2 pipeline (Mission 3)
│   └── member3_analytics.py                  # Member 3 pipeline (Missions 4 & 5)
├── tests/
│   ├── test_member1_ingestion.py             # Member 1 test suite
│   ├── test_member2_integration.py           # Member 2 test suite (7/7 OK)
│   └── test_member3_analytics.py             # Member 3 test suite (4/4 OK)
├── reports/
│   ├── member1_*.csv & member1_execution.log
│   ├── member2_*.csv & member2_execution.log
│   ├── member3_*.csv (10 CSV summaries & reconciliation)
│   └── member3_execution.log
├── docs/
│   ├── member1_handover.md                   # Member 1 → Member 2 contract
│   ├── member2_handover.md                   # Member 2 → Member 3 contract
│   ├── member3_handover.md                   # Member 3 → Member 4 contract
│   └── screenshots/                          # Execution evidence screenshots (M1 & M2)
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Environment Setup & Quick Start

Tested on:
- **OS:** Windows 11 (requires `HADOOP_HOME` with `winutils.exe` and `hadoop.dll` for local Parquet writes)
- **Python:** `3.11`
- **Java:** OpenJDK Temurin `17.0.20`
- **PySpark:** `3.5.9` (`requirements.txt`: `pyspark==3.5.9`, `numpy>=1.24.0`)

```bash
pip install -r requirements.txt
```

### Run Pipelines & Tests (Members 1 → 3)

```bash
# 1. Generate synthetic source CSVs (Member 1)
python src/generate_sample_data.py

# 2. Member 1 — Ingestion & Data Quality
python src/member1_ingestion.py
python tests/test_member1_ingestion.py

# 3. Member 2 — Multi-Source Data Integration
python src/member2_integration.py \
  --clean-dir data/clean \
  --output-dir outputs/integration \
  --reports-dir reports
python tests/test_member2_integration.py

# 4. Member 3 — Business Analytics & Window Functions
python src/member3_analytics.py \
  --input-dir outputs/integration/integrated_orders \
  --output-dir outputs/analytics \
  --reports-dir reports
python tests/test_member3_analytics.py
```

---

## Member 1 — Data Ingestion & Data Quality (Missions 1 & 2)

**Owner:** Lokeshwar | **Pipeline:** [member1_ingestion.py](file:///e:/HCL5/src/member1_ingestion.py) | **Handover:** [docs/member1_handover.md](docs/member1_handover.md)

### Highlights
- **Two explicit schema layers** (`define_raw_schemas()` staging as `StringType` + `_corrupt_record` in `PERMISSIVE` mode, and `define_schemas()` enforcing strict typed Parquet contracts) to avoid extra inference scans, prevent silent type drift, and preserve malformed strings verbatim in `rejected/`.
- **Single primary `quality_issue` per rejected row** (no double-counting) so `accepted_records + rejected_records == source_records`, while preserving all co-occurring reasons in `rejection_reason`.
- **Deterministic deduplication** using `row_number()` ordered by `(has_row_error ASC, sha2_row_hash ASC)`.

### Verified Ingestion & Reconciliation Summary

| Dataset | Source | Accepted | Rejected | Missing Key | Bad Numeric | Bad Date | Bad Category | Null Field | Duplicate | Diff | Status |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `orders` | 106,800 | 105,150 | 1,650 | 250 | 500 | 300 | 200 | 0 | 400 | 0 | **PASS** |
| `customers` | 10,140 | 10,000 | 140 | 25 | 0 | 30 | 25 | 20 | 40 | 0 | **PASS** |
| `products` | 531 | 500 | 31 | 5 | 6 | 0 | 12 | 0 | 8 | 0 | **PASS** |
| `payments` | 89,703 | 88,673 | 1,030 | 250 | 200 | 180 | 150 | 0 | 250 | 0 | **PASS** |
| `deliveries` | 86,268 | 85,468 | 800 | 200 | 0 | 280 | 60 | 60 | 200 | 0 | **PASS** |
| **TOTAL** | **293,442** | **289,791** | **3,651** | **730** | **706** | **790** | **447** | **80** | **898** | **0** | **PASS** |

---

## Member 2 — Multi-Source Data Integration (Mission 3)

**Owner:** Jabi | **Pipeline:** [member2_integration.py](file:///e:/HCL5/src/member2_integration.py) | **Tests:** `7/7 OK` | **Handover:** [docs/member2_handover.md](docs/member2_handover.md)

### Highlights
- Integrated all five cleaned Parquet datasets at **`(order_id, product_id)`** order-line grain (**105,150 rows**, **39 columns**).
- Broadcast `LEFT JOIN`s for `customers` (`~10K`) and `products` (`~500`), excluding `customers.city` to preserve shipping city without collision.
- **Pre-aggregated `payments` to 1:1 per `order_id`** and **deduplicated `deliveries` deterministically to latest 1:1 per `order_id`** before joining — preventing **+1,492** duplicate rows and **+21,295,609.44** inflated revenue from naive 1:N joins.
- Cross-checked every join with `INNER JOIN` and `LEFT ANTI JOIN` and preserved every unmatched/multi-record dataset in `outputs/integration/`.

### Join Validation Summary

| Join | Key | Join Type | Left In | Right In | Output | Delta | Inner Match | Unmatched L | Unmatched R | Status |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| `orders_customers` | `customer_id` | `LEFT JOIN (broadcast)` | 105,150 | 10,000 | 105,150 | 0 | 105,075 | 75 | 0 | **PASS** |
| `orders_products` | `product_id` | `LEFT JOIN (broadcast)` | 105,150 | 500 | 105,150 | 0 | 105,075 | 75 | 0 | **PASS** |
| `orders_payments` | `order_id` | `LEFT JOIN (pre-agg 1:1)` | 105,150 | 88,673 | 105,150 | 0 | 102,152 | 2,998 | 120 | **PASS** |
| `orders_deliveries` | `order_id` | `LEFT JOIN (latest 1:1)` | 105,150 | 85,468 | 105,150 | 0 | 99,951 | 5,199 | 90 | **PASS** |

- **Revenue reconciliation (before vs. after joins):** `1,513,056,006.41` vs. `1,513,056,006.41` (`diff = 0.00`, **PASS**)
- **Multiple payment orders preserved:** `1,280` distinct orders (`2,560` rows in `outputs/integration/multiple_payment_orders/`)

---

## Member 3 — Data Transformation & Analytics (Missions 4 & 5)

**Owner:** Tanya | **Pipeline:** [member3_analytics.py](file:///e:/HCL5/src/member3_analytics.py) | **Tests:** [test_member3_analytics.py](file:///e:/HCL5/tests/test_member3_analytics.py) (`4/4 OK`) | **Handover:** [docs/member3_handover.md](docs/member3_handover.md)

### Mission 4 — Core KPIs & Business Metrics

Line-level revenue metrics are computed strictly at `(order_id, product_id)` grain (order-level `payment_amount` is intentionally **never** summed across order-lines):
- `gross_amount = round(quantity * unit_price, 2)` → **`1,629,830,483.93`**
- `discount_amount = round(discount, 2)` → **`116,774,477.52`**
- `net_sales = round(gross_amount - discount_amount, 2)` → **`1,513,056,006.41`**
- `order_month = date_format(order_date, 'yyyy-MM')` (24 months: `2025-01` to `2026-12`; peak month `2025-10` with **`71,270,547.96`** net sales, `4.71%` share; `2026-12` is a partial month with 132 orders)
- `delivery_duration_days = datediff(delivery_date, dispatch_date)` (computed strictly at `order_id` grain for `DELIVERED` orders to avoid multi-line skew)

#### Category-Wise Revenue (`reports/member3_category_revenue.csv`)

| Category | Matched | Orders | Lines | Units | Gross Amount | Discount | Net Sales | AOV | Share % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Electronics` | Yes | 14,787 | 15,100 | 36,072 | 974,745,702.83 | 69,934,073.31 | **904,811,629.52** | 61,189.67 | **59.80%** |
| `Sports` | Yes | 15,156 | 15,538 | 37,030 | 217,992,389.93 | 15,618,404.62 | 202,373,985.31 | 13,352.73 | 13.38% |
| `Home & Kitchen` | Yes | 8,136 | 8,244 | 19,697 | 152,663,313.28 | 10,808,839.90 | 141,854,473.38 | 17,435.41 | 9.38% |
| `Fashion` | Yes | 11,772 | 12,009 | 28,485 | 88,242,142.94 | 6,308,338.31 | 81,933,804.63 | 6,960.06 | 5.42% |
| `Toys` | Yes | 13,980 | 14,302 | 33,796 | 87,092,389.74 | 6,316,077.47 | 80,776,312.27 | 5,777.99 | 5.34% |
| `Beauty` | Yes | 13,391 | 13,713 | 32,720 | 56,216,652.63 | 4,032,150.91 | 52,184,501.72 | 3,896.98 | 3.45% |
| `Books` | Yes | 10,991 | 11,209 | 26,443 | 26,935,482.52 | 1,900,840.18 | 25,034,642.34 | 2,277.74 | 1.65% |
| `Grocery` | Yes | 14,627 | 14,960 | 35,623 | 25,762,939.71 | 1,855,752.82 | 23,907,186.89 | 1,634.46 | 1.58% |
| `Unknown` | No | 75 | 75 | 75 | 179,470.35 | 0.00 | 179,470.35 | 2,392.94 | 0.01% |

> Including the `Unknown` bucket for Member 2's 75 unmatched `product_id` lines ensures `SUM(category_revenue.net_sales)` equals total `net_sales` (`diff = 0.00`).

#### Channel-Wise Revenue (`reports/member3_channel_revenue.csv`)

| Channel | Orders | Lines | Units | Gross Amount | Discount | Net Sales | AOV | Share % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `Website` | 43,164 | 50,512 | 119,859 | 780,808,717.06 | 56,162,814.78 | **724,645,902.28** | 16,788.20 | **47.89%** |
| `Mobile App` | 39,493 | 46,233 | 110,054 | 717,260,331.91 | 51,205,288.38 | 666,055,043.53 | 16,865.14 | 44.02% |
| `In-Store` | 7,177 | 8,405 | 20,028 | 131,761,434.96 | 9,406,374.36 | 122,355,060.60 | 17,048.22 | 8.09% |

#### Customer Lifetime Spend & Repeat Customers (`reports/member3_repeat_customer_summary.csv`)

| Customer Tier | Customers | Customer % | Total Orders | Total Net Sales | Revenue % | Avg Lifetime Spend |
|---|---:|---:|---:|---:|---:|---:|
| **Repeat** (`total_orders > 1`) | **9,984** | **99.10%** | 89,743 | **1,512,614,646.41** | **99.97%** | 151,503.87 |
| **One-Time** (`total_orders = 1`) | 91 | 0.90% | 91 | 441,360.00 | 0.03% | 4,850.11 |

#### Delivery Duration Summary — `DELIVERED` Orders (`reports/member3_delivery_duration_summary.csv`)

| Courier Partner | Delivered Orders | Avg Delivery Days | Min | Max | Avg Order-to-Delivery Days |
|---|---:|---:|---:|---:|---:|
| `Ecom Express` | 11,548 | 4.01 | 1 | 7 | 5.00 |
| `BlueDart` | 11,471 | 3.98 | 1 | 7 | 4.98 |
| `XpressBees` | 11,399 | 3.98 | 1 | 7 | 4.99 |
| `Delhivery` | 11,365 | 4.02 | 1 | 7 | 5.02 |
| `Shadowfax` | 11,350 | 4.02 | 1 | 7 | 5.02 |
| `DTDC` | 11,234 | 4.02 | 1 | 7 | 5.01 |

*(All 37 `(courier_partner, delivery_status)` rows—including `4,456` orders with `NO_DELIVERY_RECORD` and non-delivered statuses—are saved in `outputs/analytics/delivery_duration_summary/`.)*

### Mission 5 — PySpark Window Functions

| Analytical Output | Window Specification | Output Rows | Example / Highlight |
|---|---|---:|---|
| `top_10_products_by_category` | `partitionBy("category").orderBy(net_sales DESC, total_units DESC, product_id ASC)` (`row_number`, `dense_rank`) | 80 | Beauty #1: `PROD-00434` (`1,759,223.82`, 596 units) |
| `top_10_customers_by_city` | `partitionBy("city").orderBy(net_sales DESC, total_orders DESC, customer_id ASC)` (`row_number`, `dense_rank`) | 100 | Bengaluru #1: `CUST-000279` (`738,496.47`, 11 orders) |
| `customer_latest_order` | `partitionBy("customer_id").orderBy(order_date DESC, order_id DESC)` (`row_number == 1`) | 10,075 | Exactly 1 latest order per distinct customer |
| `running_daily_revenue` | `orderBy("order_date").rowsBetween(unboundedPreceding, currentRow)` + `lag(net_sales, 1)` | 700 | Day 1: `1,671,203.64` → Day 700: **`1,513,056,006.41`** |

*(Unmatched `product_id` and `customer_id` rows are explicitly excluded from product/city rankings so `NULL` keys never appear as fake top entities.)*

### Reconciliation & Parquet Read-Back Verification (`reports/member3_reconciliation_report.csv`)

Verified run (`2026-12-25 04:50:32 UTC`, runtime `52s`, `PySpark 3.5.9`, `local[4]`):

| Check Name | Expected | Actual | Diff | Status |
|---|---:|---:|---:|---|
| `row_count_preserved` | 105,150.00 | 105,150.00 | 0.00 | **PASS** |
| `gross_amount_reconciled` | 1,629,830,483.93 | 1,629,830,483.93 | 0.00 | **PASS** |
| `discount_amount_reconciled` | 116,774,477.52 | 116,774,477.52 | 0.00 | **PASS** |
| `net_sales_reconciled` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `daily_revenue_reconciled` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `monthly_revenue_reconciled` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `category_revenue_reconciled` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `channel_revenue_reconciled` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `customer_ltv_reconciled` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `running_daily_revenue_final` | 1,513,056,006.41 | 1,513,056,006.41 | 0.00 | **PASS** |
| `customer_latest_order_count` | 10,075.00 | 10,075.00 | 0.00 | **PASS** |
| `delivery_duration_order_grain` | 89,834.00 | 89,834.00 | 0.00 | **PASS** |

All **13/13** Parquet folders in `outputs/analytics/` passed read-back row-count verification and overwrite idempotency tests.

### Member 3 Handover for Member 4
- **Partitioning ready:** `outputs/analytics/order_line_sales/` already contains `order_month` (`yyyy-MM`) and `category` columns for partitioned Parquet benchmarking.
- **Execution plan inspection (`explain()`):** Unpartitioned global windows run only on tiny pre-aggregated frames (`3–700` rows); Member 4 can inspect `explain()` plans and benchmark caching/partitioning/shuffle tuning across the full pipeline.
- **Full contract & notes:** See [docs/member3_handover.md](docs/member3_handover.md).

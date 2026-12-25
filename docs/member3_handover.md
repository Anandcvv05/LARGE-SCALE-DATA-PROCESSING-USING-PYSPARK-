# Member 3 → Member 4 Handover Document

**Project:** QuickCart – Large-Scale Data Processing Using PySpark (Day 05 Hackathon)  
**From:** Member 3 – Data Transformation & Analytics Engineer (Tanya) — Missions 4 & 5  
**To:** Member 4 – Performance, Storage & Pipeline Engineer (Anand) — Missions 6, 7, 8 & 9  
**Pipeline Entrypoint:** `src/member3_analytics.py`  
**Unit & Integration Tests:** `tests/test_member3_analytics.py` (`4/4 OK`)  
**Last Verified Run (UTC):** `2026-12-25 04:50:32 UTC` (`reconciliation=PASS`, `12/12` checks with `diff = 0.00`, Parquet read-back verified)

---

## 1. Input Consumed (from Member 2)

- **Path:** `outputs/integration/integrated_orders/`
- **Grain:** 1 row per order-line `(order_id, product_id)` — **105,150 rows**, **39 columns**
- **Note:** Line-level metrics (`quantity * unit_price`, `discount`) are strictly additive across all 105,150 rows. Order-level `payment_amount` is intentionally **not** summed across order-lines.

---

## 2. Missions Completed

### Mission 4 — Business Transformations & Revenue Analytics
- Calculated line-level `gross_amount`, `discount_amount`, `net_sales`, `order_month` (`yyyy-MM`), and `delivery_duration_days`.
- Generated **daily revenue** (`daily_revenue`, 700 days) and **monthly revenue** (`monthly_revenue`, 24 months with revenue share and MoM growth).
- Generated **category-wise revenue** (`category_revenue`, 8 standardized categories + explicit `Unknown` bucket for 75 unmatched product lines so totals reconcile to `0.00`).
- Generated **channel-wise revenue** (`channel_revenue`: Website, Mobile App, In-Store).
- Calculated **customer lifetime spend** (`customer_lifetime_spend`, 10,075 distinct customers) and identified **repeat customers** (`repeat_customers`, 9,984 customers with `total_orders > 1`).
- Calculated **delivery duration** strictly at `order_id` grain (`delivery_duration`, 89,834 orders) plus courier/status summary (`delivery_duration_summary`).

### Mission 5 — PySpark Window Functions
- **Top 10 products within each category** (`top_10_products_by_category`, 80 rows — `row_number()` + `dense_rank()` over `partitionBy("category")`, matched products only).
- **Top 10 customers within each city** (`top_10_customers_by_city`, 100 rows — `row_number()` + `dense_rank()` over `partitionBy("city")`, matched customers only).
- **Each customer's latest order** (`customer_latest_order`, 10,075 rows — `row_number()` over `partitionBy("customer_id").orderBy(order_date DESC, order_id DESC)`).
- **Running daily revenue** (`running_daily_revenue`, 700 rows — cumulative `rowsBetween(unboundedPreceding, currentRow)` + `lag()` day-over-day change).

---

## 3. Verified Output Locations

### Curated Parquet Outputs (`outputs/analytics/`)

| Output Folder | Rows | Grain | Description |
|---|---:|---|---|
| `order_line_sales/` | 105,150 | `(order_id, product_id)` | Integrated lines enriched with `gross_amount`, `discount_amount`, `net_sales`, `order_month`, `delivery_duration_days` |
| `daily_revenue/` | 700 | `order_date` | Daily orders, lines, units, gross, discount, net sales, AOV, discount rate |
| `monthly_revenue/` | 24 | `order_month` | Monthly KPIs with revenue share % and MoM growth % |
| `category_revenue/` | 9 | `category` | 8 categories + `Unknown` (75 unmatched lines) |
| `channel_revenue/` | 3 | `channel` | Website, Mobile App, In-Store revenue & share % |
| `customer_lifetime_spend/` | 10,075 | `customer_id` | Lifetime orders, units, spend, AOV, tenure, repeat flag |
| `repeat_customers/` | 9,984 | `customer_id` | Filtered subset where `total_orders > 1` |
| `delivery_duration/` | 89,834 | `order_id` | Order-level dispatch-to-delivery & order-to-delivery days |
| `delivery_duration_summary/` | 37 | `(courier_partner, delivery_status)` | Avg/min/max delivery days & order counts |
| `top_10_products_by_category/` | 80 | `(category, product_id)` | Window-ranked top 10 products per category |
| `top_10_customers_by_city/` | 100 | `(city, customer_id)` | Window-ranked top 10 customers per city |
| `customer_latest_order/` | 10,075 | `customer_id` | Most recent order per customer |
| `running_daily_revenue/` | 700 | `order_date` | Cumulative gross/discount/net sales, running orders, DoD change % |

### CSV Summary Reports & Logs (`reports/`)
- `reports/member3_daily_revenue.csv`
- `reports/member3_monthly_revenue.csv`
- `reports/member3_category_revenue.csv`
- `reports/member3_channel_revenue.csv`
- `reports/member3_repeat_customer_summary.csv`
- `reports/member3_delivery_duration_summary.csv`
- `reports/member3_top_10_products_by_category.csv`
- `reports/member3_top_10_customers_by_city.csv`
- `reports/member3_running_daily_revenue.csv`
- `reports/member3_reconciliation_report.csv` (`12/12 PASS`, all `diff = 0.00`)
- `reports/member3_execution.log`

---

## 4. Key Verified Business Metrics

- **Total Gross Amount:** `1,629,830,483.93`
- **Total Discount Amount:** `116,774,477.52`
- **Total Net Sales:** `1,513,056,006.41` (matches Member 2 exactly, `diff = 0.00`)
- **Top Category:** `Electronics` — `904,811,629.52` (`59.80%` share)
- **Channel Split:** `Website` (`47.89%`), `Mobile App` (`44.02%`), `In-Store` (`8.09%`)
- **Repeat Customers:** `9,984 / 10,075` (`99.10%` of customers, `99.97%` of revenue)
- **Avg Delivery Duration (`DELIVERED`):** ~`3.98–4.02` days across all 6 courier partners (min `1`, max `7` days)

---

## 5. Notes for Member 4 (Optimization & Partitioning Opportunities)

1. **Partitioning candidate:** `outputs/analytics/order_line_sales/` already includes `order_month` (`yyyy-MM`) and `category`, ready for partitioned Parquet storage.
2. **Unpartitioned Window note:** `running_daily_revenue`, `monthly_revenue`, `category_revenue`, and `channel_revenue` use unpartitioned global windows on tiny pre-aggregated frames (`3–700` rows). Spark logs `WARN WindowExec: No Partition Defined`, which is safe at this aggregated scale, and Member 4 can inspect `explain()` plans and benchmark caching/shuffle tuning on `order_line_sales`.
3. **Re-run safety:** All Parquet writes use `.mode("overwrite")` under UTC session settings.

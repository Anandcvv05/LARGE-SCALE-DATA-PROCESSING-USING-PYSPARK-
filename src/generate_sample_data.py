"""Synthetic dataset generator for QuickCart Day 05 PySpark Hackathon (Member 1).

Generates five realistic CSV datasets with at least 100,000 order-line records and
controlled, realistic data-quality anomalies so Mission 1 (ingestion) and Mission 2
(cleansing) can be thoroughly exercised and reconciled:

- data/raw/orders.csv      (~105,000 rows; 100,000+ clean-candidate order lines + anomalies)
- data/raw/customers.csv   (~10,200 rows; master data + anomalies)
- data/raw/products.csv    (~525 rows; master data + anomalies)
- data/raw/payments.csv    (~102,500 rows; includes split payments, unmatched & anomalies)
- data/raw/deliveries.csv  (~98,500 rows; includes missing/unmatched & bad date anomalies)

Note: Uses deterministic seed (42) so reruns reproduce identical source data.
"""

from __future__ import annotations

import argparse
import csv
import os
import random
from datetime import date, timedelta
from pathlib import Path

import numpy as np

DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"

CITIES = [
    ("Bengaluru", 0.24),
    ("Mumbai", 0.19),
    ("New Delhi", 0.14),
    ("Hyderabad", 0.11),
    ("Chennai", 0.09),
    ("Pune", 0.08),
    ("Kolkata", 0.06),
    ("Ahmedabad", 0.04),
    ("Jaipur", 0.03),
    ("Kochi", 0.02),
]

CITY_SYNONYMS = {
    "Bengaluru": ["Bengaluru", "bangalore", "BENGALURU", "  Bengaluru  "],
    "New Delhi": ["New Delhi", "delhi", "new delhi"],
    "Mumbai": ["Mumbai", "mumbai", "MUMBAI"],
}

CHANNELS = [
    ("Website", 0.48),
    ("Mobile App", 0.44),
    ("In-Store", 0.08),
]
CHANNEL_VARIANTS = {
    "Website": ["Website", "web", "WEB", "website"],
    "Mobile App": ["Mobile App", "mobile", "app", "mobile_app"],
    "In-Store": ["In-Store", "store", "retail"],
}

CATEGORIES = [
    "Electronics",
    "Fashion",
    "Home & Kitchen",
    "Beauty",
    "Sports",
    "Grocery",
    "Books",
    "Toys",
]
CATEGORY_BRANDS = {
    "Electronics": ["VoltEdge", "SonicWave", "AeroTech", "PixelCore", "NovaCharge"],
    "Fashion": ["UrbanLoom", "ThreadCraft", "VerveWear", "CottonBay", "StrideCo"],
    "Home & Kitchen": ["CasaPure", "ChefNest", "HearthLine", "BrewMate", "OakLiving"],
    "Beauty": ["GlowAura", "PurePetal", "DermaLeaf", "VelvetMist", "LumaSkin"],
    "Sports": ["PeakFit", "TrailPulse", "IronCore", "SprintLab", "FlexZone"],
    "Grocery": ["FreshCart", "NatureGrain", "DailyHarvest", "PureSpice", "GreenRoast"],
    "Books": ["PageTurner", "QuillPress", "ScholarHouse", "StoryCraft", "MindSpark"],
    "Toys": ["PlayForge", "BrightBlock", "WonderKid", "FunSphere", "MiniBuilder"],
}
CATEGORY_PRICE_RANGE = {
    "Electronics": (1499.0, 54999.0),
    "Fashion": (399.0, 5999.0),
    "Home & Kitchen": (499.0, 14999.0),
    "Beauty": (199.0, 3499.0),
    "Sports": (499.0, 12999.0),
    "Grocery": (49.0, 1499.0),
    "Books": (149.0, 1999.0),
    "Toys": (249.0, 4999.0),
}

SEGMENTS = [("Regular", 0.55), ("Premium", 0.22), ("New", 0.13), ("VIP", 0.06), ("Corporate", 0.04)]
PAYMENT_METHODS = [
    ("UPI", 0.42),
    ("Credit Card", 0.24),
    ("Debit Card", 0.15),
    ("Cash on Delivery", 0.10),
    ("Net Banking", 0.05),
    ("Wallet", 0.04),
]
PAYMENT_STATUSES = [("SUCCESS", 0.87), ("PENDING", 0.05), ("FAILED", 0.05), ("REFUNDED", 0.03)]
DELIVERY_STATUSES = [
    ("DELIVERED", 0.80),
    ("IN_TRANSIT", 0.08),
    ("DISPATCHED", 0.05),
    ("CANCELLED", 0.03),
    ("RETURNED", 0.02),
    ("FAILED", 0.02),
]
COURIERS = ["BlueDart", "Delhivery", "XpressBees", "Ecom Express", "Shadowfax", "DTDC"]

FIRST_NAMES = [
    "Aarav", "Ananya", "Vikram", "Priya", "Rohan", "Sneha", "Arjun", "Kavya",
    "Karthik", "Meera", "Siddharth", "Divya", "Nikhil", "Pooja", "Rahul", "Isha",
    "Aditya", "Neha", "Varun", "Shruti", "Manish", "Ritu", "Deepak", "Nandini",
]
LAST_NAMES = [
    "Sharma", "Verma", "Reddy", "Nair", "Patel", "Iyer", "Gupta", "Singh",
    "Kulkarni", "Rao", "Menon", "Das", "Joshi", "Mehta", "Banerjee", "Pillai",
]

BAD_DATES = ["2025-13-45", "not-a-date", "2025-02-30", "99/99/2025", "2025/00/12", ""]


def _weighted_choice(rng: random.Random, items: list[tuple[str, float]]) -> str:
    r = rng.random()
    acc = 0.0
    for val, w in items:
        acc += w
        if r <= acc:
            return val
    return items[-1][0]


def _format_variant_date(rng: random.Random, d: date) -> str:
    r = rng.random()
    if r < 0.88:
        return d.strftime("%Y-%m-%d")
    if r < 0.94:
        return d.strftime("%d-%m-%Y")
    if r < 0.98:
        return d.strftime("%d/%m/%Y")
    return d.strftime("%Y/%m/%d")


def generate_customers(
    output_dir: Path, n_customers: int, rng: random.Random
) -> tuple[list[str], dict[str, str]]:
    path = output_dir / "customers.csv"
    customer_ids: list[str] = []
    customer_city: dict[str, str] = {}
    start_date = date(2022, 1, 1)

    rows: list[list[str]] = []
    for i in range(1, n_customers + 1):
        cid = f"CUST-{i:06d}"
        fname = rng.choice(FIRST_NAMES)
        lname = rng.choice(LAST_NAMES)
        city = _weighted_choice(rng, CITIES)
        city_out = rng.choice(CITY_SYNONYMS.get(city, [city])) if rng.random() < 0.12 else city
        segment = _weighted_choice(rng, SEGMENTS)
        if rng.random() < 0.10:
            segment = segment.lower()
        reg_date = start_date + timedelta(days=rng.randint(0, 1400))
        email = f"{fname.lower()}.{lname.lower()}{i}@quickcart-demo.in"
        rows.append([cid, f"{fname} {lname}", email, city_out, segment, _format_variant_date(rng, reg_date)])
        customer_ids.append(cid)
        customer_city[cid] = city

    # Inject controlled anomalies into customers.csv
    # 1. Duplicate customer_id rows
    for src in rows[:40]:
        dup = list(src)
        dup[3] = rng.choice([c for c, _ in CITIES])
        rows.append(dup)
    # 2. Missing customer_id
    for j in range(25):
        rows.append(["", f"Missing Key User {j}", f"missing{j}@example.com", "Mumbai", "Regular", "2024-06-15"])
    # 3. Malformed registration_date
    for j in range(30):
        idx = n_customers + 100 + j
        rows.append([f"CUST-{idx:06d}", f"Bad Date User {j}", f"baddate{j}@example.com", "Bengaluru", "New", BAD_DATES[j % len(BAD_DATES)]])
    # 4. Unexpected segment values
    bad_segs = ["UnknownTier", "PlatinumPlus", "LEGACY_X", ""]
    for j in range(25):
        idx = n_customers + 200 + j
        rows.append([f"CUST-{idx:06d}", f"Bad Seg User {j}", f"badseg{j}@example.com", "Pune", bad_segs[j % len(bad_segs)], "2024-08-20"])
    # 5. Missing required fields (name / email / city)
    for j in range(20):
        idx = n_customers + 300 + j
        rows.append([
            f"CUST-{idx:06d}",
            "" if j % 3 == 0 else f"NullField User {j}",
            "" if j % 3 == 1 else f"nf{j}@example.com",
            "" if j % 3 == 2 else "Chennai",
            "Regular",
            "2024-09-10",
        ])

    rng.shuffle(rows)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["customer_id", "customer_name", "email", "city", "customer_segment", "registration_date"])
        w.writerows(rows)

    print(f"Generated {path.name}: {len(rows):,} rows")
    return customer_ids, customer_city


def generate_products(
    output_dir: Path, n_products: int, rng: random.Random
) -> tuple[list[str], dict[str, float]]:
    path = output_dir / "products.csv"
    product_ids: list[str] = []
    product_price: dict[str, float] = {}

    rows: list[list[str]] = []
    cat_synonyms = {
        "Electronics": ["Electronics", "electronics", "elec"],
        "Fashion": ["Fashion", "fashion", "apparel", "clothing"],
        "Home & Kitchen": ["Home & Kitchen", "home and kitchen", "home"],
    }
    active_variants = ["Y", "YES", "true", "1", "N", "NO", "false", "0"]

    for i in range(1, n_products + 1):
        pid = f"PROD-{i:05d}"
        cat = rng.choice(CATEGORIES)
        brand = rng.choice(CATEGORY_BRANDS[cat])
        lo, hi = CATEGORY_PRICE_RANGE[cat]
        price = round(rng.uniform(lo, hi), 2)
        cat_out = rng.choice(cat_synonyms.get(cat, [cat])) if rng.random() < 0.15 else cat
        active = rng.choice(active_variants[:4]) if rng.random() < 0.90 else rng.choice(active_variants[4:])
        pname = f"{brand} {cat.split()[0]} Item {i}"
        rows.append([pid, pname, cat_out, brand, f"{price:.2f}", active])
        product_ids.append(pid)
        product_price[pid] = price

    # Inject controlled anomalies into products.csv
    for src in rows[:8]:
        rows.append(list(src))
    for j in range(5):
        rows.append(["", f"Missing PID Product {j}", "Electronics", "VoltEdge", "1299.00", "Y"])
    for j in range(6):
        idx = n_products + 50 + j
        bad_prices = ["-150.00", "0", "free", "N/A", ""]
        rows.append([f"PROD-{idx:05d}", f"Bad Price Product {j}", "Books", "QuillPress", bad_prices[j % len(bad_prices)], "Y"])
    for j in range(8):
        idx = n_products + 100 + j
        bad_cats = ["AutoParts", "Crypto", "MISC_UNKNOWN", ""]
        rows.append([f"PROD-{idx:05d}", f"Bad Cat Product {j}", bad_cats[j % len(bad_cats)], "BrandX", "599.00", "Y"])
    for j in range(4):
        idx = n_products + 150 + j
        rows.append([f"PROD-{idx:05d}", f"Bad Flag Product {j}", "Toys", "PlayForge", "399.00", "MAYBE"])

    rng.shuffle(rows)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["product_id", "product_name", "category", "brand", "list_price", "active_flag"])
        w.writerows(rows)

    print(f"Generated {path.name}: {len(rows):,} rows")
    return product_ids, product_price


def generate_orders_payments_deliveries(
    output_dir: Path,
    n_order_lines: int,
    customer_ids: list[str],
    customer_city: dict[str, str],
    product_ids: list[str],
    product_price: dict[str, float],
    rng: random.Random,
    np_rng: np.random.Generator,
) -> None:
    orders_path = output_dir / "orders.csv"
    payments_path = output_dir / "payments.csv"
    deliveries_path = output_dir / "deliveries.csv"

    start_date = date(2025, 1, 1)
    n_days = 700  # ~2025-01-01 to 2026-12-01

    order_rows: list[list[str]] = []
    payment_rows: list[list[str]] = []
    delivery_rows: list[list[str]] = []

    valid_order_records: list[tuple[str, date, float]] = []  # (order_id, order_date, net_amount)
    pay_counter = 1
    del_counter = 1
    order_seq = 1
    current_order_id = f"ORD-{order_seq:07d}"
    used_prods_in_order: set[str] = set()
    lines_left_in_order = 1

    # Generate valid base order-lines (~95% unique orders, ~5% multi-line orders)
    for i in range(n_order_lines):
        if i == 0 or lines_left_in_order <= 0:
            order_seq += 1
            current_order_id = f"ORD-{order_seq:07d}"
            used_prods_in_order = set()
            lines_left_in_order = rng.choices([1, 2, 3], weights=[0.86, 0.11, 0.03])[0]
            cid = rng.choice(customer_ids)
            odate = start_date + timedelta(days=int(np_rng.integers(0, n_days)))
            city = customer_city[cid]
            channel = _weighted_choice(rng, CHANNELS)
            order_net_total = 0.0

        # Pick a product not yet in this order so valid base lines have unique (order_id, product_id)
        pid = rng.choice(product_ids)
        while pid in used_prods_in_order:
            pid = rng.choice(product_ids)
        used_prods_in_order.add(pid)

        base_price = product_price[pid]
        unit_price = round(base_price * rng.uniform(0.92, 1.04), 2)
        qty = int(np_rng.choice([1, 1, 1, 2, 2, 3, 4, 5]))
        gross = round(qty * unit_price, 2)
        disc_rate = 0.0 if rng.random() < 0.35 else rng.uniform(0.02, 0.20)
        discount = round(gross * disc_rate, 2)
        order_net_total += round(gross - discount, 2)

        channel_out = rng.choice(CHANNEL_VARIANTS[channel]) if rng.random() < 0.10 else channel
        city_out = rng.choice(CITY_SYNONYMS.get(city, [city])) if rng.random() < 0.08 else city

        order_rows.append([
            current_order_id,
            _format_variant_date(rng, odate),
            cid,
            pid,
            str(qty),
            f"{unit_price:.2f}",
            f"{discount:.2f}",
            channel_out,
            city_out,
        ])

        lines_left_in_order -= 1
        if lines_left_in_order == 0 or i == n_order_lines - 1:
            valid_order_records.append((current_order_id, odate, round(max(order_net_total, 1.0), 2)))

    # Inject a few orders referencing missing customer_id/product_id (valid syntax for Member 2 join checks!)
    for j in range(150):
        order_seq += 1
        oid = f"ORD-{order_seq:07d}"
        odate = start_date + timedelta(days=rng.randint(0, n_days - 1))
        cid = f"CUST-99{j:04d}" if j % 2 == 0 else rng.choice(customer_ids)
        pid = f"PROD-99{j:03d}" if j % 2 == 1 else rng.choice(product_ids)
        unit_price = round(rng.uniform(250, 5000), 2)
        order_rows.append([oid, odate.strftime("%Y-%m-%d"), cid, pid, "1", f"{unit_price:.2f}", "0.00", "Website", "Bengaluru"])
        valid_order_records.append((oid, odate, unit_price))

    # --- Inject controlled DQ anomalies into orders.csv ---
    base_snapshot = list(order_rows[:500])
    # 1. Duplicate order-line business keys (order_id, product_id)
    for src in base_snapshot[:400]:
        order_rows.append(list(src))

    # 2. Missing required business keys (order_id / customer_id / product_id)
    for j in range(250):
        row = list(order_rows[j])
        if j % 3 == 0:
            row[0] = ""
        elif j % 3 == 1:
            row[2] = ""
        else:
            row[3] = ""
        order_rows.append(row)

    # 3. Invalid numeric values (qty <= 0 / decimal / text; unit_price <= 0 / text; discount < 0 / > gross)
    bad_qtys = ["0", "-2", "1.5", "two", ""]
    bad_prices = ["0", "-499.00", "abc", "N/A", ""]
    for j in range(500):
        order_seq += 1
        oid = f"ORD-{order_seq:07d}"
        cid = rng.choice(customer_ids)
        pid = rng.choice(product_ids)
        if j < 180:
            qty_s, price_s, disc_s = bad_qtys[j % len(bad_qtys)], "999.00", "0.00"
        elif j < 340:
            qty_s, price_s, disc_s = "2", bad_prices[j % len(bad_prices)], "0.00"
        elif j < 420:
            qty_s, price_s, disc_s = "2", "500.00", "-25.00"
        else:
            qty_s, price_s, disc_s = "1", "500.00", "750.00"  # discount > gross
        order_rows.append([oid, "2025-07-15", cid, pid, qty_s, price_s, disc_s, "Website", "Mumbai"])

    # 4. Malformed dates
    for j in range(300):
        order_seq += 1
        oid = f"ORD-{order_seq:07d}"
        order_rows.append([
            oid,
            BAD_DATES[j % len(BAD_DATES)],
            rng.choice(customer_ids),
            rng.choice(product_ids),
            "1",
            "799.00",
            "0.00",
            "Mobile App",
            "Hyderabad",
        ])

    # 5. Unexpected channel / missing city
    bad_channels = ["Kiosk", "SocialDM", "FaxOrder", ""]
    for j in range(200):
        order_seq += 1
        oid = f"ORD-{order_seq:07d}"
        order_rows.append([
            oid,
            "2025-08-20",
            rng.choice(customer_ids),
            rng.choice(product_ids),
            "1",
            "1299.00",
            "50.00",
            bad_channels[j % len(bad_channels)],
            "" if j % 5 == 0 else "New Delhi",
        ])

    # --- Build payments.csv (approx 1 per valid order, some missing, some split payments, plus unmatched) ---
    for oid, odate, net_amt in valid_order_records:
        roll = rng.random()
        if roll < 0.03:
            # Intentionally missing payment for Member 2 reconciliation
            continue
        pdate = odate + timedelta(days=rng.randint(0, 2))
        method = _weighted_choice(rng, PAYMENT_METHODS)
        status = _weighted_choice(rng, PAYMENT_STATUSES)

        if roll > 0.985 and net_amt >= 200.0:
            # Valid split payment (2 distinct payment_ids for the same order_id)
            part1 = round(net_amt * 0.6, 2)
            part2 = round(net_amt - part1, 2)
            payment_rows.append([f"PAY-{pay_counter:07d}", oid, _format_variant_date(rng, pdate), method, f"{part1:.2f}", "SUCCESS"])
            pay_counter += 1
            payment_rows.append([f"PAY-{pay_counter:07d}", oid, _format_variant_date(rng, pdate), "Wallet", f"{part2:.2f}", "SUCCESS"])
            pay_counter += 1
        else:
            if rng.random() < 0.08:
                method = method.lower()
            payment_rows.append([f"PAY-{pay_counter:07d}", oid, _format_variant_date(rng, pdate), method, f"{net_amt:.2f}", status])
            pay_counter += 1

    # Unmatched payment records (valid syntax, order_id absent from orders)
    for j in range(120):
        payment_rows.append([f"PAY-{pay_counter:07d}", f"ORD-999{j:04d}", "2025-10-10", "UPI", f"{rng.uniform(200, 3000):.2f}", "SUCCESS"])
        pay_counter += 1

    # Payments DQ anomalies
    for src in payment_rows[:250]:
        payment_rows.append(list(src))  # duplicate payment_id
    for j in range(150):
        payment_rows.append(["", f"ORD-{j+10:07d}", "2025-05-05", "UPI", "500.00", "SUCCESS"])
    for j in range(100):
        payment_rows.append([f"PAY-{pay_counter:07d}", "", "2025-05-05", "UPI", "500.00", "SUCCESS"])
        pay_counter += 1
    for j in range(200):
        bad_amt = ["-100.00", "0", "xyz", ""][j % 4]
        payment_rows.append([f"PAY-{pay_counter:07d}", f"ORD-{j+100:07d}", "2025-06-01", "Credit Card", bad_amt, "SUCCESS"])
        pay_counter += 1
    for j in range(180):
        payment_rows.append([f"PAY-{pay_counter:07d}", f"ORD-{j+300:07d}", BAD_DATES[j % len(BAD_DATES)], "Debit Card", "899.00", "SUCCESS"])
        pay_counter += 1
    for j in range(150):
        payment_rows.append([f"PAY-{pay_counter:07d}", f"ORD-{j+500:07d}", "2025-06-15", "Barter" if j % 2 == 0 else "UPI", "499.00", "UNKNOWN_STAT" if j % 2 == 1 else "SUCCESS"])
        pay_counter += 1

    # --- Build deliveries.csv ---
    for oid, odate, _ in valid_order_records:
        if rng.random() < 0.05:
            # Missing delivery for Member 2 reconciliation
            continue
        disp = odate + timedelta(days=rng.randint(0, 2))
        status = _weighted_choice(rng, DELIVERY_STATUSES)
        if status == "DELIVERED":
            deliv = disp + timedelta(days=rng.randint(1, 7))
            deliv_s = _format_variant_date(rng, deliv)
        elif status == "RETURNED":
            deliv = disp + timedelta(days=rng.randint(2, 10))
            deliv_s = _format_variant_date(rng, deliv)
        else:
            deliv_s = ""
        courier = rng.choice(COURIERS)
        delivery_rows.append([f"DEL-{del_counter:07d}", oid, _format_variant_date(rng, disp), deliv_s, status, courier])
        del_counter += 1

    # Unmatched delivery records
    for j in range(90):
        delivery_rows.append([f"DEL-{del_counter:07d}", f"ORD-888{j:04d}", "2025-09-01", "2025-09-04", "DELIVERED", rng.choice(COURIERS)])
        del_counter += 1

    # Deliveries DQ anomalies
    for src in delivery_rows[:200]:
        delivery_rows.append(list(src))  # duplicate delivery_id
    for j in range(120):
        delivery_rows.append(["", f"ORD-{j+10:07d}", "2025-05-05", "2025-05-08", "DELIVERED", "BlueDart"])
    for j in range(80):
        delivery_rows.append([f"DEL-{del_counter:07d}", "", "2025-05-05", "2025-05-08", "DELIVERED", "Delhivery"])
        del_counter += 1
    for j in range(160):
        delivery_rows.append([f"DEL-{del_counter:07d}", f"ORD-{j+200:07d}", BAD_DATES[j % len(BAD_DATES)], "2025-06-10", "DELIVERED", "DTDC"])
        del_counter += 1
    for j in range(120):
        # delivery_date earlier than dispatch_date
        delivery_rows.append([f"DEL-{del_counter:07d}", f"ORD-{j+400:07d}", "2025-06-20", "2025-06-15", "DELIVERED", "Shadowfax"])
        del_counter += 1
    for j in range(120):
        delivery_rows.append([f"DEL-{del_counter:07d}", f"ORD-{j+600:07d}", "2025-06-10", "2025-06-14", "LOST_IN_VOID" if j % 2 == 0 else "DELIVERED", "" if j % 2 == 1 else "XpressBees"])
        del_counter += 1

    # Add 2 malformed CSV lines (missing columns / extra junk) to orders.csv for corrupt-record testing
    # Wait: writing with csv.writer with wrong column count triggers _corrupt_record in PERMISSIVE mode
    # when column count mismatches. We handle them carefully in member1_ingestion.py.
    rng.shuffle(order_rows)
    rng.shuffle(payment_rows)
    rng.shuffle(delivery_rows)

    with open(orders_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "order_date", "customer_id", "product_id", "quantity", "unit_price", "discount", "channel", "city"])
        w.writerows(order_rows)

    with open(payments_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["payment_id", "order_id", "payment_date", "payment_method", "payment_amount", "payment_status"])
        w.writerows(payment_rows)

    with open(deliveries_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["delivery_id", "order_id", "dispatch_date", "delivery_date", "delivery_status", "courier_partner"])
        w.writerows(delivery_rows)

    print(f"Generated {orders_path.name}: {len(order_rows):,} rows")
    print(f"Generated {payments_path.name}: {len(payment_rows):,} rows")
    print(f"Generated {deliveries_path.name}: {len(delivery_rows):,} rows")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic QuickCart CSV datasets.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="Directory to write raw CSV files.")
    parser.add_argument("--orders", type=int, default=105000, help="Number of base valid order-line records (default: 105000).")
    parser.add_argument("--customers", type=int, default=10000, help="Number of base customers (default: 10000).")
    parser.add_argument("--products", type=int, default=500, help="Number of base products (default: 500).")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)
    rng = random.Random(args.seed)
    np_rng = np.random.default_rng(args.seed)

    customer_ids, customer_city = generate_customers(args.output_dir, args.customers, rng)
    product_ids, product_price = generate_products(args.output_dir, args.products, rng)
    generate_orders_payments_deliveries(
        args.output_dir,
        args.orders,
        customer_ids,
        customer_city,
        product_ids,
        product_price,
        rng,
        np_rng,
    )
    print(f"All datasets written to: {args.output_dir}")


if __name__ == "__main__":
    main()

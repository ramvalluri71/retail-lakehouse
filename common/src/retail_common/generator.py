"""Daily mock-data generator for the retail lakehouse project.

Design goals
------------
* Standard library only (plus boto3 when writing to s3://), so the same file
  runs on your laptop, in a Databricks job and in AWS Lambda.
* Deterministic: the same run_date always produces the same data, so a re-run
  is idempotent and you can rebuild any day.
* No state file: customer ids are derived from the day number, so day N can
  reference customers created on days 0..N without reading anything back.
* Realistic mess on purpose: duplicates, nulls, bad values, late-arriving
  orders and a schema change, so your pipeline has something to handle.

Output layout (one folder per entity per day):
    <base>/customers/ingest_date=YYYY-MM-DD/customers_YYYYMMDD.csv
    <base>/products/ingest_date=YYYY-MM-DD/products_YYYYMMDD.csv
    <base>/orders/ingest_date=YYYY-MM-DD/orders_YYYYMMDD.json   (NDJSON, nested items)
    <base>/payments/ingest_date=YYYY-MM-DD/payments_YYYYMMDD.csv
    <base>/_manifests/ingest_date=YYYY-MM-DD/manifest.json      (row counts, written last)

CLI:
    python -m retail_common.generator --date 2026-12-14 --out ./landing
    python -m retail_common.generator --backfill-days 7 --out s3://my-bucket/landing
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import random
from datetime import date, datetime, timedelta, timezone

# Day 0 of the simulation. Set RETAIL_START_DATE to the first day you generate and
# backfill from there, so every customer an update refers to already exists.
PROJECT_START = date.fromisoformat(os.environ.get("RETAIL_START_DATE", "2026-12-01"))
NEW_CUSTOMERS_PER_DAY = 40
CUSTOMER_UPDATES_PER_DAY = 10
ORDERS_PER_DAY = 300
PRODUCT_COUNT = 120
SCHEMA_DRIFT_DAY = 30          # from this day index on, orders carry "coupon_code"

DUPLICATE_RATE = 0.02
BAD_RECORD_RATE = 0.01
LATE_ORDER_RATE = 0.05

FIRST_NAMES = ["Ava", "Liam", "Noah", "Emma", "Olivia", "Mason", "Mia", "Ethan",
               "Sofia", "Lucas", "Aria", "Ravi", "Priya", "Chen", "Maya", "Omar"]
LAST_NAMES = ["Smith", "Patel", "Garcia", "Kim", "Nguyen", "Brown", "Lopez",
              "Reddy", "Wilson", "Khan", "Martin", "Lee", "Clark", "Shah"]
STATES = ["CA", "TX", "NY", "FL", "WA", "IL", "NJ", "GA", "NC", "AZ"]
CATEGORIES = ["electronics", "home", "grocery", "toys", "apparel", "sports", "beauty"]
PAYMENT_METHODS = ["card", "paypal", "apple_pay", "gift_card"]
ORDER_STATUSES = ["placed", "shipped", "delivered", "cancelled", "returned"]


# --------------------------------------------------------------------------- helpers
def _rng(*parts) -> random.Random:
    """A Random seeded from the given parts, stable across Python runs."""
    digest = hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()
    return random.Random(int(digest[:16], 16))


def day_index(run_date: date) -> int:
    idx = (run_date - PROJECT_START).days
    if idx < 0:
        raise ValueError(f"run_date must be on or after {PROJECT_START}")
    return idx


def customer_id(day: int, seq: int) -> str:
    return f"C{day:04d}{seq:03d}"


def _ts(d: date, rng: random.Random) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc) + timedelta(
        seconds=rng.randint(0, 86_399))


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# --------------------------------------------------------------------------- entities
def _customer_row(day: int, seq: int, version_date: date, rng: random.Random) -> dict:
    base = _rng("customer", day, seq)            # stable identity (name never changes)
    first, last = base.choice(FIRST_NAMES), base.choice(LAST_NAMES)
    return {
        "customer_id": customer_id(day, seq),
        "first_name": first,
        "last_name": last,
        "email": f"{first}.{last}{day}{seq}@example.com".upper()  # messy casing on purpose
        if rng.random() < 0.3 else f"{first}.{last}{day}{seq}@example.com",
        "phone": f"555-{rng.randint(100, 999)}-{rng.randint(1000, 9999)}",
        "city": rng.choice(["Austin", "Seattle", "Miami", "Denver", "Boston", "Phoenix"]),
        "state": rng.choice(STATES).lower() if rng.random() < 0.2 else rng.choice(STATES),
        "loyalty_tier": rng.choice(["bronze", "silver", "gold"]),
        "signup_date": (PROJECT_START + timedelta(days=day)).isoformat(),
        "updated_at": _iso(_ts(version_date, rng)),
    }


def generate_customers(run_date: date) -> list[dict]:
    day = day_index(run_date)
    rng = _rng("customers", run_date)
    rows = [_customer_row(day, s, run_date, rng) for s in range(NEW_CUSTOMERS_PER_DAY)]
    if day > 0:  # updates to existing customers -> drives SCD Type 2 in silver
        for _ in range(CUSTOMER_UPDATES_PER_DAY):
            rows.append(_customer_row(rng.randrange(day), rng.randrange(NEW_CUSTOMERS_PER_DAY),
                                      run_date, rng))
    return rows


def generate_products(run_date: date) -> list[dict]:
    """Full daily snapshot; a few prices move each day."""
    rows = []
    for p in range(PRODUCT_COUNT):
        base = _rng("product", p)
        price = round(base.uniform(3, 400), 2)
        drift = _rng("price", p, run_date)
        if drift.random() < 0.03:
            price = round(price * drift.uniform(0.8, 1.2), 2)
        rows.append({
            "product_id": f"P{p:04d}",
            "product_name": f"{base.choice(CATEGORIES).title()} Item {p}",
            "category": base.choice(CATEGORIES),
            "unit_price": price,
            "is_active": "true" if base.random() > 0.05 else "false",
            "snapshot_date": run_date.isoformat(),
        })
    return rows


def generate_orders_and_payments(run_date: date) -> tuple[list[dict], list[dict]]:
    day = day_index(run_date)
    rng = _rng("orders", run_date)
    orders, payments = [], []
    for n in range(ORDERS_PER_DAY):
        order_date = run_date
        if day >= 3 and rng.random() < LATE_ORDER_RATE:      # late-arriving data
            order_date = run_date - timedelta(days=rng.randint(1, 3))
        cust_day = rng.randint(0, day)
        items = []
        for line in range(rng.randint(1, 4)):
            pid = rng.randrange(PRODUCT_COUNT)
            items.append({
                "line_no": line + 1,
                "product_id": f"P{pid:04d}",
                "quantity": rng.randint(1, 5),
                "unit_price": round(_rng("product", pid).uniform(3, 400), 2),
            })
        order = {
            "order_id": f"O{run_date:%Y%m%d}{n:05d}",
            "customer_id": customer_id(cust_day, rng.randrange(NEW_CUSTOMERS_PER_DAY)),
            "order_ts": _iso(_ts(order_date, rng)),
            "status": rng.choices(ORDER_STATUSES, weights=[50, 25, 20, 3, 2])[0],
            "channel": rng.choice(["web", "mobile", "store"]),
            "items": items,
        }
        if day >= SCHEMA_DRIFT_DAY:                           # schema evolution
            order["coupon_code"] = rng.choice([None, None, "SAVE10", "FREESHIP"])

        # bad records the pipeline must quarantine
        if rng.random() < BAD_RECORD_RATE:
            problem = rng.choice(["null_customer", "negative_qty", "no_items"])
            if problem == "null_customer":
                order["customer_id"] = None
            elif problem == "negative_qty":
                order["items"][0]["quantity"] = -order["items"][0]["quantity"]
            else:
                order["items"] = []
        orders.append(order)

        total = round(sum(i["quantity"] * i["unit_price"] for i in order["items"]), 2)
        pay_ts = order["order_ts"]
        if rng.random() < BAD_RECORD_RATE:
            pay_ts = "13/45/2026 25:61"                       # unparseable timestamp
        payments.append({
            "payment_id": f"PAY{run_date:%Y%m%d}{n:05d}",
            "order_id": order["order_id"],
            "payment_method": rng.choice(PAYMENT_METHODS),
            "amount": total,
            "currency": "USD",
            "payment_ts": pay_ts,
            "payment_status": rng.choices(["captured", "failed", "refunded"], weights=[93, 5, 2])[0],
        })

    # duplicates: the same record delivered twice
    for collection in (orders, payments):
        dupes = [dict(r) for r in collection if rng.random() < DUPLICATE_RATE]
        collection.extend(dupes)
    return orders, payments


# --------------------------------------------------------------------------- writers
def _to_csv(rows: list[dict]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def _to_ndjson(rows: list[dict]) -> str:
    return "".join(json.dumps(r) + "\n" for r in rows)


def write_text(uri: str, text: str) -> None:
    """Write to s3://bucket/key, or to a local / Databricks Volume path."""
    if uri.startswith("s3://"):
        import boto3  # available in Lambda and Glue; pip install boto3 locally
        bucket, key = uri[5:].split("/", 1)
        boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"))
    else:
        os.makedirs(os.path.dirname(uri), exist_ok=True)
        with open(uri, "w", encoding="utf-8") as fh:
            fh.write(text)


def generate_day(run_date: date, base_uri: str) -> dict:
    """Generate and write all files for one day. Returns the manifest."""
    base_uri = base_uri.rstrip("/")
    stamp, part = run_date.strftime("%Y%m%d"), f"ingest_date={run_date.isoformat()}"
    orders, payments = generate_orders_and_payments(run_date)
    datasets = {
        "customers": (generate_customers(run_date), "csv"),
        "products": (generate_products(run_date), "csv"),
        "orders": (orders, "json"),
        "payments": (payments, "csv"),
    }
    manifest = {"ingest_date": run_date.isoformat(), "generated_at": _iso(datetime.now(timezone.utc)),
                "files": {}}
    for name, (rows, fmt) in datasets.items():
        uri = f"{base_uri}/{name}/{part}/{name}_{stamp}.{fmt}"
        write_text(uri, _to_csv(rows) if fmt == "csv" else _to_ndjson(rows))
        manifest["files"][name] = {"uri": uri, "rows": len(rows)}
    # manifest last: its presence means "the day is complete"
    write_text(f"{base_uri}/_manifests/{part}/manifest.json", json.dumps(manifest, indent=2))
    return manifest


# --------------------------------------------------------------------------- entry points
def lambda_handler(event, context):  # AWS Lambda entry point
    base = os.environ["LANDING_URI"]                     # e.g. s3://bucket/landing
    run_date = date.fromisoformat(event["run_date"]) if event and event.get("run_date") \
        else datetime.now(timezone.utc).date()
    return generate_day(run_date, base)


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Generate daily mock retail files")
    parser.add_argument("--out", required=True, help="local dir, /Volumes/... path or s3://bucket/prefix")
    parser.add_argument("--date", help="YYYY-MM-DD (default: today UTC)")
    parser.add_argument("--backfill-days", type=int, default=0,
                        help="also generate this many days before --date")
    args = parser.parse_args(argv)
    end = date.fromisoformat(args.date) if args.date else datetime.now(timezone.utc).date()
    for offset in range(args.backfill_days, -1, -1):
        m = generate_day(end - timedelta(days=offset), args.out)
        print(m["ingest_date"], {k: v["rows"] for k, v in m["files"].items()})


if __name__ == "__main__":
    main()
    
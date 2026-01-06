from __future__ import annotations

import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

BASE = Path("data/raw")
BASE.mkdir(parents=True, exist_ok=True)

def write_csv(name: str, header: list[str], rows: list[list[str]]):
    with open(BASE / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)

def main(n_customers: int = 200, n_products: int = 50, n_orders: int = 500):
    customers = []
    for i in range(1, n_customers + 1):
        cid = f"C{i:04d}"
        customers.append([cid, f"Customer {i}", f"customer{i}@example.com", random.choice(["PT","ES","FR","DE"]), "2025-01-01 09:00:00"])

    products = []
    for i in range(1, n_products + 1):
        pid = f"P{i:04d}"
        products.append([pid, f"Product {i}", random.choice(["Apparel","Electronics","Home"]), random.choice(["Acme","BrandX","BrandY"]), f"{random.uniform(5,200):.2f}", "true"])

    orders = []
    items = []
    start = datetime(2025, 1, 1, 10, 0, 0)
    for i in range(1, n_orders + 1):
        oid = f"O{i:05d}"
        cid = random.choice(customers)[0]
        ts = start + timedelta(minutes=i * 10)
        status = random.choice(["CREATED","PAID","SHIPPED","DELIVERED"])
        orders.append([oid, cid, ts.strftime("%Y-%m-%d %H:%M:%S"), status, "EUR"])

        n_lines = random.randint(1, 4)
        for line_id in range(1, n_lines + 1):
            pid, _, _, _, price, _ = random.choice(products)
            qty = random.randint(1, 4)
            items.append([oid, line_id, pid, qty, price, "0", "23"])

    write_csv("customers", ["customer_id","full_name","email","country","created_at"], customers)
    write_csv("products", ["product_id","product_name","category","brand","unit_price","active"], products)
    write_csv("orders", ["order_id","customer_id","order_ts","order_status","currency"], orders)
    write_csv("order_items", ["order_id","line_id","product_id","quantity","unit_price","discount_pct","tax_pct"], items)

    print("Synthetic data generated in data/raw/")

if __name__ == "__main__":
    main()

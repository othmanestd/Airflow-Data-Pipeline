"""
Loads generated sales data into PostgreSQL for the Airflow pipeline.
Run after docker-compose up to seed the source database.
"""
import random
import uuid
import csv
from datetime import datetime, timedelta


STORES = [
    {"id": "ST001", "name": "Paris Centre", "region": "Europe"},
    {"id": "ST002", "name": "Casablanca Mall", "region": "Africa"},
    {"id": "ST003", "name": "London Oxford", "region": "Europe"},
    {"id": "ST004", "name": "Berlin Mitte", "region": "Europe"},
    {"id": "ST005", "name": "New York SoHo", "region": "Americas"},
]

PRODUCTS = [
    {"id": "SKU001", "name": "Running Shoes", "category": "Footwear", "price": 129.99},
    {"id": "SKU002", "name": "Sport Jacket", "category": "Apparel", "price": 89.99},
    {"id": "SKU003", "name": "Yoga Mat", "category": "Accessories", "price": 39.99},
    {"id": "SKU004", "name": "Water Bottle", "category": "Accessories", "price": 24.99},
    {"id": "SKU005", "name": "Training Shorts", "category": "Apparel", "price": 49.99},
]

CHANNELS = ["in_store", "online", "mobile_app"]
PAYMENTS = ["credit_card", "debit_card", "cash", "mobile_pay"]


def generate_insert_sql(n_days=30, daily_volume=200):
    """Generate SQL INSERT statements for seeding."""
    base = datetime(2024, 1, 1)
    rows = []
    for day in range(n_days):
        date = base + timedelta(days=day)
        for _ in range(daily_volume):
            store = random.choice(STORES)
            product = random.choice(PRODUCTS)
            qty = random.randint(1, 3)
            rows.append(
                f"('{uuid.uuid4()}', '{date.strftime('%Y-%m-%d')}', "
                f"'{random.randint(8,21):02d}:{random.randint(0,59):02d}:00', "
                f"'{store['id']}', '{store['name']}', '{store['region']}', "
                f"'{product['id']}', '{product['name']}', '{product['category']}', "
                f"{qty}, {product['price']}, {round(product['price'] * qty, 2)}, "
                f"'{random.choice(CHANNELS)}', '{random.choice(PAYMENTS)}', "
                f"'CUST{random.randint(1,500):06d}')"
            )
    return rows


if __name__ == "__main__":
    random.seed(42)
    rows = generate_insert_sql(30, 200)
    with open("sql/seed_data.sql", "w") as f:
        f.write("-- Auto-generated seed data\n")
        for i in range(0, len(rows), 100):
            batch = rows[i:i+100]
            f.write("INSERT INTO raw_sales (sale_id, sale_date, sale_time, store_id, store_name, region, product_id, product_name, category, quantity, unit_price, total_amount, channel, payment_method, customer_id) VALUES\n")
            f.write(",\n".join(batch))
            f.write(";\n\n")
    print(f"Generated {len(rows)} rows in sql/seed_data.sql")

    with open("data/sample/sales_sample.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["sale_id","sale_date","store_id","product_id","quantity","unit_price","total_amount","channel"])
        for row in rows[:500]:
            parts = row.strip("()").split(", ")
            writer.writerow([p.strip("'") for p in [parts[0], parts[1], parts[3], parts[6], parts[9], parts[10], parts[11], parts[12]]])
    print("Sample CSV saved to data/sample/sales_sample.csv")

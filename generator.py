import os
import random
from datetime import datetime, timedelta

import psycopg
from dotenv import load_dotenv

load_dotenv(override=True)


def required_env(name):
    return os.environ[name].strip()


DB_HOST = required_env("POSTGRES_HOST")
DB_PORT = int(required_env("POSTGRES_PORT"))
DB_NAME = required_env("POSTGRES_DB")
DB_USER = required_env("POSTGRES_USER")
DB_PASSWORD = required_env("POSTGRES_PASSWORD")

CUSTOMERS_COUNT = int(required_env("CUSTOMERS_COUNT"))
ORDERS_COUNT = int(required_env("ORDERS_COUNT"))
BATCH_SIZE = int(required_env("BATCH_SIZE"))

PRODUCT_DELETE_RATIO = 0.05
CUSTOMER_DELETE_RATIO = 0.03
ORDER_DELETE_RATIO = 0.02
ORDER_PRODUCT_DELETE_RATIO = 0.02

PRODUCT_CATALOG = [
    ("Laptop", "Computers", 89999.00),
    ("Mouse", "Accessories", 1499.00),
    ("Keyboard", "Accessories", 3999.00),
    ("Monitor", "Displays", 24999.00),
    ("Headphones", "Audio", 7999.00),
    ("Camera", "Photo", 45999.00),
    ("Microphone", "Audio", 6499.00),
    ("Tablet", "Mobile", 32999.00),
    ("Smartphone", "Mobile", 55999.00),
    ("Printer", "Office", 13999.00),
    ("SSD 1TB", "Storage", 9999.00),
    ("USB Hub", "Accessories", 2499.00),
    ("Webcam", "Video", 5499.00),
    ("Router", "Networking", 6999.00),
    ("Smart Watch", "Wearables", 18999.00),
]

STATUSES = ["pending", "completed", "shipped", "cancelled"]


def random_datetime():
    now = datetime.now()
    delta_days = random.randint(0, 365)
    delta_seconds = random.randint(0, 24 * 60 * 60)
    return now - timedelta(days=delta_days, seconds=delta_seconds)


def bounded_datetime(base_time, max_minutes):
    candidate = base_time + timedelta(minutes=random.randint(0, max_minutes))
    return min(candidate, datetime.now())


def maybe_deleted(created_at, ratio):
    if random.random() >= ratio:
        return None, bounded_datetime(created_at, 10000)

    deleted_at = bounded_datetime(created_at, 10000)
    return deleted_at, deleted_at


def generate_products(start_id):
    rows = []
    product_refs = []
    current_id = start_id
    has_deleted_product = False

    for name, category, price in PRODUCT_CATALOG:
        created_at = random_datetime()
        deleted_at, updated_at = maybe_deleted(created_at, PRODUCT_DELETE_RATIO)
        has_deleted_product = has_deleted_product or deleted_at is not None
        rows.append(
            (current_id, name, category, price, created_at, updated_at, deleted_at)
        )
        product_refs.append(
            {
                "id": current_id,
                "name": name,
                "category": category,
                "price": price,
            }
        )
        current_id += 1

    if rows and not has_deleted_product:
        first = rows[0]
        deleted_at = first[4] + timedelta(minutes=1)
        rows[0] = (first[0], first[1], first[2], first[3], first[4], deleted_at, deleted_at)

    return rows, product_refs


def generate_customers(start_id, count):
    rows = []
    customer_ids = []

    for customer_id in range(start_id, start_id + count):
        created_at = random_datetime()
        deleted_at, updated_at = maybe_deleted(created_at, CUSTOMER_DELETE_RATIO)
        rows.append(
            (
                customer_id,
                f"Customer {customer_id}",
                f"customer{customer_id}@example.com",
                created_at,
                updated_at,
                deleted_at,
            )
        )
        customer_ids.append(customer_id)

    return rows, customer_ids


def generate_orders(start_id, customer_ids, product_refs, count):
    order_rows = []
    order_product_rows = []

    for order_id in range(start_id, start_id + count):
        customer_id = random.choice(customer_ids)
        created_at = random_datetime()
        status = random.choice(STATUSES)

        chosen_products = random.sample(
            product_refs,
            random.randint(1, min(4, len(product_refs))),
        )

        active_total = 0.0
        line_rows = []

        for product in chosen_products:
            quantity = random.randint(1, 3)
            unit_price = round(product["price"] * random.uniform(0.8, 1.2), 2)
            line_created_at = created_at
            line_deleted_at, line_updated_at = maybe_deleted(
                line_created_at,
                ORDER_PRODUCT_DELETE_RATIO,
            )
            if line_deleted_at is None:
                active_total += quantity * unit_price
            line_rows.append(
                (
                    order_id,
                    product["id"],
                    quantity,
                    unit_price,
                    line_created_at,
                    line_updated_at,
                    line_deleted_at,
                )
            )

        order_deleted_at, order_updated_at = maybe_deleted(created_at, ORDER_DELETE_RATIO)
        amount = round(active_total if order_deleted_at is None else 0.0, 2)

        order_rows.append(
            (
                order_id,
                customer_id,
                amount,
                status,
                created_at,
                order_updated_at,
                order_deleted_at,
            )
        )
        order_product_rows.extend(line_rows)

    return order_rows, order_product_rows


def copy_rows(cur, table, columns, rows):
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)


def reset_sequence(cur, table):
    cur.execute(
        f"SELECT setval(pg_get_serial_sequence('{table}', 'id'), "
        f"COALESCE(MAX(id), 1), TRUE) FROM {table}"
    )


def main():
    conn = psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(id), 0) + 1 FROM products")
            next_product_id = cur.fetchone()[0]
            product_rows, product_refs = generate_products(next_product_id)
            copy_rows(
                cur,
                "products",
                ["id", "name", "category", "price", "created_at", "updated_at", "deleted_at"],
                product_rows,
            )
            conn.commit()

            cur.execute("SELECT COALESCE(MAX(id), 0) + 1 FROM customers")
            next_customer_id = cur.fetchone()[0]
            all_customer_ids = []

            for batch_start in range(next_customer_id, next_customer_id + CUSTOMERS_COUNT, BATCH_SIZE):
                batch_count = min(
                    BATCH_SIZE,
                    next_customer_id + CUSTOMERS_COUNT - batch_start,
                )
                customer_rows, customer_ids = generate_customers(batch_start, batch_count)
                copy_rows(
                    cur,
                    "customers",
                    ["id", "name", "email", "created_at", "updated_at", "deleted_at"],
                    customer_rows,
                )
                conn.commit()
                all_customer_ids.extend(customer_ids)

            cur.execute("SELECT COALESCE(MAX(id), 0) + 1 FROM orders")
            next_order_id = cur.fetchone()[0]
            inserted_orders = 0

            for batch_offset in range(0, ORDERS_COUNT, BATCH_SIZE):
                batch_count = min(BATCH_SIZE, ORDERS_COUNT - batch_offset)
                order_rows, order_product_rows = generate_orders(
                    next_order_id + batch_offset,
                    all_customer_ids,
                    product_refs,
                    batch_count,
                )
                copy_rows(
                    cur,
                    "orders",
                    ["id", "customer_id", "amount", "status", "created_at", "updated_at", "deleted_at"],
                    order_rows,
                )
                copy_rows(
                    cur,
                    "order_products",
                    [
                        "order_id",
                        "product_id",
                        "quantity",
                        "unit_price",
                        "created_at",
                        "updated_at",
                        "deleted_at",
                    ],
                    order_product_rows,
                )
                conn.commit()
                inserted_orders += batch_count

            reset_sequence(cur, "products")
            reset_sequence(cur, "customers")
            reset_sequence(cur, "orders")
            conn.commit()
    finally:
        conn.close()


if __name__ == "__main__":
    main()

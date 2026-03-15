import os
from datetime import datetime, timezone

import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row
from pymongo import MongoClient

load_dotenv(override=True)


def required_env(name):
    return os.environ[name].strip()


POSTGRES_HOST = required_env("POSTGRES_HOST")
POSTGRES_PORT = int(required_env("POSTGRES_PORT"))
POSTGRES_DB = required_env("POSTGRES_DB")
POSTGRES_USER = required_env("POSTGRES_USER")
POSTGRES_PASSWORD = required_env("POSTGRES_PASSWORD")

MONGO_HOST = required_env("MONGO_HOST")
MONGO_PORT = int(required_env("MONGO_PORT"))
MONGO_DB = required_env("MONGO_DB")
MONGO_CUSTOMERS_COLLECTION = "customers"
MONGO_SYNC_COLLECTION = "sync_state"
SYNC_STATE_ID = "postgres_to_mongo"

REPLICATION_BULK_SIZE = int(required_env("REPLICATION_BULK_SIZE"))


def utc_now_naive():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def chunked(values, size):
    for index in range(0, len(values), size):
        yield values[index:index + size]


def get_last_sync(sync_collection):
    state = sync_collection.find_one({"_id": SYNC_STATE_ID})
    if not state:
        return datetime(1970, 1, 1)
    return state["last_sync"]


def ensure_indexes(customers_collection, sync_collection):
    customers_collection.create_index("customer_id")
    customers_collection.create_index("deleted_at")
    customers_collection.create_index("orders.order_id")
    customers_collection.create_index("orders.deleted_at")
    customers_collection.create_index("orders.products.product_id")
    sync_collection.create_index("last_sync")


def fetch_changed_customer_ids(pg_conn, last_sync, cutoff):
    query = """
        WITH changed_customers AS (
            SELECT id AS customer_id
            FROM customers
            WHERE updated_at > %s AND updated_at <= %s
        ),
        changed_orders AS (
            SELECT customer_id
            FROM orders
            WHERE updated_at > %s AND updated_at <= %s
        ),
        changed_order_products AS (
            SELECT DISTINCT o.customer_id
            FROM order_products op
            JOIN orders o ON o.id = op.order_id
            WHERE op.updated_at > %s AND op.updated_at <= %s
        ),
        changed_products AS (
            SELECT id
            FROM products
            WHERE updated_at > %s AND updated_at <= %s
        ),
        product_impacted_customers AS (
            SELECT DISTINCT o.customer_id
            FROM order_products op
            JOIN orders o ON o.id = op.order_id
            WHERE op.product_id IN (SELECT id FROM changed_products)
        )
        SELECT DISTINCT customer_id
        FROM (
            SELECT customer_id FROM changed_customers
            UNION
            SELECT customer_id FROM changed_orders
            UNION
            SELECT customer_id FROM changed_order_products
            UNION
            SELECT customer_id FROM product_impacted_customers
        ) changed
        ORDER BY customer_id
    """

    with pg_conn.cursor() as cur:
        cur.execute(
            query,
            (
                last_sync,
                cutoff,
                last_sync,
                cutoff,
                last_sync,
                cutoff,
                last_sync,
                cutoff,
            ),
        )
        return [row[0] for row in cur.fetchall()]


def fetch_customers_snapshot(pg_conn, customer_ids):
    with pg_conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT
                id AS customer_id,
                name,
                email,
                created_at,
                updated_at,
                deleted_at
            FROM customers
            WHERE id = ANY(%s)
            ORDER BY id
            """,
            (customer_ids,),
        )
        return list(cur.fetchall())


def fetch_orders_snapshot(pg_conn, customer_ids):
    with pg_conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT
                id AS order_id,
                customer_id,
                amount,
                status,
                created_at,
                updated_at,
                deleted_at
            FROM orders
            WHERE customer_id = ANY(%s)
            ORDER BY customer_id, id
            """,
            (customer_ids,),
        )
        return list(cur.fetchall())


def fetch_order_products_snapshot(pg_conn, customer_ids):
    with pg_conn.cursor(row_factory=dict_row) as cur:
        cur.execute(
            """
            SELECT
                o.customer_id,
                op.order_id,
                p.id AS product_id,
                p.name AS product_name,
                p.category,
                p.price AS product_price,
                p.created_at AS product_created_at,
                p.updated_at AS product_updated_at,
                p.deleted_at AS product_deleted_at,
                op.quantity,
                op.unit_price,
                op.created_at AS line_created_at,
                op.updated_at AS line_updated_at,
                op.deleted_at AS line_deleted_at
            FROM order_products op
            JOIN orders o ON o.id = op.order_id
            JOIN products p ON p.id = op.product_id
            WHERE o.customer_id = ANY(%s)
            ORDER BY o.customer_id, op.order_id, p.id
            """,
            (customer_ids,),
        )
        return list(cur.fetchall())


def customer_document(row):
    return {
        "_id": row["customer_id"],
        "customer_id": row["customer_id"],
        "name": row["name"],
        "email": row["email"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "deleted_at": row["deleted_at"],
        "orders": [],
    }


def order_document(row):
    return {
        "order_id": row["order_id"],
        "amount": float(row["amount"]),
        "status": row["status"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "deleted_at": row["deleted_at"],
        "products": [],
    }


def order_product_document(row):
    return {
        "product_id": row["product_id"],
        "name": row["product_name"],
        "category": row["category"],
        "product_price": float(row["product_price"]),
        "product_created_at": row["product_created_at"],
        "product_updated_at": row["product_updated_at"],
        "product_deleted_at": row["product_deleted_at"],
        "quantity": row["quantity"],
        "unit_price": float(row["unit_price"]),
        "created_at": row["line_created_at"],
        "updated_at": row["line_updated_at"],
        "deleted_at": row["line_deleted_at"],
    }


def build_documents(customers_rows, orders_rows, order_products_rows):
    documents = {}
    order_maps = {}

    for row in customers_rows:
        documents[row["customer_id"]] = customer_document(row)
        order_maps[row["customer_id"]] = {}

    for row in orders_rows:
        customer_id = row["customer_id"]
        if customer_id not in documents:
            continue
        order_doc = order_document(row)
        order_maps[customer_id][row["order_id"]] = order_doc
        documents[customer_id]["orders"].append(order_doc)

    for row in order_products_rows:
        customer_id = row["customer_id"]
        order_id = row["order_id"]
        order_doc = order_maps.get(customer_id, {}).get(order_id)
        if order_doc is None:
            continue
        order_doc["products"].append(order_product_document(row))

    for document in documents.values():
        document["orders"].sort(key=lambda order: order["order_id"])
        for order in document["orders"]:
            order["products"].sort(key=lambda product: product["product_id"])

    return list(documents.values())


def write_documents(customers_collection, documents):
    for batch in chunked(documents, REPLICATION_BULK_SIZE):
        for document in batch:
            customers_collection.replace_one(
                {"_id": document["_id"]},
                document,
                upsert=True,
            )


def find_missing_customer_ids(customers_collection, customer_ids):
    existing_ids = set()
    for batch in chunked(customer_ids, REPLICATION_BULK_SIZE):
        for document in customers_collection.find({"_id": {"$in": batch}}, {"_id": 1}):
            existing_ids.add(document["_id"])
    return sorted(set(customer_ids) - existing_ids)


def repair_missing_documents(pg_conn, customers_collection, customer_ids):
    repaired = 0
    for customer_batch in chunked(customer_ids, REPLICATION_BULK_SIZE):
        customers_rows = fetch_customers_snapshot(pg_conn, customer_batch)
        orders_rows = fetch_orders_snapshot(pg_conn, customer_batch)
        order_products_rows = fetch_order_products_snapshot(pg_conn, customer_batch)
        documents = build_documents(customers_rows, orders_rows, order_products_rows)
        for document in documents:
            customers_collection.replace_one(
                {"_id": document["_id"]},
                document,
                upsert=True,
            )
            repaired += 1
    return repaired


def replicate():
    cutoff = utc_now_naive()

    with psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    ) as pg_conn:
        mongo_client = MongoClient(MONGO_HOST, MONGO_PORT)
        try:
            mongo_db = mongo_client[MONGO_DB]
            customers_collection = mongo_db[MONGO_CUSTOMERS_COLLECTION]
            sync_collection = mongo_db[MONGO_SYNC_COLLECTION]

            ensure_indexes(customers_collection, sync_collection)
            last_sync = get_last_sync(sync_collection)
            affected_customer_ids = fetch_changed_customer_ids(pg_conn, last_sync, cutoff)

            for customer_batch in chunked(affected_customer_ids, REPLICATION_BULK_SIZE):
                customers_rows = fetch_customers_snapshot(pg_conn, customer_batch)
                orders_rows = fetch_orders_snapshot(pg_conn, customer_batch)
                order_products_rows = fetch_order_products_snapshot(pg_conn, customer_batch)
                documents = build_documents(customers_rows, orders_rows, order_products_rows)
                write_documents(customers_collection, documents)

            missing_customer_ids = find_missing_customer_ids(
                customers_collection,
                affected_customer_ids,
            )
            repaired_count = 0
            if missing_customer_ids:
                repaired_count = repair_missing_documents(
                    pg_conn,
                    customers_collection,
                    missing_customer_ids,
                )

            sync_collection.update_one(
                {"_id": SYNC_STATE_ID},
                {"$set": {"last_sync": cutoff}},
                upsert=True,
            )

        finally:
            mongo_client.close()


if __name__ == "__main__":
    replicate()

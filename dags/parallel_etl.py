"""Upsert dimensions and facts from a raw PostgreSQL snapshot."""

from contextlib import closing
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task


CONN_ID = "olist_portfolio"

RAW = {
    "customers": "customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state",
    "sellers": "seller_id, seller_zip_code_prefix, seller_city, seller_state",
    "products": "product_id, product_category_name, product_weight_g, product_photos_qty",
    "category_translation": "product_category_name, product_category_name_english",
    "orders": """order_id, customer_id, order_status, order_purchase_timestamp,
                 order_delivered_customer_date, order_estimated_delivery_date""",
    "order_items": "order_id, order_item_id, product_id, seller_id, price, freight_value",
    "order_payments": "order_id, payment_sequential, payment_type, payment_installments, payment_value",
    "order_reviews": "review_id, order_id, review_creation_date, review_score",
}

# Each SELECT produces the columns to insert, in staging order.
DIMS = {
    "customer": """
        SELECT customer_id, customer_unique_id, customer_zip_code_prefix AS zip_code_prefix,
               trim(customer_city) AS city, upper(trim(customer_state)) AS state
        FROM staging.parallel_customers_raw
    """,
    "seller": """
        SELECT seller_id, seller_zip_code_prefix AS zip_code_prefix,
               trim(seller_city) AS city, upper(trim(seller_state)) AS state
        FROM staging.parallel_sellers_raw
    """,
    "product": """
        SELECT product_id, coalesce(category, 'unknown') AS category_pt,
               coalesce(nullif(trim(product_category_name_english), ''), category, 'unknown') AS category_en,
               product_weight_g::int AS weight_g, product_photos_qty::int AS photos_qty
        FROM (
            SELECT *, nullif(trim(product_category_name), '') AS category
            FROM staging.parallel_products_raw
        ) p
        LEFT JOIN staging.parallel_category_translation_raw t ON t.product_category_name = p.category
    """,
    "payment_type": """
        SELECT DISTINCT payment_type FROM staging.parallel_fact_payments
        WHERE payment_type IS NOT NULL
    """,
    "date": """
        WITH dates AS (
            SELECT order_purchase_timestamp::date AS day FROM staging.parallel_orders_raw
            UNION ALL SELECT order_delivered_customer_date::date FROM staging.parallel_orders_raw
            UNION ALL SELECT order_estimated_delivery_date::date FROM staging.parallel_orders_raw
            UNION ALL SELECT review_creation_date::date FROM staging.parallel_order_reviews_raw
        )
        SELECT to_char(d, 'YYYYMMDD')::int AS date_key, d::date AS full_date,
               extract(year FROM d)::int AS year, extract(quarter FROM d)::int AS quarter,
               extract(month FROM d)::int AS month, to_char(d, 'FMMonth') AS month_name,
               to_char(d, 'FMDay') AS day_name, extract(isodow FROM d) >= 6 AS is_weekend
        FROM (SELECT min(day) AS first_day, max(day) AS last_day FROM dates) bounds
        CROSS JOIN generate_series(first_day::timestamp, last_day::timestamp, interval '1 day') AS d
    """,
}

FACTS = {
    "order_items": """
        SELECT i.order_id, i.order_item_id, o.customer_id, i.product_id, i.seller_id,
               o.purchase_date_key, o.delivered_date_key, o.estimated_date_key,
               o.order_status, i.price, i.freight_value
        FROM staging.parallel_order_items_raw i
        LEFT JOIN staging.parallel_orders o USING (order_id)
    """,
    "payments": """
        SELECT p.order_id, p.payment_sequential, o.customer_id, o.purchase_date_key,
               nullif(lower(trim(p.payment_type)), '') AS payment_type,
               p.payment_installments, p.payment_value
        FROM staging.parallel_order_payments_raw p
        LEFT JOIN staging.parallel_orders o USING (order_id)
    """,
    "reviews": """
        SELECT r.review_id, r.order_id, o.customer_id,
               to_char(r.review_creation_date::date, 'YYYYMMDD')::int AS review_date_key,
               r.review_score
        FROM staging.parallel_order_reviews_raw r
        LEFT JOIN staging.parallel_orders o USING (order_id)
    """,
}

FACT_KEYS = {
    "order_items": ("order_id", "order_item_id"),
    "payments": ("order_id", "payment_sequential"),
    "reviews": ("review_id", "order_id"),
}

MEASURES = {
    "order_items": ("price", "freight_value"),
    "payments": ("payment_value",),
    "reviews": ("review_score",),
}

# Replace business IDs with warehouse keys without joining facts to each other.
LOOKUPS = {
    "customer_id": "customer",
    "product_id": "product",
    "seller_id": "seller",
    "payment_type": "payment_type",
}


def stage(cur, name, query):
    table = f"staging.parallel_{name}"
    cur.execute(f"DROP TABLE IF EXISTS {table}")
    cur.execute(f"CREATE TABLE {table} AS {query}")
    if not cur.rowcount:
        raise ValueError(f"{table} is empty")
    return cur.rowcount


@dag(
    dag_id="parallel_etl",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["olist", "etl"],
)
def parallel_etl():
    @task
    def check_tables():
        tables = [f"raw.{name}" for name in RAW]
        tables.extend(f"dw.dim_{name}" for name in DIMS)
        tables.extend(f"dw.fact_{name}" for name in FACTS)
        with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn, conn.cursor() as cur:
            cur.execute("SELECT name FROM unnest(%s::text[]) AS name WHERE to_regclass(name) IS NULL",
                        (tables,))
            missing = [row[0] for row in cur.fetchall()]
            cur.execute("SELECT to_regnamespace('staging')")
            if cur.fetchone()[0] is None:
                missing.append("staging schema")
            if missing:
                raise ValueError("Missing warehouse prerequisites: " + ", ".join(missing))

    @task
    def extract():
        with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            return {
                name: stage(cur, f"{name}_raw", f"SELECT {cols} FROM raw.{name}")
                for name, cols in RAW.items()
            }

    @task
    def transform():
        with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn, conn.cursor() as cur:
            stage(cur, "orders", """
                SELECT order_id, customer_id, lower(trim(order_status)) AS order_status,
                       to_char(order_purchase_timestamp::date, 'YYYYMMDD')::int AS purchase_date_key,
                       to_char(order_delivered_customer_date::date, 'YYYYMMDD')::int AS delivered_date_key,
                       to_char(order_estimated_delivery_date::date, 'YYYYMMDD')::int AS estimated_date_key
                FROM staging.parallel_orders_raw
            """)
            counts = {}
            for name, query in FACTS.items():
                counts[name] = stage(cur, f"fact_{name}", query)
            for name, query in DIMS.items():
                counts[name] = stage(cur, f"dim_{name}", query)
            return counts

    @task
    def load_dim(name):
        table = f"staging.parallel_dim_{name}"
        with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn, conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {table} LIMIT 0")
            columns = ", ".join(col[0] for col in cur.description)
            cur.execute(f"""
                INSERT INTO dw.dim_{name} ({columns})
                SELECT {columns} FROM {table}
                ON CONFLICT DO NOTHING
            """)
            return cur.rowcount

    @task
    def load_fact(name):
        table = f"staging.parallel_fact_{name}"
        with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn, conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {table} LIMIT 0")
            columns, values, joins = [], [], []
            for col in cur.description:
                field = col[0]
                if field in LOOKUPS:
                    dim = LOOKUPS[field]
                    joins.append(f"LEFT JOIN dw.dim_{dim} {dim} ON {dim}.{field} = s.{field}")
                    field = f"{dim}_key"
                    values.append(f"coalesce({dim}.{field}, -1)")
                elif field.endswith("_date_key"):
                    values.append(f"coalesce(s.{field}, -1)")
                else:
                    values.append(f"s.{field}")
                columns.append(field)

            keys = ", ".join(FACT_KEYS[name])
            updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in FACT_KEYS[name])
            cur.execute(f"""
                INSERT INTO dw.fact_{name} ({', '.join(columns)})
                SELECT {', '.join(values)} FROM {table} s
                {' '.join(joins)}
                ON CONFLICT ({keys}) DO UPDATE SET {updates}
            """)
            loaded = cur.rowcount
            cur.execute(f"SELECT count(*) FROM {table}")
            if loaded != cur.fetchone()[0]:
                raise ValueError(f"Row count mismatch for dw.fact_{name}")
            return loaded

    @task
    def check_load():
        counts = {}
        with closing(PostgresHook(CONN_ID).get_conn()) as conn, conn, conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            for name, measures in MEASURES.items():
                totals = ", ".join(f"sum({column})" for column in measures)
                cur.execute(f"SELECT count(*), {totals} FROM staging.parallel_fact_{name}")
                expected = cur.fetchone()
                cur.execute(f"SELECT count(*), {totals} FROM dw.fact_{name}")
                actual = cur.fetchone()
                if expected != actual:
                    raise ValueError(
                        f"dw.fact_{name} mismatch (rows, {', '.join(measures)}): "
                        f"staging={expected}, warehouse={actual}"
                    )
                counts[name] = actual[0]
        return counts

    dims = [load_dim.override(task_id=f"load_dim_{name}")(name) for name in DIMS]
    facts = [load_fact.override(task_id=f"load_fact_{name}")(name) for name in FACTS]

    check_tables() >> extract() >> transform() >> dims
    for dim in dims:
        dim >> facts
    facts >> check_load()


dag = parallel_etl()

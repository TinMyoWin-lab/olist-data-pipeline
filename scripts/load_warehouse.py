import os
import sys
from calendar import day_name, month_name
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv
from sqlalchemy import URL, column, create_engine, table, text
from sqlalchemy.dialects.postgresql import insert


BASE_DIR = Path(__file__).resolve().parents[1]
BATCH_SIZE = 1000
STEP_NAME = "warehouse_refresh"

DATE_COLUMNS = (
    "date_key", "full_date", "year", "quarter", "month",
    "month_name", "day_name", "is_weekend",
)
CUSTOMER_COLUMNS = ("customer_id", "customer_unique_id", "zip_code_prefix", "city", "state")
PRODUCT_COLUMNS = ("product_id", "category_pt", "category_en", "weight_g", "photos_qty")
SELLER_COLUMNS = ("seller_id", "zip_code_prefix", "city", "state")
PAYMENT_TYPE_COLUMNS = ("payment_type",)

SALES_COLUMNS = (
    "order_id", "order_item_id", "customer_key", "product_key", "seller_key",
    "purchase_date_key", "delivered_date_key", "estimated_date_key",
    "order_status", "price", "freight_value",
)
REVIEW_COLUMNS = ("review_id", "order_id", "customer_key", "review_date_key", "review_score")

PAYMENT_COLUMNS = (
    "order_id", "payment_sequential", "customer_key",
    "purchase_date_key", "payment_type_key",
    "payment_installments", "payment_value",
)

DIMENSIONS = (
    ("dim_date", "date_key", DATE_COLUMNS, None),
    ("dim_customer", "customer_key", CUSTOMER_COLUMNS, "staging.customers"),
    ("dim_product", "product_key", PRODUCT_COLUMNS, "staging.products"),
    ("dim_seller", "seller_key", SELLER_COLUMNS, "staging.sellers"),
    ("dim_payment_type", "payment_type_key", PAYMENT_TYPE_COLUMNS, None),
)
FACTS = (
    ("fact_order_items", SALES_COLUMNS, SALES_COLUMNS[2:8]),
    ("fact_reviews", REVIEW_COLUMNS, ("customer_key", "review_date_key")),
    ("fact_payments", PAYMENT_COLUMNS,
     ("customer_key", "purchase_date_key", "payment_type_key")),
)


def create_db_engine():
    load_dotenv(BASE_DIR / ".env")
    url = URL.create(
        "postgresql+psycopg2",
        host=os.environ["DB_HOST"],
        port=int(os.environ["DB_PORT"]),
        database=os.environ["DB_NAME"],
        username=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    )
    return create_engine(
        url, isolation_level="REPEATABLE READ", connect_args={"connect_timeout": 5},
    )


def fetch_rows(conn, query):
    return conn.execute(text(query)).all()


def check_review_grain(reviews):
    review_ids = {row.review_id for row in reviews}
    review_order_pairs = {(row.review_id, row.order_id) for row in reviews}
    has_null_key = any(None in pair for pair in review_order_pairs)

    if len(review_order_pairs) != len(reviews) or has_null_key:
        raise ValueError("Expected one row per non-null (review_id, order_id).")

    print(f"Review key check: {len(reviews):,} rows, {len(review_ids):,} distinct review IDs, "
          f"{len(review_order_pairs):,} distinct review/order pairs.")


def extract(conn):
    conn.execute(text("""
        LOCK TABLE staging.customers, staging.sellers, staging.products,
                   staging.orders, staging.order_items, staging.order_payments,
                   staging.order_reviews IN ACCESS SHARE MODE
    """))

    dimensions = {}
    for table, _, columns, source_table in DIMENSIONS:
        if source_table:
            source_columns = columns
            if table == "dim_product":
                source_columns = tuple(
                    "product_photos_qty AS photos_qty" if name == "photos_qty" else name
                    for name in columns
                )
            dimensions[table] = fetch_rows(
                conn, f"SELECT {', '.join(source_columns)} FROM {source_table}"
            )

    orders = fetch_rows(conn, """
        SELECT order_id, customer_id, order_status, purchase_ts, delivered_customer_ts,
               estimated_delivery_ts
        FROM staging.orders
    """)
    items = fetch_rows(conn, """
        SELECT order_id, order_item_id, product_id, seller_id, price, freight_value
        FROM staging.order_items
    """)
    reviews = fetch_rows(conn, """
        SELECT review_id, order_id, review_creation_ts, review_score
        FROM staging.order_reviews
    """)
    check_review_grain(reviews)

    payments = fetch_rows(conn, """
        SELECT order_id, payment_sequential, payment_type,
               payment_installments, payment_value
        FROM staging.order_payments
    """)
    payment_keys = {(row.order_id, row.payment_sequential) for row in payments}
    if len(payment_keys) != len(payments) or any(None in key for key in payment_keys):
        raise ValueError("Expected unique, non-null (order_id, payment_sequential) keys.")

    return dimensions, orders, items, reviews, payments


def build_calendar(first_day, last_day):
    calendar = []
    for offset in range((last_day - first_day).days + 1):
        day = first_day + timedelta(days=offset)
        key = day.year * 10000 + day.month * 100 + day.day
        quarter = (day.month - 1) // 3 + 1
        weekday = day.weekday()
        calendar.append((
            key, day, day.year, quarter, day.month,
            month_name[day.month], day_name[weekday], weekday >= 5,
        ))
    return calendar


def transform(source):
    dimensions, orders, items, reviews, payments = source
    orders_by_id = {}
    dates = {date(2016, 1, 1), date(2018, 12, 31)}
    empty_order = (None, None, None, None, None)

    for order in orders:
        purchased = order.purchase_ts.date() if order.purchase_ts else None
        delivered = order.delivered_customer_ts.date() if order.delivered_customer_ts else None
        estimated = order.estimated_delivery_ts.date() if order.estimated_delivery_ts else None
        orders_by_id[order.order_id] = (
            order.customer_id, purchased, delivered, estimated, order.order_status,
        )
        dates.update(day for day in (purchased, delivered, estimated) if day is not None)

    sales_rows = []
    for item in items:
        customer, purchased, delivered, estimated, status = orders_by_id.get(item.order_id, empty_order)
        sales_rows.append((
            item.order_id, item.order_item_id, customer, item.product_id, item.seller_id,
            purchased, delivered, estimated, status, item.price, item.freight_value,
        ))

    review_rows = []
    for review in reviews:
        customer = orders_by_id.get(review.order_id, empty_order)[0]
        review_date = review.review_creation_ts.date() if review.review_creation_ts else None
        if review_date:
            dates.add(review_date)
        review_rows.append((
            review.review_id, review.order_id, customer, review_date, review.review_score,
        ))

    payment_rows = []
    for payment in payments:
        customer, purchased = orders_by_id.get(payment.order_id, empty_order)[:2]
        payment_rows.append((
            payment.order_id, payment.payment_sequential, customer, purchased,
            payment.payment_type, payment.payment_installments, payment.payment_value,
        ))

    payment_types = {payment.payment_type for payment in payments if payment.payment_type is not None}

    return {
        **dimensions,
        "dim_date": build_calendar(min(dates), max(dates)),
        "dim_payment_type": [(payment_type,) for payment_type in sorted(payment_types)],
        "fact_order_items": sales_rows,
        "fact_reviews": review_rows,
        "fact_payments": payment_rows,
    }


def insert_rows(conn, table_name, columns, rows, *, conflict_key=None):
    target = table(table_name, *(column(name) for name in columns), schema="dw")
    statement = insert(target)
    if conflict_key:
        conflict_column = target.c[conflict_key]
        updates = {
            name: statement.excluded[name]
            for name in columns
            if name != conflict_key
        }
        if updates:
            statement = statement.on_conflict_do_update(
                index_elements=[conflict_column], set_=updates,
            )
        else:
            statement = statement.on_conflict_do_nothing(index_elements=[conflict_column])

    for start in range(0, len(rows), BATCH_SIZE):
        batch = [dict(zip(columns, row)) for row in rows[start:start + BATCH_SIZE]]
        conn.execute(statement, batch)


def sync_dimension(conn, table_name, dimension_key, columns, rows):
    natural_key = columns[0]
    insert_rows(conn, table_name, columns, rows, conflict_key=natural_key)

    current = fetch_rows(conn, f"""
        SELECT {natural_key} FROM dw.{table_name} WHERE {dimension_key} <> -1
    """)
    source_ids = {row[0] for row in rows}
    stale_ids = [key for (key,) in current if key not in source_ids]
    if stale_ids:
        conn.execute(
            text(f"DELETE FROM dw.{table_name} WHERE {natural_key} = ANY(:stale_ids)"),
            {"stale_ids": stale_ids},
        )


def resolve_fact_keys(conn, rows):
    customers = dict(fetch_rows(conn, "SELECT customer_id, customer_key FROM dw.dim_customer"))
    products = dict(fetch_rows(conn, "SELECT product_id, product_key FROM dw.dim_product"))
    sellers = dict(fetch_rows(conn, "SELECT seller_id, seller_key FROM dw.dim_seller"))
    dates = dict(fetch_rows(conn, "SELECT full_date, date_key FROM dw.dim_date"))
    payment_types = dict(fetch_rows(
        conn, "SELECT payment_type, payment_type_key FROM dw.dim_payment_type"
    ))

    sales = []
    for row in rows["fact_order_items"]:
        (order_id, item_id, customer_id, product_id, seller_id,
         purchased, delivered, estimated, status, price, freight) = row
        sales.append((
            order_id, item_id, customers.get(customer_id, -1),
            products.get(product_id, -1), sellers.get(seller_id, -1),
            dates.get(purchased, -1), dates.get(delivered, -1), dates.get(estimated, -1),
            status, price, freight,
        ))

    reviews = [
        (review_id, order_id, customers.get(customer_id, -1), dates.get(review_date, -1), score)
        for review_id, order_id, customer_id, review_date, score in rows["fact_reviews"]
    ]

    payments = []
    for row in rows["fact_payments"]:
        order_id, sequence, customer, purchased, payment_type, installments, value = row
        payments.append((
            order_id, sequence, customers.get(customer, -1),
            dates.get(purchased, -1), payment_types.get(payment_type, -1),
            installments, value,
        ))
    return sales, reviews, payments


def load(conn, rows):
    conn.exec_driver_sql((BASE_DIR / "sql/ddl/03_warehouse.sql").read_text())
    conn.execute(text("TRUNCATE dw.fact_order_items, dw.fact_reviews, dw.fact_payments"))

    for table_name, key, columns, _ in DIMENSIONS:
        sync_dimension(conn, table_name, key, columns, rows[table_name])

    sales, reviews, payments = resolve_fact_keys(conn, rows)
    expected = {
        **rows, "fact_order_items": sales, "fact_reviews": reviews, "fact_payments": payments,
    }
    for table_name, columns, _ in FACTS:
        insert_rows(conn, table_name, columns, expected[table_name])
    return expected


def validate_table(conn, table, columns, expected, *, dimension_key=None, unknown_keys=()):
    where = f"WHERE {dimension_key} <> -1" if dimension_key else ""
    actual = fetch_rows(conn, f"SELECT {', '.join(columns)} FROM dw.{table} {where}")

    grain_width = 1 if dimension_key else 2
    grain_keys = {row[:grain_width] for row in actual}
    if len(actual) != len(expected):
        raise ValueError(f"dw.{table}: expected {len(expected):,} rows, found {len(actual):,}.")
    if len(grain_keys) != len(actual):
        raise ValueError(f"dw.{table}: duplicate grain key.")
    if {tuple(row) for row in expected} != {tuple(row) for row in actual}:
        raise ValueError(f"dw.{table}: values differ from the source.")

    if dimension_key:
        unknown_count = conn.execute(
            text(f"SELECT COUNT(*) FROM dw.{table} WHERE {dimension_key} = -1")
        ).scalar_one()
        if unknown_count != 1:
            raise ValueError(f"dw.{table}: expected one Unknown row.")
        return f"dw.{table}: {len(actual) + unknown_count:,} rows, including one Unknown."

    unknown_counts = {}
    for key in unknown_keys:
        index = columns.index(key)
        source_count = sum(row[index] == -1 for row in expected)
        target_count = sum(row[index] == -1 for row in actual)
        if source_count != target_count:
            raise ValueError(f"dw.{table}: Unknown count differs for {key}.")
        unknown_counts[key] = target_count

    return f"dw.{table}: {len(actual):,} rows, Unknown keys {unknown_counts}."


def validate_measures(conn, expected):
    price, freight = conn.execute(text("""
        SELECT SUM(price) AS price_total, SUM(freight_value) AS freight_total
        FROM dw.fact_order_items
    """)).one()

    sales = expected["fact_order_items"]
    prices = [row[-2] for row in sales if row[-2] is not None]
    freights = [row[-1] for row in sales if row[-1] is not None]
    source_totals = (sum(prices) if prices else None, sum(freights) if freights else None)
    if (price, freight) != source_totals:
        raise ValueError("dw.fact_order_items: price or freight total differs from the source.")

    average = conn.execute(
        text("SELECT ROUND(AVG(review_score), 4) FROM dw.fact_reviews")
    ).scalar_one()
    scores = [row[-1] for row in expected["fact_reviews"] if row[-1] is not None]
    source_average = None
    if scores:
        source_average = (Decimal(sum(scores)) / len(scores)).quantize(
            Decimal("0.0001"), rounding=ROUND_HALF_UP
        )
    if average != source_average:
        raise ValueError("dw.fact_reviews: average score differs from the source.")

    paid = conn.execute(
        text("SELECT SUM(payment_value) FROM dw.fact_payments")
    ).scalar_one()
    values = [row[-1] for row in expected["fact_payments"] if row[-1] is not None]
    expected_paid = sum(values) if values else None
    if paid != expected_paid:
        raise ValueError("dw.fact_payments: payment total differs from the source.")

    return (
        f"Sales price={price}, freight={freight}. "
        f"Average review score={average}. Payment total={paid}."
    )


def validate(conn, expected):
    reports = []
    for table, key, columns, _ in DIMENSIONS:
        reports.append(validate_table(conn, table, columns, expected[table], dimension_key=key))

    for table, columns, unknown_keys in FACTS:
        reports.append(validate_table(conn, table, columns, expected[table], unknown_keys=unknown_keys))

    reports.append(validate_measures(conn, expected))
    return reports


def dimension_keys(conn):
    return {
        table_name: dict(fetch_rows(
            conn, f"SELECT {columns[0]}, {key} FROM dw.{table_name}"
        ))
        for table_name, key, columns, _ in DIMENSIONS
    }


def check_idempotency(conn, rows, expected):
    first_keys = dimension_keys(conn)
    repeated = load(conn, rows)
    validate(conn, repeated)

    if repeated != expected or dimension_keys(conn) != first_keys:
        raise ValueError("Idempotency check failed: rows or dimension keys changed on rerun.")


def start_etl_log(engine):
    with engine.begin() as conn:
        return conn.execute(text("""
            INSERT INTO staging.etl_log (run_id, step_name, started_at, status)
            VALUES (:run_id, :step_name, clock_timestamp(), 'RUNNING')
            RETURNING log_id
        """), {"run_id": str(uuid4()), "step_name": STEP_NAME}).scalar_one()


def finish_etl_log(conn, log_id, *, status, rows_read, rows_loaded, message):
    result = conn.execute(text("""
        UPDATE staging.etl_log
        SET finished_at = clock_timestamp(),
            status = :status,
            rows_read = :rows_read,
            rows_loaded = :rows_loaded,
            rows_rejected = 0,
            message = :message
        WHERE log_id = :log_id AND status = 'RUNNING'
    """), {
        "log_id": log_id,
        "status": status,
        "rows_read": rows_read,
        "rows_loaded": rows_loaded,
        "message": message,
    })
    if result.rowcount != 1:
        raise RuntimeError(f"Could not finish ETL log {log_id}.")


def main():
    engine = create_db_engine()
    log_id = None
    rows_read = None
    try:
        log_id = start_etl_log(engine)
        print(f"ETL log ID {log_id}. Status RUNNING.", flush=True)

        with engine.begin() as conn:
            source = extract(conn)
            dimensions, *source_tables = source
            rows_read = sum(map(len, dimensions.values())) + sum(map(len, source_tables))
            rows = transform(source)
            expected = load(conn, rows)
            reports = validate(conn, expected)
            print("Checking idempotency by loading the same source again...", flush=True)
            check_idempotency(conn, rows, expected)
            log_message = "\n".join([*reports, "Idempotency check: PASS."])

            rows_loaded = sum(map(len, expected.values())) + len(DIMENSIONS)
            finish_etl_log(
                conn, log_id, status="SUCCESS", rows_read=rows_read,
                rows_loaded=rows_loaded, message=log_message,
            )
    except (Exception, KeyboardInterrupt) as exc:
        if log_id is not None:
            error = str(getattr(exc, "orig", exc)).splitlines()
            message = error[0] if error else type(exc).__name__
            try:
                with engine.begin() as conn:
                    finish_etl_log(
                        conn, log_id, status="FAILED", rows_read=rows_read,
                        rows_loaded=0, message=message,
                    )
            except Exception as log_error:
                print(f"Failed ETL Log Recording {log_id}. {log_error}", file=sys.stderr)
        raise
    finally:
        engine.dispose()

    for report in reports:
        print(report)
    print("DW load committed")
    print("Idempotency check: PASS")


if __name__ == "__main__":
    main()

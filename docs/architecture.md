# Warehouse design

## Data model

The grain of each fact determines which totals are safe to compute.

| Table | One row represents | Primary key | Rows |
| --- | --- | --- | ---: |
| `dw.fact_order_items` | One numbered item in one order | `order_id, order_item_id` | 112,650 |
| `dw.fact_payments` | One payment sequence in one order | `order_id, payment_sequential` | 103,886 |
| `dw.fact_reviews` | One review associated with one order | `review_id, order_id` | 99,224 |

The date dimension serves three roles for each item. The columns `purchase_date_key`, `delivered_date_key` and `estimated_date_key` all reference `dim_date.date_key`.

```mermaid
erDiagram
    dim_date {
        int date_key PK
        date full_date UK
        smallint year
        smallint quarter
        smallint month
        varchar month_name
        varchar day_name
        boolean is_weekend
    }
    dim_customer {
        int customer_key PK
        varchar customer_id UK
        varchar customer_unique_id
        varchar zip_code_prefix
        varchar city
        char state
    }
    dim_product {
        int product_key PK
        varchar product_id UK
        varchar category_pt
        varchar category_en
        int weight_g
        int photos_qty
    }
    dim_seller {
        int seller_key PK
        varchar seller_id UK
        varchar zip_code_prefix
        varchar city
        char state
    }
    dim_payment_type {
        int payment_type_key PK
        text payment_type UK
    }
    fact_order_items {
        varchar order_id PK
        smallint order_item_id PK
        int customer_key FK
        int product_key FK
        int seller_key FK
        int purchase_date_key FK
        int delivered_date_key FK
        int estimated_date_key FK
        varchar order_status
        numeric price
        numeric freight_value
    }
    fact_reviews {
        varchar review_id PK
        varchar order_id PK
        int customer_key FK
        int review_date_key FK
        smallint review_score
    }
    fact_payments {
        varchar order_id PK
        int payment_sequential PK
        int customer_key FK
        int purchase_date_key FK
        int payment_type_key FK
        int payment_installments
        numeric payment_value
    }
    dim_customer ||--o{ fact_order_items : customer_key
    dim_product ||--o{ fact_order_items : product_key
    dim_seller ||--o{ fact_order_items : seller_key
    dim_date ||--o{ fact_order_items : purchase_delivery_estimate
    dim_customer ||--o{ fact_reviews : customer_key
    dim_date ||--o{ fact_reviews : review_date_key
    dim_customer ||--o{ fact_payments : customer_key
    dim_date ||--o{ fact_payments : purchase_date_key
    dim_payment_type ||--o{ fact_payments : payment_type_key
```

One order can have multiple items, payments and reviews. Aggregate each fact to the order level before combining measures. For seller rankings, an order counts once for each participating seller. The data does not identify which seller caused a delay.

The [warehouse DDL](../sql/ddl/03_warehouse.sql) reserves key `-1` for missing dimensions. The delivery queries exclude unknown dates.

## Run modes

Use one writer at a time.

- **Full refresh** runs [bootstrap.sql](../sql/bootstrap.sql) followed by [load_warehouse.py](../scripts/load_warehouse.py). Use it for a replacement snapshot, historical corrections or a wider calendar. The loader preserves keys for existing dimension members.
- **Incremental** runs [etl_pipeline.py](../scripts/etl_pipeline.py) locally or through `olist_etl` at 10:00 Asia/Bangkok. Only purchases newer than the watermark qualify. It adds customers, products, sellers and order items within the existing calendar. Later status changes, payments and reviews need a snapshot refresh.
- **Parallel** runs `parallel_etl` on demand against the current raw tables. Five dimension tasks insert missing members before three fact tasks upsert their rows. The final check compares the entire warehouse with staging. Extra rows from an older snapshot cause a mismatch. Use a full refresh for removals.

Each incremental task uses the same run UUID. Check `staging.etl_log` and `staging.dq_results` for failed steps. Rejected orders and items remain in `staging.orders_quarantine` and `staging.order_items_quarantine` after rollback. A successful batch advances to the latest valid purchase timestamp, including dated orders rejected for other reasons. Undated rows return to quarantine on each run until corrected. An entirely undated batch leaves the watermark unchanged. Include corrected rows in a full refresh.

To try a failure without changing the source files, run the separate validation job after the warehouse is populated.

```bash
python scripts/make_bad_files.py
python scripts/validate.py --items data/corrupted/duplicates.csv
```

Expect a duplicate-key error. The validation job uses separate check tables.

## Local Airflow

Run these commands from the repository root after loading the warehouse. Docker Compose starts its own metadata database. The warehouse stays on the host.

```bash
cp -n airflow/.env.example airflow/.env
id -u
openssl rand -base64 32 | tr '+/' '-_'
```

On first setup, set `AIRFLOW_UID` and `FERNET_KEY` in `airflow/.env` from those two outputs. Keep the existing key when reusing an Airflow database.

```bash
mkdir -p logs airflow/logs
docker compose --env-file airflow/.env up airflow-init
docker compose --env-file airflow/.env up -d
```

Both DAGs use connection ID `olist_portfolio`. In [Airflow](http://localhost:8080), create a Postgres connection with that ID. Set Host to `host.docker.internal`, Database to `olist_portfolio` and Port to the host’s PostgreSQL port. Use the login and password from the root `.env`. The host must accept connections from the Docker network.

To configure the connection through Compose instead of the UI, uncomment `AIRFLOW_CONN_OLIST_PORTFOLIO` in `airflow/.env`, fill in the connection details and rerun `docker compose --env-file airflow/.env up -d`. The JSON field `schema` specifies the database name. Enable only the DAG you intend to run.

Email is optional. Set `OLIST_ALERT_TO` and `OLIST_ALERT_FROM` before starting Compose and configure `smtp_default` for `mailpit` on port 1025. Read local messages at [Mailpit](http://localhost:8025).

Stop the services with `docker compose --env-file airflow/.env down`.

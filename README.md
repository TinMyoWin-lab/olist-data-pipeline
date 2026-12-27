# Olist delivery performance

[![Tests](https://github.com/TinMyoWin-lab/olist-data-pipeline/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/TinMyoWin-lab/olist-data-pipeline/actions/workflows/tests.yml)

This pipeline loads nine CSVs from the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into PostgreSQL to measure how delivery delays relate to customer reviews.

**How much do scores change when an order arrives late?**

Across **96,470 delivered orders**, late orders averaged **2.27 stars**, compared with **4.29** for orders delivered on time.

| Delivery | Orders | With reviews | Average score | Score ≤ 2 |
| --- | ---: | ---: | ---: | ---: |
| On time | 89,936 | 89,443 | 4.29 | 9.2% |
| Late | 6,534 | 6,381 | 2.27 | 62.4% |

An order is late if it arrives after the estimated calendar date. The [analysis query](sql/analysis/delivery_reviews.sql) averages reviews per order before comparing groups. Orders without scores count toward delivery volume only. The comparison shows an association and cannot isolate the effect of delays.

The [state and seller breakdown](sql/analysis/delivery_hotspots.sql) shows where to investigate. São Paulo had the most late deliveries (1,820), but Rio de Janeiro had nearly as many (1,495) on less than a third of the volume.

## Architecture

```mermaid
flowchart LR
    CSV[9 Olist CSVs] --> R[PostgreSQL raw]
    R --> S[Staging procedures]
    S --> W[Python warehouse refresh]
    W --> DW[Star schema]
    R --> P[Parallel dimension and fact loads]
    P --> DW
    CSV --> I[Incremental order items]
    I --> Q[Quality checks]
    Q --> DW
    Q --> X[Quarantine]
    DW --> A[Delivery analysis]
```

## Tech stack

- Python 3.12, pandas, psycopg2 and SQLAlchemy for ingestion and validation
- PostgreSQL 16 for storage, transformations and analysis
- Apache Airflow 3.4 with Docker Compose for scheduling and task dependencies

## Data model

The [star schema](docs/architecture.md#data-model) has five dimensions and three fact tables. Each table keeps its own grain.

| Fact table | One row per | Primary key |
| --- | --- | --- |
| `dw.fact_order_items` | Item in an order | `order_id, order_item_id` |
| `dw.fact_payments` | Payment sequence in an order | `order_id, payment_sequential` |
| `dw.fact_reviews` | Review associated with an order | `review_id, order_id` |

## Design decisions

- **Separate facts.** An order with two items and three payments would produce six rows in a direct join. The delivery analysis reduces items and reviews to one row per order before joining.
- **Persistent staging.** Airflow tasks can run in separate processes. They exchange counts and read staged rows from PostgreSQL so a retry does not need to pass a DataFrame between workers.
- **Calendar dates.** A package arriving at 18:00 on the promised date is on time. SQL and pandas compare dates, and leave the flag unknown when either date is missing.

## Getting started

Use a dedicated database. The bootstrap replaces raw and staging data, and the full refresh rebuilds all three fact tables. Run from the repository root with PostgreSQL client tools and a local PostgreSQL server.

1. Extract the nine dataset CSVs into `data/raw/` with their original filenames.
2. Create the Python environment and local configuration.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp -n .env.example .env
```

3. Set the database credentials in `.env`. Run `createdb` only on first setup. The commands use PostgreSQL’s default port (5432). For a different port, set `DB_PORT` in `.env` and pass the same port to `createdb` and `psql` with `-p`.

```bash
createdb -h localhost -U postgres olist_portfolio
psql -X -h localhost -U postgres -d olist_portfolio -f sql/bootstrap.sql
python scripts/load_warehouse.py
psql -X -h localhost -U postgres -d olist_portfolio -f sql/analysis/delivery_reviews.sql
psql -X -h localhost -U postgres -d olist_portfolio -f sql/analysis/delivery_hotspots.sql
```

The refresh checks row counts, measures and key stability by loading the same snapshot twice in one transaction.

## Example analysis

**Which payment type has the highest total value?**

```sql
SELECT t.payment_type, sum(p.payment_value) AS total_brl
FROM dw.fact_payments p
JOIN dw.dim_payment_type t USING (payment_type_key)
GROUP BY t.payment_type
ORDER BY total_brl DESC
LIMIT 1;
```

Credit cards accounted for **BRL 12,542,084.19**. The [complete results](docs/analysis.md) also show monthly review averages and the five lowest-rated customer states.

```bash
psql -X -h localhost -U postgres -d olist_portfolio -f sql/analysis/payment_types.sql
psql -X -h localhost -U postgres -d olist_portfolio -f sql/analysis/monthly_reviews.sql
psql -X -h localhost -U postgres -d olist_portfolio -f sql/analysis/lowest_rated_states.sql
```

## Automated tests

[GitHub Actions](.github/workflows/tests.yml) runs three independent jobs on every push to any branch.

| Job | What it verifies |
| --- | --- |
| Python 3.12 | Order cleanup, delivery dates, review keys, incremental selection and quarantine rules |
| PostgreSQL 16 | Schema bootstrap, full refresh, validation, incremental inserts and a repeat load |
| Airflow 3.4 | Two runs of `parallel_etl` and one run of `olist_etl` using `airflow dags test` |

Each integration job starts its own temporary PostgreSQL container and loads [synthetic orders](tests/integration/fixtures). Both jobs check fact counts, amounts, dimension keys, delivery flags and the purchase watermark, then execute the analysis queries. The Airflow job executes tasks locally inside the Airflow image without starting the scheduler or Celery workers.

Run these commands from the repository root after installing the Python dependencies. The last two commands require Docker. No Kaggle download, warehouse credentials or existing database are needed for these tests.

```bash
python -m pytest -q
bash tests/integration/run.sh postgres
bash tests/integration/run.sh airflow
```

## Data quality gates

Run these checks against the populated warehouse.

```bash
python scripts/validate.py
python scripts/etl_pipeline.py
```

| Gate | Checks | On failure |
| --- | --- | --- |
| Files | Presence, nonempty input, required columns and numeric fields | Stop before staging |
| Incremental staging | Keys, dates, order status, prices and references | Reject duplicate keys. Quarantine bad rows and items from rejected orders. Stop if a batch exceeds the larger of 10 rows and 1% for orders or items. |
| Incremental facts | Item counts, price totals, required dimension keys and inserts | Roll back the fact transaction and keep the previous watermark |
| Parallel load | Required tables before extraction, then counts and sums for all three facts | Fail the DAG. Completed task transactions remain committed. |

The first incremental run after a full refresh skips existing item keys and records the latest purchase timestamp. Run it again with unchanged files to verify that no new items load.

## Airflow

Both DAGs use the Postgres connection ID `olist_portfolio` and the database `olist_portfolio`. Follow the [local Airflow setup](docs/architecture.md#local-airflow) to run [olist_etl](dags/olist_etl.py) daily or [parallel_etl](dags/parallel_etl.py) manually. The analysis above runs without Docker.

### Verify a repeat load

After the full refresh, trigger `parallel_etl` twice against the same raw snapshot. Wait for each run to finish and execute this command after each run.

```bash
psql -X -h localhost -U postgres -d olist_portfolio -f sql/checks/fact_totals.sql
```

All 12 tasks succeeded on the second run. The five dimension tasks finish before the three fact loads start. The final task compares row counts, price, freight, payment value and review score totals with staging.

![Second parallel load with all 12 tasks successful in Airflow](docs/images/parallel_etl.png)

The two runs produced identical counts and totals. The comparison below shows the saved psql output from each run.

![Two runs with 112,650 items, 103,886 payments and 99,224 reviews each](docs/images/fact_totals.png)

## Known limitations

- The incremental job selects purchases strictly newer than its watermark. Late arrivals, corrections, new payments and new reviews require a snapshot refresh. Undated orders go to quarantine on every run until corrected.
- The date dimension covers the loaded snapshot. Refresh it before processing purchases outside that range.
- Run one writer at a time. The parallel job expects a complete snapshot and leaves existing dimension members unchanged. Use a full refresh for removals or changes to existing members.
- A late multi-seller order counts against each participating seller in the ranking. The dataset cannot identify who caused the delay.

# Olist delivery performance

How much do review scores change when an order arrives late? This PostgreSQL warehouse connects deliveries, payments and reviews from the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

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
    CSV --> I[Incremental order items]
    I --> Q[Quality checks]
    Q --> DW
    Q --> X[Quarantine]
    DW --> A[Delivery analysis]
```

Python 3.12, pandas and SQLAlchemy handle the batch jobs. PostgreSQL 16 stores the data and run history. Airflow 3 schedules incremental loads. See the [data model and run modes](docs/architecture.md).

## Reproduce the analysis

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

## Data quality

```bash
python -m pytest -q
python scripts/validate.py
python scripts/etl_pipeline.py
```

- **Files** must be nonempty and contain the required columns.
- **Staging** rejects invalid keys and quarantines bad rows. The incremental job stops when a checked batch exceeds the larger of 10 rows and 1%.
- **Warehouse** checks item counts, prices and dimension keys before committing the purchase watermark.

The first incremental run after a full refresh skips existing item keys and records the latest purchase timestamp. Run it again with unchanged files to verify that no new items load.

## Airflow

Both DAGs use the Postgres connection ID `olist_portfolio` and the database `olist_portfolio`. Follow the [local Airflow setup](docs/architecture.md#local-airflow) to run [olist_etl](dags/olist_etl.py) daily or [parallel_etl](dags/parallel_etl.py) manually. The analysis above runs without Docker.

#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-}" in
    postgres|airflow) suite=$1 ;;
    *) echo "Usage: $0 postgres|airflow" >&2; exit 2 ;;
esac

# Always bootstrap a disposable database, even when a developer has a local .env.
export DB_NAME=olist_test DB_USER=postgres DB_HOST=127.0.0.1 OLIST_DB_HOST=127.0.0.1
export DATA_DIR="$PWD/tests/integration/fixtures" CONTROL_KEY=etl_pipeline
DB_PASSWORD=$(openssl rand -hex 20)
export DB_PASSWORD POSTGRES_PASSWORD="$DB_PASSWORD"
db=$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD -e POSTGRES_DB="$DB_NAME" \
    -v "$PWD/sql:/work/sql:ro" -v "$DATA_DIR:/work/data/raw:ro" postgres:16)
trap 'docker stop "$db" >/dev/null' EXIT
DB_PORT=$(docker port "$db" 5432/tcp | cut -d: -f2)
export DB_PORT
for attempt in {1..30}; do
    if docker exec "$db" pg_isready -q -h 127.0.0.1 -U "$DB_USER" -d "$DB_NAME"; then break; fi
    sleep 1
done

query() {
    docker exec -i -w /work "$db" psql -X -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$DB_NAME" "$@"
}

query -f sql/bootstrap.sql
if [[ $suite == postgres ]]; then
    python scripts/load_warehouse.py
    python scripts/validate.py
    # Exercise inserts as well as the no-op path after the watermark advances.
    query -c 'TRUNCATE dw.fact_order_items'
    python scripts/etl_pipeline.py
    python scripts/etl_pipeline.py
else
    export AIRFLOW_CONN_OLIST_PORTFOLIO="postgresql://$DB_USER:$DB_PASSWORD@127.0.0.1:5432/$DB_NAME"
    docker run --rm --network "container:$db" -e AIRFLOW_CONN_OLIST_PORTFOLIO \
        -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
        --tmpfs /opt/airflow/project/logs:uid=50000,mode=0700 \
        -v "$PWD/dags:/opt/airflow/dags:ro" \
        -v "$PWD/scripts:/opt/airflow/project/scripts:ro" \
        -v "$DATA_DIR:/opt/airflow/project/data/raw:ro" \
        -v "$PWD/tests/integration/airflow.sh:/tmp/airflow.sh:ro" \
        apache/airflow:3.4.0 bash /tmp/airflow.sh
fi

query < tests/integration/checks.sql
for report in sql/analysis/*.sql; do
    query < "$report"
done

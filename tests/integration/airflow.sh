#!/usr/bin/env bash
set -euo pipefail
airflow db migrate
run_dag() {
    local dag=$1 date=$2
    echo "Testing $dag on $date"
    airflow dags test "$dag" "$date" 2>&1 | tee /tmp/dag-test.log
    grep -q "DagRun Finished: dag_id=$dag,.*state=success" /tmp/dag-test.log
}

run_dag parallel_etl 2026-01-02
run_dag parallel_etl 2026-01-03
run_dag olist_etl 2026-01-04

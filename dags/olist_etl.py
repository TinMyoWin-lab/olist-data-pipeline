"""Process one purchase window per run and report quarantined rows."""

import os
import uuid
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Asset, Param, task
from airflow.timetables.trigger import CronTriggerTimetable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.bash import BashOperator

SCRIPT = os.getenv("ETL_SCRIPT", "/opt/airflow/project/scripts/etl_pipeline.py")
PROJECT = Path(SCRIPT).resolve().parents[1]
CONN = "olist_portfolio"
STEP_NAME = "etl_pipeline"
DIMS = ["customer", "product", "seller"]
STEP_OF_TASK = {"gate1_raw": "gate1", "gate2_staging": "staging",
                **{f"load_dim_{d}": f"dim_{d}" for d in DIMS},
                "gate3_fact": "fact"}

EMAIL_TO = os.getenv("OLIST_ALERT_TO")
EMAIL_FROM = os.getenv("OLIST_ALERT_FROM") or "airflow@example.com"

FACT_ORDER_ITEMS = Asset(name="olist_fact_order_items", uri="file://olist/dw/fact_order_items")

CMD = 'python "' + SCRIPT + '" --run-id "$ETL_RUN_ID" --step '
ITEMS = ' "${args[@]}"'
INPUT = 'args=(); if [[ -n "$ITEMS_FILE" ]]; then args=(--items "$ITEMS_FILE"); fi; '

DB_ENV = {
    "ETL_RUN_ID": "{{ run_id }}",
    "ITEMS_FILE": "{{ params.items_file or '' }}",
    "OLIST_DB_HOST": "{{ conn.olist_portfolio.host }}",
    "DB_PORT": "{{ conn.olist_portfolio.port }}",
    "DB_NAME": "{{ conn.olist_portfolio.schema }}",
    "DB_USER": "{{ conn.olist_portfolio.login }}",
    "DB_PASSWORD": "{{ conn.olist_portfolio.password }}",
}


def etl_run_uuid(airflow_run_id: str) -> str:
    """The same UUID etl_pipeline.py's to_run_id() makes from Airflow's run_id."""
    try:
        return str(uuid.UUID(airflow_run_id))
    except ValueError:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, f"olist-etl/{airflow_run_id}"))


def alert_on_failure(context):
    """Email the reason the script wrote to etl_log, not just 'exit code 1'."""
    ti = context["ti"]
    run_id = context["run_id"]
    step = STEP_OF_TASK.get(ti.task_id)
    reason = "see the task log in Airflow"
    if step:
        try:
            row = PostgresHook(postgres_conn_id=CONN).get_first("""
                SELECT message FROM staging.etl_log
                WHERE run_id = %s::uuid AND step_name = %s AND status = 'FAILED'
                ORDER BY finished_at DESC LIMIT 1
            """, parameters=(etl_run_uuid(run_id), f"{STEP_NAME}.{step}"))
            if row and row[0]:
                reason = row[0]
        except Exception as e:
            reason = f"(could not read etl_log: {e})"

    SmtpNotifier(
        to=EMAIL_TO,
        from_email=EMAIL_FROM,
        subject=f"[olist ETL] FAILED at {ti.task_id}",
        html_content=(
            f"<h3>olist_etl failed at {ti.task_id}</h3>"
            f"<p><b>Run:</b> {run_id}<br>"
            f"<b>Reason:</b> {reason}</p>"
            "<p>dq_results and quarantine are kept, the watermark did not move.<br>"
            "Fix the cause, then clear only this task.</p>"
        ),
    )(context)


with DAG(
    dag_id="olist_etl",
    description="Olist CSV -> staging -> star schema, 3 quality gates",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Bangkok"),
    schedule=CronTriggerTimetable("0 10 * * *", timezone="Asia/Bangkok"),
    catchup=False,
    max_active_runs=1,
    params={
        "items_file": Param(
            None, type=["null", "string"],
            description="Leave EMPTY for the normal data. To test the gates, a CSV FILE "
                        "from the project root, e.g. data/corrupted/five_bad_prices.csv",
        ),
    },
    default_args={"retries": 0, "on_failure_callback": alert_on_failure if EMAIL_TO else None},
    tags=["olist"],
) as dag:

    gate1 = BashOperator(
        task_id="gate1_raw",
        bash_command=INPUT + CMD + "gate1" + ITEMS,
        cwd=str(PROJECT), env=DB_ENV, append_env=True,
    )
    gate2 = BashOperator(
        task_id="gate2_staging",
        bash_command=INPUT + CMD + "staging" + ITEMS,
        cwd=str(PROJECT), env=DB_ENV, append_env=True,
    )
    load_dims = [
        BashOperator(
            task_id=f"load_dim_{d}",
            bash_command=CMD + f"dim_{d}",
            cwd=str(PROJECT), env=DB_ENV, append_env=True,
        )
        for d in DIMS
    ]
    gate3 = BashOperator(
        task_id="gate3_fact",
        bash_command=CMD + "fact",
        cwd=str(PROJECT), env=DB_ENV, append_env=True,
        outlets=[FACT_ORDER_ITEMS],
    )

    @task
    def summarize(run_id=None) -> dict:
        hook = PostgresHook(postgres_conn_id=CONN)
        rid = etl_run_uuid(run_id)
        steps = {name: (loaded, rejected, message) for name, loaded, rejected, message in
                 hook.get_records("""
                     SELECT DISTINCT ON (step_name) step_name, rows_loaded, rows_rejected, message
                     FROM staging.etl_log
                     WHERE run_id = %s::uuid AND status = 'SUCCESS'
                     ORDER BY step_name, finished_at DESC
                 """, parameters=(rid,))}
        q_orders = hook.get_first("""SELECT COUNT(DISTINCT order_id)
                                     FROM staging.orders_quarantine WHERE run_id = %s::uuid""",
                                  parameters=(rid,))[0]
        q_items = hook.get_first("""SELECT COUNT(DISTINCT (order_id, order_item_id))
                                    FROM staging.order_items_quarantine WHERE run_id = %s::uuid""",
                                 parameters=(rid,))[0]
        staged = steps.get(f"{STEP_NAME}.staging", (0, 0, ""))
        dw = steps.get(f"{STEP_NAME}.fact", (0, 0, ""))
        result = {
            "etl_run_id": rid,
            "rows_staged": staged[0] or 0,
            "fact_inserted": dw[0] or 0,
            "quarantined_orders": q_orders,
            "quarantined_items": q_items,
            "dw_message": dw[2] or "",
        }
        print(result)
        return result

    summary = summarize()

    gate1 >> gate2 >> load_dims >> gate3 >> summary

    if EMAIL_TO:
        email_success = EmailOperator(
            task_id="email_success",
            to=EMAIL_TO,
            from_email=EMAIL_FROM,
            subject="[olist ETL] SUCCESS · "
                    "{{ ti.xcom_pull(task_ids='summarize')['fact_inserted'] }} fact rows · {{ ds }}",
            html_content="""
                {% set r = ti.xcom_pull(task_ids='summarize') %}
                <h3>olist_etl passed all 3 gates</h3>
                <p><b>Run:</b> {{ run_id }} (etl_log run_id {{ r['etl_run_id'] }})<br>
                   <b>Items file:</b> {{ params.items_file or 'data/raw (default)' }}</p>
                <table border="1" cellpadding="4" cellspacing="0">
                  <tr><td>Rows staged (orders + items)</td><td>{{ r['rows_staged'] }}</td></tr>
                  <tr><td>Fact rows inserted</td><td>{{ r['fact_inserted'] }}</td></tr>
                  <tr><td>Quarantined orders</td><td>{{ r['quarantined_orders'] }}</td></tr>
                  <tr><td>Quarantined items</td><td>{{ r['quarantined_items'] }}</td></tr>
                </table>
                <p>{{ r['dw_message'] }}</p>
                {% if r['quarantined_orders'] or r['quarantined_items'] %}
                  <p style="color:#b45309"><b>Some rows were quarantined:</b>
                  staging.orders_quarantine / staging.order_items_quarantine
                  WHERE run_id = '{{ r['etl_run_id'] }}'</p>
                {% endif %}
            """,
            on_failure_callback=None,
        )
        summary >> email_success

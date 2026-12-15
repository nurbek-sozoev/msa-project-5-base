from datetime import datetime, timedelta
import csv

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator

DELIVERIES_CSV = "/opt/airflow/data/deliveries.csv"
EMAIL_TO = "marketing@example.com"

# Письмо об успешном завершении пайплайна
success_email = SmtpNotifier(
    to=EMAIL_TO,
    smtp_conn_id="smtp_default",
    subject="[Airflow] delivery_report завершился успешно",
    html_content="DAG {{ dag.dag_id }}, запуск {{ run_id }} завершился успешно.",
)

# Письмо о неуспешном завершении пайплайна
failure_email = SmtpNotifier(
    to=EMAIL_TO,
    smtp_conn_id="smtp_default",
    subject="[Airflow] delivery_report завершился с ошибкой",
    html_content="DAG {{ dag.dag_id }}, запуск {{ run_id }} завершился с ошибкой.",
)

default_args = {
    "owner": "marketing",
    # Retry-политика для всех шагов пайплайна
    "retries": 3,
    "retry_delay": timedelta(seconds=10),
    "retry_exponential_backoff": True,
}


def read_deliveries(**context):
    if context["params"]["fail"]:
        raise ValueError("Пайплайн запущен с параметром fail=true")

    with open(DELIVERIES_CSV) as f:
        rows = list(csv.DictReader(f))
    print(f"Прочитано доставок из CSV: {len(rows)}")
    return rows


def read_orders(**context):
    # Первая попытка падает специально, чтобы было видно работу retry
    if context["ti"].try_number == 1:
        raise ConnectionError("Не удалось подключиться к базе заказов")

    hook = PostgresHook(postgres_conn_id="orders_db")
    records = hook.get_records("SELECT order_id, amount FROM orders")
    print(f"Прочитано заказов из PostgreSQL: {len(records)}")
    return {str(order_id): float(amount) for order_id, amount in records}


def check_failed_deliveries(**context):
    ti = context["ti"]
    deliveries = ti.xcom_pull(task_ids="read_deliveries")
    orders = ti.xcom_pull(task_ids="read_orders")

    failed = [d for d in deliveries if d["status"] == "FAILED"]
    failed_share = len(failed) / len(deliveries)
    lost_amount = sum(orders.get(d["order_id"], 0) for d in failed)
    print(f"Неуспешных доставок: {len(failed)} из {len(deliveries)}, доля {failed_share:.0%}")
    print(f"Сумма заказов с неуспешной доставкой: {lost_amount}")

    ti.xcom_push(key="failed_count", value=len(failed))
    ti.xcom_push(key="failed_share", value=round(failed_share, 2))
    ti.xcom_push(key="lost_amount", value=lost_amount)

    if failed_share > context["params"]["threshold"]:
        return "send_alert"
    return "save_report"


def save_report(**context):
    ti = context["ti"]
    print("Доля неуспешных доставок в норме, отчёт сохранён")
    print(f"failed_share = {ti.xcom_pull(task_ids='check_failed_deliveries', key='failed_share')}")


with DAG(
    dag_id="delivery_report",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    params={"threshold": 0.1, "fail": False},
    on_success_callback=success_email,
    on_failure_callback=failure_email,
) as dag:
    start = EmptyOperator(task_id="start")

    read_deliveries_task = PythonOperator(task_id="read_deliveries", python_callable=read_deliveries)

    read_orders_task = PythonOperator(task_id="read_orders", python_callable=read_orders)

    check_task = BranchPythonOperator(task_id="check_failed_deliveries", python_callable=check_failed_deliveries)

    send_alert = EmailOperator(
        task_id="send_alert",
        conn_id="smtp_default",
        to=EMAIL_TO,
        subject="[Airflow] Доля неуспешных доставок выше порога",
        html_content=(
            "Неуспешных доставок: {{ ti.xcom_pull(task_ids='check_failed_deliveries', key='failed_count') }}<br>"
            "Доля: {{ ti.xcom_pull(task_ids='check_failed_deliveries', key='failed_share') }}"
            " при пороге {{ params.threshold }}<br>"
            "Сумма заказов: {{ ti.xcom_pull(task_ids='check_failed_deliveries', key='lost_amount') }}"
        ),
    )

    save_report_task = PythonOperator(task_id="save_report", python_callable=save_report)

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> [read_deliveries_task, read_orders_task] >> check_task
    check_task >> [send_alert, save_report_task] >> end

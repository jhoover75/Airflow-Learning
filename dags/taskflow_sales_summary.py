"""TaskFlow example DAG that summarizes a tiny in-memory sales data set."""

import json
from pathlib import Path
from statistics import mean

import pendulum
from airflow.sdk import dag, get_current_context, task

DATA_DIR = Path("/opt/airflow/data")


@dag(
    dag_id="taskflow_sales_summary",
    description="A small extract-transform-load flow using Python decorators.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    tags=["learning", "taskflow", "python"],
)
def taskflow_sales_summary():
    @task
    def extract_orders() -> list[dict[str, object]]:
        """Return a tiny order data set for the tutorial."""
        return [
            {"order_id": 1001, "customer": "Ada", "amount": 125.50},
            {"order_id": 1002, "customer": "Grace", "amount": 99.99},
            {"order_id": 1003, "customer": "Katherine", "amount": 175.25},
        ]

    @task
    def summarize_orders(orders: list[dict[str, object]]) -> dict[str, object]:
        """Compute totals from the extracted orders."""
        amounts = [float(order["amount"]) for order in orders]
        return {
            "order_count": len(orders),
            "total_revenue": round(sum(amounts), 2),
            "average_order_value": round(mean(amounts), 2),
            "customers": [str(order["customer"]) for order in orders],
        }

    @task
    def write_summary(summary: dict[str, object]) -> str:
        """Write the transformed summary to the shared data volume."""
        context = get_current_context()
        logical_date = context["ds"]
        output_path = DATA_DIR / f"sales_summary_{logical_date}.json"

        DATA_DIR.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

        print(f"Wrote summary to {output_path}")
        return str(output_path)

    orders = extract_orders()
    summary = summarize_orders(orders)
    write_summary(summary)


taskflow_sales_summary()

.PHONY: init up down restart ps list-dags test-hello test-sales test-branching logs

init:
	docker compose up airflow-init

up:
	docker compose up -d

down:
	docker compose down --volumes --remove-orphans

restart:
	docker compose down --remove-orphans
	docker compose up -d

ps:
	docker compose ps

list-dags:
	docker compose run --rm airflow-cli dags list

test-hello:
	docker compose run --rm airflow-cli dags test hello_airflow 2026-01-01

test-sales:
	docker compose run --rm airflow-cli dags test taskflow_sales_summary 2026-01-01

test-branching:
	docker compose run --rm airflow-cli dags test branching_quality_check 2026-01-02

logs:
	docker compose logs -f airflow-scheduler airflow-dag-processor airflow-worker

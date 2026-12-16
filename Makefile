.DEFAULT_GOAL := help
.PHONY: help setup libduckdb duckdb-versions up down lint-sql nb notebooks test lint format check clean

DBT := uv run dbt
DBT_DIRS := --project-dir dbt --profiles-dir dbt
CLI := uv run python -m airflow_cosmos
export DBT_SEND_ANONYMOUS_USAGE_STATS := false

help: ## Show available targets
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

setup: ## Install the locked dependencies into .venv
	uv sync

# dbt v2 runs a system libduckdb when there is one, else its own 1.5.4; Python runs duckdb 2.0.0.
SUDO := $(shell [ "$$(id -u)" = 0 ] || echo sudo)

libduckdb: ## Linux: install libduckdb 2.0.0 for dbt (macOS: brew install duckdb)
	$(SUDO) sh scripts/install_libduckdb.sh

duckdb-versions: ## Fail unless dbt and Python run the same DuckDB
	$(CLI) versions

up: ## Start airflow standalone in the background, on http://127.0.0.1:8098 (no login)
	$(CLI) up

down: ## Stop it
	$(CLI) down

lint-sql: ## dbt lint: SQLFluff's rules on the dbt SQL, every finding an error (no data)
	$(DBT) lint $(DBT_DIRS) --target lint --warn-error-options '{"error": "all"}'

nb: ## Open the notebooks in marimo (start Airflow with `make up` first)
	uv run marimo edit notebooks

notebooks: up ## Run every notebook and solution as a script against the standalone
	@for nb in notebooks/*.py notebooks/solutions/*.py; do \
		echo "== $$nb"; uv run python $$nb > /dev/null || exit 1; \
	done

test: ## Tests: the DAG parses as the notebook expects, the audit stops broken deliveries
	uv run pytest -q

lint: ## Lint with ruff
	uv run ruff check .

format: ## Format with ruff
	uv run ruff format .

check: duckdb-versions lint lint-sql test ## No Airflow server needed: DuckDB versions, ruff, dbt lint, pytest
	uv run ruff format --check .

clean: down ## Stop Airflow, remove its home, the data and dbt's target
	rm -rf .airflow data dbt/target dbt/logs .pytest_cache .ruff_cache

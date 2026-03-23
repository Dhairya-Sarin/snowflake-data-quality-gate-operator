.PHONY: help install test test-unit test-integration test-e2e test-cov lint typecheck all clean

help:  ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

install:  ## Install package in editable mode with dev deps
	pip install -e ".[dev]"

# ─── Test tiers ───────────────────────────────────────────────────────

test:  ## Run all tests
	pytest tests/ -v

test-unit:  ## Tier 1: Pure unit tests with mocks only
	pytest tests/test_checks.py tests/test_operator.py tests/test_hook.py -v

test-integration:  ## Tier 2: SQL integration tests with SQLite
	pytest tests/test_checks_integration.py -v

test-e2e:  ## Tier 3: End-to-end operator pipeline tests (mocked)
	pytest tests/test_e2e.py -v

test-local-e2e:  ## Tier 4: Full local E2E with DuckDB (requires: pip install duckdb pyarrow)
	python tests/test_local_e2e.py

test-cov:  ## Run all pytest tests with coverage report
	pytest tests/ -v --cov=airflow_s3_snowflake_quality --cov-report=term-missing --cov-report=html --ignore=tests/test_local_e2e.py

# ─── Code quality ────────────────────────────────────────────────────

lint:  ## Run ruff linter
	ruff check .

typecheck:  ## Run mypy type checker
	mypy airflow_s3_snowflake_quality/

# ─── Combined ────────────────────────────────────────────────────────

all: lint typecheck test-cov  ## Run lint + typecheck + tests with coverage

clean:  ## Remove build artifacts
	rm -rf dist/ build/ *.egg-info htmlcov/ .pytest_cache/ .mypy_cache/ .ruff_cache/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true

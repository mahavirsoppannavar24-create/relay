# Developer entry points. All targets run inside the project virtualenv managed by uv.
UV ?= uv
PYTEST_ARGS ?=

.PHONY: sync lint fmt typecheck test test-unit test-integration check migrate clean

sync:
	$(UV) sync --frozen

lint:
	$(UV) run ruff check src tests bench
	$(UV) run ruff format --check src tests bench

fmt:
	$(UV) run ruff format src tests bench
	$(UV) run ruff check --fix src tests bench

typecheck:
	$(UV) run mypy

# Unit tests: no external services.
test-unit:
	$(UV) run pytest -m "not postgres and not temporal" $(PYTEST_ARGS)

# Integration tests: PostgreSQL (RELAY_TEST_DATABASE_URL) and Temporal's time-skipping server.
test-integration:
	$(UV) run pytest -m "postgres or temporal" $(PYTEST_ARGS)

test:
	$(UV) run pytest $(PYTEST_ARGS)

check: lint typecheck test

migrate:
	$(UV) run relay migrate

clean:
	rm -rf .mypy_cache .ruff_cache .pytest_cache .hypothesis build dist

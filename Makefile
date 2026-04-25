# BEGIN_HEADER
#=======================================================================#
# DESCRIPTION:
#   Dagster OSS pipeline for M&A transaction data. Layers: ingest → stage
#   → model, with asset checks, partitions, a file sensor, and schedules.
#
# USAGE:
#   make install     # create .venv and install the project
#   make dev         # launch dagster dev on localhost:3000
#   make materialize # materialize all non-partitioned assets once
#   make test        # run pytest
#   make lint        # ruff check
#   make clean       # remove .venv and the local DuckDB file
#=======================================================================#
# END_HEADER

SHELL := /bin/bash
.DEFAULT_GOAL := help

PYTHON := .venv/bin/python
UV := uv

#==========================================#
# Utility
#==========================================#
.PHONY: help

help: ## Show help message
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / \
		{printf "  %-15s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

#==========================================#
# Local Development
#==========================================#
.PHONY: install dev materialize materialize-fct test lint

install: ## Create .venv and sync project dependencies from pyproject.toml (+ uv.lock)
	$(UV) sync --extra dev

dev: ## Launch the Dagster UI on localhost:3000
	DAGSTER_ENV=dev $(PYTHON) -m dagster dev -m ma_pipeline.definitions

materialize: ## Rebuild raw + stage + quarantine + non-partitioned model tables
	DAGSTER_ENV=dev $(PYTHON) -m dagster job execute \
		-j refresh_non_partitioned -m ma_pipeline.definitions

materialize-fct: ## Rebuild one year partition of fct_transactions (default: current year)
	DAGSTER_ENV=dev $(PYTHON) -m dagster asset materialize \
		--select 'key:"model/fct_transactions"' \
		--partition $${YEAR:-$$(date +%Y)} \
		-m ma_pipeline.definitions

test: ## Run pytest
	$(PYTHON) -m pytest

lint: ## Run ruff check
	$(PYTHON) -m ruff check src tests

#==========================================#
# Cleanup
#==========================================#
.PHONY: clean

clean: ## Remove .venv and the local DuckDB file
	-rm -rf .venv
	-rm -f warehouse.duckdb

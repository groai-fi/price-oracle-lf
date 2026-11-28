# price-oracle-lf Makefile
# Usage: make <target>

IMAGE_NAME ?= ghcr.io/groai-fi/price-oracle-lf

.PHONY: help install install-dev test test-integration docker-build railway-plan railway-apply

# ── Meta ─────────────────────────────────────────────────────────────────────
help:  ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ── Setup & Testing ──────────────────────────────────────────────────────────
install:  ## Install production dependencies
	uv sync --no-dev

install-dev:  ## Install all dependencies including dev/test extras
	uv sync --extra dev

test:  ## Run offline pytest suite
	uv run --extra dev pytest tests/ --ignore=tests/test_duckdb_s3.py -v --tb=short

test-integration:  ## Run live DuckDB S3 integration test
	uv run --extra dev pytest tests/test_duckdb_s3.py -v

# ── Docker & Railway ─────────────────────────────────────────────────────────
docker-build:  ## Build Docker image locally with VERSION_TAG from pyproject.toml
	@VER=$$(python3 -c 'import tomllib; print(tomllib.load(open("pyproject.toml","rb"))["project"]["version"])') && \
		docker build --build-arg "VERSION_TAG=v$$VER" -t "$(IMAGE_NAME):v$$VER" -t "$(IMAGE_NAME):latest" .

railway-plan:  ## Preview Railway IaC changes without applying
	railway config plan

railway-apply:  ## Apply Railway IaC changes from .railway/railway.ts
	railway config apply

# Changelog

All notable changes to the `price-oracle-lf` service will be documented in this file.

| Version | Date | Commit | Description |
| :------ | :--- | :----- | :---------- |
| Unreleased | 2026-11-29 | `f200d8d` | Publish `linux/amd64` Docker images to GHCR (`ghcr.io/groai-fi/price-oracle-lf`) via GitHub Actions, switch Railway IaC (`.railway/railway.ts`) to image source, add `Makefile`, tighten `.gitignore`/`.dockerignore`, remove tracked `.env.railway.staging`, and update docs/rules. |
| v0.1.7 | 2026-11-28 | `45b4364` | Upgrade `groai-fi-datastore-shared` to `>=0.3.1`, propagate Railway `BUCKET_*` vars to `S3_*`, migrate Railway config to `.railway/railway.ts`, and wire `VERSION_TAG` `ARG`/`ENV` in `Dockerfile`. |
| v0.1.6 | 2026-04-20 | `2db69b9` | Switch to Python 3.12 with `uv.lock` (`uv sync`) for deterministic builds and update start command to run from `.venv`. |
| v0.1.5 | 2026-04-14 | `fd0502a` | Optimize Docker layer caching by installing dependencies before copying source code. |
| v0.1.4 | 2026-04-14 | `1733a6b` | Add startup version logging from `pyproject.toml` and migrate Docker dependency installation to `uv`. |
| v0.1.3 | 2026-04-14 | `1dd50e8` | Upgrade `groai-fi-datastore-shared` (`v0.2.3` -> `v0.2.4`) to fix dataset format compatibility. |
| v0.1.2 | 2026-04-12 | `a98f049` | Add DuckDB S3 integration test, Parquet schema documentation, and sample query guide. |
| v0.1.1 | 2026-04-12 | `dfe9a3a` | Add DuckDB S3 integration and standardize `BUCKET_*` environment variable naming. |
| v0.1.0 | 2026-04-11 | `0e24225` | Initial service implementation (Binance 1m OHLCV to S3 using datastore-shared library via Railway native cron). |

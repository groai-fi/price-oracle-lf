# Changelog

All notable changes to the `price-oracle-lf` service will be documented in this file.

| Version | Date | Commit | Description |
| :------ | :--- | :----- | :---------- |
| v0.1.10 | 2026-12-24 | `v0.1.10` | Patch vulnerable transitive dependencies in `uv.lock` (closing Dependabot PRs `#4`–`#9`): `certifi` `2026.2.25` -> `2026.11.20` (Critical, `CVE-2026-144304`), `idna` `3.11` -> `3.22` (`CVE-2026-45409`), `urllib3` `2.6.3` -> `2.8.1`, `aiohttp` `3.13.5` -> `3.14.5`, `fsspec` `2026.3.0` -> `2026.9.0` (with paired `s3fs` `2026.3.0` -> `2026.9.0`), `multidict` `6.7.1` -> `6.9.1`, and companion `yarl` `1.23.0` -> `1.25.1`. Keeps `groai-fi-datastore-shared` at `0.3.2`. |
| v0.1.9 | 2026-11-29 | `v0.1.9` | Upgrade `groai-fi-datastore-shared` to `>=0.3.2` (Spot `1m` unclosed-candle protection `#13`, `binance-resample-usdm` `#12`/`#14`) and add bidirectional `Datastore.shared` version-sync guardrail in `.agents/rules/service-and-s3-guardrails.md`. |
| v0.1.8 | 2026-11-29 | `838433b` | Add USD-M Perpetual (`1m` + funding) Railway cron entrypoint (`main_usdm.py` / `Price-Oracle-USDM-Cron`), Spot delisting guard, `integration` pytest marker, `linux/amd64` GHCR image publishing via GitHub Actions, Railway IaC (`railway.ts`) image source switch, `Makefile`, `.gitignore`/`.dockerignore` tightening, and docs/rules updates (`f200d8d`, `838433b`). |
| v0.1.7 | 2026-11-28 | `45b4364` | Upgrade `groai-fi-datastore-shared` to `>=0.3.1`, propagate Railway `BUCKET_*` vars to `S3_*`, migrate Railway config to `.railway/railway.ts`, and wire `VERSION_TAG` `ARG`/`ENV` in `Dockerfile`. |
| v0.1.6 | 2026-04-20 | `2db69b9` | Switch to Python 3.12 with `uv.lock` (`uv sync`) for deterministic builds and update start command to run from `.venv`. |
| v0.1.5 | 2026-04-14 | `fd0502a` | Optimize Docker layer caching by installing dependencies before copying source code. |
| v0.1.4 | 2026-04-14 | `1733a6b` | Add startup version logging from `pyproject.toml` and migrate Docker dependency installation to `uv`. |
| v0.1.3 | 2026-04-14 | `1dd50e8` | Upgrade `groai-fi-datastore-shared` (`v0.2.3` -> `v0.2.4`) to fix dataset format compatibility. |
| v0.1.2 | 2026-04-12 | `a98f049` | Add DuckDB S3 integration test, Parquet schema documentation, and sample query guide. |
| v0.1.1 | 2026-04-12 | `dfe9a3a` | Add DuckDB S3 integration and standardize `BUCKET_*` environment variable naming. |
| v0.1.0 | 2026-04-11 | `0e24225` | Initial service implementation (Binance 1m OHLCV to S3 using datastore-shared library via Railway native cron). |

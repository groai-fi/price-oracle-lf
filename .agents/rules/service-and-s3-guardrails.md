# Service & S3 Guardrails — `price-oracle-lf`

Operational safety and boundary invariants for the `price-oracle-lf` Railway cron orchestrator ([`main.py`](../../main.py), [`main_usdm.py`](../../main_usdm.py), [`service/sync.py`](../../service/sync.py), [`service/usdm_sync.py`](../../service/usdm_sync.py), and [`.railway/railway.ts`](../../.railway/railway.ts)).

---

## 1. Upstream Library vs. Service Boundary
- Keep `price-oracle-lf` as a thin cron orchestrator. Never monkey-patch Parquet v3 writers, DuckDB readers, or Binance downloaders locally — fix library behavior upstream in `../Datastore.shared` and upgrade `groai-fi-datastore-shared` in [`pyproject.toml`](../../pyproject.toml).
- Never write Parquet v3 files via `DuckDB COPY`; always rely on `groai-fi-datastore-shared` Parquet v3 writers.

## 2. Dataset & S3 Root Isolation
- Keep Spot ([`service/sync.py`](../../service/sync.py) → `PRICE_ROOT = "prices_v3.parquet"`) and USD-M Perpetual ([`service/usdm_sync.py`](../../service/usdm_sync.py) → `auto_update_usdm_s3` → `usdm_perp_1m_v3.parquet` & `usdm_perp_funding_v3.parquet`) isolated.
- Run any live S3 write/smoke tests exclusively against `*_v3_test.parquet` prefixes and delete test keys immediately afterward (`binance-remove-symbol-s3 ... --yes`).

## 3. Railway Env Propagation, Delisting Guard & Fail-Fast Exit Codes
- Both Spot ([`main.py`](../../main.py) / [`service/sync.py`](../../service/sync.py)) and USD-M ([`main_usdm.py`](../../main_usdm.py) / [`service/usdm_sync.py`](../../service/usdm_sync.py)) entrypoints must call `_sync_s3_env_from_bucket_vars()` (`BUCKET_*` → `S3_*`) before invoking `groai-fi-datastore-shared` and exit non-zero on failure so Railway cron alerts fire.
- Preserve Spot delisting protection in [`service/sync.py`](../../service/sync.py) (`get_active_spot_symbols()` → increment `skipped` while preserving historical S3 data; exchange-level discovery failures increment `failed`).

## 4. Secret, Git & Docker Hygiene
- Never commit `.env`, `.env.*` (only [`.env.example`](../../.env.example) is tracked), credentials, or hardcoded live bucket names in code, tests, or docstrings.
- Remember files already tracked in Git ignore `.gitignore` until explicitly untracked (`git rm --cached`), and keep `.env` / `.env.*` excluded in [`.dockerignore`](../../.dockerignore).

## 5. Railway IaC & GHCR Safety
- Preserve existing Railway service names in [`.railway/railway.ts`](../../.railway/railway.ts) (including the exact spelling `Price-Orace-LF-Cron` alongside `Price-Oracle-USDM-Cron`) to avoid unintended service replacement.
- Always preview infrastructure changes with `make railway-plan` before running `make railway-apply`.

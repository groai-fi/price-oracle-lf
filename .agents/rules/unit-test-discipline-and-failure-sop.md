# Unit Test Discipline & Failure SOP — `price-oracle-lf`

This rule governs Python (`>=3.11`), `uv` (`uv.lock`), `pytest`, and `ruff` verification for the `price-oracle-lf` Railway cron service ([`main.py`](../../main.py), [`service/assets.py`](../../service/assets.py), [`service/sync.py`](../../service/sync.py), [`pyproject.toml`](../../pyproject.toml)). Runtime targets Python `3.12` (`.python-version` `3.12`, [`Dockerfile`](../../Dockerfile) using `python:3.12-slim` + `uv:0.11.6`).

---

## 1. Core Principle: "Stop the Line" (`pytest` + `ruff` + Service Contract)

- **Zero Tolerance for Failing Offline Tests or New Lint Errors**: Every change must pass `uv run --extra dev pytest tests/ --ignore=tests/test_duckdb_s3.py -v --tb=short` with exit code `0` and introduce zero `ruff` issues on modified Python files (`uv tool run ruff check <changed-files>`).
- **Service Contract Invariants**:
  - **Asset registry validation** ([`service/assets.py`](../../service/assets.py)): `assets.json` must be a JSON array where every entry includes `exchange`, `symbol`, and `start_date` (`YYYY/MM/DD`), coerced to `str`.
  - **Railway `BUCKET_*` → `S3_*` env propagation** ([`service/sync.py`](../../service/sync.py)): `_sync_s3_env_from_bucket_vars()` must populate `S3_ENDPOINT_URL`, `S3_BUCKET_NAME`, `S3_ACCESS_KEY_ID`, and `S3_SECRET_ACCESS_KEY` from `BUCKET_ENDPOINT`, `BUCKET_NAME`, `BUCKET_ACCESS_KEY_ID`, and `BUCKET_SECRET_ACCESS_KEY` before calling `groai-fi-datastore-shared`.
  - **Orchestration & error isolation** ([`service/sync.py`](../../service/sync.py), [`main.py`](../../main.py)):
    - `list_s3_symbols()` is called once per exchange against `PRICE_ROOT = "prices_v3.parquet"`.
    - Merge (`merge_symbol`) runs only when `part_count > MERGE_THRESHOLD` (`50`).
    - Single-symbol download failures increment `failed` without aborting remaining symbols; exchange-level `list_s3_symbols()` failures count all symbols in that exchange as failed; merge failures log a warning and do not count as symbol failures.
    - `main.py` exits `0` iff `result["failed"] == 0`, else `1`.
- **Deterministic Offline Execution**: Default unit tests run with **zero live Binance API calls** and **zero live S3 network I/O**, mocking external functions in the `service.sync` namespace and isolating files/env via `tmp_path` and `monkeypatch`.

---

## 2. The 3-Bucket Triage Model

When any `pytest` or `ruff` check fails, classify it before editing code:

```
                            ┌─► 1. Production / Contract Bug ──► Fix service code; KEEP test assertions intact
                            │
[Failed pytest / ruff]  ────┼─► 2. Spec Evolution            ──► Update tests, README, & CHANGELOG together
                            │
                            └─► 3. Harness / Environment     ──► Fix .venv (`uv sync --extra dev`), test ignore, or env
```

### Bucket 1: Production / Orchestration / Contract Bug
- **Symptom**: Broken `assets.json` parsing/validation, missing `BUCKET_*` → `S3_*` mapping, wrong `MERGE_THRESHOLD` (`50`) or `PRICE_ROOT` (`prices_v3.parquet`) behavior, broken error isolation or `main.py` exit code, or `groai-fi-datastore-shared` API mismatch.
- **Resolution**: Fix production Python code in `main.py` or `service/`. **Do not weaken or delete assertions** to force a pass.

### Bucket 2: Intentional Specification Evolution
- **Symptom**: Approved change to `assets.json` schema, `MERGE_THRESHOLD`, `PRICE_ROOT`, `BUCKET_*` env var mapping, or `main.py` exit behavior.
- **Resolution**: Update `tests/`, `README.md`, and `CHANGELOG.md` together to match the approved contract.

### Bucket 3: Test Harness / Environment Flakiness
- **Symptom**: Failure stems from environment setup rather than code under test:
  - Missing `pytest` or stale `.venv` — sync with `uv sync --extra dev`.
  - Accidental execution of `tests/test_duckdb_s3.py` when live Railway S3 credentials are absent or invalid.
  - Leaked `BUCKET_*` / `S3_*` environment variables from missing `monkeypatch` isolation.
- **Resolution**: Fix `.venv` (`uv sync --extra dev`), run with `--ignore=tests/test_duckdb_s3.py` for offline checks, or restore `monkeypatch` isolation while keeping behavioral assertions intact.

---

## 3. Strict Anti-Patterns (Zero-Tolerance Violations)

1. **No Accidental Live S3 or Binance Calls in Offline Runs**:
   - `tests/test_duckdb_s3.py` calls `load_dotenv(".env.railway.production")` at import time and executes a live DuckDB S3 read against `prices_v3.parquet` whenever `BUCKET_*` credentials are present. Always exclude it from offline runs (`--ignore=tests/test_duckdb_s3.py`).
2. **No Committed Secrets or Hardcoded Credentials**:
   - Never commit `.env` or `.env.*` files (only `.env.example` is tracked) and never hardcode `BUCKET_*`, `S3_*`, or `BINANCE_*` credentials in tests or production code.
3. **No Skipping or Weakening Assertions**:
   - NEVER add `@pytest.mark.skip`, `@pytest.mark.xfail` to hide failures, commented-out `assert` checks, or trivial `assert True` placeholders.
4. **Patch Target & State Isolation Discipline**:
   - Mock external dependencies in the `service.sync` namespace (where `list_s3_symbols`, `download_symbol`, `count_parts_s3`, and `merge_symbol` are imported).
   - Use `tmp_path` for temporary `assets.json` files and `monkeypatch.setenv` / `monkeypatch.delenv` so environment mutations never bleed across tests.

---

## 4. Safety Guard & Required Offline Coverage

### Safety Guard
- **Default safe offline command**:
  ```bash
  uv run --extra dev pytest tests/ --ignore=tests/test_duckdb_s3.py -v --tb=short
  ```
- **Opt-in live DuckDB S3 read check** (only when live S3 read verification is explicitly requested):
  ```bash
  uv run --extra dev pytest tests/test_duckdb_s3.py -v
  ```

### Required Offline Coverage (`22` unit tests)
- **`tests/test_assets.py` (11 tests)**: valid loading (single and multiple assets), string coercion, extra fields ignored, missing file (`FileNotFoundError`), malformed JSON (`ValueError`), non-array root (`ValueError`), missing `exchange` / `symbol` / `start_date`, and entry index in validation error messages.
- **`tests/test_sync.py` (11 tests)**: new vs. existing symbol download paths, `MERGE_THRESHOLD` boundary (`>`, `==`, `<`), single-symbol download failure isolation, non-fatal merge failure, exchange-level `list_s3_symbols` failure, non-zero `failed` signaling `exit(1)`, one `list_s3_symbols` call per exchange, and `BUCKET_*` → `S3_*` env var propagation.

---

## 5. 5-Step Debugging & Verification SOP (`uv` + `pytest` + `ruff`)

1. **Sync the dev environment**:
   ```bash
   uv sync --extra dev
   ```
2. **Reproduce the failure in isolation**:
   ```bash
   uv run --extra dev pytest tests/test_sync.py -k "<test_name>" -v --tb=long
   ```
3. **Inspect the full traceback**: Classify into Bucket 1 (code/contract bug), Bucket 2 (spec evolution), or Bucket 3 (harness/env).
4. **Apply a surgical fix**: Keep changes tightly scoped to the verified root cause; preserve existing comments and service invariants.
5. **Run the full offline suite and lint modified Python files before reporting completion**:
   ```bash
   uv run --extra dev pytest tests/ --ignore=tests/test_duckdb_s3.py -v --tb=short && uv tool run ruff check <changed-py-files>
   ```
   Verify exit code `0` (`22 passed`, `0 failed`) after the final edit.

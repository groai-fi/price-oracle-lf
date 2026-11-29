# price-oracle-lf

A periodic market data service that incrementally pulls **Binance Spot** 1-minute OHLCV candles from the Binance REST API and stores them in a Railway S3 BUCKET (`prices_v3.parquet`).

It utilizes the [`groai-fi-datastore-shared`](https://github.com/groai-fi/datastore.shared) library (`>=0.3.2`) as the underlying data layer to efficiently manage Hive-partitioned Parquet files on S3. Alongside the automated Spot cron job, the bundled library provides S3 CLIs for **Spot**, **USD-M Perpetual 1m klines**, and **USD-M Perpetual Funding Rates**.

## Features
- **S3-Native**: Never relies on local volume storage; data goes directly to S3.
- **Incremental Sync**: Automatically tracks the `MAX(date)` of data already in S3 and resumes downloads from there.
- **Auto-Merge**: Merges Parquet files when reaching 50+ fragments for optimization.
- **Extensible Registry**: Tokens are tracked via an `assets.json` configuration file, which maps exchanges, symbols, and start dates.

## Architecture & Flow
Triggered natively by two isolated Railway cron jobs (each defaulting to every 8 hours):
- **`Price-Orace-LF-Cron` (`python main.py`)**: Automates **Binance Spot** 1m sync via `assets.json`:
  1. `service/assets.py` loads `assets.json`
  2. Connects to S3 to discover what symbols are currently tracked
  3. Checks Binance `get_active_spot_symbols()` once per exchange and skips delisted/inactive symbols (preserving historical S3 data)
  4. For existing active symbols: incremental load based on max date; for new symbols: initial seeding from `start_date`
  5. Optional Parquet parts compaction (if >50 fragments are detected)
- **`Price-Oracle-USDM-Cron` (`python main_usdm.py`)**: Automates **Binance USD-M Perpetual** incremental 1m klines and funding rate sync (`--dataset all`):
  1. Propagates Railway `BUCKET_*` environment variables to `S3_*`
  2. Delegates to `groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3` (auto-discovers seeded S3 symbols, skips delisted perpetuals, compacts >50 parts, and exits non-zero on failure)

## Local Development
1. Create a `.env` file by copying the template:
   ```bash
   cp .env.example .env
   ```
2. Fill out the `BINANCE_API_KEY`, `BINANCE_API_SECRET`, and `BUCKET_*` values.
3. Install dependencies with `uv`:
   ```bash
   make install-dev
   # or: uv sync --extra dev
   ```
4. Run offline unit tests (excludes live S3 integration test):
   ```bash
   make test
   # opt-in live DuckDB S3 read check: make test-integration
   ```
5. Trigger a sync locally:
   ```bash
   uv run python main.py
   ```

## CLI Usage (Spot, USD-M Perpetual & Funding Rate)

`groai-fi-datastore-shared>=0.3.2` installs S3 CLI entrypoints into the `uv` environment. Unlike `main.py` (which maps Railway's `BUCKET_*` variables and loads `.env` automatically), the standalone CLIs read `S3_*` variables (`S3_ENDPOINT_URL`, `S3_BUCKET_NAME`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`) plus `BINANCE_API_KEY` and `BINANCE_API_SECRET` directly from your shell:

```bash
set -a && source .env && set +a
export S3_ENDPOINT_URL="$BUCKET_ENDPOINT"
export S3_BUCKET_NAME="$BUCKET_NAME"
export S3_ACCESS_KEY_ID="$BUCKET_ACCESS_KEY_ID"
export S3_SECRET_ACCESS_KEY="$BUCKET_SECRET_ACCESS_KEY"
```

### Datasets Overview

| Dataset | S3 Root Prefix | Default `--exchange` | Granularity / Contents | Automation |
| :--- | :--- | :--- | :--- | :--- |
| **Spot** | `prices_v3.parquet` | `Binance` | 1m Spot OHLCV candles (`open`, `high`, `low`, `close`, `volume`) | Railway cron (`main.py`) & CLI |
| **USD-M Perpetual (1m)** | `usdm_perp_1m_v3.parquet` | `BinanceUSDM` | 1m USDT-margined perpetual futures extended klines (OHLCV + quote volume, trade count, taker-buy volumes) | Railway cron (`main_usdm.py`) & CLI |
| **USD-M Funding Rate** | `usdm_perp_funding_v3.parquet` | `BinanceUSDM` | Perpetual funding settlement history (`funding_rate`, `mark_price` at each UTC settlement interval, typically 8h) | Railway cron (`main_usdm.py`) & CLI |

### 1. Spot (1m OHLCV)

Tracks Binance Spot market 1-minute candles under `s3://<bucket>/prices_v3.parquet/exchange=Binance/symbol=<SYMBOL>/`. Resumes incrementally from S3 `MAX(date)` if data exists, or seeds from `--start-date` if empty.

- **Download / update a single Spot symbol**:
  ```bash
  uv run binance-download-price-s3 --symbol BTCUSDT --tframe 1m --start-date 2024/01/01
  ```
  Key flags:
  - `--symbol`: Trading pair symbol, e.g. `BTCUSDT` (required).
  - `--tframe`: Kline timeframe (default: `1m`).
  - `--bucket`: S3 bucket name (default: `$S3_BUCKET_NAME`).
  - `--price-root`: S3 root prefix (default: `prices_v3.parquet`).
  - `--start-date`: Fallback start date `YYYY/MM/DD`, used only when no S3 data exists.
  - `--exchange`: Exchange partition label (default: `Binance`).

- **Auto-update and compact all S3-tracked Spot symbols**:
  ```bash
  uv run binance-auto-update-s3 --exchange Binance --tframe 1m
  ```
  Key flags:
  - `--merge-threshold`: Part count above which compaction runs (default: `50`).
  - `--skip-symbols`: Comma-separated symbols to skip (e.g. `LUNAUSDT,FTTUSDT`).
  - `--include-inactive`: Bypass the Binance `exchangeInfo` `TRADING` status check.

### 2. USD-M Perpetual 1m Klines

Tracks Binance USDT-margined (`USD-M`) perpetual futures extended 1m klines under `s3://<bucket>/usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=<SYMBOL>/`. Alongside OHLCV, each row stores `quote_asset_volume`, `number_of_trades`, `taker_buy_base_asset_volume`, and `taker_buy_quote_asset_volume`. The CLI strictly enforces `1m` storage — resample downstream (for example, in DuckDB) for `15m`, `1h`, `4h`, or `1d`.

- **Download / update a single USD-M perpetual symbol**:
  ```bash
  uv run binance-download-usdm-perp-1m-s3 --symbol BTCUSDT --start-date 2020/01/01
  ```
  Key flags:
  - `--symbol`: Futures symbol, e.g. `BTCUSDT` (required).
  - `--tframe`: Kline timeframe (default: `1m`; `1m`-only is enforced by the CLI).
  - `--bucket`: S3 bucket name (default: `$S3_BUCKET_NAME`).
  - `--price-root`: S3 root prefix (default: `usdm_perp_1m_v3.parquet`).
  - `--start-date`: Fallback start date `YYYY/MM/DD` when no S3 data exists (default: `2020/01/01`).
  - `--end-date`: Optional end date `YYYY/MM/DD` (UTC midnight); defaults to current UTC time.
  - `--exchange`: Exchange partition label (default: `BinanceUSDM`).
  - `--pause`: Seconds to sleep between paginated API requests (default: `0.15`).
  - `--chunk-rows`: Upload a Parquet part file every N rows during backfills (default: `100000`).

### 3. USD-M Perpetual Funding Rates

Tracks historical funding rate settlements for Binance USD-M perpetual futures under `s3://<bucket>/usdm_perp_funding_v3.parquet/exchange=BinanceUSDM/symbol=<SYMBOL>/`. Each row records `funding_rate` and `mark_price` at the UTC settlement timestamp (typically every 8h, or 4h/1h depending on the contract). When S3 data already exists, updates resume from `MAX(date) + 1ms`.

- **Download / update funding rates for a single symbol**:
  ```bash
  uv run binance-download-usdm-perp-funding-s3 --symbol BTCUSDT --start-date 2019/09/01
  ```
  Key flags:
  - `--symbol`: Futures symbol, e.g. `BTCUSDT` (required).
  - `--bucket`: S3 bucket name (default: `$S3_BUCKET_NAME`).
  - `--funding-root`: S3 root prefix (default: `usdm_perp_funding_v3.parquet`).
  - `--start-date`: Fallback start date `YYYY/MM/DD` when no S3 data exists (default: `2019/09/01`).
  - `--end-date`: Optional end date `YYYY/MM/DD` (UTC midnight); defaults to current UTC time.
  - `--exchange`: Exchange partition label (default: `BinanceUSDM`).
  - `--pause`: Seconds to sleep between paginated API requests (default: `0.1`).
  - `--chunk-rows`: Upload a Parquet part file every N rows during backfills (default: `100000`).

### 4. USD-M Auto-Update (1m Klines & Funding Together)

Discovers USD-M symbols already tracked on S3 and runs incremental downloads plus part compaction across klines, funding rates, or both:

```bash
uv run binance-auto-update-usdm-s3 --dataset all
```

Key flags:
- `--dataset {all,klines,funding}`: Which USD-M datasets to update (default: `all`).
- `--price-root`: Root prefix for USD-M 1m klines (default: `usdm_perp_1m_v3.parquet`).
- `--funding-root`: Root prefix for USD-M funding rates (default: `usdm_perp_funding_v3.parquet`).
- `--exchange`: Exchange label (default: `BinanceUSDM`).
- `--merge-threshold`: Part count that triggers a merge (default: `50`).
- `--pause` (default: `0.15`), `--chunk-rows` (default: `100000`), `--skip-symbols`, and `--include-inactive` (bypasses `futures_exchange_info` `TRADING` check).

### 5. Shared S3 Inspection & Maintenance CLIs

These utilities work across **Spot**, **USD-M 1m klines**, and **USD-M Funding Rates** by passing `--price-root` and `--exchange`:

- **List tracked symbols, latest UTC timestamp, and part counts**:
  ```bash
  uv run binance-list-symbols-s3 --price-root usdm_perp_1m_v3.parquet --exchange BinanceUSDM
  ```
- **Compact fragmented Parquet parts into `part.00000.parquet` (preserving dataset schema)**:
  ```bash
  uv run binance-merge-parquet-s3 --price-root usdm_perp_funding_v3.parquet --exchange BinanceUSDM --symbol BTCUSDT
  ```
- **Remove a symbol or UTC date range (always preview with `--dry-run`; pass `--yes` to apply)**:
  ```bash
  uv run binance-remove-symbol-s3 --price-root prices_v3.parquet --exchange Binance --symbol BTCUSDT --start-date 2026/01/01 --end-date 2026/01/02 --dry-run
  ```

## Deployment & Releases (GHCR + Railway)
Both `Price-Orace-LF-Cron` (`python main.py`) and `Price-Oracle-USDM-Cron` (`python main_usdm.py`) run on Railway (`production`, `0 */8 * * *`) from the same public container image `ghcr.io/groai-fi/price-oracle-lf:latest` managed via [`.railway/railway.ts`](.railway/railway.ts). Using GHCR avoids Railway's internal image registry expiry on long-idle cron jobs and requires no `RAILWAY_TOKEN` in GitHub Actions.

- **Publish workflow**: [`.github/workflows/publish-ghcr.yml`](.github/workflows/publish-ghcr.yml) builds `linux/amd64`, bakes `VERSION_TAG` into the container `ENV`, and pushes both `:<version_tag>` and `:latest` to `ghcr.io/groai-fi/price-oracle-lf` using the built-in `GITHUB_TOKEN`.
- **Release flow**:
  1. Bump `version` in `pyproject.toml` and run `uv lock`.
  2. Commit, tag `vX.Y.Z`, and push (`git push origin main vX.Y.Z`) — this triggers `Publish Docker Image to GHCR`. *(You can also trigger a build manually via `workflow_dispatch`.)*
  3. Railway picks up `:latest` automatically when **Auto Updates** is enabled under **Service → Settings → Source** (or redeploy manually).
- **Infrastructure changes**: Preview and apply `.railway/railway.ts` updates with:
  ```bash
  make railway-plan
  make railway-apply
  ```
- **Local Docker sanity build**:
  ```bash
  make docker-build
  ```

## Data Usage Example (Python & DuckDB)

With `groai-fi-datastore-shared>=0.3.2`, you can easily interact with the Parquet data directly from the S3 bucket using the built-in DuckDB integration. Railway provides `BUCKET_` environment variables which need to be mapped to the `S3_` variables expected by the library.

Here is a Python example that connects directly to S3 and resamples the 1m OHLCV data to 10m intervals:

```python
import os
import duckdb
from dotenv import load_dotenv
from groai_fi_datastore_shared.Binance.cli.s3_utils import configure_duckdb_s3

# 1. Load credentials from your Railway environment equivalent
load_dotenv(".env.railway.production")

# 2. Map Railway's BUCKET_ vars to the S3_ vars expected by the library
os.environ["S3_ENDPOINT_URL"] = os.environ.get("BUCKET_ENDPOINT", "")
os.environ["S3_BUCKET_NAME"] = os.environ.get("BUCKET_NAME", "")
os.environ["S3_ACCESS_KEY_ID"] = os.environ.get("BUCKET_ACCESS_KEY_ID", "")
os.environ["S3_SECRET_ACCESS_KEY"] = os.environ.get("BUCKET_SECRET_ACCESS_KEY", "")

# 3. Initialize DuckDB and automatically configure HTTPFS + S3 keys
con = duckdb.connect()
configure_duckdb_s3(con)

# 4. Query and resample 1m data to 10m candles (e.g. BTCUSDT)
bucket = os.environ["S3_BUCKET_NAME"]
path = f"s3://{bucket}/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/**/*.parquet"

query = f"""
    WITH base AS (
        SELECT *
        FROM read_parquet('{path}', hive_partitioning=true)
        ORDER BY date
    ),
    bucketed AS (
        SELECT
            epoch_ms((epoch_ms(date) // 600000) * 600000) AS bucket_time,
            open, high, low, close, volume
        FROM base
    )
    SELECT
        bucket_time,
        first(open  ORDER BY bucket_time) AS open,
        max(high)                         AS high,
        min(low)                          AS low,
        last(close  ORDER BY bucket_time) AS close,
        sum(volume)                       AS volume
    FROM bucketed
    GROUP BY bucket_time
    ORDER BY bucket_time DESC
    LIMIT 5
"""

resampled_df = con.execute(query).df()
print(resampled_df)

con.close()
```

### Parquet Schema

#### Spot 1m OHLCV (`prices_v3.parquet`)

| Column | Type | Nullable | Description | Location |
| :--- | :--- | :--- | :--- | :--- |
| `exchange` | `VARCHAR` | YES | Partitioning key for the exchange (e.g., `'Binance'`) | **Hive Partition (S3 Path Only)** |
| `symbol` | `VARCHAR` | YES | Partitioning key for the asset symbol (e.g., `'BTCUSDT'`) | **Hive Partition (S3 Path Only)** |
| `date` | `TIMESTAMP WITH TIME ZONE` | YES | The candle open time in UTC (Parquet Index) | **Inside File** |
| `yymm` | `VARCHAR` | YES | Year-month partitioning key (e.g., `'2604'`) (Dict-encoded) | **Inside File** |
| `open` | `DOUBLE` | YES | Opening price for the candle | **Inside File** |
| `high` | `DOUBLE` | YES | Highest price during the candle | **Inside File** |
| `low` | `DOUBLE` | YES | Lowest price during the candle | **Inside File** |
| `close` | `DOUBLE` | YES | Closing price for the candle | **Inside File** |
| `volume` | `DOUBLE` | YES | Trading volume during the candle | **Inside File** |

#### USD-M Perpetual 1m Klines (`usdm_perp_1m_v3.parquet`)

| Column | Type | Nullable | Description | Location |
| :--- | :--- | :--- | :--- | :--- |
| `exchange` | `VARCHAR` | YES | Partitioning key for the exchange (default: `'BinanceUSDM'`) | **Hive Partition (S3 Path Only)** |
| `symbol` | `VARCHAR` | YES | Partitioning key for the futures symbol (e.g., `'BTCUSDT'`) | **Hive Partition (S3 Path Only)** |
| `date` | `TIMESTAMP WITH TIME ZONE` | YES | The candle open time in UTC (Parquet Index) | **Inside File** |
| `yymm` | `VARCHAR` | YES | Year-month partitioning key (e.g., `'2604'`) (Dict-encoded) | **Inside File** |
| `open` | `DOUBLE` | YES | Opening price for the candle | **Inside File** |
| `high` | `DOUBLE` | YES | Highest price during the candle | **Inside File** |
| `low` | `DOUBLE` | YES | Lowest price during the candle | **Inside File** |
| `close` | `DOUBLE` | YES | Closing price for the candle | **Inside File** |
| `volume` | `DOUBLE` | YES | Base asset trading volume during the candle | **Inside File** |
| `quote_asset_volume` | `DOUBLE` | YES | Quote asset trading volume during the candle | **Inside File** |
| `number_of_trades` | `BIGINT` | YES | Number of trades executed during the candle | **Inside File** |
| `taker_buy_base_asset_volume` | `DOUBLE` | YES | Taker buy base asset volume | **Inside File** |
| `taker_buy_quote_asset_volume` | `DOUBLE` | YES | Taker buy quote asset volume | **Inside File** |

#### USD-M Perpetual Funding Rates (`usdm_perp_funding_v3.parquet`)

| Column | Type | Nullable | Description | Location |
| :--- | :--- | :--- | :--- | :--- |
| `exchange` | `VARCHAR` | YES | Partitioning key for the exchange (default: `'BinanceUSDM'`) | **Hive Partition (S3 Path Only)** |
| `symbol` | `VARCHAR` | YES | Partitioning key for the futures symbol (e.g., `'BTCUSDT'`) | **Hive Partition (S3 Path Only)** |
| `date` | `TIMESTAMP WITH TIME ZONE` | YES | Funding settlement timestamp in UTC (Parquet Index) | **Inside File** |
| `yymm` | `VARCHAR` | YES | Year-month partitioning key (e.g., `'2604'`) (Dict-encoded) | **Inside File** |
| `funding_rate` | `DOUBLE` | YES | Settled funding rate for the interval | **Inside File** |
| `mark_price` | `DOUBLE` | YES | Contract mark price at settlement | **Inside File** |

### Read Example Result (10m Resampled DataFrame)

Using the example query above returns a Pandas DataFrame matching this structure:

| bucket_time | open | high | low | close | volume |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 2026-04-12 00:00:00 | 73043.16 | 73043.17 | 72939.03 | 72946.90 | 81.35 |
| 2026-04-11 23:50:00 | 73062.00 | 73067.73 | 73009.45 | 73043.16 | 62.93 |
| 2026-04-11 23:40:00 | 73133.96 | 73133.96 | 73060.31 | 73062.00 | 36.31 |
| 2026-04-11 23:30:00 | 73136.00 | 73176.40 | 73082.20 | 73133.96 | 70.79 |
| 2026-04-11 23:20:00 | 73123.64 | 73210.00 | 73123.64 | 73136.00 | 33.57 |

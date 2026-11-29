"""
tests/test_duckdb_s3.py

Integration test to verify DuckDB can successfully connect to the Railway S3 bucket,
read the partitioned Parquet files, and resample the 1m OHLCV data into 10m intervals.

These tests require live S3 credentials via `.env.railway.production` or similar, 
and will be skipped if the necessary environment variables are not found.
"""
import os

import duckdb
import pytest
from dotenv import dotenv_values
from groai_fi_datastore_shared.Binance.cli.s3_utils import configure_duckdb_s3

# Inspect Railway config without mutating os.environ at import time so
# offline runs (`pytest -m "not integration"`) remain cleanly isolated.
_DOTENV_VALUES = dotenv_values(".env.railway.production")


def _get_cred(key: str) -> str:
    return os.environ.get(key) or (_DOTENV_VALUES.get(key) or "")


# Check if we have S3 credentials in the environment or .env.railway.production
HAS_S3_CREDS = bool(
    _get_cred("BUCKET_ENDPOINT")
    and _get_cred("BUCKET_NAME")
    and _get_cred("BUCKET_ACCESS_KEY_ID")
)


@pytest.mark.integration
@pytest.mark.skipif(not HAS_S3_CREDS, reason="Requires Railway S3 bucket credentials")
def test_duckdb_s3_resample_10m(monkeypatch):
    """Verify DuckDB can connect, read parquet, and perform 10m resampling."""
    # 1. Map Railway's BUCKET_ vars to the S3_ vars expected by the library
    monkeypatch.setenv("S3_ENDPOINT_URL", _get_cred("BUCKET_ENDPOINT"))
    monkeypatch.setenv("S3_BUCKET_NAME", _get_cred("BUCKET_NAME"))
    monkeypatch.setenv("S3_ACCESS_KEY_ID", _get_cred("BUCKET_ACCESS_KEY_ID"))
    monkeypatch.setenv("S3_SECRET_ACCESS_KEY", _get_cred("BUCKET_SECRET_ACCESS_KEY"))

    # 2. Initialize DuckDB and automatically configure HTTPFS + S3 keys
    con = duckdb.connect()
    configure_duckdb_s3(con)

    # 3. Query and resample 1m data to 10m candles (e.g. BTCUSDT)
    bucket = os.environ["S3_BUCKET_NAME"]
    # We use limit 5 to ensure the test is fast and doesn't pull the whole historical dataset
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
    con.close()

    # 4. Asserts
    assert not resampled_df.empty, "DataFrame should not be empty"
    assert len(resampled_df) <= 5, "Should have maximum 5 rows due to LIMIT 5"
    
    # Check expected schema
    expected_columns = ["bucket_time", "open", "high", "low", "close", "volume"]
    for col in expected_columns:
        assert col in resampled_df.columns, f"Missing expected column: {col}"
        
    # Check that volume is positive and high is >= low
    assert (resampled_df["volume"] >= 0).all(), "Volume should be non-negative"
    assert (resampled_df["high"] >= resampled_df["low"]).all(), "High should be >= Low"

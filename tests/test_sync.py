"""
tests/test_sync.py

Unit tests for service/sync.py.

All external calls (S3, Binance API, DuckDB) are mocked so these tests run
without credentials or network access. The patch targets are in the
`service.sync` namespace (where the names are imported).
"""
import json
import logging
import os
from unittest.mock import patch

import pytest

from service.sync import MERGE_THRESHOLD, run_sync

# ── Helpers ───────────────────────────────────────────────────────────────────

MOCK_BUCKET = "test-bucket"

DEFAULT_ACTIVE_SPOT_SYMBOLS = {"BTCUSDT", "ETHUSDT", "SOLUSDT"}

TWO_ASSETS = [
    {"exchange": "Binance", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
    {"exchange": "Binance", "symbol": "ETHUSDT", "start_date": "2019/01/01"},
]


@pytest.fixture()
def assets_file(tmp_path):
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(TWO_ASSETS))
    return str(f)


@pytest.fixture(autouse=True)
def set_bucket_env(monkeypatch):
    monkeypatch.setenv("BUCKET_NAME", MOCK_BUCKET)


@pytest.fixture(autouse=True)
def mock_active_spot_symbols():
    """Prevent accidental live Binance exchangeInfo calls across unit tests."""
    with patch(
        "service.sync.get_active_spot_symbols",
        return_value=set(DEFAULT_ACTIVE_SPOT_SYMBOLS),
    ) as mock_active:
        yield mock_active


# ── New-symbol path ───────────────────────────────────────────────────────────

def test_new_symbols_use_asset_start_date(assets_file):
    """When S3 is empty, both symbols are seeded from their start_date."""
    with (
        patch("service.sync.list_s3_symbols", return_value=[]) as mock_list,
        patch("service.sync.download_symbol", return_value=100) as mock_dl,
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol") as mock_merge,
    ):
        result = run_sync(assets_file)

    assert result["success"] == 2
    assert result["skipped"] == 0
    assert result["failed"] == 0
    assert result["new_rows"] == 200  # 100 rows × 2 symbols
    assert mock_dl.call_count == 2

    # list_s3_symbols should be called once per exchange (not once per symbol)
    mock_list.assert_called_once()
    # merge should NOT be triggered (part_count=1 < threshold)
    mock_merge.assert_not_called()


# ── Existing-symbol path ──────────────────────────────────────────────────────

def test_existing_symbols_still_call_download(assets_file):
    """Symbols already on S3 are passed to download_symbol (which auto-resumes)."""
    with (
        patch("service.sync.list_s3_symbols", return_value=["BTCUSDT", "ETHUSDT"]),
        patch("service.sync.download_symbol", return_value=5) as mock_dl,
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        result = run_sync(assets_file)

    assert result["success"] == 2
    assert result["failed"] == 0
    assert result["new_rows"] == 10  # 5 rows × 2 symbols
    assert mock_dl.call_count == 2


# ── Merge threshold ───────────────────────────────────────────────────────────

def test_merge_triggered_when_parts_exceed_threshold(assets_file):
    """Merge is called when part count is strictly above MERGE_THRESHOLD."""
    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", return_value=10),
        patch("service.sync.count_parts_s3", return_value=MERGE_THRESHOLD + 1),
        patch("service.sync.merge_symbol") as mock_merge,
    ):
        result = run_sync(assets_file)

    assert result["success"] == 2
    assert mock_merge.call_count == 2   # once per symbol


def test_merge_not_triggered_at_threshold(assets_file):
    """Merge is NOT called when part count equals MERGE_THRESHOLD exactly."""
    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", return_value=10),
        patch("service.sync.count_parts_s3", return_value=MERGE_THRESHOLD),
        patch("service.sync.merge_symbol") as mock_merge,
    ):
        run_sync(assets_file)

    mock_merge.assert_not_called()


def test_merge_not_triggered_below_threshold(assets_file):
    """Merge is NOT called when part count is below MERGE_THRESHOLD."""
    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", return_value=10),
        patch("service.sync.count_parts_s3", return_value=5),
        patch("service.sync.merge_symbol") as mock_merge,
    ):
        run_sync(assets_file)

    mock_merge.assert_not_called()


# ── Error isolation ───────────────────────────────────────────────────────────

def test_download_failure_for_one_symbol_does_not_abort_others(assets_file):
    """A failed download increments 'failed' but the next symbol is still processed."""
    call_count = {"n": 0}

    def flaky_download(**kwargs):
        call_count["n"] += 1
        if call_count["n"] == 1:
            raise RuntimeError("Binance API timeout")
        return 50

    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", side_effect=flaky_download),
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        result = run_sync(assets_file)

    assert result["failed"] == 1   # first symbol failed
    assert result["success"] == 1  # second symbol succeeded
    assert result["new_rows"] == 50


def test_merge_failure_does_not_count_as_symbol_failure(assets_file):
    """Merge errors are warnings only — the symbol still counts as success."""
    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", return_value=10),
        patch("service.sync.count_parts_s3", return_value=MERGE_THRESHOLD + 1),
        patch("service.sync.merge_symbol", side_effect=RuntimeError("merge error")),
    ):
        result = run_sync(assets_file)

    # Both symbols downloaded successfully — merge failure is non-fatal
    assert result["success"] == 2
    assert result["failed"] == 0


def test_list_s3_symbols_failure_skips_entire_exchange(tmp_path, monkeypatch):
    """If S3 listing fails for an exchange, all its symbols are counted as failed."""
    data = [
        {"exchange": "Binance", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
        {"exchange": "Binance", "symbol": "ETHUSDT", "start_date": "2019/01/01"},
    ]
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(data))

    with (
        patch("service.sync.list_s3_symbols", side_effect=Exception("S3 unreachable")),
        patch("service.sync.download_symbol") as mock_dl,
    ):
        result = run_sync(str(f))

    # No downloads should have been attempted
    mock_dl.assert_not_called()
    assert result["failed"] == 2
    assert result["success"] == 0


# ── All failures → exit code 1 ────────────────────────────────────────────────

def test_all_failures_returns_nonzero_failed(assets_file):
    """run_sync result['failed'] > 0 signals main() to exit(1)."""
    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", side_effect=Exception("fatal")),
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        result = run_sync(assets_file)

    assert result["failed"] == 2
    assert result["success"] == 0
    assert result["failed"] > 0   # main() would exit(1)


# ── S3 call efficiency ────────────────────────────────────────────────────────

def test_list_s3_symbols_called_once_per_exchange_not_per_symbol(tmp_path):
    """list_s3_symbols() must be called once per exchange group, not once per symbol."""
    data = [
        {"exchange": "Binance", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
        {"exchange": "Binance", "symbol": "ETHUSDT", "start_date": "2019/01/01"},
        {"exchange": "Binance", "symbol": "SOLUSDT", "start_date": "2021/01/01"},
    ]
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(data))

    with (
        patch("service.sync.list_s3_symbols", return_value=[]) as mock_list,
        patch("service.sync.download_symbol", return_value=0),
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        run_sync(str(f))

    # 3 symbols, all same exchange → only 1 S3 list call
    assert mock_list.call_count == 1


# ── Bucket → S3 env var propagation ───────────────────────────────────────────

def test_bucket_env_vars_propagate_to_s3_vars(assets_file, monkeypatch):
    """BUCKET_* variables must populate S3_* variables expected by datastore-shared."""
    for s3_var in ("S3_ENDPOINT_URL", "S3_BUCKET_NAME", "S3_ACCESS_KEY_ID", "S3_SECRET_ACCESS_KEY"):
        monkeypatch.delenv(s3_var, raising=False)

    monkeypatch.setenv("BUCKET_ENDPOINT", "https://t3.example.invalid")
    monkeypatch.setenv("BUCKET_NAME", "live-bucket")
    monkeypatch.setenv("BUCKET_ACCESS_KEY_ID", "test-ak")
    monkeypatch.setenv("BUCKET_SECRET_ACCESS_KEY", "test-sk")

    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.download_symbol", return_value=0),
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        run_sync(assets_file)

    assert os.environ["S3_ENDPOINT_URL"] == "https://t3.example.invalid"
    assert os.environ["S3_BUCKET_NAME"] == "live-bucket"
    assert os.environ["S3_ACCESS_KEY_ID"] == "test-ak"
    assert os.environ["S3_SECRET_ACCESS_KEY"] == "test-sk"


# ── Spot delisting guard ──────────────────────────────────────────────────────

def test_delisted_spot_symbol_is_skipped_not_failed(tmp_path, caplog):
    """Inactive/delisted Binance Spot symbols are skipped cleanly and not counted as failed."""
    data = [
        {"exchange": "Binance", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
        {"exchange": "Binance", "symbol": "LUNAUSDT", "start_date": "2020/01/01"},
    ]
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(data))

    with (
        caplog.at_level(logging.WARNING),
        patch("service.sync.list_s3_symbols", return_value=["BTCUSDT", "LUNAUSDT"]),
        patch("service.sync.get_active_spot_symbols", return_value={"BTCUSDT"}),
        patch("service.sync.download_symbol", return_value=12) as mock_dl,
        patch("service.sync.count_parts_s3", return_value=1) as mock_parts,
        patch("service.sync.merge_symbol") as mock_merge,
    ):
        result = run_sync(str(f))

    assert result == {"success": 1, "skipped": 1, "failed": 0, "new_rows": 12}
    mock_dl.assert_called_once()
    assert mock_dl.call_args.kwargs["symbol"] == "BTCUSDT"
    mock_parts.assert_called_once()
    mock_merge.assert_not_called()
    assert "LUNAUSDT" in caplog.text
    assert "historical S3 data preserved" in caplog.text


def test_all_delisted_spot_symbols_do_not_fail(assets_file):
    """If every tracked Spot symbol is delisted, all are skipped and failed remains 0."""
    with (
        patch("service.sync.list_s3_symbols", return_value=["BTCUSDT", "ETHUSDT"]),
        patch("service.sync.get_active_spot_symbols", return_value={"SOLUSDT"}),
        patch("service.sync.download_symbol") as mock_dl,
        patch("service.sync.count_parts_s3") as mock_parts,
        patch("service.sync.merge_symbol") as mock_merge,
    ):
        result = run_sync(assets_file)

    assert result == {"success": 0, "skipped": 2, "failed": 0, "new_rows": 0}
    mock_dl.assert_not_called()
    mock_parts.assert_not_called()
    mock_merge.assert_not_called()


def test_get_active_spot_symbols_called_once_per_binance_exchange(tmp_path):
    """get_active_spot_symbols() must be called once for Binance, not once per symbol."""
    data = [
        {"exchange": "Binance", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
        {"exchange": "Binance", "symbol": "ETHUSDT", "start_date": "2019/01/01"},
        {"exchange": "Binance", "symbol": "SOLUSDT", "start_date": "2021/01/01"},
    ]
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(data))

    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch(
            "service.sync.get_active_spot_symbols",
            return_value={"BTCUSDT", "ETHUSDT", "SOLUSDT"},
        ) as mock_active,
        patch("service.sync.download_symbol", return_value=1),
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        result = run_sync(str(f))

    assert result["success"] == 3
    assert result["skipped"] == 0
    assert result["failed"] == 0
    mock_active.assert_called_once()


def test_get_active_spot_symbols_failure_marks_exchange_failed(assets_file):
    """Failure to fetch Binance active symbols fails that exchange cleanly instead of skipping."""
    with (
        patch("service.sync.list_s3_symbols", return_value=["BTCUSDT", "ETHUSDT"]),
        patch(
            "service.sync.get_active_spot_symbols",
            side_effect=RuntimeError("Binance exchangeInfo 503"),
        ),
        patch("service.sync.download_symbol") as mock_dl,
    ):
        result = run_sync(assets_file)

    mock_dl.assert_not_called()
    assert result == {"success": 0, "skipped": 0, "failed": 2, "new_rows": 0}


def test_get_active_spot_symbols_failure_isolated_from_other_exchanges(tmp_path):
    """A Binance exchangeInfo failure marks Binance assets failed without blocking other exchanges."""
    data = [
        {"exchange": "Binance", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
        {"exchange": "OtherExchange", "symbol": "ETHUSDT", "start_date": "2019/01/01"},
    ]
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(data))

    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch(
            "service.sync.get_active_spot_symbols",
            side_effect=RuntimeError("Binance unreachable"),
        ) as mock_active,
        patch("service.sync.download_symbol", return_value=7) as mock_dl,
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        result = run_sync(str(f))

    mock_active.assert_called_once()
    mock_dl.assert_called_once()
    assert mock_dl.call_args.kwargs["exchange"] == "OtherExchange"
    assert result == {"success": 1, "skipped": 0, "failed": 1, "new_rows": 7}


def test_non_binance_exchange_does_not_call_get_active_spot_symbols(tmp_path):
    """Non-Binance exchanges do not call Binance's Spot exchangeInfo endpoint."""
    data = [
        {"exchange": "OtherExchange", "symbol": "BTCUSDT", "start_date": "2019/01/01"},
    ]
    f = tmp_path / "assets.json"
    f.write_text(json.dumps(data))

    with (
        patch("service.sync.list_s3_symbols", return_value=[]),
        patch("service.sync.get_active_spot_symbols") as mock_active,
        patch("service.sync.download_symbol", return_value=3) as mock_dl,
        patch("service.sync.count_parts_s3", return_value=1),
        patch("service.sync.merge_symbol"),
    ):
        result = run_sync(str(f))

    mock_active.assert_not_called()
    mock_dl.assert_called_once()
    assert result == {"success": 1, "skipped": 0, "failed": 0, "new_rows": 3}

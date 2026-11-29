"""
tests/test_usdm_sync.py

Offline unit tests for service/usdm_sync.py and main_usdm.py.

All S3 and Binance API calls are mocked so these tests run deterministically
without credentials or network access.
"""
import os
from unittest.mock import patch

import pytest

import main_usdm
from service.usdm_sync import DEFAULT_USDM_ARGS, run_usdm_sync

_ALL_S3_AND_BUCKET_VARS = (
    "BUCKET_ENDPOINT",
    "BUCKET_NAME",
    "BUCKET_ACCESS_KEY_ID",
    "BUCKET_SECRET_ACCESS_KEY",
    "S3_ENDPOINT_URL",
    "S3_BUCKET_NAME",
    "S3_ACCESS_KEY_ID",
    "S3_SECRET_ACCESS_KEY",
)


@pytest.fixture(autouse=True)
def clean_s3_env(monkeypatch):
    """Ensure BUCKET_* and S3_* env vars do not bleed between tests."""
    for var in _ALL_S3_AND_BUCKET_VARS:
        monkeypatch.delenv(var, raising=False)


# ── Env propagation & delegation ──────────────────────────────────────────────

def test_usdm_sync_propagates_bucket_vars_before_calling_cli(monkeypatch):
    """BUCKET_* env vars must be mapped to S3_* BEFORE auto_update_usdm_s3.main runs."""
    monkeypatch.setenv("BUCKET_ENDPOINT", "https://t3.example.invalid")
    monkeypatch.setenv("BUCKET_NAME", "usdm-live-bucket")
    monkeypatch.setenv("BUCKET_ACCESS_KEY_ID", "usdm-ak")
    monkeypatch.setenv("BUCKET_SECRET_ACCESS_KEY", "usdm-sk")

    observed = {}

    def fake_cli(argv):
        observed["argv"] = list(argv)
        observed["S3_ENDPOINT_URL"] = os.environ.get("S3_ENDPOINT_URL")
        observed["S3_BUCKET_NAME"] = os.environ.get("S3_BUCKET_NAME")
        observed["S3_ACCESS_KEY_ID"] = os.environ.get("S3_ACCESS_KEY_ID")
        observed["S3_SECRET_ACCESS_KEY"] = os.environ.get("S3_SECRET_ACCESS_KEY")
        raise SystemExit(0)

    with patch("service.usdm_sync.auto_update_usdm_main", side_effect=fake_cli):
        exit_code = run_usdm_sync()

    assert exit_code == 0
    assert observed == {
        "argv": list(DEFAULT_USDM_ARGS),
        "S3_ENDPOINT_URL": "https://t3.example.invalid",
        "S3_BUCKET_NAME": "usdm-live-bucket",
        "S3_ACCESS_KEY_ID": "usdm-ak",
        "S3_SECRET_ACCESS_KEY": "usdm-sk",
    }


def test_usdm_sync_forwards_custom_argv():
    """Explicit CLI arguments are forwarded verbatim to auto_update_usdm_s3.main."""
    with patch("service.usdm_sync.auto_update_usdm_main", side_effect=SystemExit(0)) as mock_cli:
        exit_code = run_usdm_sync(["--dataset", "funding", "--pause", "0.25"])

    assert exit_code == 0
    mock_cli.assert_called_once_with(["--dataset", "funding", "--pause", "0.25"])


# ── Exit code preservation ────────────────────────────────────────────────────

@pytest.mark.parametrize("code", [1, 2])
def test_usdm_sync_preserves_nonzero_exit_code(code):
    """Non-zero SystemExit codes from auto_update_usdm_s3 must be preserved."""
    with patch("service.usdm_sync.auto_update_usdm_main", side_effect=SystemExit(code)):
        assert run_usdm_sync() == code


def test_usdm_sync_handles_normal_return_and_none_exit():
    """Returning None or raising SystemExit(None) both map to exit code 0."""
    with patch("service.usdm_sync.auto_update_usdm_main", return_value=None):
        assert run_usdm_sync() == 0

    with patch("service.usdm_sync.auto_update_usdm_main", side_effect=SystemExit(None)):
        assert run_usdm_sync() == 0


def test_usdm_sync_maps_string_system_exit_to_code_1():
    """String SystemExit messages map to non-zero exit code 1."""
    with patch("service.usdm_sync.auto_update_usdm_main", side_effect=SystemExit("bad config")):
        assert run_usdm_sync() == 1


# ── Offline end-to-end argument parsing against real auto_update_usdm_s3 ──────

def test_usdm_sync_real_cli_reads_propagated_bucket_name(monkeypatch):
    """Verify real auto_update_usdm_s3.main picks up BUCKET_NAME via S3_BUCKET_NAME."""
    monkeypatch.setenv("BUCKET_ENDPOINT", "https://t3.example.invalid")
    monkeypatch.setenv("BUCKET_NAME", "railway-usdm-bucket")
    monkeypatch.setenv("BUCKET_ACCESS_KEY_ID", "ak")
    monkeypatch.setenv("BUCKET_SECRET_ACCESS_KEY", "sk")

    with patch(
        "groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.list_s3_symbols",
        return_value=[],
    ) as mock_list:
        exit_code = run_usdm_sync()

    assert exit_code == 0
    # --dataset all discovers both klines and funding roots using the propagated bucket
    assert mock_list.call_count == 2
    assert mock_list.call_args_list[0].args == (
        "railway-usdm-bucket",
        "usdm_perp_1m_v3.parquet",
        "BinanceUSDM",
    )
    assert mock_list.call_args_list[1].args == (
        "railway-usdm-bucket",
        "usdm_perp_funding_v3.parquet",
        "BinanceUSDM",
    )


def test_usdm_sync_missing_bucket_returns_exit_code_1():
    """Without BUCKET_NAME or S3_BUCKET_NAME, real CLI fails fast with exit code 1."""
    assert run_usdm_sync() == 1


# ── main_usdm.py entrypoint ───────────────────────────────────────────────────

def test_main_usdm_exits_zero_on_success():
    with (
        patch("main_usdm.load_dotenv"),
        patch("main_usdm.run_usdm_sync", return_value=0) as mock_run,
        pytest.raises(SystemExit) as exc_info,
    ):
        main_usdm.main([])

    mock_run.assert_called_once_with([])
    assert exc_info.value.code == 0


def test_main_usdm_exits_nonzero_on_failure():
    with (
        patch("main_usdm.load_dotenv"),
        patch("main_usdm.run_usdm_sync", return_value=1),
        pytest.raises(SystemExit) as exc_info,
    ):
        main_usdm.main([])

    assert exc_info.value.code == 1


def test_main_usdm_exits_1_on_unexpected_exception():
    with (
        patch("main_usdm.load_dotenv"),
        patch("main_usdm.run_usdm_sync", side_effect=RuntimeError("boom")),
        pytest.raises(SystemExit) as exc_info,
    ):
        main_usdm.main([])

    assert exc_info.value.code == 1

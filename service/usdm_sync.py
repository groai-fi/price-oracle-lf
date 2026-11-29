"""
service/usdm_sync.py

Core orchestration for the Binance USD-M Perpetual Railway cron run.

Propagates Railway's BUCKET_* environment variables to the S3_* variables
expected by groai-fi-datastore-shared, then invokes
`groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3.main(...)` for
incremental 1m klines and funding rate updates (`--dataset all` by default).

`auto_update_usdm_s3` auto-discovers symbols already seeded on S3, skips
delisted/inactive perpetuals (preserving historical data), compacts symbols
exceeding the merge threshold, and exits non-zero on failures.
"""
import logging
from collections.abc import Sequence

from groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3 import (
    main as auto_update_usdm_main,
)

from service.sync import _sync_s3_env_from_bucket_vars

log = logging.getLogger(__name__)

DEFAULT_USDM_ARGS = ("--dataset", "all")


def run_usdm_sync(argv: Sequence[str] | None = None) -> int:
    """
    Propagate BUCKET_* -> S3_* env vars and execute one USD-M auto-update cycle.

    Args:
        argv: Optional CLI arguments forwarded to ``auto_update_usdm_s3.main``.
              Defaults to ``["--dataset", "all"]`` when omitted or empty.

    Returns:
        Process exit code (0 on success, non-zero on failure).
    """
    _sync_s3_env_from_bucket_vars()
    effective_argv = list(argv) if argv else list(DEFAULT_USDM_ARGS)

    log.info("USD-M sync starting (args=%s)", effective_argv)

    try:
        auto_update_usdm_main(effective_argv)
        exit_code = 0
    except SystemExit as exc:
        if exc.code is None:
            exit_code = 0
        elif isinstance(exc.code, int):
            exit_code = int(exc.code)
        else:
            log.error("USD-M sync exited with non-integer status: %s", exc.code)
            exit_code = 1

    if exit_code == 0:
        log.info("USD-M sync complete (exit_code=0)")
    else:
        log.error("USD-M sync failed (exit_code=%d)", exit_code)

    return exit_code

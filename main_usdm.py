"""
main_usdm.py — price-oracle-lf USD-M Perpetual cron entrypoint

Called directly by the Railway `Price-Oracle-USDM-Cron` job on each tick.
Loads environment variables (no-op on Railway where vars are injected),
propagates BUCKET_* -> S3_*, runs one USD-M incremental sync cycle
(1m klines + funding rates), logs completion, and exits with the sync status.

Exit codes:
    0        — all active USD-M symbols processed successfully
    non-zero — one or more errors occurred
"""
import logging
import sys
import tomllib
from collections.abc import Sequence
from pathlib import Path

from dotenv import load_dotenv

from service.usdm_sync import run_usdm_sync

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
    stream=sys.stdout,
)
log = logging.getLogger(__name__)


def get_version() -> str:
    try:
        pyproject_path = Path(__file__).parent / "pyproject.toml"
        with open(pyproject_path, "rb") as f:
            data = tomllib.load(f)
            return data.get("project", {}).get("version", "unknown")
    except (OSError, tomllib.TOMLDecodeError):
        return "unknown"


def main(argv: Sequence[str] | None = None) -> None:
    # load_dotenv is a no-op on Railway (vars already injected);
    # useful for local development with a .env file.
    load_dotenv()

    version = get_version()
    log.info(f"price-oracle-lf v{version}: USD-M sync starting")

    cli_args = sys.argv[1:] if argv is None else list(argv)

    try:
        exit_code = run_usdm_sync(cli_args)
    except Exception:
        log.exception("price-oracle-lf: unexpected USD-M sync error")
        sys.exit(1)

    log.info(f"price-oracle-lf: USD-M sync complete — exit_code={exit_code}")
    sys.exit(exit_code)


if __name__ == "__main__":
    main()

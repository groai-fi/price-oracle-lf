---
name: release-price-oracle-lf
description: >-
  Release checklist for bumping price-oracle-lf, upgrading groai-fi-datastore-shared
  in uv.lock, verifying offline tests/Docker builds, tagging vX.Y.Z for GHCR,
  and applying Railway IaC when .railway/railway.ts changes. Use when asked to
  bump/patch price-oracle-lf, upgrade datastore-shared, or publish a service release.
---

# Release `price-oracle-lf` (& GHCR / Railway Rollout)

## 1. Check Upstream Boundary First
If the change requires modifying Parquet v3 schemas, DuckDB readers, Binance downloaders, or `binance-*-s3` CLIs, release `groai-fi-datastore-shared` to PyPI from `../Datastore.shared` first before cutting a `price-oracle-lf` release.

## 2. Bump Version, Dependency & Lockfile
1. Update `version = "X.Y.Z"` in `pyproject.toml` (and `groai-fi-datastore-shared>=A.B.C` when upgrading the upstream package).
2. Refresh `uv.lock` and local `.venv`:
   - Dependency upgrade: `uv lock --upgrade-package groai-fi-datastore-shared && uv sync --extra dev`
   - Service-only bump: `uv lock && uv sync --extra dev`

## 3. Sync Changelog & Docs
1. Add a new row at the top of the Markdown table in `CHANGELOG.md` matching its `| Version | Date | Commit | Description |` format.
2. Update `README.md` if CLI flags, env vars, Railway cron services, or version references changed.

## 4. Run Release Verification Gates
Run all offline checks after the final edit:
```bash
make test && uv tool run ruff check main.py main_usdm.py service/ tests/
```
Verify:
1. `make test` exits `0` (`39 passed`, `0 failed`; `1` `@pytest.mark.integration` test deselected).
2. `ruff check` exits `0` (`All checks passed!`).
3. Runtime version readout matches `pyproject.toml`:
   ```bash
   uv run python -c "import main, main_usdm; assert main.get_version() == main_usdm.get_version(); print(main.get_version())"
   ```
4. *(Optional)* Verify Docker packaging locally with `make docker-build` (uses `Dockerfile`, locked `uv.lock`, and `VERSION_TAG=vX.Y.Z`).
5. *(Optional when live S3 read verification is requested)* Run `make test-integration`.

## 5. Commit, Tag & Publish (`GHCR`)
Wait for explicit user approval before staging or committing:
1. Stage only release-scoped files by explicit path and commit.
2. Create an annotated `v`-prefixed tag matching `.github/workflows/publish-ghcr.yml`:
   ```bash
   git tag -a vX.Y.Z -m "vX.Y.Z"
   ```
3. Push branch and tag (`git push origin main vX.Y.Z`) when instructed — `.github/workflows/publish-ghcr.yml` builds `linux/amd64` and pushes `ghcr.io/groai-fi/price-oracle-lf:vX.Y.Z` and `:latest` via `GITHUB_TOKEN` (no `RAILWAY_TOKEN` needed).

## 6. Railway IaC Rollout (Only If `.railway/railway.ts` Changed)
Both `Price-Orace-LF-Cron` (`python main.py`) and `Price-Oracle-USDM-Cron` (`python main_usdm.py`) pull `ghcr.io/groai-fi/price-oracle-lf:latest` on their `0 */8 * * *` cron schedules. Only run `make railway-plan` and (after explicit user confirmation) `make railway-apply` when `.railway/railway.ts` changed.

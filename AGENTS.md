# ol-data-platform: AI Developer Guide

**Critical: Read this entire document before making changes. It contains validated build/test workflows and common error solutions that will save significant time.**

This guide provides essential information for coding agents working with the MIT Open Learning data platform. It covers architectural patterns, build processes, validation workflows, and common errors with workarounds.

## Repository Overview

**Purpose**: Data orchestration platform for MIT Open Learning that ingests, transforms, and delivers educational data from Canvas, Open edX, and other sources to analytics tools and dashboards.

**Repository Type**: Python uv workspace with 7+ Dagster code locations and a dbt project
**Size**: ~209 Python dependencies, ~30 workspace projects
**Python Version**: 3.13 (strictly ~=3.13,<3.14)
**Package Manager**: uv 0.9.11+ (replaces pip/poetry; `bin/uv-operations.py` needs `uv workspace list --paths`)

**Key Technologies**:


- **Orchestration**: [Dagster](https://dagster.io/) 1.11+ for asset-centric data pipelines
- **Transformation**: [dbt](https://www.getdbt.com/) 1.10+ with the Trino, StarRocks and DuckDB adapters
- **Storage**: S3-based data lakehouse on AWS
- **Query Engines**: Trino via Starburst Galaxy builds the production warehouse.
  Self-hosted StarRocks serves Superset, ol-analytics-api, MIT Learn's warehouse pull
  and the `b2b_analytics` materialized views, and will replace Trino as the only engine
  (see `docs/STARROCKS_MIGRATION.md` and
  [ol-infrastructure ADR 0012](https://github.com/mitodl/ol-infrastructure/blob/main/docs/adr/0012-trino-to-starrocks-cutover.md)).
  Every layered model has to build on Trino until the cutover; engine-specific SQL goes
  through the dispatch macros described in `docs/DBT_DIALECT_COMPATIBILITY.md`.
- **BI & Visualization**: Apache Superset
- **Secrets Management**: HashiCorp Vault (never hardcode secrets)

## Build & Validation Workflow

**CRITICAL: Follow these exact steps to avoid CI failures. Commands tested and validated.**

### Initial Setup (One-Time)

```bash
# 1. Copy environment template
cp .env.example .env
# Edit .env with: DBT_TRINO_USERNAME, DBT_TRINO_PASSWORD, AWS keys, DBT_SCHEMA_SUFFIX
# Vault needs no entry here -- `bin/vault-login` handles it via the browser flow

# 2. Sync dependencies (10-30 seconds)
uv sync

# 3. Install the prek git hook (-f replaces an existing pre-commit hook)
uv run prek install -f
```

### Making Code Changes - Critical Sequence

**For Python changes** (always run in this order):
```bash
# 1. Format code (fast, 2-5 sec)
ruff format .

# 2. Auto-fix linting issues (5-10 sec)
ruff check --fix .

# 3. Type check (5-10 sec)
uv run prek run ty --all-files

# 4. Run prek (IMPORTANT: sqlfluff can take 60+ seconds)
uv run prek run --all-files
```

**For dbt SQL changes**:
```bash
cd src/ol_dbt

# 1. Install dbt packages (3-5 sec)
dbt deps

# 2. Format SQL
sqlfmt models/

# 3. Incremental build — only changed/errored models (fast iteration)
ol-dbt run

# 4. Full rebuild when needed (e.g. schema changes)
ol-dbt run --full-refresh

# 5. Explicit model selection
ol-dbt run --select my_model_name
```

### Pre-Commit Validation

Hooks are defined in `.pre-commit-config.yaml` and run with [prek](https://prek.j178.dev/).
CI runs them all in the `prek` check (`.github/workflows/autofix.yml`), and autofix.ci
pushes a commit with any fixes to the PR.

**Before every commit, run**:
```bash
uv run prek run --all-files
```

**Hooks in order** (all must pass for CI):
1. trailing-whitespace, end-of-file-fixer, check-yaml, check-toml
2. yamlfmt, yamllint
3. detect-secrets (scans for leaked credentials)
4. ruff-format, ruff (Python linting)
5. ty (type checking)
6. sqlfluff-fix, sqlfluff-lint (SQL - SLOWEST, 60+ seconds)

**Skip slow hooks during iteration**:
```bash
SKIP=sqlfluff-lint uv run prek run --all-files
```

### Common Errors & Solutions

**Error: "The lockfile at `uv.lock` needs to be updated, but `--locked` was provided"** (image build)
→ Solution: `uv run bin/uv-operations.py lock`. Every project outside the root workspace has its own lockfile, and a change to a shared `pyproject.toml` (e.g. `packages/ol-orchestrate-lib`) makes all of them stale. The `uv-lock` prek hook does this for you.

**Error: "uv sync package conflicts"**
→ Solution: `uv run bin/uv-operations.py lock --upgrade-package <package>`, never `uv lock` in the root alone

**Error: "dbt deps fails" / "dbt not found"**
→ Solution: Ensure in `src/ol_dbt/` directory; run `uv sync` first

**Error: "prek sqlfluff timeout"**
→ Solution: sqlfluff-lint is slow (60+ sec). Run on specific files or skip: `SKIP=sqlfluff-lint uv run prek run`

**Error: ty doesn't see a third-party package's types**
→ Expected: the `ty` hook checks against its own environment (pydantic and a few stub packages), not `.venv`, so CI and every checkout get the same result. `[tool.ty.rules]` ignores `import-not-found`, and those imports are typed as Unknown. Run ty through prek, not from `.venv`.

**Error: "Docker build fails"**
→ Solution: Verify .env configured; Docker daemon running; `docker compose up --build` (2-5 min first time)

**Error: "Asset not found in Dagster"**
→ Solution: Verify asset has `group_name` set; check it's imported in definitions.py

### Utility Scripts

**Generate dbt staging models automatically**:
```bash
ol-dbt generate all \
  --schema ol_warehouse_production_raw \
  --prefix raw__mitlearn__app__postgres__user \
  --target production
```

**Incremental dbt development (preferred over raw dbt commands)**:
```bash
# Build only changed + previously errored models (fastest iteration loop)
ol-dbt run

# Force full rebuild
ol-dbt run --full-refresh

# Explicit model selection
ol-dbt run --select my_model+

# Your own copy of the QA warehouse on StarRocks instead of local DuckDB
bin/starrocks-auth --env qa --output exec -- \
  ol-dbt starrocks build --env qa --target starrocks_dev_qa --select my_model
```

**Run uv commands in every project that has its own lockfile** (see `README.md`, "uv lockfiles"):
```bash
uv run bin/uv-operations.py lock                  # relock whatever is stale
uv run bin/uv-operations.py lock --check
uv run bin/uv-operations.py lock --upgrade-package dagster
uv run bin/uv-operations.py exec pip list
```

## Directory Structure & Key Files


**Critical Paths**:
- `packages/ol-orchestrate-lib/src/ol_orchestrate/`: Shared library used by all Dagster code locations
  - `resources/`: Reusable connections (databases, APIs, Vault)
  - `io_managers/`: S3FileObjectIOManager, FileObjectIOManager for asset persistence
  - `lib/`: Utilities, constants, helpers
- `dg_projects/`: 7 Dagster code locations (data_loading, delivery, edxorg, lakehouse, legacy_openedx, ml, openedx). Being consolidated to 6 lifecycle-aligned locations -- see issue #2260. **Do not add a new one.**
  - Each has: `<project>/assets/`, `<project>/resources/`, `<project>/definitions.py`, `pyproject.toml`, `Dockerfile`
- `dg_deployments/local/`: Local Docker deployment configuration
- `src/ol_dbt/`: Complete dbt project
  - `models/staging/`: Raw data 1:1 transformations
  - `models/intermediate/`: Business logic, joins
  - `models/marts/`: Analytics-ready tables for BI
  - `dbt_project.yml`, `profiles.yml`, `packages.yml`
- `bin/`: Utility scripts (dbt-create-staging-models.py, uv-operations.py)

**Configuration Files** (IMPORTANT):
- Root `pyproject.toml`: Workspace configuration, uv settings, tool config (ruff, ty, sqlfluff)
- `.pre-commit-config.yaml`: All hooks, run by prek (must pass for CI)
- `docker-compose.yaml`: Local dev environment (7 code location services + webserver + daemon)
- `.env.example`: Template for required environment variables
- `src/ol_dbt/dbt_project.yml`: dbt project configuration

**GitHub Workflows**:
- `.github/workflows/publish_dbt_docs.yaml`: Publishes dbt docs to GitHub Pages on main push
- `.github/workflows/project_automation.yaml`: Adds issues to project board

## Dagster Architecture & Conventions


### Workspace Structure (CRITICAL)

This is a **uv workspace** with unique dependency management:
- Root `pyproject.toml` defines workspace members: `members = ["packages/*"]`
- `packages/ol-orchestrate-lib/` is an editable shared package
- Each `dg_projects/<project>/pyproject.toml` references ol-orchestrate-lib:
  ```toml
  [tool.uv.sources]
  ol-orchestrate-lib = { path = "../../packages/ol-orchestrate-lib", editable = true }
  ```
- **Impact**: Changes to ol-orchestrate-lib affect ALL code locations

### Asset-Centric Development (MANDATORY PATTERN)


**Requirements**:
-   Define all data as assets using `@asset`, `@multi_asset`, or `@dbt_assets`
-   Every asset MUST have a `group_name` (e.g., "canvas", "openedx", "lakehouse")
-   Use structured `AssetKey(["domain", "subdomain", "name"])` for namespacing
-   Assets represent persistent objects (table in lake, file in S3)

**Example**:
```python
@asset(group_name="openedx", io_manager_key="s3file_io_manager")
def course_xml_data(context):
    # Asset implementation
    return data
```

### Resource Pattern (MANDATORY FOR EXTERNAL SERVICES)


**Rules**:
-   All external interactions (DBs, APIs, storage) MUST use a Dagster `Resource`
-   Define in `packages/ol-orchestrate-lib/src/ol_orchestrate/resources/` using `ConfigurableResource`
-   API clients use `...Factory` pattern (see `CanvasApiClientFactory`, `OpenEdxApiClientFactory`)
-   Configuration varies by `DAGSTER_ENV` (dev/qa/production)
-   **Secrets ALWAYS from Vault** (never hardcode)

**Example Resource**:
```python
class MyApiFactory(ConfigurableResource):
    vault: VaultResource

    def get_client(self) -> MyApiClient:
        secret = self.vault.get_secret("path/to/secret")
        return MyApiClient(token=secret["token"])
```

### IO Management


-   Primary: `S3FileObjectIOManager` and `FileObjectIOManager` (write to S3)
-   Specify `io_manager_key` on assets if non-default needed
-   Handles serialization/deserialization automatically

## ol-dbt CLI

The `ol-dbt` CLI at `src/ol_dbt_cli/` is the primary interface for dbt development,
analysis, and validation. It is installed as part of `uv sync`.

### Commands

| Command | Purpose |
|---------|---------|
| `ol-dbt run` | Incremental dbt execution with automatic state management |
| `ol-dbt generate all` | Scaffold sources + staging models for a new data source |
| `ol-dbt impact` | Column-level lineage impact analysis for in-progress changes |
| `ol-dbt validate` | SQL/YAML consistency checks across model definitions |
| `ol-dbt pii report` / `sync` | Resolve the PII tags declared on sources through compiled-SQL column lineage, and write them to OpenMetadata; `--upstream-manifest/--upstream-catalog` (with `--without-catalog --compiled-only` for the StarRocks build's manifest) resolves models read back from another target's build, e.g. the StarRocks b2b views (see `src/ol_dbt/docs/staging_guidelines.md`, "Declaring PII on sources") |
| `ol-dbt exposures export` | Regenerate `exposures/*.json` (what each application exposure reads) after changing a model it depends on |
| `ol-dbt unit-test` | Run dbt unit tests on DuckDB with no warehouse credentials (also runs in dbt PR CI) |
| `ol-dbt local setup` | Set up local DuckDB + Iceberg development environment |
| `ol-dbt local register` | Register AWS Glue Iceberg tables as DuckDB views |
| `ol-dbt starrocks build` | Run dbt against StarRocks (`--env dev` is the local-dev cluster; `qa`/`production`/`ci` fetch Vault credentials). Your own copy of a lake is `--target starrocks_dev_qa` / `starrocks_dev_production`, built as you and named after your Keycloak username (your MIT username for a plain `@mit.edu` address, otherwise the whole address with other characters as `_` and the start of your Keycloak user id appended) (add `--vars '{schema_label: <label>}'` for a second copy); run it under `bin/starrocks-auth --env <env> --output exec --`. `ol-dbt starrocks cleanup --env <env> [--label <label>]` lists that copy, and drops it with `--execute`; add `--vault-admin` (Vault admin OIDC role) to also revoke the grants naming it, which outlive the drop. `ol-dbt starrocks orphan-grants --env <env>` lists every lake grant whose table or database is absent (a retired model's, e.g.; it only reports). `ol-dbt starrocks parallel-diff` compares each production model's Trino-built table with the parallel run's StarRocks-built one (or any copy, `--copy-prefix`) on StarRocks, resumably, and writes a per-layer report |
| `ol-dbt ci plan` / `build` / `teardown` | The credentialed PR build Concourse runs: the changed models, everything downstream and every parent, built from the CI raw fixtures into `ol_data_lake_ci.ol_warehouse_ci_pr_<n>_*` and dropped afterwards. Nodes that read a source with no fixture are reported, not built. `plan` needs no credentials; from a laptop pass `--port-forward` to `build` (see `docs/specs/DBT_WAREHOUSE_CI_QA_SPEC.md`, "Phase 2 — Slim data CI") |
| `ol-dbt fixtures load` | Create the local lake's raw tables from `ingestion/inventory/fixtures/` and each unit's factory package (see `docs/LOCAL_LAKE.md`) |
| `ol-dbt fixtures generate` | Write the rows `fixtures load` would insert as JSON lines, with no StarRocks connection |
| `ol-dbt fixtures scaffold` | Write a unit's base factories from a dump of its Django app's models (`bin/django-model-dump.py`), or for a unit with no dump draft them from its staging models' dbt tests |
| `ol-dbt ingest local` | Load the local lake's raw tables from the local-dev app databases, for units with `strategies.local: ingest` |

### `ol-dbt run` — Incremental State-Based Execution

**This is the recommended way to execute dbt models during development.**

The command wraps `dbt build` (models + tests) with automatic state management so
only changed or previously errored nodes are re-executed on each iteration.

**State artifacts** are stored in `src/ol_dbt/.dbt-state/` (gitignored):
- `manifest.json` — enables `state:modified+` (content-hash comparison)
- `run_results.json` — enables `result:error+ result:fail+` (re-run failures)

**Default target is `dev_local`** (DuckDB, no credentials required). For a build
on StarRocks against real data use `ol-dbt starrocks build --target starrocks_dev_<env>`.
The Trino targets `dev_qa` / `dev_production` still work until Galaxy access is
revoked (2027-01-29).

**Key flags:**
```bash
ol-dbt run                           # incremental build (dbt build, changed + errored only)
ol-dbt run --full-refresh            # full rebuild; resets state for next run
ol-dbt run -s my_model+              # explicit selection + upstream defer
ol-dbt run run                       # models only (no tests)
ol-dbt run test                      # tests only
ol-dbt run --target dev_qa           # run against QA Trino (until Galaxy access is revoked)
ol-dbt run --no-defer                # disable upstream deferral
ol-dbt run --no-save-state           # skip writing state artifacts after run
ol-dbt run --indirect-selection buildable  # skip tests that also read an unselected model
```

**Incremental selection logic (when `.dbt-state/` exists and no `--select` given):**
```
dbt build --select "state:modified+ result:error+ result:fail+" --defer --state .dbt-state/
```

**First run (no state):** full build, saves artifacts. Every subsequent run is
incremental until `--full-refresh` is used.


### dbt Model Organization

**Layer Structure** (strict separation):
- `models/staging/`: 1:1 with source tables, naming: `stg_<source>__<table>.sql`
- `models/intermediate/`: Business logic, joins, naming: `int_<domain>__<description>.sql`
- `models/marts/`: Analytics-ready, naming: `fct_<domain>__<metric>.sql` or `dim_<domain>__<entity>.sql`

**To add a dbt model**:
1. Place `.sql` in appropriate directory
2. Run `ol-dbt run --select my_model` (incremental, uses state)
3. Model automatically appears in Dagster asset graph (via `@dbt_assets`)

### Airbyte Ingestion

-   [Airbyte](https://airbyte.com/) extracts/loads to S3 raw layer
-   Auto-loaded as Dagster source assets via `load_assets_from_airbyte_instance`
-   Uses `key_prefix` `ol_warehouse_raw_data` to map to dbt sources

### Superset Integration


-   Automated dataset creation/refresh in Apache Superset
-   `build_superset_dataset_assets` generates a Dagster asset for each published dbt model
-   When dbt model updates, triggers API call to refresh Superset dataset
-   Mart and reporting models and snapshots get a Superset dataset on both engines unless their meta sets `superset_dataset: false`. Dimensional-layer models and snapshots get one only when their meta sets `superset_dataset: true`, so add that only for a table a governed dashboard reads (`dbt_models_for_superset_datasets` and `superset_opt_in_layers` in `dg_projects/lakehouse/lakehouse/definitions.py`)

## Adding New Components

### Add New API Data Source

1. **Resource**: Create `ConfigurableResource` in `packages/ol-orchestrate-lib/src/ol_orchestrate/resources/`
2. **Assets**: Create file in `dg_projects/<project>/<project>/assets/my_source.py`
3. **Define Assets**: Use resource (`required_resource_keys={"my_api"}`), yield `Output`
4. **IO Manager**: Set `io_manager_key="s3file_io_manager"`
5. **Register**: Import in `dg_projects/<project>/<project>/definitions.py`
6. **Validate**: Run `dagster dev` locally to verify asset appears

### Add New dbt Model

1. **Create**: Add `.sql` in `src/ol_dbt/models/<layer>/`
2. **Sources**: If new raw data, add to `_<domain>__sources.yml`
3. **Build**: `ol-dbt run --select my_model` (incremental from repo root)
4. **Verify**: Check `src/ol_dbt/target/compiled/` for compiled SQL
5. **Auto-integration**: Dagster `@dbt_assets` auto-discovers (no Python changes needed)
6. **Superset**: Mart and reporting models are published automatically; a dimensional model needs `superset_dataset: true` in its meta (see Superset Integration)

## Environment Variables

**Required in `.env`** (from `.env.example`):
- `DBT_TRINO_USERNAME`, `DBT_TRINO_PASSWORD`: Starburst credentials
- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`: S3 access
- `DBT_SCHEMA_SUFFIX`: Your dev schema suffix (e.g., username)

**Runtime**:
- `DAGSTER_ENV`: dev|qa|production (selects resource config)
- `DAGSTER_VAULT_ROLE`: Vault OIDC role to request locally (default `developer`)
- `VAULT_TOKEN_CACHE_DIR`: where the Vault token cache lives (default
  `~/.cache/vault`); compose points the containers at the read-only mount
- `VAULT_OIDC_NONINTERACTIVE`: set in the containers so a cache miss fails with
  "run `bin/vault-login`" instead of hanging on a browser that cannot open
- `MIT_LEARN_BASE_URL` + `MIT_LEARN_WEBHOOK_SECRET`: in dev, set together they
  configure `learn_api` without Vault (a local MIT Learn)
- `DBT_MODEL_FIXTURE_DIR`: in dev, `get_dbt_model_as_dataframe` reads
  `<dir>/<table_name>.jsonl` and not Glue. See
  `dg_projects/delivery/CONTRIBUTING.md`, "Delivering to a local MIT Learn"
- `DBT_MODEL_LOCAL_LAKE`: in dev, `get_dbt_model_as_dataframe` reads the table
  from the local lake (`ol_warehouse_local_<layer>`) and not Glue. Same section
- `AZURE_OPENAI_ENDPOINT` + `OPENAI_API_VERSION`: the Azure OpenAI account and
  API version the ml location's Learn embedding assets call. Deployed envs
  authenticate with workload identity; in dev set `AZURE_OPENAI_API_KEY` too
- `LEARN_QDRANT_COLLECTION_BASE`: Learn's Qdrant collection prefix (e.g.
  `mitlearn-production`) for the ml location's `matches_learn_qdrant` checks
  and its projection into the platform's collections on Learn's cluster.
  Required in qa and production, where the code location fails to load without
  it; dev has neither the checks, the projection nor the variable
- `LEARN_APP_BASE_URL`: Learn's frontend URL (e.g. `https://learn.mit.edu`), Learn's
  own `APP_BASE_URL`, which the content-file projection builds an offeror's
  channel URL from. Read when the projection runs, so a run fails without it

## Trust These Instructions

These instructions are comprehensive, tested, and validated. Only search for additional information if:
1. A command fails with an error not documented here
2. You need implementation details for a specific asset or model
3. The repository structure has changed significantly

**Version**: Validated against Python 3.13, uv 0.9.3, Dagster 1.11, dbt 1.10 (Oct 2025)

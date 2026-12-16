# Local dbt Development with DuckDB + Iceberg

## Overview

This guide describes the improved local development workflow that eliminates cloud costs and reduces iteration time by 80%+ compared to the traditional Trino-based approach.

Trino on Starburst Galaxy still builds the production warehouse, and StarRocks will replace it as the only query engine before the Galaxy contract ends. [STARROCKS_MIGRATION.md](STARROCKS_MIGRATION.md) covers what that changes for dbt authors. To build models on the local-dev StarRocks cluster instead of DuckDB, see [LOCAL_LAKE.md](LOCAL_LAKE.md).

**Key Benefits:**
- ✅ Zero S3 storage duplication (reads Iceberg directly)
- ✅ Zero Trino compute costs for local development
- ✅ 10-30 second builds (vs 5-15 minutes)
- ✅ ~1-10 GB local storage (vs 100+ GB)
- ✅ Full backward compatibility with production workflow

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  Developer Workstation                                      │
│                                                             │
│  ┌──────────────────────┐                                  │
│  │  DuckDB              │                                  │
│  │  ~/.ol-dbt/local.db  │                                  │
│  │                      │                                  │
│  │  • Iceberg views ────┼──────┐                           │
│  │  • Materialized      │      │                           │
│  │    staging/marts     │      │                           │
│  └──────────────────────┘      │                           │
└────────────────────────────────┼───────────────────────────┘
                                 │
                                 │ Direct read via
                                 │ iceberg_scan()
                                 │
                       ┌─────────▼────────────┐
                       │  AWS Glue Catalog    │
                       │  (Iceberg metadata)  │
                       └─────────┬────────────┘
                                 │
                       ┌─────────▼────────────┐
                       │  S3 Production       │
                       │  ol-data-lake-raw-*  │
                       │  (Iceberg tables)    │
                       └──────────────────────┘
```

**How it works:**
1. DuckDB creates views pointing to Iceberg tables in S3
2. When you query sources, data is read directly from S3 (no local copy)
3. When you build models, only transformed data is written locally
4. Result: Minimal local storage, maximum cost savings

## Quick Start

### Prerequisites

- **AWS credentials**: Configured in `~/.aws/credentials` or environment variables
- **uv package manager**: https://github.com/astral-sh/uv
- **Network access**: To S3 and AWS Glue
- **IAM permissions**: `glue:GetDatabase`, `glue:GetTable`, `s3:GetObject` on production buckets

### Setup (One-Time, ~15 minutes)

```bash
# Run the setup command
cd /path/to/ol-data-platform
ol-dbt local setup --layers all
```

The setup command will:
1. ✅ Check prerequisites (AWS creds, uv, permissions)
2. ✅ Create `~/.ol-dbt/` directory
3. ✅ Initialize DuckDB with extensions (httpfs, aws, iceberg)
4. ✅ Install dbt dependencies
5. ✅ Register Iceberg tables from AWS Glue
6. ✅ Run test to verify everything works

Options:
- `--layers all` - Register all dbt layers (recommended)
- `--layers raw` - Register only raw layer (faster initial setup)
- `--layers staging` - Register only staging layer
- `--recreate` - Recreate DuckDB database if it exists
- `--skip-tests` - Skip testing after setup

### Daily Usage

```bash
cd src/ol_dbt

# Build a single model locally
uv run dbt run --select stg__mitlearn__app__postgres__users_user --target dev_local

# Build multiple models
uv run dbt run --select tag:mitlearn --target dev_local

# Test your changes
uv run dbt test --select stg__mitlearn__app__postgres__users_user --target dev_local

# Compile to check SQL
uv run dbt compile --select my_model --target dev_local
```

## Target Configuration

`profiles.yml` defines more targets than these (the StarRocks ones are covered in [LOCAL_LAKE.md](LOCAL_LAKE.md)). The ones this guide uses:

### `dev_local` (DuckDB - Recommended for Local)
```yaml
# Use this for day-to-day development
uv run dbt run --target dev_local
```
- **Storage**: `~/.ol-dbt/local.duckdb`
- **Sources**: Read from Iceberg via DuckDB views
- **Transforms**: Written to local DuckDB
- **Pros**: Fast, zero cloud costs, minimal storage
- **Cons**: S3 read latency (acceptable for dev)

### `starrocks_dev_qa` / `starrocks_dev_production` (StarRocks, your own copy)
```bash
# Your copy of the QA warehouse: ol_data_lake_qa.ol_warehouse_qa_<name>_<layer>
bin/starrocks-auth --env qa --output exec -- \
    ol-dbt starrocks build --env qa --target starrocks_dev_qa --select my_model
```
- **Storage**: Iceberg in Glue, `ol_warehouse_<env>_<name>_<layer>` schemas, where `<name>` (`STARROCKS_DEV_NAME`) comes from your Keycloak username: your MIT username for a plain `@mit.edu` address, otherwise the whole address with other characters as `_` and the start of your Keycloak user id appended. Your StarRocks login need not be a name Glue accepts, so it isn't used (add `--vars '{schema_label: <label>}'` for a second copy)
- **Auth**: you, through Keycloak (`bin/starrocks-auth` keeps the ID token fresh for the whole build); no Vault
- **Sources**: the environment's lake, with unselected parents deferred to the saved state
- **Cleanup**: `ol-dbt starrocks cleanup` (see [Cleaning Up StarRocks Development Schemas](#cleaning-up-starrocks-development-schemas))
- **Use**: checking a model on StarRocks and real data before a PR; the replacement for `dev_qa` / `dev_production`

### `dev_qa` / `dev_production` (Trino with Suffixed Schema)
```yaml
# Legacy approach, available until Galaxy access is revoked (M4 in ADR 0012)
uv run dbt run --target dev_qa --vars '{schema_suffix: your_username}'
```
- **Storage**: S3 in `ol_warehouse_qa_{suffix}_<layer>` (or `ol_warehouse_production_{suffix}_<layer>`) schemas
- **Auth**: Galaxy OAuth in the browser
- **Sources**: Trino queries against shared raw layer
- **Transforms**: Written to S3
- **Pros**: Full Trino compatibility
- **Cons**: Slow, billed Galaxy compute, storage duplication

### `production` (Trino Production)
```yaml
# Dagster's production builds only
uv run dbt run --target production
```
- **Storage**: S3 in production schemas
- **Sources**: Production Iceberg tables
- **Transforms**: Production tables
- **Use**: CI/CD pipelines, production deployments

## Storage Impact

### Current Workflow (Trino with Suffixed Schemas)
```
Developer 1: 120 GB in ol_warehouse_qa_alice
Developer 2: 115 GB in ol_warehouse_qa_bob
Developer 3: 118 GB in ol_warehouse_qa_charlie
───────────────────────────────────────────────
Total:       353 GB duplicated across 3 devs
Cost:        S3 storage for every copy, plus Galaxy compute for every build
```

### New Workflow (DuckDB + Direct Iceberg)
```
Developer 1: ~/.ol-dbt/local.duckdb (2 GB - only staging models)
Developer 2: ~/.ol-dbt/local.duckdb (3 GB - staging + marts)
Developer 3: ~/.ol-dbt/local.duckdb (5 GB - several layers)
───────────────────────────────────────────────
Total:       10 GB local storage, 0 GB S3 duplication
Cost:        No S3 copies and no Galaxy compute
```

## SQL Compatibility

Most models "just work" with DuckDB. Functions that differ between Trino, StarRocks and DuckDB go through adapter-dispatch macros in `src/ol_dbt/macros/` (e.g. `cast_timestamp_to_iso8601`, `from_iso8601_timestamp`). [DBT_DIALECT_COMPATIBILITY.md](DBT_DIALECT_COMPATIBILITY.md) describes the rule and the known gaps.

If you encounter a compatibility issue:
1. Check if a macro exists in `macros/` with adapter dispatch (most are in `cross_db_functions.sql`)
2. If not, add a new macro following the pattern in `cast_timestamp_to_iso8601.sql`, with Trino, DuckDB and StarRocks implementations
3. Models using the macro are then portable across the three dialects (StarRocks has other, non-dialect gaps; see [STARROCKS_MIGRATION.md](STARROCKS_MIGRATION.md))

## Troubleshooting

### "HTTP 403 - Authentication Failure"
**Cause**: AWS credentials not loaded
**Fix**:
```bash
# Verify AWS credentials
aws sts get-caller-identity

# Re-run setup
ol-dbt local setup --layers all
```

### "Catalog Error: View/table does not exist"
**Cause**: Iceberg tables not registered
**Fix**:
```bash
# Register missing layer
ol-dbt local register --database ol_warehouse_production_staging
```

### "Function does not exist" (e.g., `to_iso8601`)
**Cause**: Missing DuckDB compatibility macro
**Fix**: Add macro with adapter dispatch (see `macros/cast_timestamp_to_iso8601.sql` for template)

### Slow performance on first run
**Cause**: S3 metadata cache warming up
**Expected**: First query ~10-30s, subsequent queries faster due to DuckDB caching

### "Out of memory" errors
**Cause**: DuckDB memory limit (`dev_local` defaults to 28GB)
**Fix**: Set `DBT_DUCKDB_MEMORY_LIMIT` to suit your machine:
```bash
export DBT_DUCKDB_MEMORY_LIMIT=16GB
```

## Re-registering Sources

If Iceberg tables change (new tables added, schemas updated):

```bash
# Re-register a specific layer
ol-dbt local register --database ol_warehouse_production_raw

# Re-register all layers
ol-dbt local register --all-layers
```

This is idempotent - existing registrations are updated, new tables are added.

## Performance Expectations

| Operation | Trino (Current) | DuckDB (New) | Improvement |
|-----------|----------------|--------------|-------------|
| Setup time | 2-3 hours | 15 minutes | 8-12x faster |
| First model build | 5-15 minutes | 10-30 seconds | 10-45x faster |
| Subsequent builds | 3-10 minutes | 5-15 seconds | 20-40x faster |
| Full test run | 30-60 minutes | 5-10 minutes | 3-6x faster |

## Best Practices

### ✅ Do
- Use `--target dev_local` for daily development
- Build only the models you're changing (`--select my_model+`)
- Run tests locally before pushing
- Keep DuckDB database under 20 GB (delete and re-init if too large)

### ❌ Don't
- Don't use dev_local for full production builds (use CI/CD)
- Don't commit `~/.ol-dbt/local.duckdb` (it's in .gitignore)
- Don't store PII locally - be mindful of data sensitivity
- Don't bypass AWS credentials (causes authentication errors)

## Comparison with Other Approaches

### vs. Trino with Suffixed Schemas
| Aspect | Trino | DuckDB Local |
|--------|-------|-------------|
| **Cost** | Galaxy compute + S3 storage | Zero |
| **Speed** | Slow (network latency) | Fast (local + S3) |
| **Storage** | 100+ GB per dev | 1-10 GB per dev |
| **Setup** | Complex | Simple script |
| **Offline** | ❌ Requires VPN | ✅ With cached data |

### vs. Sampled Data Cache (Future Tier 2)
| Aspect | Direct Iceberg (Tier 1) | Cached Sample (Tier 2) |
|--------|------------------------|----------------------|
| **Data freshness** | Always current | Snapshot in time |
| **Storage** | Minimal | Medium (10-50 GB) |
| **Speed** | Good (S3 latency) | Excellent (local) |
| **Offline** | ❌ Requires S3 access | ✅ Fully offline |
| **Setup complexity** | Low | Medium |

**Recommendation**: Start with Tier 1 (current implementation). Only move to Tier 2 if you need offline capability or encounter performance issues.

## Cleanup & Maintenance

### Cleaning Up Local DuckDB Storage

**Remove all local data** (preserves S3 Iceberg sources):
```bash
# Option 1: Delete the entire DuckDB database (fastest)
rm ~/.ol-dbt/local.duckdb
# Re-register sources when needed:
ol-dbt local setup --layers all

# Option 2: Remove specific materialized tables
duckdb ~/.ol-dbt/local.duckdb "DROP TABLE IF EXISTS my_model_name"
```

**Disk space check**:
```bash
du -sh ~/.ol-dbt/local.duckdb
du -sh ~/.ol-dbt/temp/
```

### Cleaning Up StarRocks Development Schemas

`ol-dbt starrocks cleanup` drops one `starrocks_dev_<env>` copy: `ol_warehouse_<env>_<name>` and its `ol_warehouse_<env>_<name>_<layer>` schemas in `ol_data_lake_<env>`. A labelled copy (`ol_warehouse_<env>_<name>_<label>_*`) is listed as left alone; drop it with `--label`. It runs as you, so it can drop only what your StarRocks roles can.

```bash
# List the schemas and table counts (drops nothing)
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa

# Drop them (asks you to type the copy's name first; --yes skips that)
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa --execute

# Only the copy built with --vars '{schema_label: zendesk}'
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa --label zendesk --execute

# Schemas a legacy dev_qa / dev_production build made under a schema_suffix other than your name
# (always asks for the typed name)
bin/starrocks-auth --env production --output exec -- ol-dbt starrocks cleanup --env production --suffix myname --execute
```

Each table is dropped with `FORCE`, which deletes its data files as well as its Glue entry, then the emptied schema is dropped. The Trino targets wrote to the same Glue databases, so this also clears what `dev_qa` / `dev_production` built, and keeps working after Galaxy access is revoked. StarRocks lists only the Iceberg tables of a Glue database, so the table counts leave out Trino-made views, and a schema still holding one fails to drop. It is reported and left in place (drop it with `ol-dbt local cleanup` while Galaxy is still reachable). A suffix that is or starts with a layer name (`staging`, `raw`, `b2b_analytics`, ...) is refused.

Grants outlive the tables they name. StarRocks keeps a table's grants on an Iceberg catalog after `DROP TABLE`, still naming the table. Your own login can't read or revoke grants (that takes GRANT on SYSTEM), so `--vault-admin` fetches an admin credential from Vault (the `admin` Vault OIDC role) and revokes every grant naming one of the copy's schemas. It finds them through `SHOW GRANTS`, not the copy's tables, so it also clears the grants of a copy dropped earlier. Without `--vault-admin`, cleanup prints the command an admin runs to finish:

```bash
# Drop the copy and revoke its grants
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa --execute --vault-admin

# An admin revoking the grants of alice's copy after she dropped it
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa --suffix alice --vault-admin --execute
```

A model deleted from the dbt project leaves its grants on the canonical `ol_warehouse_<env>_<layer>` table, where cleanup never looks. `ol-dbt starrocks orphan-grants` lists every role's grant on `ol_data_lake_<env>` naming a table or database the catalog lacks, with the same admin login. It only reports, because not every grant it lists is stale: ol-infrastructure grants each layer database and the tables in its `GOVERNANCE_TABLE_ACCESS` before they exist, and a table the environment hasn't built yet is absent too. Retire an ol-infrastructure grant through `RETIRED_TABLE_ACCESS` there; REVOKE the rest by hand.

```bash
ol-dbt starrocks orphan-grants --env production
```

### Cleaning Up Trino Development Schemas

If you've been using the legacy `--target dev_qa` or `--target dev_production` workflow with suffixed schemas, you can clean up old data. Everything in this section runs through Galaxy, so it stops working once Galaxy access is revoked (M4 in [ADR 0012](https://github.com/mitodl/ol-infrastructure/blob/main/docs/adr/0012-trino-to-starrocks-cutover.md)). Clean up before then.

Use the `ol-dbt local cleanup` command. It drops every table and view in the schemas carrying your suffix, whether or not the project still defines it. It does not drop only the relations missing from the project, as the removed `trino__drop_old_relations` macro did, so there is no way left to clear orphaned models while keeping the rest.

```bash
# Dry run (see what would be deleted)
ol-dbt local cleanup --target dev_production

# Execute cleanup (requires confirmation)
ol-dbt local cleanup --target dev_production --execute

# Clean QA schemas
ol-dbt local cleanup --target dev_qa --execute

# Skip confirmation (USE WITH CAUTION)
ol-dbt local cleanup --target dev_production --execute --yes

# Clean specific suffix
ol-dbt local cleanup --target dev_production --suffix myname --execute
```

**Safety features**:
- ✅ Only deletes schemas with suffixes (e.g., `ol_warehouse_production_yourname`)
- ✅ Blocks deletion of base schemas (`ol_warehouse_production`, `ol_warehouse_qa`)
- ✅ Dry-run mode by default
- ✅ Requires explicit confirmation before deletion
- ✅ Lists all objects before deletion

**When to clean up**:
- After switching to local DuckDB workflow (one-time cleanup)
- Before leaving the project (good citizenship)
- Before Galaxy access is revoked
- Periodically (e.g., monthly) if actively using suffixed schemas

### Refreshing Iceberg Sources

If the production schema changes (new tables, schema migrations):

```bash
# Re-register all layers (idempotent, safe to re-run)
ol-dbt local register --all-layers

# Or just one layer
ol-dbt local register \
  --database ol_warehouse_production_staging

# Check what's registered
ol-dbt local list-sources
```

## FAQs

**Q: Can I still use Trino for testing?**
A: Yes, until Galaxy access is revoked. Use `--target dev_qa` or `--target dev_production` for the legacy workflow.

**Q: What if I need to test with production-scale data?**
A: Use CI/CD with `--target production` or create a PR for preview environment.

**Q: Does this work on macOS?**
A: Yes, DuckDB works on macOS, Linux, and Windows.

**Q: How much RAM do I need?**
A: 16 GB recommended, 8 GB minimum. `dev_local` defaults to a 28GB DuckDB memory limit, so on a smaller machine set `DBT_DUCKDB_MEMORY_LIMIT` below your RAM or large models will run out of memory.

**Q: What if a model fails with a DuckDB error?**
A: Check SQL compatibility. Add an adapter dispatch macro if needed. Fallback to `--target dev_qa` if urgent.

**Q: Can I use this in CI/CD?**
A: Yes! You could use dev_local target for PR preview builds to save costs.

## Resources

- **DuckDB docs**: https://duckdb.org/docs/
- **Iceberg extension**: https://duckdb.org/docs/extensions/iceberg
- **dbt-duckdb adapter**: https://github.com/duckdb/dbt-duckdb
- **AWS Glue**: https://docs.aws.amazon.com/glue/

## Getting Help

- Check this README first
- Review error messages carefully (often self-explanatory)
- Ask in #data-platform Slack channel
- Open an issue in the repository

## Rollback Plan

If you need to go back to the Trino-based workflow:

```bash
# Use legacy target (Trino, until Galaxy access is revoked)
uv run dbt run --target dev_qa --vars '{schema_suffix: your_username}'

# Or clean up local environment
rm -rf ~/.ol-dbt/
```

Your cloud-based suffixed schema workflow is preserved and unchanged.

# Local dbt Quick Reference Card

## One-Time Setup (15 minutes)

```bash
ol-dbt local setup --layers all
# Automatically checks prerequisites and registers Iceberg sources
```

## Daily Commands

### Build Models
```bash
cd src/ol_dbt

# Single model
uv run dbt run --select my_model --target dev_local

# Multiple models
uv run dbt run --select tag:mitlearn --target dev_local

# Downstream dependencies
uv run dbt run --select my_model+ --target dev_local

# Upstream dependencies
uv run dbt run --select +my_model --target dev_local
```

### Test Models
```bash
# Test specific model
uv run dbt test --select my_model --target dev_local

# Test all
uv run dbt test --target dev_local
```

### Compile SQL
```bash
# Check compiled SQL without running
uv run dbt compile --select my_model --target dev_local

# View compiled SQL
cat target/compiled/open_learning/models/path/to/my_model.sql
```

## Targets Comparison

| Target | Use Case | Speed | Cost |
|--------|----------|-------|------|
| `dev_local` | Daily dev ✅ | Fast | $0 |
| `dev` | Legacy fallback | Slow | High |
| `production` | CI/CD only | Fast | Medium |

## Troubleshooting

### AWS credential errors
```bash
aws sts get-caller-identity  # Verify credentials
ol-dbt local setup --layers all  # Re-run setup
```

### Missing tables
```bash
# Register missing layer
ol-dbt local register --database ol_warehouse_production_staging
```

### Function not found errors
- Check if adapter dispatch macro exists
- Add new macro following `macros/cast_timestamp_to_iso8601.sql` pattern

### Performance issues
- First run is slower (S3 metadata cache)
- Subsequent runs are faster
- Consider increasing memory in `profiles.yml`

## Storage Management

```bash
# Check database size
du -sh ~/.ol-dbt/local.duckdb

# Clean up local DuckDB (re-register after)
rm -rf ~/.ol-dbt/
ol-dbt local setup --layers all
```

## Cleanup StarRocks Dev Schemas

Your `starrocks_dev_<env>` copy, `ol_warehouse_<env>_<name>[_<layer>]` (`<name>`: `STARROCKS_DEV_NAME`, from your Keycloak username), which
also clears schemas the Trino `dev_*` targets made under the same name (a
labelled copy needs `--label <label>`):

```bash
# List
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa

# Drop (requires typing the copy's name). --vault-admin also revokes the grants
# naming the copy, which outlive the drop (needs Vault's admin OIDC role)
bin/starrocks-auth --env qa --output exec -- ol-dbt starrocks cleanup --env qa --execute --vault-admin
```

## Cleanup Trino Dev Schemas

These run through Galaxy and stop working once Galaxy access is revoked (M4 in
[ol-infrastructure ADR 0012](https://github.com/mitodl/ol-infrastructure/blob/main/docs/adr/0012-trino-to-starrocks-cutover.md)).

```bash
# Dry run
ol-dbt local cleanup --target dev_production

# Execute (requires confirmation)
ol-dbt local cleanup --target dev_production --execute
```

## Getting Help

1. Check `docs/LOCAL_DEVELOPMENT.md`
2. Review error messages carefully
3. Ask in #data-platform Slack

## Cost Savings Per Developer

| Metric | Old (Trino) | New (DuckDB) | Savings |
|--------|-------------|--------------|---------|
| Setup | 2-3 hours | 15 minutes | 88% |
| Build time | 5-15 min | 10-30 sec | 95% |
| Storage | 100+ GB | 1-10 GB | 90% |

---
**Remember**: Use `--target dev_local` for all local development!

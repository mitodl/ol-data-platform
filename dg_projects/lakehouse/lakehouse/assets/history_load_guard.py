"""The load-side raw history guard: a check on each guarded raw table.

See ``lakehouse.lib.history_load_guard`` for what is guarded and why. One
multi-asset check per Airbyte group, so the group's ``sync_and_stage_*`` job,
whose selection includes the checks on its assets, runs it once after the
sync with a single dbt invocation. The snapshots are not in that job;
dbt_automation_sensor starts each once its check has passed against the
latest load (``raw_load_check_passed``).

A failure is ERROR severity, which asset_check_failure_sensor reports. The
check is not ``blocking``: a blocking ERROR failure would also stop staging in
the sync's run, and since the group's tables share one check step, one short
table would stop staging for the whole connection. Staging is left as it was
before this check.

An error in the step (a missing raw table, a dbt failure) leaves every table
in the group without a result for its latest load, so all of the group's
snapshots wait. That fails closed, and reaches Sentry through the failure hook
rather than asset_check_failure_sensor.

A table loaded in another code location (dlt, in data_loading) gets its check
here too, one per inventory unit, since data_loading has no dbt to run the
macro with. No job of this location includes that load, so the check carries an
automation condition: history_load_guard_automation_sensor requests it once the
load's run has finished, and the snapshot waits for it as for any other.
"""

import json
from collections.abc import Iterable, Iterator, Mapping

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetChecksDefinition,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    AssetSelection,
    AutomationCondition,
    AutomationConditionSensorDefinition,
    Config,
    DefaultSensorStatus,
    MetadataValue,
    multi_asset_check,
)
from dagster_dbt import DbtCliResource
from pydantic import Field

from lakehouse.assets.lakehouse.dbt import dbt_credentials, dbt_vars
from lakehouse.lib.history_load_guard import (
    CHECK_NAME,
    GuardedTable,
    LoadCount,
    parse_load_counts,
)
from lakehouse.resources.starrocks import StarRocksResource

# The database units in history scope load every six hours or more, so five
# minutes adds little to their snapshots' lag.
SENSOR_INTERVAL_SECONDS = 5 * 60


class HistoryLoadGuardConfig(Config):
    """Run config for a deliberate short load (a purge, a loader cutover)."""

    allow_short: list[str] = Field(
        default_factory=list,
        description=(
            "Raw tables to pass even when short. Compare the missing keys "
            "with the expected delete count first. The snapshot's run needs the "
            "same table in its raw_history_allow_deletes config for its own guard."
        ),
    )


def _result(
    table: GuardedTable, count: LoadCount, *, allowed: bool
) -> AssetCheckResult:
    return AssetCheckResult(
        check_name=CHECK_NAME,
        asset_key=table.raw_key,
        passed=allowed or not count.short,
        severity=AssetCheckSeverity.ERROR,
        description=count.describe() + (" (allowed for this run)" if allowed else ""),
        metadata={
            "loaded_keys": count.loaded_keys,
            "snapshot_open_records": MetadataValue.int(count.snapshot_open_records)
            if count.snapshot_open_records is not None
            else MetadataValue.null(),
            "missing_keys": count.missing_keys,
            "snapshot": count.snapshot,
            "allowed": allowed,
        },
    )


def _group_check(
    group: str,
    tables: list[GuardedTable],
    automation_condition: AutomationCondition | None,
) -> AssetChecksDefinition:
    by_key = {table.raw_key: table for table in tables}

    @multi_asset_check(
        name=f"history_load_guard_{group}",
        specs=[
            AssetCheckSpec(
                name=CHECK_NAME,
                asset=table.raw_key,
                description=(
                    f"Fails when the load has fewer keys than {table.snapshot} "
                    "holds open, by more than raw_history_delete_guard allows, "
                    "and holds the snapshot until a load passes."
                ),
                automation_condition=automation_condition,
            )
            for table in tables
        ],
        can_subset=True,
    )
    def _check(
        context: AssetCheckExecutionContext,
        config: HistoryLoadGuardConfig,
        dbt: DbtCliResource,
        starrocks: StarRocksResource,
    ) -> Iterator[AssetCheckResult]:
        selected = [
            by_key[check_key.asset_key]
            for check_key in sorted(
                context.selected_asset_check_keys,
                key=lambda k: k.asset_key.to_user_string(),
            )
        ]
        args = json.dumps({"tables": [table.macro_arg() for table in selected]})
        with dbt_credentials(starrocks):
            invocation = dbt.cli(
                [
                    "run-operation",
                    "raw_history_load_guard",
                    "--args",
                    args,
                    *dbt_vars(),
                ],
                raise_on_error=True,
            )
        counts = parse_load_counts(
            event.raw_event["info"]["msg"] for event in invocation.stream_raw_events()
        )
        if missing := sorted({t.raw_table for t in selected} - counts.keys()):
            msg = f"raw_history_load_guard reported nothing for {', '.join(missing)}"
            raise RuntimeError(msg)
        for table in selected:
            yield _result(
                table,
                counts[table.raw_table],
                allowed=table.raw_table in config.allow_short,
            )

    return _check


def _after_each_load() -> AutomationCondition:
    """Request a unit's check after each load, starting with any before the sensor.

    ``eager()``'s ``since_last_handled`` also resets on the condition's initial
    evaluation, so on the sensor's first tick a check with no result for its
    table's latest load is not requested, and no later tick sees it newly
    missing. The cutover's first dlt load can finish before that tick, and its
    snapshot would then wait for the next load. Without that reset, the first
    tick requests the check for such a load, and only for such a load: one the
    last Airbyte sync's job already checked is not missing.

    :returns: ``eager()`` without the initial-evaluation reset.
    :rtype: AutomationCondition
    """
    return AutomationCondition.eager().replace(
        "handled",
        (
            AutomationCondition.newly_requested() | AutomationCondition.newly_updated()
        ).with_label("handled"),
    )


def build_history_load_guard_checks(
    tables: Iterable[GuardedTable],
    group_by_key: Mapping[AssetKey, str],
    *,
    automation_condition: AutomationCondition | None = None,
) -> list[AssetChecksDefinition]:
    """One check per group that loads a guarded raw table.

    :param tables: every guarded raw table (``guarded_tables``).
    :param group_by_key: the group of each raw table: its Airbyte group, or its
        inventory unit for a table another code location loads.
    :param automation_condition: what requests the checks, for a group no job
        of this location loads; ``None`` leaves them to the job that selects them.
    :returns: the checks, one per group with at least one guarded table.
    :rtype: list[AssetChecksDefinition]
    """
    grouped: dict[str, list[GuardedTable]] = {}
    for table in tables:
        if (group := group_by_key.get(table.raw_key)) is not None:
            grouped.setdefault(group, []).append(table)
    return [
        _group_check(group, members, automation_condition)
        for group, members in sorted(grouped.items())
    ]


def build_unit_history_load_guards(
    tables: Iterable[GuardedTable],
    group_by_key: Mapping[AssetKey, str],
    *,
    automated: bool,
) -> tuple[list[AssetChecksDefinition], list[AutomationConditionSensorDefinition]]:
    """Build the checks on tables another location loads, and the sensor for them.

    :param tables: every guarded raw table (``guarded_tables``).
    :param group_by_key: each such table's inventory unit
        (``non_airbyte_load_groups``).
    :param automated: whether the snapshots run on their own here; where they
        do not, the checks carry no condition and no sensor is registered (a
        condition no declared sensor covers gets Dagster's synthesized one).
    :returns: the checks, and the sensor, if any, that requests them.
    :rtype: tuple[list[AssetChecksDefinition],
        list[AutomationConditionSensorDefinition]]
    """
    checks = build_history_load_guard_checks(
        tables,
        group_by_key,
        automation_condition=_after_each_load() if automated else None,
    )
    if not (automated and checks):
        return checks, []
    return checks, [
        AutomationConditionSensorDefinition(
            "history_load_guard_automation_sensor",
            # The snapshots wait on these checks, so a slow tick holds them too.
            minimum_interval_seconds=SENSOR_INTERVAL_SECONDS,
            default_status=DefaultSensorStatus.RUNNING,
            target=AssetSelection.checks(*checks),
        )
    ]

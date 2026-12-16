"""Checks that each google_ads intermediate model passes ads-optimizer's schema.

The models are the optimizer's inputs, built in another repository on another
release cycle (lakehouse's dbt project), so a shape change fails here, per model,
instead of three modules into a weekly plan. Each course's rows are validated on
their own, as the planner reads them. Rows with no course are left out: the
optimizer never sees them.

The dbt models are lakehouse assets, so no job here materializes them. Each check
carries an automation condition, and google_ads_input_checks_automation_sensor
requests it after its model updates.
"""

from collections.abc import Iterator

import polars as pl
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetKey,
    AssetSelection,
    AutomationCondition,
    AutomationConditionSensorDefinition,
    DefaultSensorStatus,
    MetadataValue,
    multi_asset_check,
)
from ml.lib.google_ads_inputs import INPUTS, OptimizerInput, schema_failures
from ml.lib.warehouse import require_table

LAYER = "intermediate"
CHECK_NAME = "optimizer_schema"
INPUTS_BY_KEY = {AssetKey([LAYER, item.model]): item for item in INPUTS}


def _course_failures(
    optimizer_input: OptimizerInput,
) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
    rows = require_table(LAYER, optimizer_input.model)
    names = rows.collect_schema().names()
    frame = (
        rows.select("course", *(c for c in optimizer_input.columns if c in names))
        .filter(pl.col("course").is_not_null())
        .collect()
        .to_pandas()
    )
    counts: dict[str, int] = {}
    failures: dict[str, dict[str, int]] = {}
    for course, course_rows in frame.groupby("course"):
        counts[str(course)] = len(course_rows)
        if found := schema_failures(
            course_rows.reset_index(drop=True), optimizer_input
        ):
            failures[str(course)] = found
    return counts, failures


@multi_asset_check(
    name="google_ads_optimizer_inputs",
    specs=[
        AssetCheckSpec(
            name=CHECK_NAME,
            asset=key,
            description=(
                f"Fails when a course's rows don't pass ads-optimizer's "
                f"{item.panel} schema."
            ),
            automation_condition=AutomationCondition.eager(),
        )
        for key, item in INPUTS_BY_KEY.items()
    ],
    can_subset=True,
)
def google_ads_optimizer_inputs(
    context: AssetCheckExecutionContext,
) -> Iterator[AssetCheckResult]:
    for check_key in sorted(
        context.selected_asset_check_keys, key=lambda k: k.asset_key.to_user_string()
    ):
        counts, failures = _course_failures(INPUTS_BY_KEY[check_key.asset_key])
        yield AssetCheckResult(
            asset_key=check_key.asset_key,
            check_name=CHECK_NAME,
            passed=not failures,
            severity=AssetCheckSeverity.ERROR,
            metadata={
                "courses": len(counts),
                "failing_courses": len(failures),
                "rows_by_course": MetadataValue.json(counts),
                "failures_by_course": MetadataValue.json(failures),
            },
        )


# Running by default: the checks are read-only and cheap, unlike the model-calling
# assets this location's other sensors start.
google_ads_input_checks_automation_sensor = AutomationConditionSensorDefinition(
    name="google_ads_input_checks_automation_sensor",
    target=AssetSelection.checks(google_ads_optimizer_inputs),
    default_status=DefaultSensorStatus.RUNNING,
)

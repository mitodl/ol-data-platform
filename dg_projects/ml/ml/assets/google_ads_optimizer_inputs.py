"""Checks that each google_ads model ads-optimizer reads passes its schema, by course.

The models are lakehouse assets, so no job here materializes them: each check has an
automation condition, and the sensor below requests it after its model updates.
"""

from collections.abc import Iterator

import pandas as pd
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetSelection,
    AutomationCondition,
    AutomationConditionSensorDefinition,
    DefaultSensorStatus,
    MetadataValue,
    multi_asset_check,
)
from ml.lib.google_ads_inputs import (
    INPUTS,
    LAYER,
    OptimizerInput,
    validate_by_course,
)
from ml.lib.warehouse import read_table

CHECK_NAME = "optimizer_schema"
INPUTS_BY_KEY = {optimizer_input.key: optimizer_input for optimizer_input in INPUTS}


class _UnreadableError(Exception):
    pass


def _read(optimizer_input: OptimizerInput) -> pd.DataFrame:
    table = read_table(LAYER, optimizer_input.model)
    if table is None:
        msg = "the table has not been built"
        raise _UnreadableError(msg)
    present = set(table.collect_schema().names())
    if "course" not in present:
        msg = "the table has no course column"
        raise _UnreadableError(msg)
    sources = dict.fromkeys(optimizer_input.column_sources.values())
    return (
        table.select("course", *(source for source in sources if source in present))
        .collect()
        .to_pandas()
    )


def _failed(optimizer_input: OptimizerInput, error: str) -> AssetCheckResult:
    return AssetCheckResult(
        asset_key=optimizer_input.key,
        check_name=CHECK_NAME,
        passed=False,
        severity=AssetCheckSeverity.ERROR,
        metadata={"error": error},
    )


def _result(optimizer_input: OptimizerInput) -> AssetCheckResult:
    # Any error fails only this model's check, so the others in the run still report.
    try:
        report = validate_by_course(_read(optimizer_input), optimizer_input)
    except _UnreadableError as error:
        return _failed(optimizer_input, str(error))
    except Exception as error:  # noqa: BLE001
        return _failed(optimizer_input, f"{type(error).__name__}: {error}")
    return AssetCheckResult(
        asset_key=optimizer_input.key,
        check_name=CHECK_NAME,
        passed=report.passed,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "courses": len(report.rows_by_course),
            "failing_courses": len(report.failures_by_course),
            "rows_by_course": MetadataValue.json(report.rows_by_course),
            "failures_by_course": MetadataValue.json(report.failures_by_course),
        },
    )


@multi_asset_check(
    name="google_ads_optimizer_inputs",
    specs=[
        AssetCheckSpec(
            name=CHECK_NAME,
            asset=optimizer_input.key,
            description=(
                "Fails when a course's rows don't pass ads-optimizer's "
                f"{optimizer_input.schema.__name__} schema."
            ),
            automation_condition=AutomationCondition.eager(),
        )
        for optimizer_input in INPUTS
    ],
    can_subset=True,
)
def google_ads_optimizer_inputs(
    context: AssetCheckExecutionContext,
) -> Iterator[AssetCheckResult]:
    for check_key in context.selected_asset_check_keys:
        yield _result(INPUTS_BY_KEY[check_key.asset_key])


# Running by default: the checks are read-only and cheap, unlike the model-calling
# assets this location's other sensors start.
google_ads_optimizer_inputs_automation_sensor = AutomationConditionSensorDefinition(
    name="google_ads_optimizer_inputs_automation_sensor",
    target=AssetSelection.checks(google_ads_optimizer_inputs),
    default_status=DefaultSensorStatus.RUNNING,
)

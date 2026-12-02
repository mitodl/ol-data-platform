"""
MIT Sloan Executive Education webhook delivery asset.

Reads Sloan courses and their runs from the ``integrations__learn__see_*`` Iceberg
tables and delivers them to MIT Learn via a signed webhook POST. The dbt models own
what MIT Learn's legacy Sloan ETL computed (which courses load, delivery, pace,
format, durations, commitments, currency fallback, topic mapping); this asset only
shapes rows into the payload MIT Learn's loaders read. MIT Learn's ETL source and
platform for Sloan are both ``see``.

Data flow:
    raw__see__api__* (Iceberg, via dlt)
        → int__see__* (dbt)
            → integrations__learn__see_{courses,runs} (dbt)
                → MIT Learn webhook (this asset)

Scheduling: once a day, after its integrations models have materialized since
06:00 UTC. See delivery.lib.scheduled_automation.
"""

from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any, cast

import httpx2 as httpx
import polars as pl
from dagster import (
    AssetExecutionContext,
    AssetKey,
    MetadataValue,
    asset,
)
from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.glue_helper import get_dbt_model_as_dataframe
from ol_orchestrate.resources.api_client_factory import ApiClientFactory
from ol_orchestrate.resources.learn_api import MITLearnApiClient, webhook_status

from delivery.lib.learn_webhook import (
    WEBHOOK_RETRY_POLICY,
    LearnDeliveryConfig,
    skip_run_retries,
    webhook_failure,
)

_GLUE_DB = (
    f"ol_warehouse_{DAGSTER_ENV}_integrations"
    if DAGSTER_ENV in ("qa", "production")
    else "ol_warehouse_production_integrations"
)
_COURSES_TABLE = "integrations__learn__see_courses"
_RUNS_TABLE = "integrations__learn__see_runs"


def _prices(run: Mapping[str, Any]) -> list[dict[str, str]]:
    # json.dumps can't encode the Decimal polars returns for decimal columns.
    if run["price"] is None:
        return []
    return [{"amount": str(run["price"]), "currency": run["currency"]}]


def _run_to_payload(run: Mapping[str, Any]) -> dict[str, Any]:
    """Map an integrations__learn__see_runs row to MIT Learn's run shape."""
    return {
        "run_id": run["run_id"],
        "title": run["title"],
        "url": run["url"],
        "start_date": run["start_date"],
        "end_date": run["end_date"],
        "status": run["status"],
        "delivery": run["delivery"],
        "availability": run["availability"],
        "published": True,
        "prices": _prices(run),
        "instructors": [{"full_name": name} for name in run["instructors"] or []],
        "pace": run["pace"],
        "format": run["format"],
        "location": run["location"],
        "duration": run["duration"],
        "min_weeks": run["min_weeks"],
        "max_weeks": run["max_weeks"],
        "time_commitment": run["time_commitment"],
        "min_weekly_hours": run["min_weekly_hours"],
        "max_weekly_hours": run["max_weekly_hours"],
    }


def _course_to_resource(
    row: Mapping[str, Any], runs: Iterable[Mapping[str, Any]]
) -> dict[str, Any]:
    """Map an integrations__learn__see_courses row to MIT Learn's resource shape.

    The description goes as Sloan gives it: the legacy ETL didn't clean it, and
    MIT Learn's webhook receiver sanitizes descriptions itself.
    """
    return {
        "readable_id": row["readable_id"],
        "etl_source": row["etl_source"],
        "platform": row["platform"],
        "resource_type": row["resource_type"],
        "offered_by": {"code": row["offered_by"]},
        "title": row["title"],
        "description": row["description"],
        "url": row["url"],
        "image": (
            {
                "url": row["image_url"],
                "alt": row["image_alt"],
                "description": row["image_alt"],
            }
            if row["image_url"]
            else None
        ),
        "certification": row["certification"],
        "certification_type": row["certification_type"],
        "professional": row["professional"],
        "published": True,
        "delivery": row["delivery"],
        # [] rather than None: MIT Learn clears topics on [] but leaves existing
        # ones alone on None.
        "topics": [{"name": topic} for topic in row["topics"] or []],
        "course": {"course_numbers": []},
        "runs": [
            _run_to_payload(run) for run in sorted(runs, key=lambda r: r["run_id"])
        ],
        "continuing_ed_credits": row["continuing_ed_credits"],
        "pace": row["pace"],
        "format": row["format"],
    }


def build_resources(
    courses: Iterable[Mapping[str, Any]], runs: Iterable[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Build the webhook batch: every course with its runs."""
    runs_by_course: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for run in runs:
        runs_by_course[run["readable_id"]].append(run)
    return [
        _course_to_resource(row, runs_by_course[row["readable_id"]]) for row in courses
    ]


def _read_table(context: AssetExecutionContext, table: str) -> pl.DataFrame:
    context.log.info("Reading %s from Glue database %s", table, _GLUE_DB)
    return get_dbt_model_as_dataframe(
        database_name=_GLUE_DB, table_name=table
    ).collect()


@asset(
    key=AssetKey(["mit_learn_delivery", "sloan_webhook"]),
    group_name="mit_learn_delivery",
    description=(
        "Read MIT Sloan Executive Education courses and their runs from the "
        "integrations__learn__see_* Iceberg tables and POST them as a signed "
        "webhook batch to MIT Learn."
    ),
    deps=[
        AssetKey(["integrations", _COURSES_TABLE]),
        AssetKey(["integrations", _RUNS_TABLE]),
    ],
    retry_policy=WEBHOOK_RETRY_POLICY,
)
def sloan_webhook(
    context: AssetExecutionContext,
    config: LearnDeliveryConfig,
    learn_api: ApiClientFactory,
) -> dict[str, Any]:
    """Deliver Sloan Executive Education courses to MIT Learn via signed webhook."""
    skip_run_retries(context)
    courses_df = _read_table(context, _COURSES_TABLE)
    runs_df = _read_table(context, _RUNS_TABLE)
    context.log.info(
        "Loaded %d Sloan courses and %d runs from Iceberg",
        len(courses_df),
        len(runs_df),
    )

    # MIT Learn unpublishes the Sloan courses a batch leaves out, and a course
    # sent with no runs. An empty table is a broken build, not a catalog with
    # nothing in it: the courses view keeps only courses with runs.
    for table, frame in ((_COURSES_TABLE, courses_df), (_RUNS_TABLE, runs_df)):
        if frame.is_empty():
            msg = f"{table} has no rows; not delivering Sloan to MIT Learn"
            raise RuntimeError(msg)

    resources = build_resources(
        courses_df.iter_rows(named=True), runs_df.iter_rows(named=True)
    )

    context.log.info("Delivering %d Sloan courses to MIT Learn webhook", len(resources))
    try:
        response = cast(MITLearnApiClient, learn_api.client).notify_learning_resources(
            resources, allow_mass_unpublish=config.allow_mass_unpublish
        )
    except httpx.HTTPStatusError as exc:
        failure = webhook_failure("Sloan", exc)
        context.log.exception(failure.description)
        raise failure from exc

    status = webhook_status(response)
    context.add_output_metadata(
        {
            "delivered_count": len(resources),
            "run_count": len(runs_df),
            "webhook_status": status,
            "response": MetadataValue.json(response),
        }
    )
    return {"delivered_count": len(resources), "webhook_status": status}

"""The google_ads dbt models ads-optimizer reads, and their validation by course."""

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import pandas as pd
import pandera.pandas as pa
from ads_optimizer.schemas import (
    CampaignDayPanel,
    CampaignKeywordSets,
    CampaignSummary,
    KwDayPanel,
    SegmentConvPerClickRates,
)
from dagster import AssetKey

LAYER = "intermediate"


@dataclass(frozen=True)
class OptimizerInput:
    """A dbt model and the ads-optimizer schema its rows must pass.

    ``renamed`` gives the dbt column for each schema column named differently in
    the warehouse; every other schema column is read under its own name.
    """

    model: str
    schema: type[pa.DataFrameModel]
    renamed: Mapping[str, str] = field(default_factory=dict)

    @property
    def key(self) -> AssetKey:
        return AssetKey([LAYER, self.model])

    @property
    def column_sources(self) -> dict[str, str]:
        """Each schema column, to the dbt column it is read from."""
        return {
            column: self.renamed.get(column, column)
            for column in self.schema.to_schema().columns
        }


@dataclass(frozen=True)
class InputReport:
    """One model's rows and schema failures, by course."""

    rows_by_course: dict[str, int]
    failures_by_course: dict[str, dict[str, int]]

    @property
    def passed(self) -> bool:
        # A model with no course's rows gives the optimizer nothing to plan from.
        return bool(self.rows_by_course) and not self.failures_by_course


INPUTS = (
    OptimizerInput(
        "int__google_ads__campaign_day_panel",
        CampaignDayPanel,
        {
            "date": "report_date",
            "region": "campaign_region",
            "all_conv": "all_conversions",
        },
    ),
    OptimizerInput(
        "int__google_ads__campaign_versions",
        CampaignSummary,
        {"campaign": "campaign_name", "status": "campaign_serving_status"},
    ),
    OptimizerInput(
        "int__google_ads__campaign_keyword_sets",
        CampaignKeywordSets,
        {"unique_keywords": "positive_keywords"},
    ),
    OptimizerInput(
        "int__google_ads__keyword_clicks_daily",
        KwDayPanel,
        {
            "date": "report_date",
            "region": "campaign_region",
            "keyword": "keyword_text",
            "campaign": "campaign_name",
            "match_type": "keyword_match_type",
            "all_conv": "all_conversions",
            "first_page_cpc": "keyword_first_page_cpc",
        },
    ),
    OptimizerInput(
        "int__google_ads__segment_conversion_rates",
        SegmentConvPerClickRates,
        {
            "region": "campaign_region",
            "seg_clicks": "segment_clicks",
            "seg_conv": "segment_conversions",
            "conv_per_click": "conversions_per_click",
        },
    ),
)


def validate_by_course(
    frame: pd.DataFrame, optimizer_input: OptimizerInput
) -> InputReport:
    """Validate each course's rows of a model on their own, as the planner reads them.

    Rows with no course are left out: the optimizer never sees them.

    :param frame: the model's rows, with ``course`` and the dbt column names
    :param optimizer_input: the model and its schema
    :returns: the rows and failures by course
    :rtype: InputReport
    """
    rows_by_course: dict[str, int] = {}
    failures_by_course: dict[str, dict[str, int]] = {}
    for course, course_rows in frame.dropna(subset=["course"]).groupby("course"):
        rows_by_course[course] = len(course_rows)
        if failures := _schema_failures(course_rows, optimizer_input):
            failures_by_course[course] = failures
    return InputReport(rows_by_course, failures_by_course)


def _schema_failures(
    course_rows: pd.DataFrame, optimizer_input: OptimizerInput
) -> dict[str, int]:
    # A dbt column that is missing is left out, so the schema reports it only when
    # it requires the column.
    panel = pd.DataFrame(
        {
            column: course_rows[source].reset_index(drop=True)
            for column, source in optimizer_input.column_sources.items()
            if source in course_rows
        }
    )
    try:
        optimizer_input.schema.validate(panel, lazy=True)
    except pa.errors.SchemaErrors as errors:
        return dict(
            Counter(_failure_key(case) for case in errors.failure_cases.itertuples())
        )
    return {}


def _failure_key(case: Any) -> str:
    # A frame-level failure names the schema in "column"; for a missing column the
    # column's name is the failure case.
    if case.schema_context != "DataFrameSchema":
        column = case.column
    elif case.check == "column_in_dataframe":
        column = case.failure_case
    else:
        column = "<frame>"
    return f"{column}: {case.check}"

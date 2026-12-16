"""The ads-optimizer panels the google_ads models feed, and their validation.

Each model is one of the library's ``PANEL_SCHEMAS`` under the warehouse's column
names, so ``INPUTS`` names the dbt column for each column a schema reads.
"""

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import pandas as pd
import pandera.pandas as pa
from ads_optimizer.schemas import PANEL_SCHEMAS


@dataclass(frozen=True)
class OptimizerInput:
    """A dbt model, the library panel it is, and its dbt-to-library column names."""

    model: str
    panel: str
    columns: Mapping[str, str]

    @property
    def schema(self) -> type[pa.DataFrameModel]:
        return PANEL_SCHEMAS[self.panel]


INPUTS = (
    OptimizerInput(
        "int__google_ads__campaign_day_panel",
        "campaign-day-panel",
        {
            "report_date": "date",
            "campaign_version": "campaign_version",
            "campaign_region": "region",
            "daily_budget": "daily_budget",
            "match_types": "match_types",
            "clicks": "clicks",
            "cost": "cost",
            "all_conversions": "all_conv",
            "impressions": "impressions",
            "search_impression_share": "search_impression_share",
            "search_budget_lost_impression_share": (
                "search_budget_lost_impression_share"
            ),
            "search_rank_lost_impression_share": "search_rank_lost_impression_share",
        },
    ),
    OptimizerInput(
        "int__google_ads__campaign_versions",
        "campaign-summary",
        {
            "campaign_version": "campaign_version",
            "keyword_set_id": "keyword_set_id",
            "campaign_name": "campaign",
            "start_date": "start_date",
            "end_date": "end_date",
            "campaign_serving_status": "status",
            "daily_budget": "daily_budget",
            "match_types": "match_types",
        },
    ),
    OptimizerInput(
        "int__google_ads__campaign_keyword_sets",
        "campaign-keyword-sets",
        {
            "keyword_set_id": "keyword_set_id",
            "positive_keywords": "unique_keywords",
            "broad_keywords": "broad_keywords",
            "phrase_keywords": "phrase_keywords",
            "exact_keywords": "exact_keywords",
        },
    ),
    OptimizerInput(
        "int__google_ads__keyword_clicks_daily",
        "kw-day-panel",
        {
            "report_date": "date",
            "campaign_region": "region",
            "keyword_text": "keyword",
            "campaign_name": "campaign",
            "keyword_match_type": "match_type",
            "clicks": "clicks",
            "cost": "cost",
            "all_conversions": "all_conv",
            "currency_code": "currency_code",
            "keyword_first_page_cpc": "first_page_cpc",
        },
    ),
    OptimizerInput(
        "int__google_ads__segment_conversion_rates",
        "segment-conv-per-click-rates",
        {
            "campaign_region": "region",
            "match_types": "match_types",
            "segment_clicks": "seg_clicks",
            "segment_conversions": "seg_conv",
            "conversions_per_click": "conv_per_click",
        },
    ),
)


def schema_failures(
    rows: pd.DataFrame, optimizer_input: OptimizerInput
) -> dict[str, int]:
    """Validate one course's rows of a model against its library schema.

    A dbt column that is missing is left for the schema to report, so only a
    column the schema requires fails.

    :param rows: the course's rows, under the dbt column names
    :param optimizer_input: the model's panel and column names
    :returns: failures counted by "<column>: <check>"; empty when the rows pass
    :rtype: dict[str, int]
    """
    present = {
        dbt: library for dbt, library in optimizer_input.columns.items() if dbt in rows
    }
    panel = rows[list(present)].rename(columns=present)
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

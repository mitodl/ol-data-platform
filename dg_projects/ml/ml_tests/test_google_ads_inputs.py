"""Tests for ml.lib.google_ads_inputs."""

import pandas as pd
from ml.lib.google_ads_inputs import INPUTS, schema_failures

CAMPAIGN_DAY = next(i for i in INPUTS if i.panel == "campaign-day-panel")


def _campaign_days(**overrides: list[object]) -> pd.DataFrame:
    rows = {
        "report_date": pd.to_datetime(["2026-12-01", "2026-12-02"]),
        "campaign_version": [1, 1],
        "campaign_region": ["USA", "USA"],
        "daily_budget": [50.0, 50.0],
        "match_types": ["Broad", "Broad"],
        "clicks": [10, 12],
        "cost": [20.5, 22.0],
        "all_conversions": [0.0, 1.0],
    }
    return pd.DataFrame(rows | overrides)


def test_a_course_under_dbt_column_names_passes() -> None:
    assert schema_failures(_campaign_days(), CAMPAIGN_DAY) == {}


def test_a_broken_or_missing_column_is_named() -> None:
    broken = _campaign_days(clicks=[10, -1]).drop(columns="cost")

    failures = schema_failures(broken, CAMPAIGN_DAY)

    assert failures == {"clicks: non_negative_count": 1, "cost: column_in_dataframe": 1}

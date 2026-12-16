"""Tests for ml.lib.google_ads_inputs."""

import pandas as pd
import pytest

# ads-optimizer is a private repo, which CI installs only when it has the read token.
pytest.importorskip("ads_optimizer")

from ads_optimizer.schemas import CampaignDayPanel
from ml.lib.google_ads_inputs import INPUTS, validate_by_course

CAMPAIGN_DAY = next(i for i in INPUTS if i.schema is CampaignDayPanel)


def _campaign_days() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "course": ["sys_think", "sys_think", "mm_dedp", None],
            "report_date": pd.to_datetime(["2026-12-01", "2026-12-02"] * 2),
            "campaign_version": [1, 1, 2, 3],
            "campaign_region": ["USA", "USA", "A", "B"],
            "daily_budget": [50.0, 50.0, 30.0, 10.0],
            "match_types": ["Broad"] * 4,
            "clicks": [10, 12, 8, -1],
            "cost": [20.5, 22.0, 5.0, 1.0],
            "all_conversions": [0.0, 1.0, 0.0, 0.0],
        }
    )


def test_each_course_is_validated_on_its_own() -> None:
    frame = _campaign_days()
    frame.loc[2, "clicks"] = -1

    report = validate_by_course(frame, CAMPAIGN_DAY)

    assert report.rows_by_course == {"mm_dedp": 1, "sys_think": 2}
    assert report.failures_by_course == {"mm_dedp": {"clicks: non_negative_count": 1}}


def test_a_missing_required_column_is_named() -> None:
    report = validate_by_course(_campaign_days().drop(columns="cost"), CAMPAIGN_DAY)

    assert report.failures_by_course == {
        "mm_dedp": {"cost: column_in_dataframe": 1},
        "sys_think": {"cost: column_in_dataframe": 1},
    }

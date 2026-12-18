import json
from pathlib import Path
from typing import Any

import fsspec
import pytest

from ol_dlt.sources.google_ads import history

REPORT = (
    "Change history report\n"
    "October 7, 2024 - October 6, 2026\n"
    "Date & time\tUser\tCampaign\tAd group\tChanges\n"
    "Oct 6, 2026, 3:04:05 PM\tperson@example.com\tCourse - Search\t\t"
    '"Budget changed\n'
    'Course - Search: Budget amount changed from $50.00 to $60.00"\n'
    "Oct 5, 2026, 9:00:00 AM\tperson@example.com\t\t\t"
    'Granted access to "new.person@example.org"\n'
)
API_LINES = [
    {
        "timestamp": "2026-10-20T10:00:00",
        "campaign": "Course - Search",
        "ad_group": "",
        "header": "Campaign changed",
        "details": ["Status changed from paused to active"],
    },
    {
        "timestamp": "2026-10-21T11:00:00",
        "campaign": "",
        "ad_group": "",
        "header": "Budget changed",
        "details": ["Course - Search: Budget amount changed from $60.00 to $70.00"],
    },
]


def _landing_zone(root: Path, report: str = REPORT) -> Path:
    for course, api_lines in (("sys_think", API_LINES), ("mm_dedp", [])):
        folder = root / course
        folder.mkdir(parents=True)
        (folder / history.REPORT_FILE).write_bytes(report.encode("utf-16"))
        (folder / history.API_FILE).write_text(
            "".join(json.dumps(line) + "\n" for line in api_lines), encoding="utf-8"
        )
    return root


def _rows(root: Path, table: str) -> list[dict[str, Any]]:
    source = history.google_ads_history_source(
        files=lambda name: history.landing_zone_files(
            name, fsspec.filesystem("file"), str(root)
        )
    )
    return list(source.resources[table])


def test_report_rows_load_as_the_file_holds_them(tmp_path: Path) -> None:
    rows = _rows(_landing_zone(tmp_path), history.REPORT_TABLE)

    sys_think = [r for r in rows if r["course"] == "sys_think"]
    assert [r["row_number"] for r in sys_think] == [1, 2]
    assert {r["course"] for r in rows} == {"sys_think", "mm_dedp"}
    assert sys_think[0]["user"] == "person@example.com"
    assert sys_think[0]["changes"].splitlines() == [
        "Budget changed",
        "Course - Search: Budget amount changed from $50.00 to $60.00",
    ]
    assert sys_think[1]["changes"] == 'Granted access to "new.person@example.org"'


def test_api_rows_keep_the_report_terms_and_skip_empty_files(tmp_path: Path) -> None:
    rows = _rows(_landing_zone(tmp_path), history.API_TABLE)

    assert [(r["course"], r["line_number"], r["header"]) for r in rows] == [
        ("sys_think", 1, "Campaign changed"),
        ("sys_think", 2, "Budget changed"),
    ]
    assert json.loads(rows[1]["details"]) == API_LINES[1]["details"]


def test_a_changed_report_header_fails_the_load(tmp_path: Path) -> None:
    report = REPORT.replace("Ad group\t", "")
    with pytest.raises(Exception, match="has the header"):
        _rows(_landing_zone(tmp_path, report), history.REPORT_TABLE)


def test_a_missing_landing_zone_fails_the_load(tmp_path: Path) -> None:
    with pytest.raises(Exception, match="No course folders"):
        _rows(tmp_path, history.REPORT_TABLE)


def test_a_course_missing_a_file_fails_the_load(tmp_path: Path) -> None:
    root = _landing_zone(tmp_path)
    (root / "mm_dedp" / history.API_FILE).unlink()

    with pytest.raises(Exception, match=r"No change-history-api\.jsonl in .*mm_dedp"):
        _rows(root, history.API_TABLE)


WINDOW_HEADER = ",".join(history.WINDOW_COLUMNS) + "\n"


def _windows(root: Path) -> Path:
    folder = root / "keyword_windows"
    (folder / "sys_think" / "rolling").mkdir(parents=True)
    (folder / "mm_pom").mkdir()
    (folder / "sys_think" / "keywords_2026-08-11_2026-11-08.csv").write_text(
        WINDOW_HEADER
        + "Course - Search - USA,systems thinking,Broad,3,4.5,40,80.0,0.5\n"
        + "Course - Search - USA,systems design,Exact,1,2.0,10,,\n"
    )
    (
        folder / "sys_think" / "rolling" / "keywords_2026-10-12_2026-11-08.csv"
    ).write_text(
        WINDOW_HEADER
        + "Course - Search - USA,systems thinking,Broad,1,1.5,12,24.0,0.5\n"
    )
    (folder / "mm_pom" / "keywords_2025-05-22_2025-08-19.csv").write_text(WINDOW_HEADER)
    return folder


def _window_rows(folder: Path, table: str) -> list[dict[str, Any]]:
    source = history.google_ads_history_source(
        window_files=lambda: history.landing_zone_windows(
            fsspec.filesystem("file"), str(folder)
        )
    )
    return list(source.with_resources(table).resources[table])


def test_keyword_windows_load_rows_and_every_file(tmp_path: Path) -> None:
    folder = _windows(tmp_path)

    rows = _window_rows(folder, history.WINDOWS_TABLE)
    files = _window_rows(folder, history.WINDOW_FILES_TABLE)

    assert sorted(
        (r["course"], r["rolling"], r["window_start"], r["row_number"], r["eligible"])
        for r in rows
    ) == [
        ("sys_think", False, "2026-08-11", 1, "80.0"),
        ("sys_think", False, "2026-08-11", 2, ""),
        ("sys_think", True, "2026-10-12", 1, "24.0"),
    ]
    assert sorted((f["course"], f["rolling"], f["row_count"]) for f in files) == [
        ("mm_pom", False, 0),
        ("sys_think", False, 2),
        ("sys_think", True, 1),
    ]


def test_a_changed_window_header_fails_the_load(tmp_path: Path) -> None:
    folder = _windows(tmp_path)
    (folder / "mm_pom" / "keywords_2025-05-22_2025-08-19.csv").write_text("a,b\n")

    with pytest.raises(Exception, match="has the header"):
        _window_rows(folder, history.WINDOWS_TABLE)

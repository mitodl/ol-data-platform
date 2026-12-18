"""Google Ads change history and keyword windows from ad_opt_v2's files, loaded once.

The API's ``change_event`` keeps 30 days, so the history before
``raw__google_ads__api__change_events`` began (2026-10-14) exists only in two
files per course in mitodl/ad_opt_v2 (``<course>/data/``), copied as they are
into the landing zone:

    thirdparty/google_ads/change_history/<course>/Change history report.csv
        -> raw__google_ads__s3__change_history_report
    thirdparty/google_ads/change_history/<course>/change-history-api.jsonl
        -> raw__google_ads__s3__change_history_api

The report is the Google Ads UI export (UTF-16, tab-separated, two title lines,
then ``Date & time, User, Campaign, Ad group, Changes``), from October 2024 to
when it was downloaded. The JSONL is what ad_opt_v2's pull_change_events saved
from the API between that download and 2026-10-20, already in the report's
terms (a header line and detail lines per change). A later intermediate model
is to combine both with the API table, as ad_opt_v2's parse_change_history does.

ad_opt_v2's keyword windows (``<course>/data/keyword-windows/``), each
keyword's totals and impression share over one window, which the search-volume
caps read for every past window, are copied the same way:

    thirdparty/google_ads/keyword_windows/<course>/keywords_<start>_<end>.csv
    thirdparty/google_ads/keyword_windows/<course>/rolling/keywords_<start>_<end>.csv
        -> raw__google_ads__s3__keyword_windows (rows)
        -> raw__google_ads__s3__keyword_window_files (one per file)

ad_opt_v2 saves a window with no Search as a file with only a header, which
means "pulled, nothing served", unlike a window never pulled, so every file
gets a row in the files table even when it has no keyword rows. The API's
raw__google_ads__api__keyword_windows carries the windows on from here.

Rows load as the files hold them. Each table is replaced on every load, so a
rerun reloads the files rather than adding rows.
"""

import csv
import io
import json
import logging
import re
from collections.abc import Callable, Generator, Iterator
from typing import Any

import dlt

from ol_dlt import config, s3

logger = logging.getLogger(__name__)

# Always the production landing zone, whatever the profile: it is where the
# files are read from, not where rows are written to.
LANDING_ZONE = (
    "ol-data-lake-landing-zone-production/thirdparty/google_ads/change_history"
)
REPORT_FILE = "Change history report.csv"
API_FILE = "change-history-api.jsonl"

REPORT_TABLE = "raw__google_ads__s3__change_history_report"
API_TABLE = "raw__google_ads__s3__change_history_api"

REPORT_COLUMNS = ("Date & time", "User", "Campaign", "Ad group", "Changes")

WINDOWS_ZONE = (
    "ol-data-lake-landing-zone-production/thirdparty/google_ads/keyword_windows"
)
WINDOWS_TABLE = "raw__google_ads__s3__keyword_windows"
WINDOW_FILES_TABLE = "raw__google_ads__s3__keyword_window_files"
WINDOW_COLUMNS = (
    "campaign",
    "keyword",
    "match_type",
    "clicks",
    "cost",
    "impressions",
    "eligible",
    "impression_share",
)
WINDOW_FILE_NAME = re.compile(r"keywords_(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})\.csv")

# (course, source URL, content) of every file with the given name.
Files = Callable[[str], Iterator[tuple[str, str, bytes]]]
# (course, rolling, source URL, content) of every keyword window file.
WindowFiles = Callable[[], Iterator[tuple[str, bool, str, bytes]]]


class ChangeHistoryReportHeaderError(Exception):
    """A change history report's header is not ``REPORT_COLUMNS``."""


class KeywordWindowFileError(Exception):
    """A keyword window file's name or header is not ad_opt_v2's."""


def read_report(content: bytes, url: str) -> Iterator[dict[str, Any]]:
    """Yield one row per change in a UI change history report."""
    rows = csv.reader(io.StringIO(content.decode("utf-16")), delimiter="\t")
    for _ in range(2):
        next(rows)  # the report's title and date range
    header = tuple(next(rows))
    if header != REPORT_COLUMNS:
        msg = f"{url} has the header {list(header)}, not {list(REPORT_COLUMNS)}"
        raise ChangeHistoryReportHeaderError(msg)
    for row_number, (date_time, user, campaign, ad_group, changes) in enumerate(
        rows, start=1
    ):
        yield {
            "row_number": row_number,
            "date_time": date_time,
            "user": user,
            "campaign": campaign,
            "ad_group": ad_group,
            "changes": changes,
        }


def read_api_changes(content: bytes, _url: str) -> Iterator[dict[str, Any]]:
    """Yield one row per change group in ad_opt_v2's change-history-api.jsonl."""
    lines = (line for line in content.decode("utf-8").splitlines() if line.strip())
    for line_number, line in enumerate(lines, start=1):
        group = json.loads(line)
        yield {
            "line_number": line_number,
            "timestamp": group["timestamp"],
            "campaign": group["campaign"],
            "ad_group": group["ad_group"],
            "header": group["header"],
            "details": json.dumps(group["details"]),
        }


def landing_zone_files(
    name: str,
    fs: Any = None,  # noqa: ANN401
    root: str = LANDING_ZONE,
) -> Iterator[tuple[str, str, bytes]]:
    """Yield each course's file called ``name`` under ``root``.

    Args:
        name: The file name to read from every course folder.
        fs: An fsspec filesystem; defaults to ``ol_dlt.s3.filesystem()``.
        root: The folder holding one subfolder per course.

    Raises:
        FileNotFoundError: There are no course folders, or one lacks the file.
            Each load replaces the table, so a missing file would otherwise
            drop that course's history and still report success.
    """
    fs = fs or s3.filesystem()
    courses = sorted(path for path in fs.glob(f"{root}/*") if fs.isdir(path))
    if not courses:
        msg = f"No course folders under {root}"
        raise FileNotFoundError(msg)
    missing = [course for course in courses if not fs.exists(f"{course}/{name}")]
    if missing:
        msg = f"No {name} in {', '.join(missing)}"
        raise FileNotFoundError(msg)
    for course in courses:
        path = f"{course}/{name}"
        yield course.rstrip("/").split("/")[-1], f"s3://{path}", fs.cat_file(path)


def read_window(content: bytes, url: str) -> tuple[str, str, list[dict[str, Any]]]:
    """Return a keyword window file's first day, last day and rows."""
    name = WINDOW_FILE_NAME.fullmatch(url.rsplit("/", 1)[-1])
    if name is None:
        msg = f"{url} is not named keywords_<start>_<end>.csv"
        raise KeywordWindowFileError(msg)
    rows = csv.DictReader(io.StringIO(content.decode("utf-8")))
    if tuple(rows.fieldnames or ()) != WINDOW_COLUMNS:
        msg = f"{url} has the header {rows.fieldnames}, not {list(WINDOW_COLUMNS)}"
        raise KeywordWindowFileError(msg)
    return name.group(1), name.group(2), list(rows)


def landing_zone_windows(
    fs: Any = None,  # noqa: ANN401
    root: str = WINDOWS_ZONE,
) -> Iterator[tuple[str, bool, str, bytes]]:
    """Yield every course's keyword window files under ``root``.

    Raises:
        FileNotFoundError: There are no window files. Each load replaces the
            tables, so an empty listing would otherwise drop every window.
    """
    fs = fs or s3.filesystem()
    paths = sorted(
        [
            *fs.glob(f"{root}/*/keywords_*.csv"),
            *fs.glob(f"{root}/*/rolling/keywords_*.csv"),
        ]
    )
    if not paths:
        msg = f"No keyword window files under {root}"
        raise FileNotFoundError(msg)
    for path in paths:
        parts = path[len(root.rstrip("/")) + 1 :].split("/")
        yield parts[0], parts[1] == "rolling", f"s3://{path}", fs.cat_file(path)


@dlt.source(name="google_ads_history")
def google_ads_history_source(
    files: Files = landing_zone_files,
    table_format: config.TableFormat | None = None,
    window_files: WindowFiles = landing_zone_windows,
) -> Generator[Any]:
    """Load ad_opt_v2's change history and keyword window files.

    Args:
        files: Returns ``(course, source URL, content)`` for each file with
            the given name; the landing zone by default.
        table_format: ``native`` or ``iceberg``; defaults to the active profile's.
        window_files: Returns ``(course, rolling, source URL, content)`` for
            each keyword window file; the landing zone by default.
    """
    resolved_format = table_format or config.active_table_format()

    def _table(name: str, file_name: str, read: Any, key: str, time: str) -> Any:  # noqa: ANN401
        @dlt.resource(
            name=name,
            write_disposition="replace",
            primary_key=["course", key],
            table_format=resolved_format,
            columns={
                "_source_file": {"data_type": "text"},
                # Kept as written: the account's local time, with no offset.
                time: {"data_type": "text"},
            },
            schema_contract=config.JSON_API_SCHEMA_CONTRACT,
        )
        def rows() -> Iterator[dict[str, Any]]:
            for course, url, content in files(file_name):
                count = 0
                for row in read(content, url):
                    count += 1
                    yield {"course": course, **row, "_source_file": url}
                logger.info("%s: %d rows", url, count)

        return rows

    yield _table(REPORT_TABLE, REPORT_FILE, read_report, "row_number", "date_time")
    yield _table(API_TABLE, API_FILE, read_api_changes, "line_number", "timestamp")

    # Read once and shared, so both tables come from the same listing.
    @dlt.resource(name="google_ads_keyword_window_files", selected=False)
    def windows() -> Iterator[dict[str, Any]]:
        for course, rolling, url, content in window_files():
            start, end, rows = read_window(content, url)
            logger.info("%s: %d rows", url, len(rows))
            yield {
                "course": course,
                "rolling": rolling,
                "window_start": start,
                "window_end": end,
                "rows": rows,
                "_source_file": url,
            }

    window_key = ["course", "rolling", "window_start", "window_end"]
    text = {"data_type": "text"}

    @dlt.transformer(
        data_from=windows,
        name=WINDOW_FILES_TABLE,
        write_disposition="replace",
        primary_key=window_key,
        table_format=resolved_format,
        columns={"window_start": text, "window_end": text, "_source_file": text},
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def window_file_rows(window: dict[str, Any]) -> Iterator[dict[str, Any]]:
        yield {
            **{key: window[key] for key in (*window_key, "_source_file")},
            "row_count": len(window["rows"]),
        }

    @dlt.transformer(
        data_from=windows,
        name=WINDOWS_TABLE,
        write_disposition="replace",
        primary_key=[*window_key, "row_number"],
        table_format=resolved_format,
        # As the files hold them; staging casts.
        columns={
            **{column: text for column in WINDOW_COLUMNS},
            "window_start": text,
            "window_end": text,
            "_source_file": text,
        },
        schema_contract=config.JSON_API_SCHEMA_CONTRACT,
    )
    def window_rows(window: dict[str, Any]) -> Iterator[dict[str, Any]]:
        for row_number, row in enumerate(window["rows"], start=1):
            yield {
                **{key: window[key] for key in window_key},
                "row_number": row_number,
                **row,
                "_source_file": window["_source_file"],
            }

    yield windows
    yield window_file_rows
    yield window_rows


google_ads_history_pipeline = config.pipeline_for(
    "google_ads", pipeline_name="google_ads_history"
)


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the source with nullable ``_dlt_load_id`` columns."""
    return config.with_nullable_load_id(google_ads_history_source())

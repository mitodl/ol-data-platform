"""Tests for the OCW course content source."""

import hashlib
import json
import runpy
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed
from pyiceberg.exceptions import NoSuchTableError

from ol_dlt import config
from ol_dlt.extraction import (
    FAILURES_BEFORE_PROBE,
    PROBE_DOCUMENT,
    TikaUnavailableError,
    collect,
    needs_read,
)
from ol_dlt.sources import ocw_content
from tests.conftest import resource_state

_BUCKET = "ocw-test"
_EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
PROBE_WAIT_SECONDS = 10


class FakeS3:
    """The slice of ``s3fs.S3FileSystem`` the source calls, over a dict of keys."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = objects
        # Keys still listed that can no longer be read.
        self.vanished: set[str] = set()
        self.modified: dict[str, datetime] = {}

    def ls(self, path: str, *, detail: bool = False) -> list[str]:  # noqa: ARG002
        prefix = path.removeprefix(f"{_BUCKET}/")
        slugs = {key.removeprefix(prefix).split("/")[0] for key in self.objects}
        return [f"{_BUCKET}/{prefix}{slug}" for slug in sorted(slugs)]

    def find(self, path: str, *, detail: bool = True) -> dict[str, dict[str, Any]]:  # noqa: ARG002
        prefix = path.removeprefix(f"{_BUCKET}/")
        return {
            f"{_BUCKET}/{key}": {
                "ETag": f'"{hashlib.md5(body).hexdigest()}"',  # noqa: S324
                "size": len(body),
            }
            for key, body in self.objects.items()
            if key.startswith(prefix)
        }

    def info(self, path: str) -> dict[str, Any]:
        key = path.removeprefix(f"{_BUCKET}/")
        if key in self.objects:
            return {
                **self.find(path)[path],
                "type": "file",
                "LastModified": self.modified.get(key, _EPOCH),
            }
        if any(other.startswith(key) for other in self.objects):
            return {"type": "directory", "size": 0}
        raise FileNotFoundError(path)

    def cat_file(self, path: str) -> bytes:
        key = path.removeprefix(f"{_BUCKET}/")
        if key in self.vanished:
            raise FileNotFoundError(path)
        return self.objects[key]


class FakeTika:
    """Tika that fails every document, or every one but the outage probe."""

    def __init__(self, *, fail: bool = False, probe_ok: bool = False) -> None:
        self.fail = fail
        self.probe_ok = probe_ok
        self.calls = 0

    def extract_text(
        self, body: bytes, timeout: float = 0, content_type: str | None = None
    ) -> str | None:  # noqa: ARG002
        self.calls += 1
        if self.fail and not (self.probe_ok and body == PROBE_DOCUMENT):
            raise requests.ConnectionError
        return f"text of {body.decode()}"


class StallingTika(FakeTika):
    """Tika that fails every document, and holds back the files after a run of failures.

    The worker can otherwise fail every file before the load has read enough
    results to probe. Each file past ``FAILURES_BEFORE_PROBE`` waits for the probe,
    until one wait times out.
    """

    def __init__(self) -> None:
        super().__init__(fail=True)
        self.files_before_probe: int | None = None
        self._release = threading.Event()

    def extract_text(
        self, body: bytes, timeout: float = 0, content_type: str | None = None
    ) -> str | None:
        if body == PROBE_DOCUMENT:
            if self.files_before_probe is None:
                self.files_before_probe = self.calls
            self._release.set()
        elif self.calls >= FAILURES_BEFORE_PROBE and not self._release.wait(
            PROBE_WAIT_SECONDS
        ):
            self._release.set()
        return super().extract_text(body, timeout, content_type)


def _course(slug: str, *, files: int = 1) -> dict[str, bytes]:
    root = f"courses/{slug}"
    objects = {
        f"{root}/data.json": json.dumps({"site_uid": f"uid-{slug}"}).encode(),
        f"{root}/index.html": b"<html>theme</html>",
        f"{root}/pages/syllabus/data.json": json.dumps(
            {"title": "Syllabus", "content": "<p>Read.</p>"}
        ).encode(),
        f"{root}/pages/syllabus/index.html": b"<html>syllabus</html>",
    }
    for number in range(files):
        objects[f"{root}/resources/notes-{number}/data.json"] = json.dumps(
            {
                "title": f"Notes {number}",
                "resourcetype": "Document",
                "file": f"/{root}/abc_notes{number}.pdf",
                "file_type": "application/pdf",
            }
        ).encode()
        objects[f"{root}/abc_notes{number}.pdf"] = f"{slug} notes {number}".encode()
    return objects


@pytest.fixture
def bucket(monkeypatch: pytest.MonkeyPatch) -> FakeS3:
    fake = FakeS3({**_course("a-course"), **_course("b-course")})
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    return fake


@pytest.fixture
def fake_tika(monkeypatch: pytest.MonkeyPatch) -> FakeTika:
    fake = FakeTika()
    monkeypatch.setattr(ocw_content.tika, "client_for_profile", lambda: fake)
    return fake


def _load(**kwargs: Any) -> list[dict[str, Any]]:
    """Run one load and return every row the table now holds."""
    pipeline = config.pipeline_for("ocw", pipeline_name="ocw_content")
    info = pipeline.run(
        config.with_nullable_load_id(
            ocw_content.ocw_content_source(bucket=_BUCKET, **kwargs)
        )
    )
    assert not info.has_failed_jobs
    return pipeline.dataset()[ocw_content.RAW_TABLE].arrow().to_pylist()


T = ocw_content.Transcript


@pytest.mark.parametrize(
    ("resource", "expected"),
    [
        (
            {"resourcetype": "Document", "file": "/courses/a/x_notes.pdf"},
            ("courses/a/x_notes.pdf", []),
        ),
        (
            {"resourcetype": "Document", "file": "https://cdn/courses/a/x%20y.PDF"},
            ("courses/a/x y.PDF", []),
        ),
        ({"resourcetype": "Image", "file": "/courses/a/x.jpg"}, (None, [])),
        ({"resourcetype": "Document", "file": None}, (None, [])),
        ({"resourcetype": "Document", "file": "https://elsewhere/x.pdf"}, (None, [])),
        # Learn leaves 3Play files out; their text is read here all the same.
        (
            {
                "resourcetype": "Other",
                "title": "3play caption file",
                "file": "/courses/a/x.srt",
            },
            ("courses/a/x.srt", []),
        ),
        # A video's text is its transcripts, never its own file.
        (
            {
                "resourcetype": "Video",
                "file": "/courses/a/x.pdf",
                "video_files": {"video_transcript_file": "/courses/a/t.pdf"},
            },
            (None, [T("courses/a/t.pdf")]),
        ),
        ({"resourcetype": "Video", "file": None, "video_files": {}}, (None, [])),
        ({"resourcetype": "Video", "video_files": "/courses/a/t.pdf"}, (None, [])),
        # Every transcript a republished course lists is kept, in list order,
        # with its language, and so is the single file.
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": [
                        {"file": "/courses/a/t_es.pdf", "language": "es"},
                        {"file": "/courses/a/t_en.pdf", "language": "EN-us"},
                        {"file": "/courses/a/t_en2.pdf", "language": "en"},
                    ],
                    "video_transcript_file": "/courses/a/t.pdf",
                },
            },
            (
                None,
                [
                    T("courses/a/t_es.pdf", 1, "es"),
                    T("courses/a/t_en.pdf", 2, "EN-us"),
                    T("courses/a/t_en2.pdf", 3, "en"),
                    T("courses/a/t.pdf"),
                ],
            ),
        ),
        # An entry naming no file has no row; the others keep their place.
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": [
                        {"file": "", "language": "en"},
                        {"file": "/courses/a/t_es.pdf", "language": "es"},
                        {"file": "/courses/a/t_fr.pdf", "language": None},
                    ]
                },
            },
            (
                None,
                [T("courses/a/t_es.pdf", 2, "es"), T("courses/a/t_fr.pdf", 3)],
            ),
        ),
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": "",
                    "video_transcript_file": "/courses/a/t.pdf",
                },
            },
            (None, [T("courses/a/t.pdf")]),
        ),
        # Learn raises on a list that is not a list, an entry that is not an
        # object, a language that is not a string and a chosen file that is
        # not a string. What can be read is read; dbt flags the video.
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": {"content": [], "website": "a"},
                    "video_transcript_file": "/courses/a/t.pdf",
                },
            },
            (None, [T("courses/a/t.pdf")]),
        ),
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": [None],
                    "video_transcript_file": "/courses/a/t.pdf",
                },
            },
            (None, [T("courses/a/t.pdf")]),
        ),
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": [
                        {"file": "/courses/a/t_es.pdf", "language": "es"},
                        {"file": "/courses/a/t_x.pdf", "language": 1},
                    ]
                },
            },
            (None, [T("courses/a/t_es.pdf", 1, "es"), T("courses/a/t_x.pdf", 2)]),
        ),
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": [
                        {"file": ["/courses/a/t_en.pdf"], "language": "en"},
                        {"file": "/courses/a/t_en2.pdf", "language": "en"},
                    ]
                },
            },
            (None, [T("courses/a/t_en2.pdf", 2, "en")]),
        ),
        (
            {"resource_type": "Video", "transcript_file": "/courses/a/t.pdf"},
            (None, [T("courses/a/t.pdf")]),
        ),
        ({"file": "/courses/a/legacy.txt"}, ("courses/a/legacy.txt", [])),
        # A file whose name holds "courses" is read whole, where Learn's split
        # on "courses" cuts it short.
        (
            {"resourcetype": "Document", "file": "/courses/a/intro_courses_x.pdf"},
            ("courses/a/intro_courses_x.pdf", []),
        ),
        (
            {"file": "courses/a/intro_courses_x.pdf"},
            ("courses/a/intro_courses_x.pdf", []),
        ),
        (
            {
                "resourcetype": "Video",
                "video_files": {
                    "video_transcript_resources": [
                        {"file": "//courses/a/intro_courses_t.pdf", "language": "en"}
                    ]
                },
            },
            (None, [T("courses/a/intro_courses_t.pdf", 1, "en")]),
        ),
        # "courses" inside a segment is keyed as Learn keys it.
        ({"file": "https://ocw.mit.edu/mycourses/a/x.pdf"}, ("courses/a/x.pdf", [])),
        ({"file": "/courses_x/a/x.pdf"}, ("courses_x/a/x.pdf", [])),
    ],
)
def test_resource_text_files(
    resource: dict[str, Any], expected: tuple[str | None, list[Any]]
) -> None:
    assert ocw_content.resource_text_files(resource) == expected


def test_course_version_ignores_site_files(bucket: FakeS3) -> None:
    before = ocw_content.course_version(
        "a-course", ocw_content.list_course(bucket, _BUCKET, "a-course")
    )
    bucket.objects["courses/a-course/index.html"] = b"<html>new theme</html>"
    bucket.objects["courses/a-course/pages/syllabus/index.html"] = b"<html>new</html>"
    bucket.objects["courses/a-course/content_map.json"] = b"{}"
    after = ocw_content.course_version(
        "a-course", ocw_content.list_course(bucket, _BUCKET, "a-course")
    )
    assert after == before

    bucket.objects["courses/a-course/abc_notes0.pdf"] = b"revised notes"
    assert (
        ocw_content.course_version(
            "a-course", ocw_content.list_course(bucket, _BUCKET, "a-course")
        )
        != before
    )


def test_course_version_changes_with_the_text_file_rule(
    bucket: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    objects = ocw_content.list_course(bucket, _BUCKET, "a-course")
    before = ocw_content.course_version("a-course", objects)
    monkeypatch.setattr(ocw_content, "TEXT_FILE_RULE", ocw_content.TEXT_FILE_RULE + 1)
    assert ocw_content.course_version("a-course", objects) != before


def test_text_file_rule_leaves_a_prefix_with_no_data_json_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    objects = {"courses/gone/abc_notes.pdf": {"ETag": '"1"', "size": 1}}
    before = ocw_content.course_version("gone", objects)
    monkeypatch.setattr(ocw_content, "TEXT_FILE_RULE", ocw_content.TEXT_FILE_RULE + 1)
    assert ocw_content.course_version("gone", objects) == before


@pytest.mark.integration
def test_loads_each_course_once_until_it_changes(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    rows = _load()

    assert len(rows) == 6  # noqa: PLR2004
    by_key = {row["s3_key"]: row for row in rows}
    resource = by_key["courses/a-course/resources/notes-0/data.json"]
    assert resource["content_kind"] == "resource"
    assert resource["file_key"] == "courses/a-course/abc_notes0.pdf"
    assert resource["content"] == "text of a-course notes 0"
    assert resource["extraction_status"] == "extracted"
    assert json.loads(resource["data_json"])["title"] == "Notes 0"
    page = by_key["courses/a-course/pages/syllabus/data.json"]
    assert (page["content_kind"], page["extraction_status"]) == ("page", None)
    assert by_key["courses/a-course/data.json"]["content_kind"] == "course"

    assert len(_load()) == 6  # noqa: PLR2004
    assert fake_tika.calls == 2  # noqa: PLR2004

    bucket.objects["courses/b-course/pages/syllabus/data.json"] = b'{"title": "New"}'
    rows = _load()
    assert len(rows) == 9  # noqa: PLR2004
    assert len({row["course_version"] for row in rows}) == 3  # noqa: PLR2004
    # One stamp per read of a course, so staging can pick its newest set.
    reads = {(row["course_slug"], row["course_retrieved_at"]) for row in rows}
    assert sorted(slug for slug, _stamp in reads) == [
        "a-course",
        "b-course",
        "b-course",
    ]


@pytest.mark.integration
def test_a_video_loads_a_row_per_transcript_and_reads_each_file_once(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    root = "courses/a-course"
    bucket.objects[f"{root}/resources/lecture-1/data.json"] = json.dumps(
        {
            "title": "Lecture 1",
            "resourcetype": "Video",
            "video_files": {
                "video_transcript_resources": [
                    {"file": f"/{root}/t_es.srt", "language": "es"},
                    {"file": f"/{root}/t_en.srt", "language": "en"},
                ],
                "video_transcript_file": f"/{root}/t_en.srt",
            },
        }
    ).encode()
    bucket.objects[f"{root}/t_es.srt"] = b"hola"
    bucket.objects[f"{root}/t_en.srt"] = b"hello"

    rows = _load()

    video = [
        row for row in rows if row["s3_key"] == f"{root}/resources/lecture-1/data.json"
    ]
    resource = next(row for row in video if row["content_kind"] == "resource")
    assert (resource["file_key"], resource["content"]) == (None, None)
    assert "Lecture 1" in resource["data_json"]
    transcripts = sorted(
        (
            (
                row["transcript_index"] or 0,
                row["transcript_language"],
                row["content"],
                row["extraction_status"],
                row["data_json"],
            )
            for row in video
            if row["content_kind"] == "transcript"
        ),
        key=lambda transcript: transcript[0],
    )
    assert transcripts == [
        (0, None, "text of hello", "extracted", None),
        (1, "es", "text of hola", "extracted", None),
        (2, "en", "text of hello", "extracted", None),
    ]
    # Two notes files and two transcript files.
    assert fake_tika.calls == 4  # noqa: PLR2004


@pytest.mark.integration
def test_course_removed_from_the_bucket_loads_an_unpublished_row(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    _load()
    for key in [key for key in bucket.objects if key.startswith("courses/b-course/")]:
        del bucket.objects[key]

    rows = _load()

    newest = max(row["course_retrieved_at"] for row in rows)
    assert [
        (row["course_slug"], row["content_kind"])
        for row in rows
        if row["course_retrieved_at"] == newest
    ] == [("b-course", "unpublished")]
    assert len(_load()) == len(rows)


@pytest.mark.integration
def test_refuses_to_unpublish_most_of_the_catalog(
    test_profile: Path,
    bucket: FakeS3,
    fake_tika: FakeTika,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ocw_content, "MIN_COURSES_FOR_UNPUBLISH_GUARD", 2)
    rows = _load()
    for key in [key for key in bucket.objects if key.startswith("courses/b-course/")]:
        del bucket.objects[key]

    with pytest.raises(PipelineStepFailed, match="Refusing to unpublish"):
        _load()

    pipeline = config.pipeline_for("ocw", pipeline_name="ocw_content")
    assert pipeline.dataset()[ocw_content.RAW_TABLE].arrow().num_rows == len(rows)


@pytest.mark.integration
def test_budget_ends_a_load_and_the_next_resumes_after_it(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    assert {row["course_slug"] for row in _load(budget_bytes=1)} == {"a-course"}
    assert {row["course_slug"] for row in _load(budget_bytes=1)} == {
        "a-course",
        "b-course",
    }
    # The sweep reached the end, so the next one starts over and finds nothing.
    assert len(_load(budget_bytes=1)) == 6  # noqa: PLR2004
    # A course before the last cursor is still seen once it changes.
    bucket.objects["courses/a-course/pages/syllabus/data.json"] = b'{"title": "New"}'
    assert len(_load(budget_bytes=1)) == 9  # noqa: PLR2004


@pytest.mark.integration
def test_load_starting_mid_sweep_wraps_round_to_the_courses_before_it(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    _load(budget_bytes=1)
    bucket.objects["courses/a-course/pages/syllabus/data.json"] = b'{"title": "New"}'

    rows = _load()

    assert len(rows) == 9  # noqa: PLR2004


def _at(day: int, hour: int = 4, minute: int = 35) -> datetime:
    return datetime(2026, 10, day, hour, minute, tzinfo=UTC)


def test_known_course_seen_empty_is_unpublished_on_a_later_day() -> None:
    """A publish in progress can leave a prefix without data.json for a moment."""
    seen = ocw_content.settle_empty_course("v1", "v0", _at(1, 23, 59))
    assert seen == (False, "!empty|2026-10-01T23:59:00+00:00")
    # A run that crosses midnight has not waited a day.
    assert ocw_content.settle_empty_course(seen[1], "v0", _at(2, 0, 1)) == seen
    assert ocw_content.settle_empty_course(seen[1], "v0", _at(3)) == (True, "v0")
    # Settled, and a prefix that never held a course loads nothing.
    assert ocw_content.settle_empty_course("v0", "v0", _at(4)) == (False, "v0")
    assert ocw_content.settle_empty_course(None, "v0", _at(1)) == (False, "v0")
    # The course coming back is a new version, so it is read.
    assert needs_read(seen[1], "v2", _at(1, 23, 59))


@pytest.mark.integration
def test_prefix_left_without_data_json_keeps_its_set_until_seen_empty_again(
    test_profile: Path,
    bucket: FakeS3,
    fake_tika: FakeTika,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _load()
    for key in [key for key in bucket.objects if key.endswith("data.json")]:
        if key.startswith("courses/b-course/"):
            del bucket.objects[key]

    assert len(_load()) == len(rows)

    class Tomorrow(ocw_content.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:
            return super().now(tz) + timedelta(days=1)

    monkeypatch.setattr(ocw_content, "datetime", Tomorrow)
    rows = _load()

    newest = max(
        row["course_retrieved_at"] for row in rows if row["course_slug"] == "b-course"
    )
    assert [
        row["content_kind"]
        for row in rows
        if row["course_slug"] == "b-course" and row["course_retrieved_at"] == newest
    ] == ["unpublished"]
    assert len(_load()) == len(rows)


@pytest.mark.integration
def test_file_under_another_course_is_read(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    bucket.objects["courses/a-course/resources/shared/data.json"] = json.dumps(
        {
            "title": "Shared notes",
            "resourcetype": "Document",
            "file": "/courses/b-course/abc_notes0.pdf",
        }
    ).encode()

    by_key = {row["s3_key"]: row for row in _load()}

    shared = by_key["courses/a-course/resources/shared/data.json"]
    assert shared["extraction_status"] == "extracted"
    assert shared["content"] == "text of b-course notes 0"


@pytest.mark.integration
def test_file_value_naming_only_a_prefix_is_not_read(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    """Otherwise reading the prefix as a file would fail every load here.

    A key that is a prefix in the bucket is missing as a file, and a path whose
    name holds "courses" is its whole key (Learn's split cut both short).
    """
    bucket.objects["courses/a-course/x.pdf/inner.txt"] = b"inner"
    for name, path in [
        ("prefix", "/courses/a-course/x.pdf"),
        ("odd", "/courses/a-course/courses.pdf"),
    ]:
        bucket.objects[f"courses/a-course/resources/{name}/data.json"] = json.dumps(
            {"title": name, "resourcetype": "Document", "file": path}
        ).encode()

    by_key = {row["s3_key"]: row for row in _load()}

    prefix = by_key["courses/a-course/resources/prefix/data.json"]
    assert (prefix["file_key"], prefix["extraction_status"]) == (
        "courses/a-course/x.pdf",
        "missing",
    )
    odd = by_key["courses/a-course/resources/odd/data.json"]
    assert (odd["file_key"], odd["extraction_status"]) == (
        "courses/a-course/courses.pdf",
        "missing",
    )


@pytest.mark.integration
def test_small_course_with_every_file_failed_fails_the_load_when_tika_is_down(
    test_profile: Path, bucket: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ocw_content.tika, "client_for_profile", lambda: FakeTika(fail=True)
    )

    with pytest.raises(PipelineStepFailed, match="Tika outage"):
        _load()


@pytest.mark.integration
def test_run_of_failures_is_probed_before_the_rest_of_the_course_is_tried(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeS3(_course("a-course", files=FAILURES_BEFORE_PROBE * 20))
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    tika = StallingTika()
    monkeypatch.setattr(ocw_content.tika, "client_for_profile", lambda: tika)
    monkeypatch.setattr(ocw_content, "WORKERS", 1)

    with pytest.raises(PipelineStepFailed, match="Tika outage"):
        _load()

    assert tika.files_before_probe == FAILURES_BEFORE_PROBE


@pytest.mark.integration
def test_named_courses_are_read_again_unchanged_when_forced(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    _load()
    force = {"b-course", "not-a-course"}

    rows = _load(courses=["b-course", "not-a-course"], force=force)

    assert len(rows) == 9  # noqa: PLR2004
    assert fake_tika.calls == 3  # noqa: PLR2004
    assert force == {"not-a-course"}


@pytest.mark.integration
def test_a_forced_course_is_read_once_when_the_load_runs_again(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    """drain runs the source until a load reads nothing, with the same set."""
    _load()
    force = {"b-course"}

    first = _load(force=force)
    second = _load(force=force)

    assert len(first) == len(second) == 9  # noqa: PLR2004
    assert fake_tika.calls == 3  # noqa: PLR2004
    assert force == set()


def _resource_state() -> dict[str, Any]:
    return resource_state(
        "ocw", "ocw_content", "ocw_content_ingest", ocw_content.RAW_TABLE
    )


@pytest.mark.integration
def test_scoped_load_reads_a_named_course_once_and_the_sweep_skips_it(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    _load()
    bucket.objects["courses/a-course/pages/syllabus/data.json"] = b'{"title": "A"}'
    bucket.objects["courses/b-course/pages/syllabus/data.json"] = b'{"title": "B"}'

    rows = _load(courses=["a-course"])

    assert len(rows) == 9  # noqa: PLR2004
    assert fake_tika.calls == 3  # noqa: PLR2004
    # Unchanged since, so a second publish notice reads nothing.
    assert len(_load(courses=["a-course"])) == len(rows)
    # The sweep reads only the course the scoped load was not given.
    rows = _load()
    assert len(rows) == 12  # noqa: PLR2004
    newest = max(row["course_retrieved_at"] for row in rows)
    assert {
        row["course_slug"] for row in rows if row["course_retrieved_at"] == newest
    } == {"b-course"}
    assert fake_tika.calls == 4  # noqa: PLR2004
    assert len(_load()) == len(rows)


@pytest.mark.integration
def test_scoped_load_drains_a_named_set_a_budget_at_a_time(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    named = ["a-course", "b-course"]

    assert {row["course_slug"] for row in _load(courses=named, budget_bytes=1)} == {
        "a-course"
    }
    rows = _load(courses=named, budget_bytes=1)
    assert {row["course_slug"] for row in rows} == {"a-course", "b-course"}
    # Drained: the next load reads nothing, and the sweep has no resume point.
    assert len(_load(courses=named, budget_bytes=1)) == len(rows)
    assert "resume_after" not in _resource_state()


@pytest.mark.integration
def test_scoped_load_keeps_the_sweep_resume_point(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    _load(budget_bytes=1)
    assert _resource_state()["resume_after"] == "a-course"

    assert {row["course_slug"] for row in _load(courses=["b-course"])} == {
        "a-course",
        "b-course",
    }

    assert _resource_state()["resume_after"] == "a-course"
    # The sweep resumes where it was and finds b-course already read.
    assert len(_load(budget_bytes=1)) == 6  # noqa: PLR2004


@pytest.mark.integration
def test_scoped_load_never_unpublishes_a_course(
    test_profile: Path,
    bucket: FakeS3,
    fake_tika: FakeTika,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It has not seen the bucket, so the unpublish rules are the sweep's alone."""
    monkeypatch.setattr(ocw_content, "MIN_COURSES_FOR_UNPUBLISH_GUARD", 2)
    rows = _load()
    for key in [key for key in bucket.objects if key.startswith("courses/b-course/")]:
        del bucket.objects[key]
    for key in [key for key in bucket.objects if key.endswith("data.json")]:
        if key.startswith("courses/a-course/"):
            del bucket.objects[key]
    named = ["a-course", "b-course"]

    assert len(_load(courses=named)) == len(rows)

    class Tomorrow(ocw_content.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:
            return super().now(tz) + timedelta(days=1)

    monkeypatch.setattr(ocw_content, "datetime", Tomorrow)
    assert len(_load(courses=named)) == len(rows)
    assert "unpublish_window" not in _resource_state()
    # Both gone at once trips the sweep's limit, which the scoped loads did
    # not spend or set off.
    with pytest.raises(PipelineStepFailed, match="Refusing to unpublish"):
        _load()


@pytest.mark.integration
def test_scoped_load_leaves_an_empty_prefix_for_the_sweep_to_settle(
    test_profile: Path,
    bucket: FakeS3,
    fake_tika: FakeTika,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _load()
    for key in [key for key in bucket.objects if key.endswith("data.json")]:
        if key.startswith("courses/a-course/"):
            del bucket.objects[key]
    # The sweep sees it empty once.
    assert len(_load()) == len(rows)

    class Tomorrow(ocw_content.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:
            return super().now(tz) + timedelta(days=1)

    monkeypatch.setattr(ocw_content, "datetime", Tomorrow)
    # A scoped load a day later is not the second look.
    assert len(_load(courses=["a-course"])) == len(rows)
    # The sweep's own second look is.
    rows = _load()
    newest = max(row["course_retrieved_at"] for row in rows)
    assert [
        (row["course_slug"], row["content_kind"])
        for row in rows
        if row["course_retrieved_at"] == newest
    ] == [("a-course", "unpublished")]


def test_published_at_is_when_each_course_data_json_was_written(
    bucket: FakeS3,
) -> None:
    published = datetime(2026, 10, 19, 18, 31, tzinfo=UTC)
    bucket.modified["courses/b-course/data.json"] = published
    bucket.objects["courses/c-empty/index.html"] = b"<html></html>"

    assert ocw_content.published_at(bucket, _BUCKET) == {
        "a-course": _EPOCH,
        "b-course": published,
    }


@pytest.mark.integration
def test_one_failed_file_is_recorded_and_the_course_still_loads(
    test_profile: Path, bucket: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        ocw_content.tika,
        "client_for_profile",
        lambda: FakeTika(fail=True, probe_ok=True),
    )
    del bucket.objects["courses/b-course/abc_notes0.pdf"]

    statuses = {
        row["course_slug"]: row["extraction_status"]
        for row in _load()
        if row["file_key"]
    }

    assert statuses == {"a-course": "failed", "b-course": "missing"}


@pytest.mark.integration
def test_course_tika_cannot_read_is_recorded_when_tika_is_up(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Otherwise every load would fail at this course and none after it load."""
    fake = FakeS3(
        {
            **_course("a-course", files=FAILURES_BEFORE_PROBE),
            **_course("b-course"),
        }
    )
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    tika = FakeTika(fail=True, probe_ok=True)
    monkeypatch.setattr(ocw_content.tika, "client_for_profile", lambda: tika)

    rows = _load()

    assert {row["course_slug"] for row in rows} == {"a-course", "b-course"}
    assert {row["extraction_status"] for row in rows if row["file_key"]} == {"failed"}
    # Read again on a later day, not again in the same run.
    calls = tika.calls
    assert len(_load()) == len(rows)
    assert tika.calls == calls


def _read(
    version: str, at: datetime, *, failed: bool = False, slug: str = "a-course"
) -> list[dict[str, Any]]:
    """Build the rows one read of a course left in the raw table."""
    return [
        {
            "course_slug": slug,
            "content_kind": "course",
            "file_key": None,
            "file_etag": None,
            "extraction_status": "failed" if failed else None,
            "course_version": version,
            "course_retrieved_at": at,
        }
    ]


def _state(rows: list[dict[str, Any]]) -> str:
    return ocw_content.course_records(rows)["a-course"].state


def test_failing_course_is_read_again_on_a_bounded_number_of_days() -> None:
    rows = _read("v1", _at(1, 23, 59), failed=True)
    state = _state(rows)
    assert not needs_read(state, "v1", _at(1, 23, 59))
    # Not again in a run that crosses midnight.
    assert not needs_read(state, "v1", _at(2, 0, 1))
    assert needs_read(state, "v1", _at(2, 23, 59))
    assert needs_read(state, "v2", _at(1, 23, 59))

    for day in (3, 4):
        rows += _read("v1", _at(day), failed=True)
    assert _state(rows) == "v1|3|2026-10-04T04:35:00+00:00"
    assert not needs_read(_state(rows), "v1", _at(5))

    assert _state([*rows, *_read("v1", _at(5))]) == "v1"
    assert not needs_read("v1", "v1", _at(6))
    # A new version starts its attempts over.
    assert _state([*rows, *_read("v2", _at(5), failed=True)]) == (
        "v2|1|2026-10-05T04:35:00+00:00"
    )


def test_course_records_take_the_newest_read() -> None:
    rows = [
        *_read("v1", _at(1)),
        *_read("v2", _at(2)),
        *_read("v3", _at(1), slug="old-course"),
        *_read("v1", _at(1), slug="gone-course"),
        {
            **_read("v2", _at(2), slug="gone-course")[0],
            "content_kind": "unpublished",
        },
    ]
    records = ocw_content.course_records(rows)
    assert {slug: record.state for slug, record in records.items()} == {
        "a-course": "v2",
        "old-course": "v3",
    }


def test_course_records_hold_only_the_files_the_version_does_not_cover() -> None:
    rows = _read("v1", _at(1))
    file_rows = [
        ("courses/a-course/abc_notes.pdf", "own"),
        ("courses/a-course/resources/notes/abc.pdf", "under-resources"),
        ("courses/b-course/abc_shared.pdf", "other-course"),
    ]
    rows += [
        {**rows[0], "content_kind": "resource", "file_key": key, "file_etag": etag}
        for key, etag in file_rows
    ]
    assert ocw_content.course_records(rows)["a-course"].external == {
        "courses/a-course/resources/notes/abc.pdf": "under-resources",
        "courses/b-course/abc_shared.pdf": "other-course",
    }


def test_a_course_read_since_its_prefix_was_seen_empty_is_not_gone() -> None:
    mark = f"{ocw_content.EMPTY_MARK}|{_at(2).isoformat(timespec='seconds')}"
    record = ocw_content.CourseRecord("v1", _at(3))
    assert ocw_content.read_since(mark, record)
    assert not ocw_content.read_since(mark, ocw_content.CourseRecord("v1", _at(1)))
    assert not ocw_content.read_since(mark, None)


def test_a_read_after_a_mark_in_the_same_second_counts() -> None:
    seen = _at(2).replace(microsecond=500_000)
    _, mark = ocw_content.settle_empty_course("v1", "v0", seen)

    later = seen + timedelta(microseconds=1)
    earlier = seen - timedelta(microseconds=1)
    assert ocw_content.read_since(mark, ocw_content.CourseRecord("v1", later))
    assert not ocw_content.read_since(mark, ocw_content.CourseRecord("v1", earlier))


def test_a_mark_good_only_to_the_second_takes_a_read_in_that_second() -> None:
    mark = f"{ocw_content.EMPTY_MARK}|{_at(2).isoformat(timespec='seconds')}"
    read = _at(2).replace(microsecond=500_000)
    assert ocw_content.read_since(mark, ocw_content.CourseRecord("v1", read))


def test_a_date_only_mark_compares_as_utc() -> None:
    mark = f"{ocw_content.EMPTY_MARK}|2026-10-02"
    assert ocw_content.read_since(mark, ocw_content.CourseRecord("v1", _at(3)))
    assert not ocw_content.read_since(mark, ocw_content.CourseRecord("v1", _at(1)))


def test_a_sweep_refuses_a_table_that_lost_its_courses() -> None:
    state = {"known_courses": 2588}
    ocw_content.refuse_lost_records(state, 2500)
    assert state["known_courses"] == 2500
    with pytest.raises(RuntimeError, match="Refusing to read them all again"):
        ocw_content.refuse_lost_records(state, 0)
    # A first load, with nothing known.
    ocw_content.refuse_lost_records({}, 0)


def test_recorded_courses_read_iceberg_through_the_catalog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Scan:
        def to_arrow(self) -> pa.Table:
            return pa.Table.from_pylist(_read("v1", _at(1)))

    class Table:
        def scan(self, selected_fields: tuple[str, ...]) -> Scan:
            assert selected_fields == ocw_content.RECORD_COLUMNS
            return Scan()

    class Catalog:
        def __init__(self, *, exists: bool) -> None:
            self.exists = exists

        def load_table(self, identifier: tuple[str, str]) -> Table:
            assert identifier[1] == ocw_content.RAW_TABLE
            if not self.exists:
                raise NoSuchTableError(identifier)
            return Table()

    monkeypatch.setattr(ocw_content.config, "active_table_format", lambda: "iceberg")
    get_catalog = ocw_content.dlt_pyiceberg
    monkeypatch.setattr(get_catalog, "get_catalog", lambda **_: Catalog(exists=True))
    assert ocw_content.recorded_courses()["a-course"].state == "v1"
    monkeypatch.setattr(get_catalog, "get_catalog", lambda **_: Catalog(exists=False))
    assert ocw_content.recorded_courses() == {}


def test_old_state_keeps_only_the_empty_marks() -> None:
    state = {
        "course_versions": {"a-course": "v1", "b-course": "!empty|2026-10-01"},
        "external_files": {"a-course": {"key": "etag"}},
        "resume_after": "a-course",
    }
    empty: dict[str, str] = {}
    ocw_content.migrate_course_versions(state, empty)
    assert empty == {"b-course": "!empty|2026-10-01"}
    assert state == {"resume_after": "a-course", "known_courses": 2}


@pytest.mark.integration
def test_loads_of_different_courses_lose_nothing_of_each_other(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    """Two loads that share no dlt state, as loads running at once do not.

    Each restores what it restores before the other commits, and neither sees
    the other's state. What keeps a course from being read twice is its rows.
    """

    def load(pipeline_name: str, **kwargs: Any) -> None:
        pipeline = config.pipeline_for("ocw", pipeline_name=pipeline_name)
        pipeline.run(
            config.with_nullable_load_id(
                ocw_content.ocw_content_source(bucket=_BUCKET, **kwargs)
            )
        )

    load("load_of_a", courses=["a-course"])
    load("load_of_b", courses=["b-course"])
    calls = fake_tika.calls
    assert calls

    # A first load with nothing to read stores a schema without the table,
    # which must not make the next load read everything again.
    load("load_of_a_again", courses=["a-course"])
    load("the_sweep")
    assert fake_tika.calls == calls


@pytest.mark.integration
def test_a_scoped_load_leaves_the_sweeps_state_alone(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    def load(pipeline: Any, **kwargs: Any) -> None:
        pipeline.run(
            config.with_nullable_load_id(
                ocw_content.ocw_content_source(bucket=_BUCKET, **kwargs)
            )
        )

    sweep = config.pipeline_for("ocw", pipeline_name="ocw_content")
    load(sweep, budget_bytes=1)
    assert _resource_state()["resume_after"] == "a-course"
    load(
        config.pipeline_for("ocw", pipeline_name="ocw_content_courses"),
        courses=["b-course"],
    )
    assert _resource_state()["resume_after"] == "a-course"


@pytest.mark.integration
def test_course_is_read_again_when_a_file_it_reads_from_another_course_changes(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    key = "courses/a-course/resources/shared/data.json"
    bucket.objects[key] = json.dumps(
        {
            "title": "Shared notes",
            "resourcetype": "Document",
            "file": "/courses/c-other/abc_shared.pdf",
        }
    ).encode()
    bucket.objects["courses/c-other/abc_shared.pdf"] = b"shared notes"
    first = _load()
    assert len(_load()) == len(first)

    # c-other has no data.json, so only a-course can notice this.
    bucket.objects["courses/c-other/abc_shared.pdf"] = b"revised shared notes"
    rows = _load()

    texts = {row["content"] for row in rows if row["s3_key"] == key}
    assert texts == {"text of shared notes", "text of revised shared notes"}
    assert len(_load()) == len(rows)


@pytest.mark.integration
def test_refuses_to_unpublish_many_courses_left_without_data_json(
    test_profile: Path,
    bucket: FakeS3,
    fake_tika: FakeTika,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ocw_content, "MIN_COURSES_FOR_UNPUBLISH_GUARD", 2)
    _load()
    for key in [key for key in bucket.objects if key.endswith("data.json")]:
        del bucket.objects[key]
    rows = _load()

    class Tomorrow(ocw_content.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:
            return super().now(tz) + timedelta(days=1)

    monkeypatch.setattr(ocw_content, "datetime", Tomorrow)
    with pytest.raises(PipelineStepFailed, match="Refusing to unpublish"):
        _load()

    pipeline = config.pipeline_for("ocw", pipeline_name="ocw_content")
    assert pipeline.dataset()[ocw_content.RAW_TABLE].arrow().num_rows == len(rows)


@pytest.mark.integration
def test_file_gone_between_listing_and_read_is_missing_and_read_again_later(
    test_profile: Path,
    bucket: FakeS3,
    fake_tika: FakeTika,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bucket.vanished.add("courses/a-course/abc_notes0.pdf")

    rows = _load()

    statuses = {
        row["course_slug"]: row["extraction_status"] for row in rows if row["file_key"]
    }
    assert statuses == {"a-course": "missing", "b-course": "extracted"}
    assert len(_load()) == len(rows)

    class Tomorrow(ocw_content.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> Any:
            return super().now(tz) + timedelta(days=1)

    bucket.vanished.clear()
    monkeypatch.setattr(ocw_content, "datetime", Tomorrow)
    again = _load()
    notes = [
        row["extraction_status"]
        for row in again
        if row["s3_key"] == "courses/a-course/resources/notes-0/data.json"
    ]
    assert sorted(notes) == ["extracted", "missing"]


@pytest.mark.integration
def test_data_json_gone_between_listing_and_read_skips_the_course_for_now(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    """A course caught mid-publish must not fail the load for every course."""
    bucket.vanished.add("courses/a-course/pages/syllabus/data.json")

    assert {row["course_slug"] for row in _load()} == {"b-course"}

    bucket.vanished.clear()
    assert {row["course_slug"] for row in _load()} == {"a-course", "b-course"}


def test_unpublish_limit_counts_across_loads() -> None:
    """A sweep is split across loads, so a count per load would never trip."""
    state: dict[str, Any] = {}
    for _load_number in range(3):
        ocw_content.count_unpublished(state, _at(1), 1, 30)
    with pytest.raises(RuntimeError, match="Refusing to unpublish"):
        ocw_content.count_unpublished(state, _at(1, 6), 1, 30)
    assert state["unpublish_window"]["count"] == 3  # noqa: PLR2004
    # A later day starts the count again.
    ocw_content.count_unpublished(state, _at(2, 6), 1, 30)
    assert state["unpublish_window"]["count"] == 1


def test_file_over_the_size_limit_is_failed_without_being_read(
    bucket: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ocw_content, "MAX_FILE_BYTES", 3)
    tika = FakeTika()

    result = ocw_content._extract_text(  # noqa: SLF001
        bucket, tika, _BUCKET, "courses/a-course/abc_notes0.pdf", 4
    )

    assert result == (None, "failed", False)
    assert tika.calls == 0


def test_a_notebook_is_read_without_tika(bucket: FakeS3) -> None:
    key = "courses/a-course/lab1.ipynb"
    bucket.objects[key] = json.dumps(
        {"cells": [{"cell_type": "code", "source": "import numpy"}]}
    ).encode()
    tika = FakeTika()

    result = ocw_content._extract_text(bucket, tika, _BUCKET, key, 10)  # noqa: SLF001

    assert result == ("import numpy", "extracted", False)
    assert tika.calls == 0


def test_a_broken_notebook_is_failed_and_not_retried(bucket: FakeS3) -> None:
    key = "courses/a-course/lab1.ipynb"
    bucket.objects[key] = b"not json"

    result = ocw_content._extract_text(  # noqa: SLF001
        bucket, FakeTika(), _BUCKET, key, 8
    )

    assert result == (None, "failed", False)


def _add_notebooks(fake: FakeS3, slug: str, bodies: list[bytes]) -> None:
    for number, body in enumerate(bodies):
        file_key = f"courses/{slug}/lab{number}.ipynb"
        fake.objects[f"courses/{slug}/resources/lab-{number}/data.json"] = json.dumps(
            {"title": f"Lab {number}", "resourcetype": "Other", "file": f"/{file_key}"}
        ).encode()
        fake.objects[file_key] = body


def _read_course(fake: FakeS3, tika: FakeTika, slug: str) -> list[dict[str, Any]]:
    with ThreadPoolExecutor(max_workers=1) as pool:
        rows, _bytes = ocw_content.read_course(
            fs=fake,
            pool=pool,
            client=tika,
            bucket=_BUCKET,
            slug=slug,
            objects=ocw_content.list_course(fake, _BUCKET, slug),
            version="v1",
        )
    return rows


def test_a_read_notebook_does_not_hide_a_tika_outage() -> None:
    fake = FakeS3(_course("a-course"))
    notebook = {"cells": [{"cell_type": "code", "source": "import numpy"}]}
    _add_notebooks(fake, "a-course", [json.dumps(notebook).encode()])

    with pytest.raises(TikaUnavailableError, match="Tika failed 1 files"):
        _read_course(fake, FakeTika(fail=True), "a-course")


def test_broken_notebooks_are_failed_without_probing_tika() -> None:
    fake = FakeS3(_course("a-course", files=0))
    _add_notebooks(fake, "a-course", [b"not json"] * FAILURES_BEFORE_PROBE)
    tika = FakeTika()

    rows = _read_course(fake, tika, "a-course")

    statuses = [row["extraction_status"] for row in rows if row["file_key"]]
    assert statuses == ["failed"] * FAILURES_BEFORE_PROBE
    assert tika.calls == 0


@pytest.mark.parametrize(
    ("path", "key"),
    [
        ("/courses/a-course/notes.tex", "courses/a-course/notes.tex"),
        ("/courses/a-course/lab1.ipynb", "courses/a-course/lab1.ipynb"),
        ("/courses/a-course/book.epub", "courses/a-course/book.epub"),
        ("/courses/a-course/logo.png", None),
    ],
)
def test_bucket_key_reads_the_platform_file_types(path: str, key: str | None) -> None:
    assert ocw_content.bucket_key(path) == key


@pytest.mark.integration
@pytest.mark.parametrize("files", [1, FAILURES_BEFORE_PROBE])
def test_rejected_tika_token_fails_the_load_whatever_the_course_size(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch, files: int
) -> None:
    """A bad token must not record every course as read with failed files."""

    class Unauthorized:
        def extract_text(
            self, _body: bytes, timeout: float = 0, content_type: str | None = None
        ) -> str | None:  # noqa: ARG002
            response = requests.Response()
            response.status_code = 401
            raise requests.HTTPError(response=response)

    fake = FakeS3(_course("a-course", files=files))
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    monkeypatch.setattr(ocw_content.tika, "client_for_profile", Unauthorized)

    with pytest.raises(PipelineStepFailed, match="rejected the access token"):
        _load()


@pytest.mark.integration
def test_course_tika_refuses_outright_is_probed_before_it_is_recorded(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every file refused with a 4xx still asks whether Tika itself is down."""

    class Refuses:
        def extract_text(
            self, _body: bytes, timeout: float = 0, content_type: str | None = None
        ) -> str | None:  # noqa: ARG002
            response = requests.Response()
            response.status_code = 422
            raise requests.HTTPError(response=response)

    fake = FakeS3(_course("a-course", files=FAILURES_BEFORE_PROBE))
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    monkeypatch.setattr(ocw_content.tika, "client_for_profile", Refuses)

    with pytest.raises(PipelineStepFailed, match="Tika outage"):
        _load()


@pytest.mark.integration
def test_course_with_no_text_at_all_fails_the_load(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeS3(_course("a-course", files=FAILURES_BEFORE_PROBE))
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    monkeypatch.setattr(
        ocw_content.tika, "client_for_profile", lambda: FakeTika(fail=True)
    )

    with pytest.raises(PipelineStepFailed, match="Tika outage"):
        _load()


@pytest.mark.integration
def test_course_is_read_again_when_a_file_under_its_resources_changes(
    test_profile: Path, bucket: FakeS3, fake_tika: FakeTika
) -> None:
    """Files under resources/ are not in the course version."""
    key = "courses/a-course/resources/handout/data.json"
    file_key = "courses/a-course/resources/handout/abc_handout.pdf"
    bucket.objects[key] = json.dumps(
        {"title": "Handout", "resourcetype": "Document", "file": f"/{file_key}"}
    ).encode()
    bucket.objects[file_key] = b"handout"
    first = _load()
    assert len(_load()) == len(first)

    bucket.objects[file_key] = b"revised handout"
    rows = _load()

    texts = {row["content"] for row in rows if row["s3_key"] == key}
    assert texts == {"text of handout", "text of revised handout"}
    assert len(_load()) == len(rows)


@pytest.mark.integration
def test_vanished_file_does_not_hide_a_tika_outage(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeS3(_course("a-course", files=2))
    fake.vanished.add("courses/a-course/abc_notes0.pdf")
    monkeypatch.setattr(ocw_content.s3fs, "S3FileSystem", lambda **_kwargs: fake)
    monkeypatch.setattr(
        ocw_content.tika, "client_for_profile", lambda: FakeTika(fail=True)
    )

    with pytest.raises(PipelineStepFailed, match="Tika outage"):
        _load()


@pytest.mark.integration
def test_probe_refused_for_its_token_is_not_reported_as_an_outage(
    test_profile: Path, bucket: FakeS3, monkeypatch: pytest.MonkeyPatch
) -> None:
    class DownThenUnauthorized:
        def extract_text(
            self, body: bytes, timeout: float = 0, content_type: str | None = None
        ) -> str | None:  # noqa: ARG002
            response = requests.Response()
            response.status_code = 401 if body == PROBE_DOCUMENT else 503
            raise requests.HTTPError(response=response)

    monkeypatch.setattr(ocw_content.tika, "client_for_profile", DownThenUnauthorized)

    with pytest.raises(PipelineStepFailed, match="rejected the access token"):
        _load()


def test_a_rejected_token_is_tika_unavailable(bucket: FakeS3) -> None:
    class RejectsTheToken(FakeTika):
        def extract_text(
            self, body: bytes, timeout: float = 0, content_type: str | None = None
        ) -> str | None:
            response = requests.Response()
            response.status_code = 403
            raise requests.HTTPError(response=response)

    with pytest.raises(TikaUnavailableError, match="rejected the access token"):
        ocw_content._extract_text(  # noqa: SLF001
            bucket, RejectsTheToken(), _BUCKET, "courses/a-course/abc_notes0.pdf", 1
        )


def test_a_tika_outage_is_tika_unavailable() -> None:
    failed = (None, "failed", False)
    with pytest.raises(TikaUnavailableError, match="Tika failed"):
        collect(FakeTika(fail=True), "a-course", [failed] * FAILURES_BEFORE_PROBE)


@pytest.mark.parametrize(
    ("argv", "pipeline_name", "courses"),
    [
        ([], "ocw_content_pipeline", None),
        (["course-a", "course-b"], "ocw_course_pipeline", ["course-a", "course-b"]),
    ],
    ids=["sweep", "named-courses"],
)
def test_python_dash_m_runs_one_load(
    monkeypatch: pytest.MonkeyPatch,
    argv: list[str],
    pipeline_name: str,
    courses: list[str] | None,
) -> None:
    runs: list[tuple[str, Any]] = []
    monkeypatch.setattr(ocw_content, "build_source", lambda named: ("source", named))
    for name in ("ocw_content_pipeline", "ocw_course_pipeline"):
        monkeypatch.setattr(
            getattr(ocw_content, name),
            "run",
            lambda source, name=name: runs.append((name, source)),
        )
    monkeypatch.setattr(sys, "argv", ["ocw_content", *argv])
    runpy.run_module("ol_dlt.sources.ocw_content", run_name="__main__")
    assert runs == [(pipeline_name, ("source", courses))]

"""Tests for the course XML block source."""

import json
from pathlib import Path
from typing import Any

import fsspec
import pytest

from ol_dlt import config, s3
from ol_dlt.sources import course_xml_blocks

_BLOCK: dict[str, Any] = {
    "course_id": "course-v1:MITx+1.00x+1T2026",
    "source_system": "mitxonline",
    "block_id": "0ca66ecd",
    "block_type": "chapter",
    "block_display_name": "Module Conclusion",
    "xml_attributes": {"display_name": "Module Conclusion", "start": "2025-09-02"},
    "xml_path": "course/chapter/0ca66ecd.xml",
    "raw_xml": '<chapter display_name="Module Conclusion"/>',
    "retrieved_at": "2026-08-08T13:23:00.727067+00:00",
    "edx_video_id": None,
    "duration": None,
    "max_attempts": None,
    "weight": 1.0,
    "markdown": None,
}


def test_row_keeps_xml_attributes_as_one_json_column() -> None:
    row = course_xml_blocks._row(json.dumps(_BLOCK))  # noqa: SLF001

    xml_attributes = row["xml_attributes"]
    assert isinstance(xml_attributes, str)
    assert json.loads(xml_attributes) == _BLOCK["xml_attributes"]
    assert row["weight"] == "1.0"
    assert row["duration"] is None
    assert list(row) == list(course_xml_blocks.OPENEDX.fields)
    # Files written before the archive asset recorded the bundle version.
    assert row["static_assets_version"] is None


def test_row_keeps_the_static_assets_version() -> None:
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps({**_BLOCK, "static_assets_version": "a1b2"})
    )
    assert row["static_assets_version"] == "a1b2"


def test_row_missing_a_field_fails() -> None:
    incomplete = {key: value for key, value in _BLOCK.items() if key != "raw_xml"}
    with pytest.raises(KeyError, match="raw_xml"):
        course_xml_blocks._row(json.dumps(incomplete))  # noqa: SLF001


def test_openedx_lists_each_deployment_prefix() -> None:
    """A glob rooted at the bucket would make fsspec walk the whole landing zone."""
    prefixes = [glob.split("/", 1)[0] for glob in course_xml_blocks.OPENEDX.file_globs]
    assert prefixes == ["mitx", "mitxonline", "xpro", "oll"]


def _write_version(root: Path, relative: str, blocks: list[dict[str, Any]]) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(block) + "\n" for block in blocks))


@pytest.mark.integration
def test_openedx_loads_every_deployment_into_one_table(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    landing = tmp_path / "landing"
    for deployment in ("mitx", "mitxonline", "xpro", "oll"):
        _write_version(
            landing,
            f"{deployment}/openedx/processed_data/course_xml_blocks/"
            f"{deployment}/course-v1:X+Y+Z/v1.json",
            [{**_BLOCK, "source_system": deployment}],
        )
    # A file outside every glob, which must not be read.
    _write_version(landing, "posthog/events/v1.json", [_BLOCK])
    monkeypatch.setattr(s3.s3fs, "S3FileSystem", lambda **_: fsspec.filesystem("file"))

    pipeline = course_xml_blocks.course_xml_blocks_pipeline_for(
        course_xml_blocks.OPENEDX.raw_table
    )
    source = course_xml_blocks.course_xml_blocks_source(
        raw_table=course_xml_blocks.OPENEDX.raw_table,
        bucket_url=landing.as_uri(),
    )
    info = pipeline.run(source)
    assert not info.has_failed_jobs

    table = pipeline.dataset()[course_xml_blocks.OPENEDX.raw_table].arrow()
    assert sorted(table.column("source_system").to_pylist()) == [
        "mitx",
        "mitxonline",
        "oll",
        "xpro",
    ]
    assert {"_source_file", "_file_modified_at", *config.DLT_LOAD_ID_COLUMN} <= set(
        table.column_names
    )
    assert (
        json.loads(table.column("xml_attributes")[0].as_py())
        == (_BLOCK["xml_attributes"])
    )

    # A second run finds nothing past the cursor and appends nothing.
    pipeline.run(
        course_xml_blocks.course_xml_blocks_source(
            raw_table=course_xml_blocks.OPENEDX.raw_table,
            bucket_url=landing.as_uri(),
        )
    )
    assert pipeline.dataset()[course_xml_blocks.OPENEDX.raw_table].arrow().num_rows == 4


_DOCUMENT: dict[str, Any] = {
    "course_id": "course-v1:MITxT+7.05x+2T2026",
    "source_system": "mitxonline",
    "file_path": "static/handout.pdf",
    "file_extension": ".pdf",
    "content_type": "application/pdf",
    "size_bytes": 1024,
    "content": "Handout text",
    "extraction_status": "extracted",
}


def test_content_text_row_allows_a_missing_file_extension() -> None:
    """A failed extraction row is written without file_extension."""
    failed = {key: value for key, value in _DOCUMENT.items() if key != "file_extension"}
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps({**failed, "content": None, "extraction_status": "failed"}),
        course_xml_blocks.OPENEDX_DOCUMENT_TEXT,
    )
    assert row["file_extension"] is None
    assert row["size_bytes"] == "1024"
    assert list(row) == list(course_xml_blocks.DOCUMENT_TEXT_FIELDS)
    # Files written before the asset recorded static references have none.
    assert row["static_references"] is None
    assert row["static_assets_version"] is None


def test_document_text_row_keeps_static_references_as_json() -> None:
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps(
            {
                **_DOCUMENT,
                "file_path": "html/intro.html",
                "static_references": ["static/slides.pdf", "static/notes.pdf"],
            }
        ),
        course_xml_blocks.OPENEDX_DOCUMENT_TEXT,
    )
    static_references = row["static_references"]
    assert isinstance(static_references, str)
    assert json.loads(static_references) == [
        "static/slides.pdf",
        "static/notes.pdf",
    ]


def test_content_text_row_still_requires_content() -> None:
    incomplete = {key: value for key, value in _DOCUMENT.items() if key != "content"}
    with pytest.raises(KeyError, match="content"):
        course_xml_blocks._row(  # noqa: SLF001
            json.dumps(incomplete), course_xml_blocks.OPENEDX_TRANSCRIPT_TEXT
        )


def test_file_exclusion_row_keeps_the_flag_as_text() -> None:
    """Staging compares excluded to 'true', so the bool must arrive JSON-encoded."""
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps(
            {
                "course_id": "course-v1:MITxT+7.05x+2T2026",
                "source_system": "mitxonline",
                "course_xml_version": "ee211fd8",
                "file_path": "static/unused.pdf",
                "excluded": True,
                "exclusion_reason": "unreferenced_static",
            }
        ),
        course_xml_blocks.OPENEDX_FILE_EXCLUSIONS,
    )
    assert row["excluded"] == "true"
    assert row["exclusion_reason"] == "unreferenced_static"
    assert list(row) == list(course_xml_blocks.FILE_EXCLUSION_FIELDS)
    # Files written before the asset stamped, dated and keyed its rows have none.
    assert row["extracted_at"] is None
    assert row["release_date"] is None
    assert row["content_file_key"] is None
    # ...nor the platform's own flags.
    assert row["learner_visibility"] is None
    assert row["static_reference"] is None
    assert row["non_content_kind"] is None


def test_file_exclusion_row_keeps_the_platform_flags() -> None:
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps(
            {
                "course_id": "course-v1:MITxT+7.05x+2T2026",
                "source_system": "mitxonline",
                "course_xml_version": "ee211fd8",
                "file_path": "static/hidden_video.srt",
                "excluded": True,
                "exclusion_reason": "staff_only",
                "learner_visibility": "staff_only",
                "static_reference": "unreferenced",
                "non_content_kind": None,
            }
        ),
        course_xml_blocks.OPENEDX_FILE_EXCLUSIONS,
    )
    assert row["learner_visibility"] == "staff_only"
    assert row["static_reference"] == "unreferenced"
    assert row["non_content_kind"] is None


def test_file_exclusion_row_keeps_the_release_date() -> None:
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps(
            {
                "course_id": "course-v1:MITxT+7.05x+2T2026",
                "source_system": "mitxonline",
                "course_xml_version": "ee211fd8",
                "file_path": "html/final.html",
                "excluded": False,
                "exclusion_reason": None,
                "extracted_at": "2026-10-22T00:00:00+00:00",
                "release_date": "2027-02-02T15:00:00.000000Z",
                "content_file_key": (
                    "block-v1:MITxT+7.05x+2T2026+type@html+block@801x:final"
                ),
            }
        ),
        course_xml_blocks.OPENEDX_FILE_EXCLUSIONS,
    )
    assert row["release_date"] == "2027-02-02T15:00:00.000000Z"
    assert row["content_file_key"] == (
        "block-v1:MITxT+7.05x+2T2026+type@html+block@801x:final"
    )


def test_unit_row_keeps_its_order_and_files() -> None:
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps(
            {
                "course_id": "course-v1:MITxT+7.05x+2T2026",
                "source_system": "mitxonline",
                "course_xml_version": "ee211fd8",
                "unit_order": 0,
                "external_id": "block-v1:MITxT+7.05x+2T2026+type@sequential+block@s1",
                "kind": "unit",
                "title": "Lecture 1",
                "url_name": "s1",
                "content_files": [
                    ["block-v1:MITxT+7.05x+2T2026+type@html+block@h1", "core"]
                ],
                "extracted_at": "2026-11-09T00:00:00+00:00",
            }
        ),
        course_xml_blocks.OPENEDX_COURSE_UNITS,
    )
    assert row["unit_order"] == 0
    content_files = row["content_files"]
    assert isinstance(content_files, str)
    assert json.loads(content_files) == [
        ["block-v1:MITxT+7.05x+2T2026+type@html+block@h1", "core"]
    ]
    assert list(row) == list(course_xml_blocks.COURSE_UNIT_FIELDS)


def test_every_table_has_its_own_pipeline() -> None:
    """Two tables on one pipeline name would share, and fight over, one cursor."""
    names = [table.pipeline_name for table in course_xml_blocks.TABLES.values()]
    assert len(set(names)) == len(names)
    # Renaming these would re-read the landing zone and append every row again.
    assert course_xml_blocks.OPENEDX.pipeline_name == "course_xml_blocks__openedx"
    assert course_xml_blocks.EDXORG.pipeline_name == "course_xml_blocks__edxorg"
    assert (
        course_xml_blocks.EDXORG_STRUCTURE_BLOCKS.pipeline_name
        == "course_structure_blocks__edxorg"
    )
    assert {
        deployment: table.pipeline_name
        for deployment, table in course_xml_blocks.OPENEDX_STRUCTURE_BLOCKS.items()
    } == {
        "mitx": "course_structure_blocks__mitx",
        "mitxonline": "course_structure_blocks__mitxonline",
        "xpro": "course_structure_blocks__xpro",
    }


@pytest.mark.integration
def test_document_text_reads_only_its_own_prefix(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    landing = tmp_path / "landing"
    _write_version(
        landing,
        "mitxonline/openedx/processed_data/course_document_text/"
        "mitxonline/course-v1:MITxT+7.05x+2T2026/v1.jsonl",
        [_DOCUMENT],
    )
    _write_version(
        landing,
        "mitxonline/openedx/processed_data/course_transcript_text/"
        "mitxonline/course-v1:MITxT+7.05x+2T2026/v1.jsonl",
        [{**_DOCUMENT, "file_path": "static/subs_abc.srt.sjson"}],
    )
    monkeypatch.setattr(s3.s3fs, "S3FileSystem", lambda **_: fsspec.filesystem("file"))
    raw_table = course_xml_blocks.OPENEDX_DOCUMENT_TEXT.raw_table
    pipeline = course_xml_blocks.course_xml_blocks_pipeline_for(raw_table)
    info = pipeline.run(
        course_xml_blocks.course_xml_blocks_source(
            raw_table=raw_table, bucket_url=landing.as_uri()
        )
    )
    assert not info.has_failed_jobs

    table = pipeline.dataset()[raw_table].arrow()
    assert table.column("file_path").to_pylist() == ["static/handout.pdf"]
    assert table.column("size_bytes").to_pylist() == ["1024"]


def test_source_reads_s3_without_the_listing_cache(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later batch must see a file written after an earlier batch listed its
    directory, which s3fs's listing cache hides."""
    filesystems: list[dict[str, Any]] = []

    def s3_filesystem(**kwargs: Any) -> fsspec.AbstractFileSystem:
        filesystems.append(kwargs)
        return fsspec.filesystem("file")

    monkeypatch.setattr(s3.s3fs, "S3FileSystem", s3_filesystem)
    course_xml_blocks.course_xml_blocks_source(
        raw_table=course_xml_blocks.OPENEDX_DOCUMENT_TEXT.raw_table,
        bucket_url=tmp_path.as_uri(),
    )

    assert filesystems == [{"use_listings_cache": False}]


def test_empty_text_file_marker_names_its_course() -> None:
    marker = course_xml_blocks._empty_file_marker(  # noqa: SLF001
        "s3://bucket/xpro/openedx/processed_data/course_transcript_text/"
        "xpro/course-v1%3AxPRO%2BQCFx1%2BR24/abc.jsonl",
        course_xml_blocks.OPENEDX_TRANSCRIPT_TEXT,
    )
    assert marker["course_id"] == "course-v1:xPRO+QCFx1+R24"
    assert marker["source_system"] == "xpro"
    assert marker["file_path"] is None
    assert list(marker) == list(course_xml_blocks.TRANSCRIPT_TEXT_FIELDS)


@pytest.mark.parametrize(
    "table",
    [
        course_xml_blocks.OPENEDX_DOCUMENT_TEXT,
        course_xml_blocks.OPENEDX_TRANSCRIPT_TEXT,
    ],
)
def test_a_snapshot_marker_line_keeps_its_bundle_version(
    table: course_xml_blocks.XmlBlocksTable,
) -> None:
    """The line a text asset writes for a bundle with nothing to extract."""
    marker = {
        "course_id": "course-v1:xPRO+QCFx1+R24",
        "source_system": "xpro",
        **dict.fromkeys(
            [
                "file_path",
                "file_extension",
                "content_type",
                "size_bytes",
                "content",
                "extraction_status",
            ]
        ),
        "static_assets_version": "ab12",
        "extracted_at": "2026-11-19T00:00:00+00:00",
    }
    row = course_xml_blocks._row(json.dumps(marker), table)  # noqa: SLF001
    assert row["file_path"] is None
    assert row["static_assets_version"] == "ab12"


@pytest.mark.integration
def test_an_empty_text_file_loads_as_a_marker_row(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A course left with no documents must still land a newer file in raw."""
    landing = tmp_path / "landing"
    prefix = (
        "mitxonline/openedx/processed_data/course_document_text/"
        "mitxonline/course-v1:MITxT+7.05x+2T2026/"
    )
    _write_version(landing, prefix + "v1.jsonl", [_DOCUMENT])
    _write_version(landing, prefix + "v2.jsonl", [])
    monkeypatch.setattr(s3.s3fs, "S3FileSystem", lambda **_: fsspec.filesystem("file"))
    raw_table = course_xml_blocks.OPENEDX_DOCUMENT_TEXT.raw_table
    pipeline = course_xml_blocks.course_xml_blocks_pipeline_for(raw_table)
    info = pipeline.run(
        course_xml_blocks.course_xml_blocks_source(
            raw_table=raw_table, bucket_url=landing.as_uri()
        )
    )
    assert not info.has_failed_jobs

    rows = pipeline.dataset()[raw_table].arrow().to_pylist()
    by_file = {row["_source_file"].rsplit("/", 1)[-1]: row for row in rows}
    assert by_file["v1.jsonl"]["file_path"] == "static/handout.pdf"
    assert by_file["v2.jsonl"]["file_path"] is None
    assert by_file["v2.jsonl"]["course_id"] == "course-v1:MITxT+7.05x+2T2026"


_STRUCTURE_BLOCK: dict[str, Any] = {
    "block_content_hash": "ef87a5b9",
    "block_details": {
        "category": "chapter",
        "children": ["block-v1:MITx+RES+1T2027+type@sequential+block@a1"],
        "metadata": {"display_name": "Week 1", "start": "2027-03-31T00:00:00Z"},
    },
    "block_due": None,
    "block_id": "block-v1:MITx+RES+1T2027+type@chapter+block@c1",
    "block_index": 2,
    "block_parent": "block-v1:MITx+RES+1T2027+type@course+block@course",
    "block_start": "2027-03-31T00:00:00Z",
    "block_title": "Week 1",
    "block_type": "chapter",
    "course_content_hash": "1d6aff27",
    "course_id": "MITx-RES-1T2027",
    "course_start": "2027-03-31T00:00:00Z",
    "course_title": "Real Estate Development",
    "retrieved_at": "2026-09-30T03:13:40.123456+00:00",
}


def test_structure_block_row_keeps_the_index_an_integer() -> None:
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps(_STRUCTURE_BLOCK), course_xml_blocks.EDXORG_STRUCTURE_BLOCKS
    )

    assert row["block_index"] == _STRUCTURE_BLOCK["block_index"]
    assert json.loads(str(row["block_details"])) == _STRUCTURE_BLOCK["block_details"]
    assert list(row) == list(course_xml_blocks.STRUCTURE_BLOCK_FIELDS)


def test_structure_block_row_lands_a_list_course_id_as_its_json_text() -> None:
    """Older files carry the course id as a one-element list.

    Staging strips the brackets and quotes Airbyte landed it with.
    """
    row = course_xml_blocks._row(  # noqa: SLF001
        json.dumps({**_STRUCTURE_BLOCK, "course_id": ["MITx-RES-1T2027"]}),
        course_xml_blocks.EDXORG_STRUCTURE_BLOCKS,
    )

    assert row["course_id"] == '["MITx-RES-1T2027"]'


@pytest.mark.integration
def test_structure_blocks_load_from_their_own_prefix(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    landing = tmp_path / "landing"
    processed = "edxorg-raw-data/edxorg/processed_data"
    _write_version(
        landing,
        f"{processed}/course_blocks/MITx-RES-1T2027|prod/v1.json",
        [_STRUCTURE_BLOCK, {**_STRUCTURE_BLOCK, "block_index": 3}],
    )
    # The XML blocks sit beside them and belong to the other edxorg table.
    _write_version(
        landing, f"{processed}/course_xml_blocks/prod/MITx-RES-1T2027/v1.json", [_BLOCK]
    )
    monkeypatch.setattr(s3.s3fs, "S3FileSystem", lambda **_: fsspec.filesystem("file"))
    raw_table = course_xml_blocks.EDXORG_STRUCTURE_BLOCKS.raw_table

    pipeline = course_xml_blocks.course_xml_blocks_pipeline_for(raw_table)
    info = pipeline.run(
        course_xml_blocks.course_xml_blocks_source(
            raw_table=raw_table, bucket_url=landing.as_uri()
        )
    )
    assert not info.has_failed_jobs

    table = pipeline.dataset()[raw_table].arrow()
    assert sorted(table.column("block_index").to_pylist()) == [2, 3]
    assert {"_source_file", "_file_modified_at", *config.DLT_LOAD_ID_COLUMN} <= set(
        table.column_names
    )

    # A second run finds nothing past the cursor and appends nothing.
    pipeline.run(
        course_xml_blocks.course_xml_blocks_source(
            raw_table=raw_table, bucket_url=landing.as_uri()
        )
    )
    assert pipeline.dataset()[raw_table].arrow().num_rows == 2


@pytest.mark.integration
def test_openedx_structure_blocks_load_one_deployment_each(
    test_profile: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    landing = tmp_path / "landing"
    for deployment in course_xml_blocks.OPENEDX_STRUCTURE_BLOCKS:
        _write_version(
            landing,
            f"{deployment}/openedx/processed_data/course_blocks/"
            "course-v1:MITx+RES+1T2027/v1.json",
            [{**_STRUCTURE_BLOCK, "course_title": deployment}],
        )
    # The XML blocks sit beside them and belong to raw__openedx__s3__course_xml_blocks.
    _write_version(
        landing,
        "xpro/openedx/processed_data/course_xml_blocks/xpro/course-v1:X+Y+Z/v1.json",
        [_BLOCK],
    )
    monkeypatch.setattr(s3.s3fs, "S3FileSystem", lambda **_: fsspec.filesystem("file"))
    raw_table = course_xml_blocks.OPENEDX_STRUCTURE_BLOCKS["xpro"].raw_table
    assert raw_table == "raw__xpro__openedx__api__course_structure_blocks"

    pipeline = course_xml_blocks.course_xml_blocks_pipeline_for(raw_table)
    info = pipeline.run(
        course_xml_blocks.course_xml_blocks_source(
            raw_table=raw_table, bucket_url=landing.as_uri()
        )
    )
    assert not info.has_failed_jobs

    table = pipeline.dataset()[raw_table].arrow()
    assert table.column("course_title").to_pylist() == ["xpro"]
    assert table.column("block_index").to_pylist() == [_STRUCTURE_BLOCK["block_index"]]


@pytest.mark.parametrize("raw_table", sorted(course_xml_blocks.TABLES))
@pytest.mark.parametrize("profile", ["dev", "qa", "production"])
def test_qa_reads_its_own_landing_zone_and_never_ingests_edxorg(
    raw_table: str, profile: str
) -> None:
    """QA's IAM role cannot list production's zone, and the openedx units are
    `qa: ingest`. edX.org is one instance that QA gets from the mirror.
    """
    table = course_xml_blocks.TABLES[raw_table]
    is_edxorg = raw_table.startswith("raw__edxorg__")
    assert table.singleton == is_edxorg
    assert table.ingested_under(profile) == (not (profile == "qa" and is_edxorg))
    if profile == "qa" and is_edxorg:
        with pytest.raises(ValueError, match="qa: mirror"):
            table.bucket_url_for(profile)
        return
    expected = (
        course_xml_blocks.QA_LANDING_BUCKET
        if profile == "qa"
        else course_xml_blocks.LANDING_BUCKET
    )
    assert table.bucket_url_for(profile) == expected

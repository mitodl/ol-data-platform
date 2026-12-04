"""Course XML block ingestion via dlt.

The course archive assets parse every block out of a course's XML export and
land one JSON Lines file per course version in their environment's landing
zone:

    edxorg (dg_projects/edxorg/.../openedx_course_archives.py)
        edxorg-raw-data/edxorg/processed_data/course_xml_blocks/
            {prod,edge}/<course>/<version hash>.json
    openedx (dg_projects/openedx/.../openedx.py), one prefix per deployment
        {mitx,mitxonline,xpro}/openedx/processed_data/course_xml_blocks/
            <deployment>/<course>/<version hash>.json

The openedx code location also lands the text it extracts from each course's
static files, for MIT Learn's ContentFiles (Cohort 4), in the same layout:

        {mitx,mitxonline,xpro}/openedx/processed_data/course_document_text/
        {mitx,mitxonline,xpro}/openedx/processed_data/course_transcript_text/
            <deployment>/<course>/<version hash>.jsonl

and, for the same ContentFiles, every file in each course export flagged with
whether MIT Learn excludes it (staff-only, manifests, unreferenced static files):

        {mitx,mitxonline,xpro}/openedx/processed_data/course_file_exclusions/
            <deployment>/<course>/<version hash>.jsonl

and the units MIT Learn breaks each run into, one row per unit:

        {mitx,mitxonline,xpro}/openedx/processed_data/course_units/
            <deployment>/<course>/<version hash>.jsonl

Nothing loaded those files into the warehouse, so the raw tables below did not
exist and their staging models could not build. This source appends every
file's rows, stamped with the file they came from, and staging keeps the rows
of each course's newest file.

The edxorg code location also un-nests each course's structure document into
one JSON Lines file of blocks per structure version
(dg_projects/edxorg/.../edxorg_archive.py):

        edxorg-raw-data/edxorg/processed_data/course_blocks/
            <course>|{prod,edge}/<structure hash>.json

An Airbyte source-s3 connection loaded the |prod files into
raw__edxorg__s3__course_blocks until 2026-10. This source loads both instances
into raw__edxorg__s3__course_structure_blocks, which replaced it, and staging
keeps prod. A re-materialized structure overwrites its file with a new
retrieved_at, so the landing zone holds only the latest copy of each: the
retired Airbyte table has earlier copies of 1,918 files that this source cannot
read.

The openedx code location writes the same un-nested structure blocks for its
three deployments (dg_projects/openedx/.../openedx.py::course_structure):

        {mitx,mitxonline,xpro}/openedx/processed_data/course_blocks/
            <course>/<structure hash>.json

One Airbyte source-s3 connection per deployment loaded those into
raw__<deployment>__openedx__api__course_blocks until 2026-10. This source loads
them into raw__<deployment>__openedx__api__course_structure_blocks, which
replaced it, one table per deployment because the rows carry no source_system
and each deployment has its own staging model. The retired mitx table was first
loaded on 2025-03-03 and never held the 717 files that landed before then. On
2026-10-06 the prefixes held 29,953 files (13.2 GB) for mitxonline, 3,203
(3.2 GB) for mitx and 2,659 (1.7 GB) for xpro.

Run standalone:
    DLT_PROFILE=dev python -m ol_dlt.sources.course_xml_blocks
"""

import io
import json
import logging
from collections.abc import Generator, Iterable, Iterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote

import dlt
import pyarrow as pa
import s3fs
from dlt.sources.filesystem import FileItemDict

from ol_dlt import config
from ol_dlt.file_metadata import FILE_METADATA_COLUMNS, add_file_metadata
from ol_dlt.json_text import as_text
from ol_dlt.sources.edxorg_s3 import edxorg_files

logger = logging.getLogger(__name__)

# Where the files are read from, not where rows are written to. QA's openedx
# code location lands its own files in QA's zone; every other profile reads
# production's (see XmlBlocksTable.bucket_url_for).
LANDING_BUCKET = "s3://ol-data-lake-landing-zone-production/"
QA_LANDING_BUCKET = "s3://ol-data-lake-landing-zone-qa/"

# The largest file is 33 MB, so the budget is what sizes a load. dlt's Iceberg
# writer holds a whole load in memory (see ol_dlt.sources.edxorg_s3), measured
# at about 0.9 GB + 1.6x the batch on edxorg TSVs, so 512 MiB should peak near
# 1.7 GB, well inside the data_loading run pod's 8Gi default limit. That ratio
# was not measured on this JSON. The ~63 GB backlog is ~126 batches, inside one
# run's 200-batch cap.
BUDGET_BYTES = 512 * 1024**2

BATCH_ROWS = 10_000

# Every field the archive assets write, in their order. All text: the scalar
# metadata fields are strings or null in every file sampled, and staging casts
# what it needs. xml_attributes is an object of arbitrary XML attribute names,
# kept as a JSON string because dlt would otherwise flatten each attribute
# name it meets into its own column.
XML_BLOCK_FIELDS = (
    "course_id",
    "source_system",
    "block_id",
    "block_type",
    "block_display_name",
    "xml_attributes",
    "xml_path",
    "raw_xml",
    "retrieved_at",
    "edx_video_id",
    "duration",
    "max_attempts",
    "weight",
    "markdown",
)
# The row ol_orchestrate.lib.openedx.un_nest_course_structure writes, in the
# order Airbyte landed the columns. block_details is the block's whole structure
# entry, kept as a JSON string for staging to extract from. course_id is a
# string in some files and a one-element list in others (138,244 of 428,478
# rows across 431 files sampled 2026-10-05), and the list becomes its JSON text,
# which is what Airbyte landed and what staging strips the brackets from.
STRUCTURE_BLOCK_FIELDS = (
    "block_id",
    "block_due",
    "course_id",
    "block_type",
    "block_index",
    "block_start",
    "block_title",
    "block_parent",
    "course_start",
    "course_title",
    "retrieved_at",
    "block_details",
    "block_content_hash",
    "course_content_hash",
)
# The row the document and transcript text assets write
# (dg_projects/openedx/openedx/assets/content_files.py and transcripts.py).
# size_bytes stays text like everything else here; staging casts it.
# extracted_at is absent from files written before the assets stamped it.
CONTENT_TEXT_FIELDS = (
    "course_id",
    "source_system",
    "file_path",
    "file_extension",
    "content_type",
    "size_bytes",
    "content",
    "extraction_status",
    "extracted_at",
)
# Both text assets also record, on every row, the version of the static asset
# bundle they read (its data_version), so staging can tell a snapshot from an
# older export's bundle. Absent from files written before they did. It comes
# last so the raw tables' existing columns keep their order.
TRANSCRIPT_TEXT_FIELDS = (*CONTENT_TEXT_FIELDS, "static_assets_version")
# The document text asset also records, on each html row, the static files the
# body links to, as a list that lands as JSON text. Absent from files written
# before it did.
DOCUMENT_TEXT_FIELDS = (
    *CONTENT_TEXT_FIELDS,
    "static_references",
    "static_assets_version",
)

# The row the file exclusions asset writes
# (dg_projects/openedx/openedx/assets/content_file_exclusions.py).
# extracted_at is absent from files written before the asset stamped it,
# release_date from files written before it dated files, content_file_key
# from files written before it keyed them, and the platform's own flags
# (learner_visibility, static_reference, non_content_kind) from files written
# before it set them.
FILE_EXCLUSION_FIELDS = (
    "course_id",
    "source_system",
    "course_xml_version",
    "file_path",
    "excluded",
    "exclusion_reason",
    "extracted_at",
    "release_date",
    "content_file_key",
    "learner_visibility",
    "static_reference",
    "non_content_kind",
)
FILE_EXCLUSION_PLATFORM_FIELDS = frozenset(
    {"learner_visibility", "static_reference", "non_content_kind"}
)
# The row the file exclusions asset writes for each unit. content_files is a
# list of [key, relation] pairs, which lands as JSON text.
COURSE_UNIT_FIELDS = (
    "course_id",
    "source_system",
    "course_xml_version",
    "unit_order",
    "external_id",
    "kind",
    "title",
    "url_name",
    "content_files",
    "extracted_at",
)


@dataclass(frozen=True)
class XmlBlocksTable:
    """One raw table and the landing-zone globs that feed it.

    :param raw_table: Raw warehouse table name.
    :param pipeline_prefix: Destination bucket prefix, the table's deployment.
    :param file_globs: Globs relative to the landing bucket.
    :param singleton: edX.org is one instance for every environment (inventory
        ``scope: singleton``, ``qa: mirror``), so its tables always read
        production's files and QA does not ingest them.
    :param fields: Every field a line carries, in order.
    :param optional_fields: Fields a line may leave out. A failed extraction
        row has no file_extension.
    :param integer_fields: Fields loaded as bigint instead of text.
    :param pipeline_name: dlt pipeline name, which keys the cursor.
    :param marks_empty_files: Load a marker row for a file with no lines. The
        text assets wrote an empty file when a course had nothing left to
        extract (they now write a marker line naming the bundle instead), and
        without a row that file never becomes the course's newest in staging,
        so its last non-empty version would stay current forever.
    """

    raw_table: str
    pipeline_prefix: str
    file_globs: tuple[str, ...]
    singleton: bool = False
    fields: tuple[str, ...] = XML_BLOCK_FIELDS
    optional_fields: frozenset[str] = frozenset()
    integer_fields: frozenset[str] = frozenset()
    pipeline_name: str = ""
    marks_empty_files: bool = False

    def __post_init__(self) -> None:
        # The two block tables predate the other tables and keep their names:
        # renaming a pipeline re-reads the landing zone and, under append,
        # inserts every row again.
        if not self.pipeline_name:
            object.__setattr__(
                self, "pipeline_name", f"course_xml_blocks__{self.pipeline_prefix}"
            )

    def ingested_under(self, profile: str) -> bool:
        """Return whether this profile loads the table from a landing zone.

        QA gets a singleton table's rows from the production mirror instead.
        """
        return not (profile == "qa" and self.singleton)

    def bucket_url_for(self, profile: str) -> str:
        """Return the landing bucket a profile reads this table's files from.

        The openedx units are ``qa: ingest``: QA reads the files its own openedx
        code location lands, because QA's IAM role cannot read production's
        zone and QA users are not production users.

        :raises ValueError: For a table the profile does not ingest
            (``ingested_under``). Reading production's zone into QA raw would
            bypass the mirror.
        """
        if profile != "qa":
            return LANDING_BUCKET
        if not self.ingested_under(profile):
            msg = (
                f"{self.raw_table} is qa: mirror; QA does not ingest it from "
                "the landing zone"
            )
            raise ValueError(msg)
        return QA_LANDING_BUCKET

    @property
    def schema(self) -> pa.Schema:
        return pa.schema(
            [
                pa.field(
                    name, pa.int64() if name in self.integer_fields else pa.string()
                )
                for name in self.fields
            ]
        )


EDXORG = XmlBlocksTable(
    raw_table="raw__edxorg__s3__course_xml_blocks",
    pipeline_prefix="edxorg",
    file_globs=("edxorg-raw-data/edxorg/processed_data/course_xml_blocks/**/*.json",),
    singleton=True,
)
EDXORG_STRUCTURE_BLOCKS = XmlBlocksTable(
    raw_table="raw__edxorg__s3__course_structure_blocks",
    pipeline_prefix="edxorg",
    file_globs=("edxorg-raw-data/edxorg/processed_data/course_blocks/**/*.json",),
    singleton=True,
    fields=STRUCTURE_BLOCK_FIELDS,
    # bigint in the Airbyte table, and staging passes it through uncast.
    integer_fields=frozenset({"block_index"}),
    pipeline_name="course_structure_blocks__edxorg",
)
_OPENEDX_DEPLOYMENTS = ("mitx", "mitxonline", "xpro")
OPENEDX = XmlBlocksTable(
    raw_table="raw__openedx__s3__course_xml_blocks",
    pipeline_prefix="openedx",
    file_globs=tuple(
        f"{deployment}/openedx/processed_data/course_xml_blocks/**/*.json"
        for deployment in _OPENEDX_DEPLOYMENTS
    ),
    # The version of the static asset bundle written from the same export,
    # absent from files written before the archive asset recorded it.
    fields=(*XML_BLOCK_FIELDS, "static_assets_version"),
    optional_fields=frozenset({"static_assets_version"}),
)
OPENEDX_STRUCTURE_BLOCKS = {
    deployment: XmlBlocksTable(
        raw_table=f"raw__{deployment}__openedx__api__course_structure_blocks",
        pipeline_prefix="openedx",
        file_globs=(f"{deployment}/openedx/processed_data/course_blocks/**/*.json",),
        fields=STRUCTURE_BLOCK_FIELDS,
        # bigint in the Airbyte tables, and staging passes it through uncast.
        integer_fields=frozenset({"block_index"}),
        pipeline_name=f"course_structure_blocks__{deployment}",
    )
    for deployment in _OPENEDX_DEPLOYMENTS
}
OPENEDX_DOCUMENT_TEXT = XmlBlocksTable(
    raw_table="raw__openedx__s3__course_document_text",
    pipeline_prefix="openedx",
    file_globs=tuple(
        f"{deployment}/openedx/processed_data/course_document_text/**/*.jsonl"
        for deployment in _OPENEDX_DEPLOYMENTS
    ),
    fields=DOCUMENT_TEXT_FIELDS,
    optional_fields=frozenset(
        {"file_extension", "extracted_at", "static_references", "static_assets_version"}
    ),
    pipeline_name="course_document_text__openedx",
    marks_empty_files=True,
)
OPENEDX_TRANSCRIPT_TEXT = XmlBlocksTable(
    raw_table="raw__openedx__s3__course_transcript_text",
    pipeline_prefix="openedx",
    file_globs=tuple(
        f"{deployment}/openedx/processed_data/course_transcript_text/**/*.jsonl"
        for deployment in _OPENEDX_DEPLOYMENTS
    ),
    fields=TRANSCRIPT_TEXT_FIELDS,
    optional_fields=frozenset(
        {"file_extension", "extracted_at", "static_assets_version"}
    ),
    pipeline_name="course_transcript_text__openedx",
    marks_empty_files=True,
)
OPENEDX_FILE_EXCLUSIONS = XmlBlocksTable(
    raw_table="raw__openedx__s3__course_file_exclusions",
    pipeline_prefix="openedx",
    file_globs=tuple(
        f"{deployment}/openedx/processed_data/course_file_exclusions/**/*.jsonl"
        for deployment in _OPENEDX_DEPLOYMENTS
    ),
    fields=FILE_EXCLUSION_FIELDS,
    optional_fields=frozenset(
        {"extracted_at", "release_date", "content_file_key"}
        | FILE_EXCLUSION_PLATFORM_FIELDS
    ),
    pipeline_name="course_file_exclusions__openedx",
)
OPENEDX_COURSE_UNITS = XmlBlocksTable(
    raw_table="raw__openedx__s3__course_units",
    pipeline_prefix="openedx",
    file_globs=tuple(
        f"{deployment}/openedx/processed_data/course_units/**/*.jsonl"
        for deployment in _OPENEDX_DEPLOYMENTS
    ),
    fields=COURSE_UNIT_FIELDS,
    integer_fields=frozenset({"unit_order"}),
    pipeline_name="course_units__openedx",
    # The asset writes an empty file when it can't build a run's units, which
    # has to replace the run's last units in staging.
    marks_empty_files=True,
)
TABLES = {
    table.raw_table: table
    for table in (
        EDXORG,
        EDXORG_STRUCTURE_BLOCKS,
        OPENEDX,
        *OPENEDX_STRUCTURE_BLOCKS.values(),
        OPENEDX_DOCUMENT_TEXT,
        OPENEDX_TRANSCRIPT_TEXT,
        OPENEDX_FILE_EXCLUSIONS,
        OPENEDX_COURSE_UNITS,
    )
}


def _row(line: str, table: XmlBlocksTable = OPENEDX) -> dict[str, str | int | None]:
    """Parse one JSON line into a row, failing on a line missing a required field."""
    record = json.loads(line)
    row: dict[str, str | int | None] = {}
    for name in table.fields:
        value = record.get(name) if name in table.optional_fields else record[name]
        row[name] = value if name in table.integer_fields else as_text(value)
    return row


@dlt.transformer(standalone=True)
def read_xml_blocks(
    items: Iterable[FileItemDict],
    table: XmlBlocksTable = OPENEDX,
    batch_rows: int = BATCH_ROWS,
) -> Iterator[pa.Table]:
    """Stream each JSON Lines file as Arrow tables stamped with its provenance."""
    for item in items:
        rows: list[dict[str, str | int | None]] = []
        empty = True
        with item.open() as raw, io.TextIOWrapper(raw, encoding="utf-8") as text:
            for line in text:
                if not line.strip():
                    continue
                empty = False
                rows.append(_row(line, table))
                if len(rows) == batch_rows:
                    yield _stamp(rows, item, table)
                    rows = []
        if empty and table.marks_empty_files:
            rows.append(_empty_file_marker(item["file_url"], table))
        if rows:
            yield _stamp(rows, item, table)


def _empty_file_marker(
    file_url: str, table: XmlBlocksTable
) -> dict[str, str | int | None]:
    """Build the row standing for an empty file: its course from the path, nothing else.

    The path is .../<deployment>/<course>/<version>.jsonl, percent-encoded as
    dlt gives it. Staging picks each course's newest file and then drops the
    marker, whose file_path is null.
    """
    *_, source_system, course_id, _version = file_url.split("/")
    return {
        **dict.fromkeys(table.fields),
        "course_id": unquote(course_id),
        "source_system": unquote(source_system),
    }


def _stamp(
    rows: list[dict[str, str | int | None]], item: FileItemDict, table: XmlBlocksTable
) -> pa.Table:
    return add_file_metadata(
        pa.Table.from_pylist(rows, schema=table.schema),
        source_file=item["file_url"],
        modified_at=item.get("modification_date"),
    )


@dlt.source(name="course_xml_blocks")
def course_xml_blocks_source(
    raw_table: str,
    bucket_url: str | None = None,
    table_format: config.TableFormat | None = None,
    budget_bytes: int = BUDGET_BYTES,
) -> Generator[Any]:
    """Load one course XML block table from the landing zone.

    One table per source so each gets its own pipeline, cursor and Dagster asset.
    The caller re-runs the source until a batch reads nothing, as for edxorg_s3.

    Args:
        raw_table: A key of ``TABLES``.
        bucket_url: Bucket the globs are relative to; defaults to the one the
            active profile reads (``XmlBlocksTable.bucket_url_for``).
        table_format: ``native`` or ``iceberg``; defaults to the active profile's.
        budget_bytes: How much source JSON one load may cover.
    """
    table = TABLES[raw_table]
    # No explicit credentials, so s3fs refreshes IRSA credentials itself (see
    # ol_dlt.sources.edxorg_s3 for why dlt's own credentials expire mid-run).
    # Without the listing cache: fsspec hands every batch of a run the same
    # instance, and s3fs keeps the first listing of each directory. A file
    # written into it after that batch is listed by a later one, then fails to
    # open with FileNotFoundError (Dagster run ca8480f7, 2026-12-03).
    files = edxorg_files(
        bucket_url=bucket_url or table.bucket_url_for(config.active_profile()),
        file_globs=table.file_globs,
        credentials=s3fs.S3FileSystem(use_listings_cache=False),
        budget_bytes=budget_bytes,
    )
    yield (
        (files | read_xml_blocks(table=table))
        .with_name(table.raw_table)
        .apply_hints(
            table_name=table.raw_table,
            # Append for the reason edxorg_s3 appends: each course version is a
            # whole new file of mostly unchanged blocks, and an Iceberg merge of
            # that size does not finish. deduplicate_raw_table orders by
            # _file_modified_at (the inventory's raw_metadata_column), so a
            # block removed from a course keeps its last copy in staging.
            write_disposition="append",
            table_format=table_format or config.active_table_format(),
            columns={**config.DLT_LOAD_ID_COLUMN, **FILE_METADATA_COLUMNS},
        )
    )


def course_xml_blocks_pipeline_for(raw_table: str) -> dlt.Pipeline:
    """Return the pipeline for one table.

    The pipeline name keys the modification_date cursor, so it must stay
    stable: renaming it re-reads the landing zone and, under append, inserts
    every row again.
    """
    table = TABLES[raw_table]
    return config.pipeline_for(table.pipeline_prefix, pipeline_name=table.pipeline_name)

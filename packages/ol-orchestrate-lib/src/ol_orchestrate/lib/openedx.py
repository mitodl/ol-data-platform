import hashlib
import io
import json
import logging
import mimetypes
import tarfile
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import IO, Any
from xml.etree.ElementTree import ElementTree, tostring

from pydantic import BaseModel, Field


class CourseExportOutcome(StrEnum):
    """What a Studio course-export task state means for a polling caller."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    PENDING = "pending"


# Studio's terminal states. "Retrying" is deliberately not among them: Studio
# uses it for a task it is about to attempt again, and both callers used to
# count it as a failure, which ended their poll loop early and reported a
# course as unexportable while its export was still running.
COURSE_EXPORT_SUCCEEDED_STATE = "Succeeded"
COURSE_EXPORT_FAILED_STATES = frozenset({"Failed", "Canceled"})


def classify_course_export_state(state: str | None) -> CourseExportOutcome:
    """Map a Studio export task state onto keep-polling / done / failed.

    Extracted from the poll loops in the ``openedx`` and ``legacy_openedx``
    code locations so the classification -- the part that was actually wrong,
    and the part worth pinning -- can be tested without standing up the Studio
    task API.

    An unrecognised or absent state counts as PENDING: the loop keeps waiting
    and its timeout provides the bound, which is safer than inventing a
    verdict for a state Studio has not documented to us.
    """
    if state == COURSE_EXPORT_SUCCEEDED_STATE:
        return CourseExportOutcome.SUCCEEDED
    if state in COURSE_EXPORT_FAILED_STATES:
        return CourseExportOutcome.FAILED
    return CourseExportOutcome.PENDING


class CourseExportNotQueuedError(Exception):
    """Studio accepted the export request but queued no task for the course.

    ``course_key`` and Studio's raw ``response`` are attributes rather than
    parts of the message. Sentry titles an event from the message, so a course
    key interpolated into it gives every occurrence its own title and the issue
    shows whichever arrived last; the caller is partitioned by course, so the
    key is already on the event as the ``dagster_partition`` tag.
    """

    def __init__(
        self,
        message: str,
        course_key: str,
        response: dict[str, Any] | None = None,
    ) -> None:
        """Record which course failed alongside the stable ``message``."""
        super().__init__(message)
        self.course_key = course_key
        self.response = response


def course_export_task_id(course_key: str, export_response: dict[str, Any]) -> str:
    """Pull the export task id for ``course_key``, or say why there isn't one.

    ``export_courses`` returns HTTP 400 as a documented *partial* failure: the
    courses that could not be queued are listed under ``failed_uploads`` and
    are simply absent from ``upload_task_ids``. Callers that went straight to
    ``upload_task_ids`` therefore got an empty mapping, polled nothing, decided
    nothing had failed, and fell through to a ``KeyError`` on ``upload_urls``
    -- discarding the reason Studio had put in the response.

    Raises CourseExportNotQueuedError naming Studio's own explanation.
    """
    failed_uploads = export_response.get("failed_uploads") or {}
    if course_key in failed_uploads:
        msg = (
            "Studio declined to queue an export for the course: "
            f"{failed_uploads[course_key]}"
        )
        raise CourseExportNotQueuedError(msg, course_key, export_response)

    task_id = (export_response.get("upload_task_ids") or {}).get(course_key)
    if not task_id:
        msg = "Studio returned no export task for the course and did not say why."
        raise CourseExportNotQueuedError(msg, course_key, export_response)
    return task_id


def generate_block_indexes(
    course_structure: dict[str, Any], root_block_id: str
) -> dict[str, int]:
    """Walk the course structure to generate an index for the blocks.

    Traversal is done in a depth first manner to signify the sequenced progression
    through the course that learners experience.
    """
    block_index: dict[str, int] = {}
    block_stack = [root_block_id]
    previous_block_id = root_block_id
    while block_stack:
        block_id = block_stack.pop()
        block_contents = course_structure.get(block_id)
        if block_contents is None:
            # A block can be listed as a child without appearing in the
            # structure document itself. Courses that pull content from a
            # library do this -- the parent sequential names the block, but
            # the block lives in the library rather than the course. Skipped
            # rather than indexed, since a block that will never appear in
            # the output would otherwise leave a gap in the sequence.
            continue
        block_index[block_id] = block_index.get(previous_block_id, 0) + 1
        previous_block_id = block_id
        # Add new blocks to the end of the list, ensure that the traversal is done in
        # order of definition by reversing, since we're pulling from the end of the list
        # for each iteration.
        block_stack.extend(reversed(block_contents["children"]))
    return block_index


def un_nest_course_structure(
    course_id: str, course_structure: dict[str, Any], retrieval_time: str | None
) -> list[dict[str, Any]]:
    """
    Recursively unnest the course structure

    :param course_structure: The course structure to unnest

    :return: The unnested course structure
    """
    # Block per row
    # Include children and parent
    # Include full hierarchy as block IDs and block names
    ancestry = {}
    root_block = ""
    course_title = None
    course_start = None
    retrieved_at = retrieval_time or datetime.now(tz=UTC).isoformat()
    course_blocks = []
    content_hash = hashlib.sha256(
        json.dumps(course_structure).encode("utf-8")
    ).hexdigest()
    # We need to loop through the course structure first to populate the full
    # ancestry and again to build the record structure so that we can pull the
    # block parents.
    for block_id, block_contents in course_structure.items():
        if block_contents["category"] == "course":
            course_title = block_contents["metadata"].get("display_name")
            course_start = block_contents["metadata"].get("start")
            root_block = block_id
        for child in block_contents["children"]:
            ancestry[child] = block_id

    block_index = generate_block_indexes(course_structure, root_block)
    # Loop through the course structure again to build the record structure
    for block_id, block_contents in course_structure.items():
        course_blocks.append(
            {
                "block_content_hash": hashlib.sha256(
                    json.dumps(block_contents).encode("utf-8")
                ).hexdigest(),
                "block_details": block_contents,
                "block_due": block_contents["metadata"].get("due"),
                "block_id": block_id,
                "block_index": block_index.get(block_id, 0),
                "block_parent": ancestry.get(block_id),
                "block_start": block_contents["metadata"].get("start"),
                "block_title": block_contents["metadata"].get("display_name"),
                "block_type": block_contents["category"],
                "course_content_hash": content_hash,
                "course_id": course_id,
                "course_start": course_start,
                "course_title": course_title,
                "retrieved_at": retrieved_at,
            }
        )
    return course_blocks


def read_tar_member(archive: tarfile.TarFile, member: tarfile.TarInfo) -> bytes:
    """Return a regular file's bytes from ``archive``.

    :raises ValueError: when ``member`` is a directory or link, which has no bytes
    """
    extracted = archive.extractfile(member)
    if extracted is None:
        msg = f"{member.name} is not a regular file in the archive"
        raise ValueError(msg)
    return extracted.read()


def process_video_xml(archive_path: Path) -> list[dict[str, str]]:
    video_block_details = []
    with tarfile.open(archive_path, "r") as tf:
        # get course info from the course xml file in the root directory
        archive_root = tf.next()
        if archive_root is None:
            msg = "Unable to retrieve the archive root of the course XML."
            raise ValueError(msg)
        tar_info_course = tf.getmember(f"{archive_root.name}/course.xml")
        course_xml_file = Path(
            NamedTemporaryFile(delete=False, suffix="_course.xml").name
        )
        course_xml_file.write_bytes(read_tar_member(tf, tar_info_course))
        course_id, _course_number, _run_tag, _org = parse_course_id(
            str(course_xml_file)
        )
        course_xml_file.unlink()
        for member in tf.getmembers():
            if not member.isdir() and member.path.startswith(
                f"{archive_root.name}/video/"
            ):
                xml_data = tf.extractfile(member)
                if not xml_data:
                    continue
                video_data = parse_video_xml(xml_data)
                video_data["course_id"] = course_id
                video_block_details.append(video_data)
    return video_block_details


def process_policy_json(
    archive_path: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    signatory_rows = []
    course_policy_rows = []
    with tarfile.open(archive_path, "r") as tf:
        archive_root = tf.next()
        if archive_root is None:
            msg = "Unable to retrieve the archive root of the course XML."
            raise ValueError(msg)
        tar_info_course = tf.getmember(f"{archive_root.name}/course.xml")
        course_xml_file = Path(
            NamedTemporaryFile(delete=False, suffix="_course.xml").name
        )
        course_xml_file.write_bytes(read_tar_member(tf, tar_info_course))
        course_id, _course_number, run_tag, _org = parse_course_id(str(course_xml_file))
        course_xml_file.unlink()
        for member in tf.getmembers():
            if not member.isdir() and member.path.startswith(
                f"{archive_root.name}/policies/{run_tag}/"
            ):
                json_data = tf.extractfile(member)
                if not json_data:
                    continue

                policy_data = json.load(json_data)

                for policy_key, course_info in policy_data.items():
                    if policy_key.startswith("course/"):
                        course_policy_row = {
                            "course_id": course_id,
                            "advanced_modules": course_info.get("advanced_modules", []),
                            "discussions_settings": course_info.get(
                                "discussions_settings", {}
                            ),
                            "display_coursenumber": course_info.get(
                                "display_coursenumber", ""
                            ),
                            "self_paced": course_info.get("self_paced"),
                            "tabs": course_info.get("tabs", []),
                            "tags": course_info.get("tags", []),
                        }
                        course_policy_rows.append(course_policy_row)

                        certificates = course_info.get("certificates", {}).get(
                            "certificates", []
                        )
                        for cert in certificates:
                            cert_id = cert.get("id")
                            signatories = cert.get("signatories", [])
                            for signatory in signatories:
                                signatory_row = signatory.copy()
                                signatory_row["course_id"] = course_id
                                signatory_row["certificate_id"] = cert_id
                                signatory_rows.append(signatory_row)

    return course_policy_rows, signatory_rows


def parse_course_id(course_xml: str | Path) -> tuple[str, str, str, str]:
    """
    Parse the attributes of the course.xml file in the root directory
    and generate a properly formatted course_id string.

    :param course_xml: The file path to course.xml file

    :return: A list containing the formatted course_id string, course_number,
     the course run_tag, and the org of the course
    """
    with Path(course_xml).open("r") as course:
        tree = ElementTree()
        tree.parse(course)
        course_root = tree.getroot()
        if course_root is None:
            msg = (
                "Unable to locate the root of the XML file. "
                "Please verify that it is properly constructed and not malformed."
            )
            raise ValueError(msg)
        run_tag = str(course_root.attrib.get("url_name", None))
        org = str(course_root.attrib.get("org", None))
        course_number = str(course_root.attrib.get("course", None))
    return f"course-v1:{org}+{course_number}+{run_tag}", course_number, run_tag, org


def parse_video_xml(video_file: IO[bytes]) -> dict[str, Any]:
    tree = ElementTree()
    tree.parse(video_file)
    video_root = tree.getroot()
    if video_root is None:
        msg = (
            "Unable to locate the root of the XML file. "
            "Please verify that it is properly constructed and not malformed."
        )
        raise ValueError(msg)
    video_block_id = video_root.attrib.get("url_name", None)
    edx_video_id = video_root.attrib.get("edx_video_id", None)
    video_asset = video_root.find("video_asset", None)
    duration = video_asset.attrib.get("duration", None) if video_asset else "0.0"

    return {
        "video_block_id": video_block_id,
        "edx_video_id": edx_video_id,
        "duration": duration,
    }


def write_video_json_file(video_data: dict[str, Any], video_data_file: Path):
    with Path(video_data_file).open("w") as video_file:
        video_file.write(json.dumps(video_data))
        video_file.write("\n")


def process_course_xml(archive_path: Path) -> dict[str, Any]:
    """
    Pull course metadata out of course xml files for edx.org courses
    (edx.org dumps). Process the course bundle by
    getting the course_id, finding the metadata file path, calling the
    function to parse the XML, and then return a dictionary with the metadata elements.

    :param archive_path: The path to the tar archive for the course bundle

    :return: A dictionary with the parsed course metadata.
    :rtype: Dict[str, Any]
    """
    with tarfile.open(archive_path, "r") as tf:
        # get course info from the course xml file in the root directory
        archive_root = tf.next()
        if archive_root is None:
            msg = "Unable to retrieve the archive root of the course XML."
            raise ValueError(msg)
        tar_info_course = tf.getmember(f"{archive_root.name}/course.xml")
        course_xml_file = Path(
            NamedTemporaryFile(delete=False, suffix="_course.xml").name
        )
        course_xml_file.write_bytes(read_tar_member(tf, tar_info_course))
        course_id, course_number, run_tag, org = parse_course_id(str(course_xml_file))
        # use the run_tag to find the course metadata file
        tar_info_metadata = tf.getmember(f"{archive_root.name}/course/{run_tag}.xml")
        course_metadata_file = Path(
            NamedTemporaryFile(delete=False, suffix="_metadata.xml").name
        )
        course_metadata_file.write_bytes(read_tar_member(tf, tar_info_metadata))
        course_metadata = parse_course_xml(str(course_metadata_file))
        # add courserun data from the parse_course_id output
        course_metadata["course_id"] = course_id
        course_metadata["course_number"] = course_number
        # courserun_semester is run_tag
        course_metadata["semester"] = run_tag
        course_metadata["institution"] = org
        course_xml_file.unlink()
        course_metadata_file.unlink()
    return course_metadata


def parse_course_xml(metadata_file: str) -> dict[str, Any]:
    """
    Parse the attributes of the metadata XML file in the 'course/course' directory and
    generate a dictionary with all the course metadata attributes.

    :param metadata_file: The file path to metadata XML file. References the run_tag
    from the parse_course_id function ('course/course/{run_tag}.xml').

    :return: A dictionary with all of the course metadata attributes
    :rtype: dict[str, Any]
    """
    with Path(metadata_file).open("r") as metadata:
        tree = ElementTree()
        tree.parse(metadata)
        metadata_root = tree.getroot()
    if not metadata_root:
        msg = (
            "Unable to locate the root of the XML file. "
            "Please verify that it is properly constructed and not malformed."
        )
        raise ValueError(msg)
    enrollment_start = metadata_root.attrib.get("enrollment_start")
    enrollment_end = metadata_root.attrib.get("enrollment_end")
    # Default value as defined in edx-platform code
    # https://github.com/openedx/edx-platform/blob/master/xmodule/course_metadata_utils.py#L17
    start = metadata_root.attrib.get("start")
    end = metadata_root.attrib.get("end")
    # default to empty list
    instructor_info = metadata_root.attrib.get("instructor_info")
    self_paced = bool(metadata_root.attrib.get("self_paced", False))
    title = metadata_root.attrib.get("display_name")
    return {
        "enrollment_start": enrollment_start,
        "enrollment_end": enrollment_end,
        "course_start": start,
        "course_end": end,
        "instructor_info": instructor_info,
        "self_paced": self_paced,
        "title": title,
    }


class CourseXmlBlock(BaseModel):
    """Structured representation of a single block extracted from a course XML archive.

    Uses a sparse schema: well-known fields are typed and named explicitly, while
    all XML attributes are preserved in `xml_attributes` and the full raw XML is
    captured in `raw_xml`. This avoids the need to reprocess archives when new
    fields are discovered downstream.
    """

    course_id: str = Field(
        description="Course ID formatted as course-v1:{org}+{course}+{run}"
    )
    source_system: str = Field(
        description="ETL source system identifier (e.g. 'prod', 'edge', 'mitxonline')"
    )
    block_id: str = Field(
        description="Unique identifier from XML url_name attribute or filename stem"
    )
    block_type: str = Field(
        description="Block type derived from the containing directory name (e.g. chapter, video)"  # noqa: E501
    )
    block_display_name: str = Field(
        default="", description="Display name from the XML display_name attribute"
    )
    xml_attributes: dict[str, str] = Field(
        default_factory=dict, description="Complete set of XML attributes as a dict"
    )
    xml_path: str = Field(description="Path to the XML file within the course archive")
    raw_xml: str = Field(
        description="Full raw XML string of the block element for downstream enrichment"
    )
    retrieved_at: str = Field(
        description="ISO8601 timestamp when the block data was extracted"
    )
    # Video-specific fields
    edx_video_id: str | None = Field(
        default=None, description="For video blocks, the edX video ID"
    )
    duration: str | None = Field(
        default=None, description="For video blocks, duration in seconds"
    )
    # Problem-specific fields
    max_attempts: str | None = Field(
        default=None, description="For problem blocks, maximum number of attempts"
    )
    weight: str | None = Field(
        default=None, description="For problem blocks, the weight/points value"
    )
    markdown: str | None = Field(
        default=None, description="For problem blocks, markdown content if present"
    )


class _HashingReader:
    """Feed a member's bytes to a digest as tarfile streams them past.

    ``tarfile.addfile`` copies from a file object in chunks, so wrapping the
    source here hashes the same bytes on their way out without ever holding a
    whole file -- let alone a whole course -- in memory.
    """

    def __init__(self, source: IO[bytes], digest: Any) -> None:
        self._source = source
        self._digest = digest

    def read(self, size: int = -1) -> bytes:
        chunk = self._source.read(size)
        self._digest.update(chunk)
        return chunk


def _archive_root_name(tf: tarfile.TarFile) -> str:
    """Return the archive's root directory name, or fail if it has none."""
    archive_root = tf.next()
    if archive_root is None:
        msg = "Unable to retrieve the archive root of the course XML."
        raise ValueError(msg)
    return archive_root.name


# The static bundle lands as <course>/<data_version><STATIC_BUNDLE_SUFFIX>, and
# the text assets read its version back from that name.
STATIC_BUNDLE_SUFFIX = ".tar.gz"


class CourseStaticAssetsBundle(BaseModel):
    """Bundle of non-XML static assets extracted from a course archive.

    Encapsulates the written tar archive alongside a content-addressed version
    and a machine-readable manifest. Callers upload `archive_path` and
    `manifest` as separate S3 objects, allowing downstream consumers to check
    the version cheaply without fetching the full archive.

    The archive is written to disk rather than returned as bytes because
    ``static/`` is where the bulk of an export lives -- measured at ~99% of the
    three largest QA archives, up to 1286 MiB in a single course. Holding that
    as a list of byte strings made peak memory a function of course size on a
    run pod that requests 1Gi.
    """

    data_version: str = Field(
        description=(
            "SHA-256 hex digest computed over every collected file's path and "
            "contents, sorted by path. Changes when the content of the static "
            "assets changes and when a file is renamed."
        )
    )
    manifest: dict[str, Any] = Field(
        description=(
            "Manifest ready for JSON serialization. Contains: data_version, "
            "file_count, and files (list of {path, mime_type, size_bytes})."
        )
    )
    archive_path: Path = Field(
        description=(
            "Path to the written .tar.gz of the collected files. The caller owns "
            "this temp file and is responsible for removing it."
        )
    )


def process_course_xml_blocks(  # noqa: C901, PLR0912, PLR0915
    archive_path: Path,
    source_system: str,
) -> tuple[list[CourseXmlBlock], CourseStaticAssetsBundle]:
    """
    Extract block information from course XML archives and collect non-XML assets.

    Processes all XML files in the course archive. All blocks are included regardless
    of type, using a sparse schema: known fields are populated explicitly and the full
    raw XML of every block is preserved for downstream enrichment. This avoids
    reprocessing archives when new fields are needed.

    Non-XML files (e.g. SRT subtitles, HTML content, PDFs) are streamed into a
    tar.gz and returned as a CourseStaticAssetsBundle carrying that archive's path,
    a content-addressed data_version (SHA-256 over every file's path and contents,
    sorted by path, so a rename moves the version too), and a manifest JSON
    describing each file's path, MIME type, and size. The caller owns the written
    archive and is responsible for removing it.

    Structural directories are handled by intent rather than uniformly:

    - ``drafts/`` is skipped entirely. It is the Studio draft workspace, so its
      contents are unpublished (see the comment where it is skipped).
    - ``assets/`` and ``static/`` are never parsed as blocks, but their non-XML
      contents ARE collected. Per the OLX reference, ``static/`` "contains the
      files used in a course, such as images or PDFs"
      (https://docs.openedx.org/en/latest/educators/olx/directory-structure.html),
      which makes it the source of the documents ContentFile text extraction
      consumes. Excluding it left the bundle structurally unable to carry course
      content. ``assets/`` is not in the documented export layout but appears in
      real archives; it is treated the same way on the same reasoning.

    XML inside those two directories is skipped rather than collected: the block
    parser handles real course XML from the block directories, and a document
    extractor has nothing to do with an XML manifest.

    The course block is included like any other, from both of its files:
    course/{run_tag}.xml (block type ``course``) and the root course.xml, which
    points at it and is given block type ``course`` too. MIT Learn loads each of
    them as a ContentFile, and integrations__learn__content_files reads them from
    here.

    :param archive_path: The path to the tar archive for the course bundle
    :param source_system: The ETL source system (e.g. "prod", "edge", "mitxonline")

    :return: A tuple of (list of CourseXmlBlock, CourseStaticAssetsBundle)
    :rtype: tuple[list[CourseXmlBlock], CourseStaticAssetsBundle]
    """
    log = logging.getLogger(__name__)

    blocks: list[CourseXmlBlock] = []
    # (relative_path, size_bytes, sha256 of contents) for every collected file.
    collected: list[tuple[str, int, str]] = []
    retrieved_at = datetime.now(tz=UTC).isoformat()

    # The bundle is written as the source archive is walked, rather than
    # collected in memory and written afterwards. Two reasons: ``static/`` is
    # ~99% of a real export (up to 1286 MiB in a single QA course, against a
    # 1Gi pod request), and a second pass would have to seek backwards through
    # the gzip stream, which costs a full re-decompression per member.
    assets_archive_path = Path(
        NamedTemporaryFile(delete=False, suffix="_static_assets.tar.gz").name
    )

    try:
        with (
            tarfile.open(archive_path, "r") as tf,
            tarfile.open(assets_archive_path, "w:gz") as assets_tar,
        ):
            # Get course info from the course xml file in the root directory
            archive_root_name = _archive_root_name(tf)

            try:
                tar_info_course = tf.getmember(f"{archive_root_name}/course.xml")
            except KeyError as err:
                msg = f"course.xml not found in archive root '{archive_root_name}'."
                raise ValueError(msg) from err
            course_xml_file = Path(
                NamedTemporaryFile(delete=False, suffix="_course.xml").name
            )
            course_xml_file.write_bytes(read_tar_member(tf, tar_info_course))
            course_id, _course_number, _run_tag, _org = parse_course_id(
                str(course_xml_file)
            )
            course_xml_file.unlink()

            for member in tf.getmembers():
                if member.isdir():
                    continue

                path_parts = member.path.split("/")
                if len(path_parts) < 2:  # noqa: PLR2004
                    continue

                block_type = path_parts[1]
                if member.path == f"{archive_root_name}/course.xml":
                    block_type = "course"

                # drafts/ is the Studio draft workspace, unpublished by definition.
                # It is skipped outright, neither parsed as blocks nor collected as
                # files: no platform consumer reads draft content, extracting it
                # costs as much as published content, and keeping it risks
                # unreviewed material leaking into anything built on this. If
                # authoring analytics ever needs drafts, mark them the way the
                # content-file path does (LearnerVisibility.DRAFT in
                # dg_projects/openedx/openedx/assets/content_file_exclusions.py)
                # instead of mixing them in.
                if block_type == "drafts":
                    continue

                # assets/ and static/ are file storage, not block types. Their NON-XML
                # payload is the course's actual content files -- the OLX reference
                # describes static/ as holding "the files used in a course, such as
                # images or PDFs" -- which is exactly what ContentFile extraction
                # consumes. So they fall through to the collection branch rather than
                # being excluded from it.
                is_file_storage = block_type in {"assets", "static"}

                if not member.path.endswith(".xml"):
                    # Stream the member straight into the bundle, hashing its bytes
                    # on the way past, so peak memory is one chunk regardless of
                    # course size. Strip archive root prefix for a clean relative
                    # path.
                    file_data = tf.extractfile(member)
                    if file_data:
                        relative_path = "/".join(path_parts[1:])
                        content_digest = hashlib.sha256()
                        info = tarfile.TarInfo(name=relative_path)
                        info.size = member.size
                        assets_tar.addfile(
                            info, _HashingReader(file_data, content_digest)
                        )
                        collected.append(
                            (relative_path, member.size, content_digest.hexdigest())
                        )
                    continue

                # XML under file storage is not a course block -- the block
                # directories carry those -- and is not a document to extract either.
                if is_file_storage:
                    continue

                xml_data = tf.extractfile(member)
                if not xml_data:
                    continue

                try:
                    xml_bytes = xml_data.read()
                    tree = ElementTree()
                    tree.parse(io.BytesIO(xml_bytes))
                    root = tree.getroot()

                    if root is None:
                        continue

                    block_id = root.attrib.get("url_name") or Path(member.path).stem
                    raw_xml = tostring(root, encoding="unicode")

                    block = CourseXmlBlock(
                        course_id=course_id,
                        source_system=source_system,
                        block_id=block_id,
                        block_type=block_type,
                        block_display_name=root.attrib.get("display_name", ""),
                        xml_attributes=dict(root.attrib),
                        xml_path=member.path,
                        raw_xml=raw_xml,
                        retrieved_at=retrieved_at,
                    )

                    if block_type == "video":
                        block.edx_video_id = root.attrib.get("edx_video_id")
                        video_asset = root.find("video_asset")
                        if video_asset is not None:
                            block.duration = video_asset.attrib.get("duration", "0.0")
                    elif block_type == "problem":
                        block.max_attempts = root.attrib.get("max_attempts")
                        block.weight = root.attrib.get("weight")
                        block.markdown = root.attrib.get("markdown")

                    blocks.append(block)

                except Exception:  # noqa: BLE001
                    log.warning("Skipping malformed XML file: %s", member.path)
                    continue

    except Exception:
        # The caller only learns the path on a successful return, so an
        # abandoned archive would otherwise be left behind with no owner.
        assets_archive_path.unlink(missing_ok=True)
        raise

    # The version is a digest of per-file digests, combined in path order, so it
    # is a property of the collected content rather than of the order the source
    # archive happened to store it in. Paths are length-prefixed so a path and
    # the digest that follows it cannot run together -- without it, renaming
    # static/a.pdf to static/b.pdf could leave the version unchanged, the S3
    # object key reused, and every downstream data_version_changed() check
    # blind to the update.
    hasher = hashlib.sha256()
    manifest_files: list[dict[str, Any]] = []
    for relative_path, size_bytes, content_hexdigest in sorted(collected):
        path_bytes = relative_path.encode("utf-8")
        hasher.update(str(len(path_bytes)).encode("ascii"))
        hasher.update(b":")
        hasher.update(path_bytes)
        hasher.update(content_hexdigest.encode("ascii"))

        mime_type, _ = mimetypes.guess_type(relative_path)
        manifest_files.append(
            {
                "path": relative_path,
                "mime_type": mime_type or "application/octet-stream",
                "size_bytes": size_bytes,
            }
        )

    data_version = hasher.hexdigest()
    manifest: dict[str, Any] = {
        "data_version": data_version,
        "file_count": len(manifest_files),
        "files": manifest_files,
    }
    bundle = CourseStaticAssetsBundle(
        data_version=data_version,
        manifest=manifest,
        archive_path=assets_archive_path,
    )

    return blocks, bundle

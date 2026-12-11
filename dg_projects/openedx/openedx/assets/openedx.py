# - Query the openedx api to get course structures and course blocks data
# - Model the different asset objects according to their type

import hashlib
import json
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Literal, NamedTuple
from urllib.parse import urlparse

import httpx2 as httpx
import jsonlines
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    AssetOut,
    DataVersion,
    DataVersionsByPartition,
    MetadataValue,
    OpExecutionContext,
    Output,
    PartitionsDefinition,
    SourceAsset,
    asset,
    multi_asset,
    observable_source_asset,
)
from ol_orchestrate.lib.automation_policies import upstream_or_code_changes
from ol_orchestrate.lib.constants import DAGSTER_ENV
from ol_orchestrate.lib.failures import (
    TRANSIENT_HTTP_ERRORS,
    permanent_failure,
    retry_transient_errors,
)
from ol_orchestrate.lib.http_errors import http_failure
from ol_orchestrate.lib.openedx import (
    STATIC_BUNDLE_SUFFIX,
    CourseExportOutcome,
    classify_course_export_state,
    course_export_task_id,
    process_course_xml,
    process_course_xml_blocks,
    process_video_xml,
    un_nest_course_structure,
)
from ol_orchestrate.lib.utils import flatten_nested_dict
from upath import UPath

HTTP_SUCCESS = 200
HTTP_NOT_FOUND = 404
COURSE_EXPORT_GET_TASKS_STATUS_TIMEOUT = timedelta(minutes=60)

COURSEWARE_ASSET_KEY = AssetKey(["openedx", "courseware"])

CoursewareVersionSource = Literal["course_outline", "content_versions"]

# Which deployments read their courseware versions from the course export
# plugin's versions endpoint (ol-openedx-course-export 0.4.0+), per environment.
# Everything else stays on the learning_sequences outline sweep, whose version
# only moves on publish. It is keyed by environment because a deployment's
# Studios do not upgrade together: xpro QA runs verawood with 0.4.0, while xpro
# production stays on ulmo without the plugin release for now.
#
# Opting a deployment in changes how its data version is built, so its first
# sweep afterwards re-exports every partition once. Do it only after the plugin
# has finished rolling out to that Studio: before 0.4.0, a POST to the versions
# path is handled as an export of every course in it. The sweep probes first and
# refuses to send anything if the endpoint is missing, but a rollout still in
# progress can put the probe and the batches on different pods.
#
# dev talks to the QA Studios.
CONTENT_VERSION_DEPLOYMENTS: dict[str, frozenset[str]] = {
    "dev": frozenset({"mitx", "mitxonline", "xpro"}),
    "ci": frozenset({"mitx", "mitxonline", "xpro"}),
    "qa": frozenset({"mitx", "mitxonline", "xpro"}),
    "production": frozenset({"mitx", "mitxonline"}),
}


def courseware_version_source(
    deployment: str, env: str = DAGSTER_ENV
) -> CoursewareVersionSource:
    """Pick where a deployment's courseware versions come from in ``env``."""
    if deployment in CONTENT_VERSION_DEPLOYMENTS.get(env, frozenset()):
        return "content_versions"
    return "course_outline"


# 16 workers measured at ~53 outline fetches/sec against mitxonline with no
# throttling. ceiling: raise only with fresh numbers from the authenticated
# endpoint, which is slower than the anonymous one used to measure.
OUTLINE_FETCH_WORKERS = 16

# Course ids per request to the course export plugin's versions endpoint, which
# refuses more than 200. Every value it returns is an index lookup or aggregate,
# so a full batch costs Studio a few hundred light queries, not a course walk.
VERSIONS_BATCH_SIZE = 200
# Batches in flight at once. ~6,000 course runs across the deployments is ~30
# batches a sweep; four at a time finishes well inside the sweep budget without
# stacking load on Studio.
VERSIONS_FETCH_WORKERS = 4


class OutlineFetchError(Exception):
    """An outline fetch failed in a way that counts against the sweep's tally.

    A course that has vanished from the LMS (404) is deliberately not one of
    these: there is nothing left to export, so it is not a symptom of trouble.
    """


def outline_published_version(
    fetch_outline: Callable[[], dict[str, str]],
) -> str | None:
    """Return the published version from a course outline, or None on a 404.

    The learning_sequences API answers 404 for a course the LMS has no outline
    for, whether the course is gone or was never published. Either way there
    is nothing to export. Both the outline sweep and ``course_xml`` read the
    outline through this, so they agree on what a 404 means.

    :param fetch_outline: Calls the outline endpoint for one course.
    :returns: The outline's ``published_version``, or None when it 404s.
    :rtype: str | None
    :raises httpx.HTTPStatusError: For any other error status.
    """
    try:
        return fetch_outline()["published_version"]
    except httpx.HTTPStatusError as error:
        if error.response.status_code == HTTP_NOT_FOUND:
            return None
        raise


def published_version_of(
    future: "Future[dict[str, str]]", course_run_id: str, log: logging.Logger
) -> str | None:
    """Resolve one outline fetch into a published version.

    Returns None when the LMS has no outline for the course, and raises
    OutlineFetchError when the fetch failed for any other reason.
    """
    try:
        published_version = outline_published_version(future.result)
    except Exception as error:
        log.exception("Failed to fetch the course outline for %s", course_run_id)
        raise OutlineFetchError from error
    if published_version is None:
        log.info("Course outline not found for key %s", course_run_id)
    return published_version


def courseware_data_version(facts: Mapping[str, Any]) -> str:
    """Fold what an export of a course would reflect into one data version.

    The published version alone moves only when modulestore content is
    published. Uploaded files and VAL transcripts never move it, though every
    export carries both, so a version built from it alone let course_xml keep
    serving an archive that no longer matched the course. Each part stays
    readable -- ``{published}/{files}/{transcripts}`` -- so a changed version
    shows which of the three moved.
    """

    def digest(part: Any) -> str:
        encoded = json.dumps(part, sort_keys=True).encode()
        return hashlib.sha256(encoded).hexdigest()[:12]

    return "/".join(
        (
            facts["published_version"],
            digest(facts["static_assets"]),
            digest(facts["transcripts"]),
        )
    )


class CoursewareSweep(NamedTuple):
    """What one pass over a deployment's courses produced.

    ``unswept`` is the tail the pass never reached -- empty unless a deadline
    cut it short. Its callers use it to decide where the next pass starts, so
    that a budget that always expires in the same place cannot starve the
    courses that sit past it. ``failures`` counts courses, not requests, so it
    stays comparable with ``versions``.
    """

    versions: dict[str, str]
    failures: int
    unswept: list[str]


def _drain(
    futures: Mapping["Future[Any]", list[str]],
    deadline: datetime | None,
    handle: Callable[["Future[Any]", list[str]], None],
) -> tuple[bool, list[str]]:
    """Hand each finished request to ``handle`` until done or out of time.

    Each future carries the course runs it covers: one for an outline fetch, a
    batch for a versions request. Returns whether the deadline cut the pass
    short, and the course runs whose requests never finished.
    """
    timeout = (
        None
        if deadline is None
        else max(0.0, (deadline - datetime.now(tz=UTC)).total_seconds())
    )
    timed_out = False
    # Not future.done(): a request can finish after the timeout fires without
    # as_completed ever yielding it, and nothing would have recorded its result.
    handled: set[Future[Any]] = set()
    try:
        for future in as_completed(futures, timeout=timeout):
            handle(future, futures[future])
            handled.add(future)
    except TimeoutError:
        timed_out = True
    unswept = [
        course_run_id
        for future, course_run_ids in futures.items()
        if future not in handled
        for course_run_id in course_run_ids
    ]
    return timed_out, unswept


def _sweep_course_outlines(
    client: Any,
    course_run_ids: Sequence[str],
    log: logging.Logger,
    deadline: datetime | None,
) -> CoursewareSweep:
    """Read each course run's published version from its outline, one each."""
    versions: dict[str, str] = {}
    failures = 0

    def handle(future: "Future[dict[str, str]]", course_runs: list[str]) -> None:
        nonlocal failures
        [course_run_id] = course_runs
        try:
            published_version = published_version_of(future, course_run_id, log)
        except OutlineFetchError:
            failures += 1
            return
        # A partition left out of the mapping emits no observation at all, so
        # its last known version stands. That is what we want for a course that
        # has vanished from the LMS: there is nothing to export, and inventing a
        # version would look like a change.
        if published_version is not None:
            versions[course_run_id] = published_version

    executor = ThreadPoolExecutor(max_workers=OUTLINE_FETCH_WORKERS)
    try:
        futures = {
            executor.submit(client.get_course_outline, course_run_id): [course_run_id]
            for course_run_id in course_run_ids
        }
        timed_out, unswept = _drain(futures, deadline, handle)
    finally:
        # wait=False so a blocked worker cannot hold the caller past the
        # deadline it just set; cancel_futures so the ones still queued do not
        # go on issuing requests against an LMS that is already struggling.
        executor.shutdown(wait=False, cancel_futures=True)
    if timed_out:
        log.warning(
            "Course outline sweep ran out of time with %s of %s course runs "
            "unswept; the next pass resumes from them.",
            len(unswept),
            len(course_run_ids),
        )
    return CoursewareSweep(versions=versions, failures=failures, unswept=unswept)


def _sweep_content_versions(
    client: Any,
    course_run_ids: Sequence[str],
    log: logging.Logger,
    deadline: datetime | None,
) -> CoursewareSweep:
    """Read each course run's content version from Studio, a batch at a time.

    A batch that fails reports none of its courses, rather than any of them
    being given a partial version, which would read as a change and ask for an
    export.
    """
    # Checked before any request that could have an effect. On a Studio still
    # running a course export plugin without the versions endpoint, the batch
    # POST below would queue an export of every course in the batch.
    if course_run_ids and not client.course_content_versions_available():
        msg = (
            "Studio does not serve /api/courses/v0/export/versions/; deploy "
            "ol-openedx-course-export 0.4.0 or later before sweeping."
        )
        raise RuntimeError(msg)
    versions: dict[str, str] = {}
    failures = 0

    def handle(future: "Future[dict[str, Any]]", batch: list[str]) -> None:
        nonlocal failures
        # Parsed inside the try as well: a 200 with a body we cannot read is as
        # much a failed batch as a 500, not a reason to lose every other
        # batch's versions by failing the whole sweep.
        try:
            response = future.result()
            missing = response["missing"]
            batch_versions = {
                course_run_id: courseware_data_version(facts)
                for course_run_id, facts in response["versions"].items()
            }
        except Exception:
            log.exception(
                "Failed to fetch content versions for %s course runs starting at %s",
                len(batch),
                batch[0],
            )
            failures += len(batch)
            return
        # A course the instance no longer has is left out of the mapping, so it
        # emits no observation and its last known version stands: there is
        # nothing to export, and inventing a version would look like a change.
        if missing:
            log.info(
                "No course found for %s course runs, e.g. %s",
                len(missing),
                missing[0],
            )
        versions.update(batch_versions)

    batches = [
        list(course_run_ids[start : start + VERSIONS_BATCH_SIZE])
        for start in range(0, len(course_run_ids), VERSIONS_BATCH_SIZE)
    ]
    executor = ThreadPoolExecutor(max_workers=VERSIONS_FETCH_WORKERS)
    try:
        futures = {
            executor.submit(client.get_course_content_versions, batch): batch
            for batch in batches
        }
        timed_out, unswept = _drain(futures, deadline, handle)
    finally:
        # See _sweep_course_outlines: never let a blocked worker outlive the
        # deadline, and stop queued requests against a struggling Studio.
        executor.shutdown(wait=False, cancel_futures=True)
    if timed_out:
        log.warning(
            "Course content version sweep ran out of time with %s of %s course "
            "runs unswept; the next pass resumes from them.",
            len(unswept),
            len(course_run_ids),
        )
    return CoursewareSweep(versions=versions, failures=failures, unswept=unswept)


def sweep_course_versions(
    client: Any,
    course_run_ids: Sequence[str],
    log: logging.Logger,
    *,
    source: CoursewareVersionSource,
    deadline: datetime | None = None,
) -> CoursewareSweep:
    """Fetch the version of every course run from ``source``, concurrently.

    ``deadline`` bounds the wall clock the fetch phase may spend. Without one
    the sweep runs to completion, which is what a run wants; a sensor passes one
    because an unbounded sweep that outlives its tick emits *nothing* and saves
    no progress -- the failure that left courses un-exported from May to August.

    Stopping early is safe in a way that stopping late is not: a course left out
    of ``versions`` emits no observation, so its last known version stands and
    the next pass picks it up. Reporting a version we did not actually read, or
    reporting nothing at all because the tick was killed, are the two outcomes
    worth avoiding.
    """
    if source == "content_versions":
        return _sweep_content_versions(client, course_run_ids, log, deadline)
    return _sweep_course_outlines(client, course_run_ids, log, deadline)


def build_courseware_source_asset(
    deployment: str, partitions_def: PartitionsDefinition
) -> SourceAsset:
    """Build the observable source asset for one deployment's live courseware.

    Courseware lives in the LMS, not in our warehouse, so it is a source asset
    rather than something we materialize. Observing it is what gives the rest
    of the graph a reason to run: every downstream carries
    ``upstream_or_code_changes()``, whose ``data_version_changed()`` term only
    fires against an *observable source* asset - an AssetObservation reported
    against a materializable asset does not drive it at all, and a
    never-materialized materializable upstream trips ``any_deps_missing()`` and
    blocks the downstream outright.

    Built per deployment by a factory, with the key and partitions passed
    straight to the decorator, because the ``late_bind_partition_to_asset`` /
    ``add_prefix_to_asset_keys`` helpers are written against AssetsDefinition
    and have no SourceAsset equivalent.

    Deliberately carries no ``automation_condition``. An AutomationCondition is
    evaluated per *partition*, so an hourly cron on a 3,500-partition asset asks
    for 3,500 observation runs an hour -- and because the observe function
    sweeps the whole deployment regardless of which partition its run was
    requested for, each of those runs re-fetched every course. That is O(N^2)
    against the LMS and it saturated the run queue to the point where no export
    ran at all. ``courseware_observation_sensor`` does the sweep once per tick
    and reports the versions directly, with no run in between.

    The asset stays *observable* even though nothing auto-observes it: the
    data-version comparison that suppresses a re-export when a course has not
    changed is only reached for observable assets, and a materializable
    upstream with no materialization would trip ``any_deps_missing()`` and block
    every downstream outright.
    """

    @observable_source_asset(
        key=AssetKey([deployment, *COURSEWARE_ASSET_KEY.path]),
        partitions_def=partitions_def,
        description="An instance of courseware running in an Open edX environment.",
        group_name="openedx",
        required_resource_keys={"openedx"},
    )
    def courseware(context: OpExecutionContext) -> DataVersionsByPartition:
        """Report the version of every registered course run.

        Kept so the asset is observable and so a whole deployment can still be
        swept on demand from the UI. Routine observation comes from
        ``courseware_observation_sensor`` instead -- see the factory docstring.
        """
        partition_keys = partitions_def.get_partition_keys(
            dynamic_partitions_store=context.instance
        )
        sweep = sweep_course_versions(
            context.resources.openedx.client,
            partition_keys,
            context.log,
            source=courseware_version_source(deployment),
        )
        context.log.info(
            "Observed %s of %s %s course runs, %s failed",
            len(sweep.versions),
            len(partition_keys),
            deployment,
            sweep.failures,
        )
        # A sweep where every lookup failed is a bad token or a 500-ing LMS, not
        # a deployment with nothing to say. Reporting it as a clean observation
        # would leave every downstream quiet, hourly, forever.
        if partition_keys and sweep.failures == len(partition_keys):
            msg = (
                f"Courseware version sweep failed for all {sweep.failures} "
                f"{deployment} courses"
            )
            raise RuntimeError(msg)
        return DataVersionsByPartition(
            {
                course_run_id: DataVersion(version)
                for course_run_id, version in sweep.versions.items()
            }
        )

    return courseware


@multi_asset(
    group_name="openedx",
    deps=[COURSEWARE_ASSET_KEY],
    outs={
        "course_blocks": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=(
                "A json file containing the hierarchical representation"
                "of the course structure information with course blocks."
            ),
            io_manager_key="s3file_io_manager",
            key=AssetKey(("openedx", "processed_data", "course_blocks")),
            is_required=False,
        ),
        "course_structure": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=("A json file with the course structure information."),
            io_manager_key="s3file_io_manager",
            key=AssetKey(("openedx", "processed_data", "course_structure")),
            is_required=False,
        ),
    },
    required_resource_keys={"openedx"},
)
def course_structure(context: AssetExecutionContext):
    with retry_transient_errors():
        course_id = context.partition_key
        course_status = context.resources.openedx.client.check_course_status(course_id)
        context.log.info("Course status for %s: %s", course_id, course_status)
        # if the course is found, trigger the XML export
        if course_status == HTTP_SUCCESS:
            course_structure_document = (
                context.resources.openedx.client.get_course_structure_document(
                    course_id
                )
            )
            data_version = hashlib.sha256(
                json.dumps(course_structure_document).encode("utf-8")
            ).hexdigest()
            structures_file = Path(f"course_structures_{data_version}.json")
            blocks_file = Path(f"course_blocks_{data_version}.json")
            data_retrieval_timestamp = datetime.now(tz=UTC).isoformat()
            with (
                jsonlines.open(structures_file, mode="w") as structures,
                jsonlines.open(blocks_file, mode="w") as blocks,
            ):
                table_row = {
                    "content_hash": hashlib.sha256(
                        json.dumps(course_structure_document).encode("utf-8")
                    ).hexdigest(),
                    "course_id": context.partition_key,
                    "course_structure": course_structure_document,
                    "course_structure_flattened": flatten_nested_dict(
                        course_structure_document, "__"
                    ),
                    "retrieved_at": data_retrieval_timestamp,
                }
                structures.write(table_row)
                for block in un_nest_course_structure(
                    course_id, course_structure_document, data_retrieval_timestamp
                ):
                    blocks.write(block)
            structure_object_key = f"{'/'.join(context.asset_key_for_output('course_structure').path)}/{course_id}/{data_version}.json"  # noqa: E501
            blocks_object_key = f"{'/'.join(context.asset_key_for_output('course_blocks').path)}/{course_id}/{data_version}.json"  # noqa: E501
            yield Output(
                (structures_file, structure_object_key),
                output_name="course_structure",
                data_version=DataVersion(data_version),
                metadata={"course_id": course_id, "object_key": structure_object_key},
            )
            yield Output(
                (blocks_file, blocks_object_key),
                output_name="course_blocks",
                data_version=DataVersion(data_version),
                metadata={
                    "course_id": course_id,
                    "object_key": blocks_object_key,
                },
            )
        # if the course is not found, refer to the last successful materialization
        elif course_status == HTTP_NOT_FOUND:
            context.log.info("Course %s not found in the Open edX platform.", course_id)
        # if the course status query results in some other error, raise an exception
        else:
            err_msg = (
                f"Unexpected course status: {course_status} for course: {course_id}"
            )
            context.log.exception(err_msg)
            raise ValueError(err_msg)


def _poll_export_status(
    context: AssetExecutionContext, course_id: str, task_id: str
) -> dict[str, str]:
    """Ask Studio for an export's status, treating a dropped request as no news.

    A dropped poll is not raised. Raising would reach ``retry_transient_errors``,
    which reruns ``course_xml`` from the top and starts a second Studio export
    of a course that is still exporting. The returned status has no ``state``,
    which ``classify_course_export_state`` counts as still pending, so the
    caller polls again and its export timeout still bounds the wait.

    :param context: The ``course_xml`` execution context.
    :param course_id: The course being exported.
    :param task_id: Studio's export task id.
    :returns: Studio's status response, or one whose ``details`` names the
        transport error.
    :rtype: dict[str, str]
    """
    try:
        return context.resources.openedx.client.check_course_export_status(
            course_id, task_id
        )
    except TRANSIENT_HTTP_ERRORS as error:
        context.log.warning(
            "Polling the export of %s failed; trying again on the next poll",
            course_id,
            exc_info=True,
        )
        return {"details": f"status request failed: {type(error).__name__}"}


def _exportable_version(context: Any, course_key: str) -> str | None:
    """Return the course's published version, or None when there is nothing to export.

    A course the courses API does not know, and one it knows but whose outline
    the learning_sequences API does not have, both have nothing to export.
    QA's end-to-end test course, course-v1:E2E+E2EMXILEOTYW1+e2e, is the
    second kind, and raising on its 404 outline failed that partition's runs.
    Either way the last export, if there is one, stands.

    :param context: The ``course_xml`` execution context.
    :param course_key: The course being exported.
    :returns: The published version from the course outline, or None.
    :rtype: str | None
    :raises ValueError: When the courses API answers with any other error status.
    """
    client = context.resources.openedx.client
    course_status = client.check_course_status(course_key)
    if course_status in {None, HTTP_NOT_FOUND}:
        context.log.info("Course %s not found in the Open edX platform.", course_key)
        return None
    if course_status != HTTP_SUCCESS:
        err_msg = f"Unexpected course status: {course_status} for course: {course_key}"
        raise ValueError(err_msg)
    published_version = outline_published_version(
        lambda: client.get_course_outline(course_key)
    )
    if published_version is None:
        context.log.info(
            "Course %s has no published outline, so there is nothing to export.",
            course_key,
        )
    return published_version


@asset(
    automation_condition=upstream_or_code_changes(),
    description=(
        "An importable artifact representing the contents of an Open edX course."
    ),
    group_name="openedx",
    deps=[COURSEWARE_ASSET_KEY],
    io_manager_key="s3file_io_manager",
    key=AssetKey(["openedx", "raw_data", "course_xml"]),
    required_resource_keys={"openedx", "s3"},
    output_required=False,
    # Exports are slow (they poll Studio for minutes) and arrive in bursts: a
    # republished term, or a fresh deployment where every course is new, asks
    # for all of them at once, which without a limit of its own fills the
    # global run slots and queues every unrelated pipeline behind it.
    #
    # Naming the pool here only makes that limit *settable*; it does not impose
    # one. Until a slot limit is configured for `openedx_course_export` on the
    # instance (Deployment -> Concurrency), these runs are still unbounded.
    pool="openedx_course_export",
)
def course_xml(context: AssetExecutionContext):
    with retry_transient_errors():
        course_key = context.partition_key
        # Read before the export is triggered so the version recorded below is the
        # one this archive reflects, not one published while it ran.
        published_version = _exportable_version(context, course_key)
        if published_version is not None:
            exported_courses = context.resources.openedx.client.export_courses(
                course_ids=[course_key],
            )
            context.log.debug(
                "Initiated export of course %s: %s", course_key, exported_courses
            )
            successful_exports: set[str] = set()
            failed_exports: set[str] = set()
            # Keyed by course id, so a failure or a timeout can say what Studio
            # last reported instead of just that something went wrong.
            last_seen_status: dict[str, str] = {}
            # Only ever one course is requested, so the poll set is built from that
            # course rather than from whatever the response happens to contain.
            # Reading upload_task_ids directly meant a course Studio declined to
            # queue produced an empty mapping: the loop ran zero times, nothing was
            # recorded as failed, and execution fell through to a bare KeyError on
            # upload_urls further down.
            tasks = {course_key: course_export_task_id(course_key, exported_courses)}
            start_time = datetime.now(tz=UTC)
            while len(successful_exports.union(failed_exports)) < len(tasks):
                if (
                    datetime.now(tz=UTC) - start_time
                    > COURSE_EXPORT_GET_TASKS_STATUS_TIMEOUT
                ):
                    # Which course timed out and what Studio last said are logged
                    # rather than interpolated into the message: Sentry titles the
                    # event from the message, so a course key in there gives every
                    # timeout a different title. The course key is already on the
                    # event as the dagster_partition tag.
                    context.log.error(
                        "Course export timed out for %s after %s. Last status "
                        "reported by Studio: %s",
                        course_key,
                        COURSE_EXPORT_GET_TASKS_STATUS_TIMEOUT,
                        last_seen_status or "none",
                    )
                    err_msg = (
                        "Course export timed out waiting for Studio after "
                        f"{COURSE_EXPORT_GET_TASKS_STATUS_TIMEOUT}."
                    )
                    raise TimeoutError(err_msg)
                time.sleep(timedelta(seconds=20).seconds)
                for course_id, task_id in tasks.items():
                    task_status = _poll_export_status(context, course_id, task_id)
                    state = task_status.get("state")
                    details = task_status.get("details")
                    last_seen_status[course_id] = (
                        f"{state}{f' ({details})' if details else ''}"
                    )
                    outcome = classify_course_export_state(state)
                    if outcome is CourseExportOutcome.SUCCEEDED:
                        successful_exports.add(course_id)
                    elif outcome is CourseExportOutcome.FAILED:
                        failed_exports.add(course_id)
                    elif details:
                        context.log.info(
                            "Details of export task for course %s (task %s): %s",
                            course_id,
                            task_id,
                            details,
                        )
            if failed_exports:
                reported = {
                    course: last_seen_status.get(course)
                    for course in sorted(failed_exports)
                }
                # Studio reporting Failed is a terminal answer about this version of
                # the course, not a hiccup -- re-asking returns the same thing until
                # the course itself changes. Raised as a bare Exception it was never
                # classified at all, so run_retries and the automation condition both
                # kept re-running it: 2,587 events on DAGSTER-6.
                # The course key stays out of the message and in the metadata
                # below, so every occurrence of this defect carries the same Sentry
                # title instead of one title per course.
                errmsg = (
                    "Studio could not export the course XML, and reported a "
                    "terminal failure state. Rerunning will not change that; the "
                    "course itself has to be fixed or republished."
                )
                raise permanent_failure(
                    errmsg,
                    metadata={
                        "course_key": str(course_key),
                        "studio_status": MetadataValue.json(reported),
                    },
                )
            s3_location = exported_courses["upload_urls"][course_key]
            context.log.debug(
                "Attempting to download the course XML from %s", s3_location
            )
            s3_path = urlparse(s3_location)
            course_file = Path(f"{course_key}.xml.tar.gz")
            context.resources.s3.download_file(
                Bucket=s3_path.hostname.split(".")[0],
                Key=s3_path.path.lstrip("/"),
                Filename=course_file,
            )
            data_version = hashlib.file_digest(
                course_file.open("rb"), "sha256"
            ).hexdigest()
            target_path = f"{'/'.join(context.asset_key.path)}/{context.partition_key}/{data_version}.xml.tar.gz"  # noqa: E501
            yield Output(
                (course_file, target_path),
                data_version=DataVersion(data_version),
                metadata={
                    "course_id": course_key,
                    "object_key": target_path,
                    "courseware_published_version": published_version,
                },
            )


@multi_asset(
    group_name="openedx",
    ins={"course_xml": AssetIn(key=AssetKey(("openedx", "raw_data", "course_xml")))},
    outs={
        "course_metadata": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=(
                "Metadata about the course run that is extracted from the XML export."
            ),
            io_manager_key="s3file_io_manager",
            key=AssetKey(("openedx", "processed_data", "course_metadata")),
        ),
        "course_video": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=(
                "Details about the video elements in the course that are extracted "
                "from the XML export."
            ),
            io_manager_key="s3file_io_manager",
            key=AssetKey(("openedx", "processed_data", "course_video")),
        ),
        "course_xml_blocks": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=(
                "Comprehensive block-level data extracted from course XML archives, "
                "including chapters, sequentials, verticals, and content components"
            ),
            io_manager_key="s3file_io_manager",
            key=AssetKey(("openedx", "processed_data", "course_xml_blocks")),
        ),
        "course_static_assets": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=(
                "Non-XML files extracted from the course archive (e.g. SRT subtitles, "
                "HTML content, PDFs), bundled as a tar archive for downstream use."
            ),
            io_manager_key="s3file_io_manager",
            key=AssetKey(("openedx", "processed_data", "course_static_assets")),
        ),
        "course_static_assets_manifest": AssetOut(
            automation_condition=upstream_or_code_changes(),
            description=(
                "Manifest JSON listing every non-XML static file in the course archive "
                "(path, MIME type, size). Versioned by a content hash so downstream "
                "consumers can detect changes without fetching the full archive."
            ),
            io_manager_key="s3file_io_manager",
            key=AssetKey(
                ("openedx", "processed_data", "course_static_assets_manifest")
            ),
        ),
    },
    required_resource_keys={"openedx"},
)
def extract_courserun_details(context: AssetExecutionContext, course_xml: UPath):
    temp_files: list[Path] = []
    try:
        # Download the remote file to the current working directory
        course_xml_path = Path(
            NamedTemporaryFile(delete=False, suffix=".xml.tar.gz").name
        )
        temp_files.append(course_xml_path)
        context.log.info(
            "Attempting to download course XML from %s to %s",
            course_xml,
            course_xml_path,
        )
        course_xml.fs.get_file(str(course_xml), str(course_xml_path))
        data_version = hashlib.file_digest(
            course_xml_path.open("rb"), "sha256"
        ).hexdigest()

        # Process the course metadata
        course_metadata = process_course_xml(course_xml_path)
        course_metadata_file = Path(
            NamedTemporaryFile(delete=False, suffix="_metadata.json").name
        )
        temp_files.append(course_metadata_file)
        course_metadata_file.write_text(json.dumps(course_metadata))
        course_metadata_object_key = f"{'/'.join(context.asset_key_for_output('course_metadata').path)}/{context.partition_key}/{data_version}.json"  # noqa: E501
        yield Output(
            (course_metadata_file, course_metadata_object_key),
            output_name="course_metadata",
            data_version=DataVersion(data_version),
            metadata={
                "course_id": context.partition_key,
                "object_key": course_metadata_object_key,
            },
        )

        # Process the course video details
        video_details = process_video_xml(course_xml_path)
        course_video_file = Path(
            NamedTemporaryFile(delete=False, suffix="_video.jsonl").name
        )
        temp_files.append(course_video_file)
        jsonlines.open(course_video_file, "w").write_all(video_details)
        course_video_object_key = f"{'/'.join(context.asset_key_for_output('course_video').path)}/{context.partition_key}/{data_version}.json"  # noqa: E501
        yield Output(
            (course_video_file, course_video_object_key),
            output_name="course_video",
            data_version=DataVersion(data_version),
            metadata={
                "course_id": context.partition_key,
                "object_key": course_video_object_key,
            },
        )

        # Process comprehensive XML block data and collect non-XML assets
        source_system = context.resources.openedx.deployment
        xml_blocks, static_bundle = process_course_xml_blocks(
            course_xml_path, source_system
        )
        # Materialize non-XML static assets to S3. process_course_xml_blocks has
        # already streamed them into a single tar archive per course; the
        # data_version is a content hash of the static files themselves, so it
        # only changes when the assets actually change. It goes before the
        # blocks, which name it: blocks that land without their bundle would
        # name a version no text asset can read.
        static_assets_file = static_bundle.archive_path
        temp_files.append(static_assets_file)
        course_static_assets_object_key = f"{'/'.join(context.asset_key_for_output('course_static_assets').path)}/{source_system}/{context.partition_key}/{static_bundle.data_version}{STATIC_BUNDLE_SUFFIX}"  # noqa: E501
        yield Output(
            (static_assets_file, course_static_assets_object_key),
            output_name="course_static_assets",
            data_version=DataVersion(static_bundle.data_version),
            metadata={
                "course_id": context.partition_key,
                "object_key": course_static_assets_object_key,
                "asset_count": static_bundle.manifest["file_count"],
            },
        )

        course_xml_blocks_file = Path(
            NamedTemporaryFile(delete=False, suffix="_xml_blocks.jsonl").name
        )
        temp_files.append(course_xml_blocks_file)
        with jsonlines.open(course_xml_blocks_file, "w") as writer:
            # The text assets stamp the bundle version they read, so staging can
            # tell their snapshots from an older export's.
            writer.write_all(
                {
                    **block.model_dump(),
                    "static_assets_version": static_bundle.data_version,
                }
                for block in xml_blocks
            )
        course_xml_blocks_object_key = f"{'/'.join(context.asset_key_for_output('course_xml_blocks').path)}/{source_system}/{context.partition_key}/{data_version}.json"  # noqa: E501
        yield Output(
            (course_xml_blocks_file, course_xml_blocks_object_key),
            output_name="course_xml_blocks",
            data_version=DataVersion(data_version),
            metadata={
                "course_id": context.partition_key,
                "object_key": course_xml_blocks_object_key,
                "block_count": len(xml_blocks),
            },
        )

        # Materialize the manifest as a separate lightweight JSON object so downstream
        # consumers can inspect available files and check the version without fetching
        # the full archive. The key uses a fixed name (manifest.json) so it is always
        # overwritten with the latest and cheaply readable without knowing the version.
        static_manifest_file = Path(
            NamedTemporaryFile(delete=False, suffix="_static_manifest.json").name
        )
        temp_files.append(static_manifest_file)
        static_manifest_file.write_text(json.dumps(static_bundle.manifest, indent=2))
        course_static_assets_manifest_object_key = f"{'/'.join(context.asset_key_for_output('course_static_assets_manifest').path)}/{source_system}/{context.partition_key}/manifest.json"  # noqa: E501
        yield Output(
            (static_manifest_file, course_static_assets_manifest_object_key),
            output_name="course_static_assets_manifest",
            data_version=DataVersion(static_bundle.data_version),
            metadata={
                "course_id": context.partition_key,
                "object_key": course_static_assets_manifest_object_key,
                "asset_count": static_bundle.manifest["file_count"],
            },
        )
    finally:
        for temp_file in temp_files:
            temp_file.unlink(missing_ok=True)


@asset(
    code_version="openedx_course_export_webhook_v1",
    key=AssetKey(["openedx", "course_content_webhook"]),
    group_name="course_content_metadata",
    description="Notify Learn API via webhook after Open edX course export.",
    automation_condition=upstream_or_code_changes(),
    ins={
        "course_xml": AssetIn(key=AssetKey(["openedx", "raw_data", "course_xml"])),
    },
    required_resource_keys={"openedx", "learn_api"},
    output_required=False,
)
def openedx_course_content_webhook(
    context: AssetExecutionContext, course_xml: UPath | None
):
    """Send webhook notification to Learn API after Open edX course XML export.

    Sends a notification for xpro, mitxonline, and edxorg deployments.
    Skips notification for mitx deployment.
    """
    course_id = context.partition_key
    source = context.resources.openedx.deployment

    # Skip webhook for mitx deployment
    if source == "mitx":
        context.log.info(
            "Skipping webhook notification for mitx deployment (course_id=%s)",
            course_id,
        )
        return None

    # Build the content path from the course_xml UPath
    # Path format: {source}/openedx/raw_data/course_xml/{course_id}/{hash}.xml.tar.gz
    content_path = str(course_xml).split("://", 1)[-1]  # Remove s3:// prefix if present
    # Extract just the relative path portion
    if "/" in content_path:
        # Path is like: bucket/prefix/openedx/raw_data/course_xml/...
        # We want: {source}/openedx/raw_data/course_xml/...
        parts = content_path.split("/")
        try:
            openedx_idx = parts.index(source)
            content_path = "/".join(parts[openedx_idx:])
        except ValueError:
            # If 'openedx' not found, use the full path
            pass

    data = {
        "course_id": course_id,
        "course_readable_id": course_id,
        "content_path": content_path,
        "source": source,
    }

    context.log.info(
        "Sending webhook notification to Learn API for course_id=%s and data=%s",
        course_id,
        data,
    )

    try:
        response = context.resources.learn_api.client.notify_course_export(data)
        context.log.info(
            "Learn API webhook notification succeeded for course_id=%s, response=%s",
            course_id,
            response,
        )
        return Output(
            value={"course_id": course_id},
            metadata={
                "status": "success",
                "course_id": course_id,
                "source": source,
                "response": response,
            },
        )

    except httpx.HTTPStatusError as error:
        context.log.exception(
            "Learn API webhook notification failed for course_id=%s with status "
            "code %s",
            course_id,
            error.response.status_code,
        )
        raise http_failure(
            error,
            "Learn API webhook notification failed",
            metadata={"course_id": course_id, "source": source},
        ) from error

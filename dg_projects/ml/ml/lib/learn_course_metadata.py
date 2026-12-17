"""MIT Learn's course-metadata document, rendered from the platform's catalog.

Learn embeds a document per learning resource into its content-file collection: its
LearningResourceMetadataDisplaySerializer renders the resource's catalog fields as a
dict keyed by each field's label, and render_chunks() splits it with
RecursiveJsonSplitter. This ports the parts of mit-learn that decide the dict's
values from what Learn stores: the serializer's display rules
(learning_resources/serializers.py, LearningResourceMetadataDisplaySerializer), the
run Learn calls best and copies prices from (LearningResource.best_run and
loaders.load_run_dependent_values) and the free flag (LearningResourceSerializer.
get_free). The integrations__learn__resource_metadata models give what Learn stores.

Learn copies its best run's prices onto the resource when it loads it, so its
document keeps the prices of the run that was best then. This picks the best run when
it renders, from the runs as they are now.
"""

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import isodate

COURSE = "course"
PROGRAM = "program"
ANYTIME = "anytime"
IN_PERSON_DELIVERY = frozenset({"in_person", "hybrid"})
DURATION_RESOURCE_TYPES = frozenset({"video", "podcast_episode"})
PROGRAM_COURSES = "PROGRAM_COURSES"
PROGRAM_PROGRAMS = "PROGRAM_PROGRAMS"
CHILD_COURSE_MAX_DEPTH = 2
CENTS = Decimal("0.01")

DELIVERY_NAMES = {
    "online": "Online",
    "hybrid": "Hybrid",
    "in_person": "In person",
    "offline": "Offline",
}
LEVEL_NAMES = {
    "undergraduate": "Undergraduate",
    "graduate": "Graduate",
    "high_school": "High School",
    "noncredit": "Non-Credit",
    "advanced": "Advanced",
    "intermediate": "Intermediate",
    "introductory": "Introductory",
}
CERTIFICATION_NAMES = {
    "micromasters": "MicroMasters Credential",
    "professional": "Professional Certificate",
    "completion": "Certificate of Completion",
    "none": "No Certificate",
}


@dataclass(frozen=True)
class Run:
    """A published, non-variant run as Learn stores it.

    :param prices: the run's price amounts, ascending, empty when Learn's loader
        empties them (an archived run, or a resource without a certificate)
    :param currency: the currency of every price
    :param delivery: delivery codes, in Learn's stored order
    :param instructors: instructor full names, in the run's instructor order
    :param levels: level codes
    :param languages: language codes, empty for a run in English
    """

    start_date: datetime | None = None
    end_date: datetime | None = None
    enrollment_start: datetime | None = None
    enrollment_end: datetime | None = None
    semester: str | None = None
    year: int | None = None
    location: str = ""
    duration: str = ""
    availability: str | None = None
    prices: tuple[Decimal, ...] = ()
    currency: str = "USD"
    delivery: tuple[str, ...] = ()
    instructors: tuple[str, ...] = ()
    levels: tuple[str, ...] = ()
    languages: tuple[str, ...] = ()


@dataclass(frozen=True)
class ChildSummary:
    """A program's child as build_resource_summary_dict gives it.

    :param children: for a child program, its own children, for the recursion
    """

    title: str
    readable_id: str
    description: str
    resource_type: str
    topics: tuple[str, ...]
    relation_type: str = PROGRAM_COURSES
    children: tuple["ChildSummary", ...] = ()


@dataclass(frozen=True)
class Resource:
    """A published learning resource as Learn stores it.

    :param description: the description as Learn stores it, already cleaned
    :param topics: topic names, sorted by name as Learn orders topics
    :param departments: department names, each with " (<school>)" when it has one
    :param duration: an ISO 8601 duration, read for videos and podcast episodes
    :param runs: the published, non-variant runs, in Learn's published_runs order
        (start date, enrollment start, then run id)
    :param prices: the resource's own prices, used when it has no runs
    """

    resource_type: str
    title: str
    description: str
    full_description: str | None = None
    url: str | None = None
    professional: bool = False
    certification: bool = False
    certification_type: str = "none"
    availability: str | None = None
    delivery: tuple[str, ...] = ("online",)
    location: str = ""
    offered_by: str | None = None
    platform: str | None = None
    departments: tuple[str, ...] = ()
    topics: tuple[str, ...] = ()
    duration: str | None = None
    runs: tuple[Run, ...] = ()
    prices: tuple[Decimal, ...] = ()
    currency: str = "USD"
    children: tuple[ChildSummary, ...] = ()
    course_count: int = 0
    program_count: int = 0


@dataclass(frozen=True)
class _Pricing:
    """The resource-level values Learn copies from its best run."""

    prices: tuple[Decimal, ...]
    currency: str
    availability: str | None
    location: str


@dataclass
class _Display:
    """The serialized values the display rules read."""

    resource: Resource
    pricing: _Pricing
    free: bool
    runs: list[Run] = field(default_factory=list)


def _prefer_english(runs: Sequence[Run]) -> list[Run]:
    """Learn's _prefer_english_runs: English runs, or every run when none is."""
    return [run for run in runs if not run.languages or "en" in run.languages] or list(
        runs
    )


def best_run(runs: Sequence[Run], now: datetime) -> Run | None:
    """Learn's LearningResource.best_run over published, non-variant runs.

    :param runs: the resource's published, non-variant runs
    :param now: the time to judge enrollment against
    :returns: the open run that starts first, else the next to start, else the
        latest to have started, else the first; None without runs
    :rtype: Run | None
    """
    if not runs:
        return None
    enrollable = [
        run
        for run in runs
        if (
            (run.enrollment_start and run.enrollment_start <= now)
            or (not run.enrollment_start and run.start_date and run.start_date <= now)
        )
        and (
            (run.enrollment_end and run.enrollment_end > now)
            or (not run.enrollment_end and run.end_date and run.end_date > now)
        )
    ]
    if enrollable:
        return min(
            _prefer_english(enrollable),
            key=lambda run: (run.start_date or now, run.end_date or now),
        )
    upcoming = [run for run in runs if run.start_date and run.start_date >= now]
    if upcoming:
        return min(_prefer_english(upcoming), key=lambda run: run.start_date or now)
    dated = [run for run in runs if run.start_date]
    if dated:
        return max(_prefer_english(dated), key=lambda run: run.start_date or now)
    return _prefer_english(runs)[0]


def _pricing(resource: Resource, now: datetime) -> _Pricing:
    """Learn's load_run_dependent_values, for the values the document shows."""
    run = best_run(resource.runs, now)
    if run is None:
        return _Pricing(
            prices=resource.prices,
            currency=resource.currency,
            availability=resource.availability,
            location=resource.location,
        )
    return _Pricing(
        prices=run.prices if resource.certification and run.prices else (),
        currency=run.currency,
        availability=run.availability,
        location=run.location,
    )


def _is_free(resource: Resource, pricing: _Pricing) -> bool:
    """Learn's LearningResourceSerializer.get_free."""
    if resource.resource_type not in {COURSE, PROGRAM}:
        return True
    return not resource.professional and (
        Decimal("0.00") in pricing.prices or not pricing.prices
    )


def _money(amount: Decimal) -> str:
    """Format a price as DRF serializes a two-place DecimalField."""
    return str(amount.quantize(CENTS))


def _all_runs_are_identical(display: _Display) -> bool:
    has_in_person = bool(IN_PERSON_DELIVERY & set(display.resource.delivery))
    distinct_prices = {
        tuple((run.currency, _money(amount)) for amount in run.prices)
        for run in display.runs
    }
    distinct_delivery = {code for run in display.runs for code in run.delivery}
    distinct_locations = {run.location for run in display.runs if run.location}
    if len(distinct_prices) > 1 or len(distinct_delivery) != 1:
        return False
    return not (
        (has_in_person and len(distinct_locations) != 1)
        or (not has_in_person and len(distinct_locations) > 0)
    )


def _show_start_anytime(display: _Display) -> bool:
    return (
        display.resource.resource_type in {COURSE, PROGRAM}
        and display.pricing.availability == ANYTIME
    )


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _format_run_date(run: Run, *, as_taught_in: bool) -> str | None:
    start = _utc(run.start_date)
    if as_taught_in:
        if run.semester:
            semester = run.semester.capitalize()
            if run.year:
                return f"{semester} {run.year}"
            if start:
                # Learn appends the serialized start date, an ISO 8601 string
                return f"{semester} {start.isoformat().replace('+00:00', 'Z')}"
        if start:
            return start.strftime("%B, %Y")
    if start:
        return start.strftime("%B %d, %Y")
    return None


def _dates_for_runs(display: _Display) -> list[str]:
    anytime = _show_start_anytime(display)
    latest = datetime.max.replace(tzinfo=UTC)
    ordered = sorted(display.runs, key=lambda run: _utc(run.start_date) or latest)
    return [
        formatted
        for run in ordered
        if (formatted := _format_run_date(run, as_taught_in=anytime))
    ]


def _should_show_format(display: _Display) -> bool:
    return (
        display.resource.resource_type in {COURSE, PROGRAM}
        and _all_runs_are_identical(display)
        and len(display.resource.delivery) > 0
    )


def _price(display: _Display) -> str | None:
    if not _all_runs_are_identical(display):
        return None
    if not display.free and display.pricing.prices:
        return f"${_money(display.pricing.prices[0])}"
    return "Free"


def _extra_price_info(display: _Display) -> str | None:
    if not _all_runs_are_identical(display):
        return None
    prices = display.pricing.prices
    if (
        display.free
        and display.resource.certification_type == "completion"
        and len(prices) > 1
    ):
        return f"Earn a certificate: ${_money(prices[1])}"
    return None


def _certification(display: _Display) -> str | None:
    code = display.resource.certification_type
    if not display.free:
        return CERTIFICATION_NAMES[code]
    if code == "none":
        return CERTIFICATION_NAMES["none"]
    return None


def _instructors(display: _Display) -> list[str] | None:
    names = {name for run in display.runs for name in run.instructors}
    return sorted(names) or None


def _runs(display: _Display) -> list[dict[str, Any]] | None:
    if _all_runs_are_identical(display):
        return None
    runs = [
        {
            "start_date": start.strftime("%B %d, %Y")
            if (start := _utc(run.start_date))
            else "",
            "location": run.location or "Online",
            "instructors": [name for name in run.instructors if name],
            "duration": run.duration,
            "format": [DELIVERY_NAMES[code] for code in run.delivery],
            "price": f"${_money(run.prices[0])}" if run.prices else None,
        }
        for run in display.runs
    ]
    return runs or None


def _languages(display: _Display) -> list[str] | None:
    languages = {language for run in display.runs for language in run.languages}
    if languages and any(not run.languages for run in display.runs):
        languages.add("en")
    return sorted(languages) or None


def _levels(display: _Display) -> list[str] | None:
    levels = {LEVEL_NAMES[code] for run in display.runs for code in run.levels}
    return sorted(levels) or None


def _child_courses(
    children: Sequence[ChildSummary],
    max_depth: int = CHILD_COURSE_MAX_DEPTH,
    visited: set[str] | None = None,
    parent_program: str | None = None,
) -> list[dict[str, Any]]:
    """Learn's _collect_courses_from_children."""
    if max_depth <= 0:
        return []
    visited = set() if visited is None else visited
    unseen = [child for child in children if child.readable_id not in visited]
    if not unseen:
        return []
    visited.update(child.readable_id for child in unseen)
    courses: list[dict[str, Any]] = []
    for child in unseen:
        entry: dict[str, Any] = {
            "title": child.title,
            "readable_id": child.readable_id,
            "description": child.description or "",
            "resource_type": child.resource_type,
            "topics": list(child.topics),
        }
        if parent_program:
            entry["parent_program"] = parent_program
        courses.append(entry)
        if child.resource_type == PROGRAM and child.relation_type == PROGRAM_PROGRAMS:
            courses.extend(
                _child_courses(child.children, max_depth - 1, visited, child.title)
            )
    return courses


def _starts(display: _Display) -> str | list[str] | None:
    if _show_start_anytime(display):
        return "Anytime"
    dates = _dates_for_runs(display)
    if dates and _all_runs_are_identical(display):
        return dates
    return None


def _as_taught_in(display: _Display) -> list[str] | None:
    dates = _dates_for_runs(display)
    if dates and _show_start_anytime(display):
        return dates
    return None


def _location(display: _Display) -> str | None:
    if _should_show_format(display) and IN_PERSON_DELIVERY & set(
        display.resource.delivery
    ):
        return display.pricing.location
    return None


def _duration(resource: Resource) -> str | None:
    if resource.resource_type in DURATION_RESOURCE_TYPES and resource.duration:
        return str(isodate.parse_duration(resource.duration))
    return None


def render_document(resource: Resource, now: datetime) -> dict[str, Any]:
    """Learn's LearningResourceMetadataDisplaySerializer.render_document().

    :param resource: the resource as Learn stores it
    :param now: the time to pick the best run at
    :returns: the document, keyed by each field's label in Learn's field order,
        without the fields whose value is None
    :rtype: dict[str, Any]
    """
    pricing = _pricing(resource, now)
    display = _Display(
        resource=resource,
        pricing=pricing,
        free=_is_free(resource, pricing),
        runs=list(resource.runs),
    )
    is_program = resource.resource_type == PROGRAM
    child_courses = _child_courses(resource.children) if is_program else []
    fields: list[tuple[str, Any]] = [
        ("Title", resource.title),
        ("Description", resource.description),
        ("Full Description", resource.full_description),
        ("Website", resource.url),
        ("Free", display.free),
        ("Topics", list(resource.topics)),
        ("Price", _price(display)),
        ("Extra Price Information", _extra_price_info(display)),
        ("Certificate", _certification(display)),
        ("Instructors", _instructors(display)),
        ("Runs/Sessions", _runs(display)),
        ("Offered By", resource.offered_by),
        ("Languages", _languages(display)),
        ("Levels", _levels(display)),
        ("Departments", list(resource.departments) or None),
        ("Platform", resource.platform),
        ("Number of Courses", resource.course_count if is_program else None),
        ("Number of Programs", resource.program_count if is_program else None),
        (
            "Child courses and programs included in this learning resource",
            child_courses or None,
        ),
        ("Location", _location(display)),
        ("Starts", _starts(display)),
        (
            "Format",
            [DELIVERY_NAMES[code] for code in resource.delivery]
            if _should_show_format(display)
            else None,
        ),
        ("As Taught In", _as_taught_in(display)),
        ("Duration", _duration(resource)),
    ]
    return {label: value for label, value in fields if value is not None}


def document_heading(resource_type: str) -> str:
    """Return the heading Learn puts on each chunk of a resource's document."""
    return f"# Information about this {resource_type}:"


def document_text(resource: Resource, document: dict[str, Any]) -> str:
    """Return the json document the json_markdown chunker splits."""
    return json.dumps(
        {"heading": document_heading(resource.resource_type), "fields": document}
    )


def document_checksum(document: dict[str, Any]) -> str:
    """Learn's checksum of a document: the md5 of its Python repr.

    :param document: a document from render_document()
    :returns: the hex digest Learn stores as the points' checksum
    :rtype: str
    """
    return hashlib.md5(str(document).encode(), usedforsecurity=False).hexdigest()

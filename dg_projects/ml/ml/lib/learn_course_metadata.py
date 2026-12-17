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
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from urllib.parse import urljoin

import html2text
import isodate
import nh3
from ol_orchestrate.lib.learn_html import learn_clean_data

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

    :param description: the description as Learn stores it, already cleaned; None
        where Learn keeps none, which the document leaves out
    :param topics: topic names, sorted by name as Learn orders topics
    :param departments: department names, each with " (<school>)" when it has one
    :param duration: an ISO 8601 duration, read for videos and podcast episodes
    :param runs: the published, non-variant runs, in Learn's published_runs order
        (start date, enrollment start, then run id)
    :param prices: the resource's own prices, used when it has no runs
    """

    resource_type: str
    title: str
    description: str | None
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


# ---------------------------------------------------------------- loader state
# Learn orders topics and departments by name in Postgres's en_US collation,
# which compares letters and digits first, ignoring case and punctuation.
NON_ALPHANUMERIC_RE = re.compile(r"[^0-9a-z]")

YOUTUBE_KEYWORD_COLON_LINE_RE = re.compile(
    r"^(Instructor|Course|View the complete course|License|YouTube Playlist|"
    r"Chapters|Watch this video in Chinese|MIT Open Learning|Instructors|"
    r"Key moments|Speakers):",
    re.MULTILINE | re.IGNORECASE,
)
YOUTUBE_TIMESTAMP_LINE_RE = re.compile(r"^\d+:\d+(?::\d+)?\s", re.MULTILINE)
YOUTUBE_MIT_COURSE_TITLE_RE = re.compile(
    r"^MIT\s+[\dA-Za-z]+\.[\dA-Za-z]+\S*\s.+\d{4}\s*$", re.MULTILINE
)
YOUTUBE_OCW_BOILERPLATE = (
    "We encourage constructive comments and discussion on OCW's YouTube and "
    "other social media channels. Personal attacks, hate speech, trolling, and "
    "inappropriate comments are not allowed and may be removed."
)
MARKDOWN_IMAGE_RE = re.compile(r"!\[([^\]]*)\]\([^)]*\)")
# MITx Online's API gives a page's rich-text description as its paragraphs' text,
# one per line, which is what Learn stores; the warehouse has the HTML.
PARAGRAPH_BREAK_RE = re.compile(r"</p>\s*(?=<p[\s>])")

# django.utils.dateparse's duration formats, which Learn's iso8601_duration reads
STANDARD_DURATION_RE = re.compile(
    r"^"
    r"(?:(?P<days>-?\d+) (days?, )?)?"
    r"(?P<sign>-?)"
    r"((?:(?P<hours>\d+):)(?=\d+:\d+))?"
    r"(?:(?P<minutes>\d+):)?"
    r"(?P<seconds>\d+)"
    r"(?:[.,](?P<microseconds>\d{1,6})\d{0,6})?"
    r"$"
)
ISO8601_DURATION_RE = re.compile(
    r"^(?P<sign>[-+]?)"
    r"P"
    r"(?:(?P<weeks>\d+([.,]\d+)?)W)?"
    r"(?:(?P<days>\d+([.,]\d+)?)D)?"
    r"(?:T"
    r"(?:(?P<hours>\d+([.,]\d+)?)H)?"
    r"(?:(?P<minutes>\d+([.,]\d+)?)M)?"
    r"(?:(?P<seconds>\d+([.,]\d+)?)S)?"
    r")?"
    r"$"
)
POSTGRES_INTERVAL_RE = re.compile(
    r"^"
    r"(?:(?P<days>-?\d+) (days? ?))?"
    r"(?:(?P<sign>[-+])?"
    r"(?P<hours>\d+):"
    r"(?P<minutes>\d\d):"
    r"(?P<seconds>\d\d)"
    r"(?:\.(?P<microseconds>\d{1,6}))?"
    r")?$"
)
SECONDS_PER_HOUR = 3600
SECONDS_PER_MINUTE = 60


def collation_key(name: str) -> tuple[str, str]:
    """Sort key approximating Learn's Postgres ordering of names."""
    return NON_ALPHANUMERIC_RE.sub("", name.lower()), name


def clean_youtube_description(description: str) -> str:
    """Learn's clean_youtube_description: drop YouTube boilerplate lines."""
    if not description:
        return ""
    description = description.replace(YOUTUBE_OCW_BOILERPLATE, "")
    cleaned = [
        line
        for line in description.split("\n")
        if not YOUTUBE_KEYWORD_COLON_LINE_RE.match(line)
        and not YOUTUBE_TIMESTAMP_LINE_RE.match(line)
        and not YOUTUBE_MIT_COURSE_TITLE_RE.match(line)
        and "https://" not in line
        and "http://" not in line
    ]
    return re.sub(r"(\s*\n){3,}", "\n\n", "\n".join(cleaned).strip())


def learn_description(description: str | None, rule: str) -> str | None:
    """Clean a description as Learn's loader for its source does.

    :param description: the description as the source gives it
    :param rule: the resource model's description_rule
    :rtype: str | None
    :raises ValueError: for a rule this does not know
    """
    if rule == "strip_tags":
        if not description:
            return ""
        paragraphs = PARAGRAPH_BREAK_RE.sub("</p>\n", description)
        return learn_clean_data(nh3.clean(paragraphs, tags=set()))
    if rule == "clean":
        return learn_clean_data(description)
    if rule == "clean_with_links":
        # Learn cleans only a description it has, and keeps a missing one
        return learn_clean_data(description, links=True) if description else description
    if rule == "youtube":
        # Learn keeps no description for a video without one: QA Learn's
        # display_info has null for every such video
        return clean_youtube_description(learn_clean_data(description)) or None
    if rule == "none":
        return description
    msg = f"unknown description rule {rule}"
    raise ValueError(msg)


def _html_to_markdown(html: str) -> str:
    formatter = html2text.HTML2Text()
    formatter.body_width = 0
    return formatter.handle(html)


def mitx_full_description(
    about: str | None,
    what_you_learn: str | None,
    prerequisites: str | None,
    faqs_json: str | None,
) -> str | None:
    """Learn's parse_full_description of a MITx Online product page.

    :param faqs_json: the page's FAQs, a JSON array of question and answer
    :returns: the page's sections as markdown, None when it has none
    :rtype: str | None
    """
    sections = (
        ("About", about),
        ("What you'll learn", what_you_learn),
        ("Prerequisites", prerequisites),
    )
    faqs = "".join(
        f"<h3>{learn_clean_data(faq['question'])}</h3>"
        f"{learn_clean_data(faq.get('answer'))}"
        for faq in json.loads(faqs_json or "[]")
        if faq.get("question")
    )
    html = "".join(
        f"<h2>{heading}</h2>{learn_clean_data(body)}"
        for heading, body in sections
        if body
    )
    if faqs:
        html += f"<h2>Frequently asked questions</h2>{faqs}"
    if not html:
        return None
    return MARKDOWN_IMAGE_RE.sub(lambda m: m.group(1), _html_to_markdown(html)).strip()


def _parse_duration(value: str) -> timedelta | None:
    """django.utils.dateparse.parse_duration."""
    match = (
        STANDARD_DURATION_RE.match(value)
        or ISO8601_DURATION_RE.match(value)
        or POSTGRES_INTERVAL_RE.match(value)
    )
    if not match:
        return None
    parts = match.groupdict()
    sign = -1 if parts.pop("sign", "+") == "-" else 1
    if parts.get("microseconds"):
        parts["microseconds"] = parts["microseconds"].ljust(6, "0")
    values = {
        name: float(part.replace(",", "."))
        for name, part in parts.items()
        if part is not None and name in TIMEDELTA_FIELDS
    }
    days = timedelta(values.pop("days", 0.0) or 0.0)
    if match.re == ISO8601_DURATION_RE:
        days *= sign
    return days + sign * timedelta(**values)


TIMEDELTA_FIELDS = frozenset(
    {"weeks", "days", "hours", "minutes", "seconds", "microseconds"}
)


def iso8601_duration(raw: str | None) -> str | None:
    """Learn's iso8601_duration: a duration string as ISO 8601, e.g. PT1H2M3S."""
    if not raw:
        return None
    delta = _parse_duration(raw)
    if delta is None:
        return None
    hours, remainder = divmod(delta.total_seconds(), SECONDS_PER_HOUR)
    minutes, seconds = divmod(remainder, SECONDS_PER_MINUTE)
    if hours or minutes or seconds:
        return (
            "PT"
            + (f"{int(hours)}H" if hours else "")
            + (f"{int(minutes)}M" if minutes else "")
            + (f"{int(seconds)}S" if seconds else "")
        )
    return "PT0S"


def ocw_instructor_names(instructors_json: str | None) -> tuple[str, ...]:
    """Name OCW instructors as Learn's parse_instructors and load_instructors do.

    :param instructors_json: the course's instructors as OCW publishes them
    :rtype: tuple[str, ...]
    """
    names = []
    for person in json.loads(instructors_json or "[]"):
        first_name = person.get("given_name", person.get("first_name"))
        last_name = person.get("family_name", person.get("last_name"))
        full_name = person.get("title")
        parts = " ".join(
            part
            for part in (
                person.get("first_name"),
                person.get("middle_initial"),
                person.get("last_name"),
            )
            if part
        )
        salutation = person.get("salutation")
        if salutation:
            if full_name and not full_name.startswith(salutation):
                full_name = f"{salutation.strip()} {full_name}"
            elif last_name:
                full_name = f"{salutation.strip()} {parts}"
        elif not full_name:
            full_name = parts
        name = (full_name or f"{first_name or ''} {last_name or ''}").strip()
        if name:
            names.append(name)
    return tuple(names)


def _timestamp(value: str | None) -> datetime | None:
    return _utc(datetime.fromisoformat(value)) if value else None


def _run(row: Mapping[str, Any]) -> Run:
    instructors = (
        ocw_instructor_names(row["ocw_instructors"])
        if row["ocw_instructors"] is not None
        # Learn links an instructor to a run once, at its first position
        else tuple(
            dict.fromkeys(
                name.strip() for name in row["instructors"] or [] if name.strip()
            )
        )
    )
    return Run(
        start_date=_timestamp(row["start_date"]),
        end_date=_timestamp(row["end_date"]),
        enrollment_start=_timestamp(row["enrollment_start"]),
        enrollment_end=_timestamp(row["enrollment_end"]),
        semester=row["semester"],
        year=row["year"],
        location=row["location"] or "",
        duration=row["duration"] or "",
        availability=row["availability"],
        prices=tuple(sorted({Decimal(price) for price in row["prices"] or []})),
        currency=row["currency"],
        delivery=tuple(row["delivery"] or ()),
        instructors=instructors,
        levels=tuple(row["levels"] or ()),
        languages=tuple(row["languages"] or ()),
    )


def _published_run_order(row: Mapping[str, Any]) -> tuple[Any, ...]:
    """Learn's published_runs order: start date, enrollment start, then run.

    Postgres sorts nulls last; the run id stands in for Learn's row id.
    """
    start = _timestamp(row["start_date"])
    enrollment_start = _timestamp(row["enrollment_start"])
    return (
        start is None,
        start or NOW_PLACEHOLDER,
        enrollment_start is None,
        enrollment_start or NOW_PLACEHOLDER,
        row["run_id"],
    )


NOW_PLACEHOLDER = datetime.min.replace(tzinfo=UTC)


ResourceKey = tuple[str, str, str]


def resource_key(row: Mapping[str, Any]) -> ResourceKey:
    """Return a resource's platform, readable id and type."""
    return row["platform_code"], row["readable_id"], row["resource_type"]


def build_resources(
    resources: Sequence[Mapping[str, Any]],
    runs: Sequence[Mapping[str, Any]],
    children: Sequence[Mapping[str, Any]],
    learn_base_url: str,
) -> dict[ResourceKey, Resource]:
    """Build each resource as Learn stores it from the resource-metadata models.

    :param resources: rows of integrations__learn__resource_metadata
    :param runs: rows of integrations__learn__resource_metadata_runs
    :param children: rows of integrations__learn__resource_metadata_program_children
    :param learn_base_url: Learn's frontend URL, for MITx Online's product pages
    :rtype: dict[ResourceKey, Resource]
    """
    runs_by_resource: dict[ResourceKey, list[Mapping[str, Any]]] = {}
    for row in runs:
        runs_by_resource.setdefault(resource_key(row), []).append(row)
    children_by_program: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for row in sorted(children, key=lambda child: child["position"]):
        children_by_program.setdefault(
            (row["platform_code"], row["readable_id"]), []
        ).append(row)
    rows = {resource_key(row): row for row in resources}
    descriptions = {
        key: learn_description(row["description"], row["description_rule"])
        for key, row in rows.items()
    }

    def summary(
        platform_code: str, child: Mapping[str, Any], depth: int
    ) -> ChildSummary:
        key = (platform_code, child["child_readable_id"], child["child_resource_type"])
        row = rows[key]
        grandchildren = (
            children_by_program.get((platform_code, row["readable_id"]), [])
            if depth > 0 and child["relation_type"] == PROGRAM_PROGRAMS
            else []
        )
        return ChildSummary(
            title=row["title"],
            readable_id=row["readable_id"],
            description=descriptions[key] or "",
            resource_type=row["resource_type"],
            topics=tuple(sorted(row["topics"] or [], key=collation_key)),
            relation_type=child["relation_type"],
            children=tuple(
                summary(platform_code, grandchild, depth - 1)
                for grandchild in grandchildren
            ),
        )

    built = {}
    for key, row in rows.items():
        program_children = (
            children_by_program.get(key[:2], []) if key[2] == PROGRAM else []
        )
        full_description = (
            mitx_full_description(
                row["page_about"],
                row["page_what_you_learn"],
                row["page_prerequisites"],
                row["page_faqs"],
            )
            if row["has_catalog_page"]
            else row["full_description"]
        )
        built[key] = Resource(
            resource_type=row["resource_type"],
            title=row["title"],
            description=descriptions[key],
            full_description=full_description,
            url=urljoin(learn_base_url, row["learn_path"])
            if row["learn_path"]
            else row["url"],
            professional=row["professional"],
            certification=row["certification"],
            certification_type=row["certification_type"],
            availability=row["availability"],
            delivery=tuple(row["delivery"] or ()),
            location=row["location"] or "",
            offered_by=row["offered_by_name"],
            platform=row["platform_name"],
            departments=tuple(sorted(row["departments"] or [], key=collation_key)),
            topics=tuple(sorted(row["topics"] or [], key=collation_key)),
            duration=iso8601_duration(row["duration"])
            if row["resource_type"] == "podcast_episode"
            else row["duration"],
            runs=tuple(
                _run(run)
                for run in sorted(
                    runs_by_resource.get(key, []), key=_published_run_order
                )
            ),
            children=tuple(
                summary(key[0], child, CHILD_COURSE_MAX_DEPTH - 1)
                for child in program_children
            ),
            course_count=sum(
                child["relation_type"] == PROGRAM_COURSES for child in program_children
            ),
            program_count=sum(
                child["relation_type"] == PROGRAM_PROGRAMS for child in program_children
            ),
        )
    return built

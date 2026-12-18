"""Each case mirrors a resource as Learn's display_info API rendered it."""

import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal

from ml.lib.learn_course_metadata import (
    PROGRAM_PROGRAMS,
    ChildSummary,
    Resource,
    Run,
    best_run,
    build_resources,
    document_checksum,
    iso8601_duration,
    learn_description,
    mitx_full_description,
    ocw_instructor_names,
    render_document,
)

NOW = datetime(2026, 12, 17, tzinfo=UTC)


def _at(year: int, month: int, day: int) -> datetime:
    return datetime(year, month, day, tzinfo=UTC)


def test_in_person_course_shows_its_location_price_and_start() -> None:
    resource = Resource(
        resource_type="course",
        title="Crisis Management & Business Resiliency",
        description="",
        url="https://professional.mit.edu/course-catalog/crisis-management",
        professional=True,
        certification=True,
        certification_type="professional",
        delivery=("in_person",),
        location="On Campus",
        offered_by="MIT Professional Education",
        platform="MIT Professional Education",
        runs=(
            Run(
                start_date=_at(2027, 7, 19),
                location="On Campus",
                prices=(Decimal(4200),),
                delivery=("in_person",),
                instructors=("Sandra Galletti", "Dick Larson"),
            ),
        ),
    )
    document = render_document(resource, NOW)
    assert document["Free"] is False
    assert document["Price"] == "$4200.00"
    assert document["Certificate"] == "Professional Certificate"
    assert document["Instructors"] == ["Dick Larson", "Sandra Galletti"]
    assert document["Location"] == "On Campus"
    assert document["Starts"] == ["July 19, 2027"]
    assert document["Format"] == ["In person"]
    assert "Runs/Sessions" not in document


def test_free_course_with_a_paid_certificate() -> None:
    resource = Resource(
        resource_type="course",
        title="Microeconomics",
        description="Use economic models.",
        certification=True,
        certification_type="completion",
        runs=(
            Run(
                start_date=_at(2027, 1, 19),
                enrollment_start=_at(2026, 11, 1),
                end_date=_at(2027, 5, 1),
                prices=(Decimal(0), Decimal(250)),
                delivery=("online",),
                instructors=("Jonathan Gruber",),
            ),
        ),
        departments=("Economics (School of Humanities, Arts, and Social Sciences)",),
    )
    document = render_document(resource, NOW)
    assert document["Free"] is True
    assert document["Price"] == "Free"
    assert document["Extra Price Information"] == "Earn a certificate: $250.00"
    assert "Certificate" not in document
    assert document["Starts"] == ["January 19, 2027"]
    assert document["Departments"] == [
        "Economics (School of Humanities, Arts, and Social Sciences)"
    ]


def test_anytime_course_is_taught_in_its_semester() -> None:
    resource = Resource(
        resource_type="course",
        title="Design Thinking for Leading and Learning",
        description="",
        runs=(
            Run(
                start_date=_at(2019, 2, 1),
                semester="spring",
                year=2019,
                availability="anytime",
                delivery=("online",),
                levels=("graduate",),
            ),
        ),
    )
    document = render_document(resource, NOW)
    assert document["Starts"] == "Anytime"
    assert document["As Taught In"] == ["Spring 2019"]
    assert document["Certificate"] == "No Certificate"
    assert document["Levels"] == ["Graduate"]


def test_runs_that_differ_are_listed_and_the_price_left_out() -> None:
    resource = Resource(
        resource_type="course",
        title="Developing a Leading Edge Operations Strategy",
        description="",
        professional=True,
        certification=True,
        certification_type="professional",
        delivery=("online", "in_person"),
        runs=(
            Run(
                start_date=_at(2027, 4, 12),
                duration="2 days",
                prices=(Decimal(5300),),
                delivery=("online",),
            ),
            Run(
                start_date=_at(2027, 10, 12),
                location="Cambridge, MA",
                duration="2 days",
                prices=(Decimal(5300),),
                delivery=("in_person",),
            ),
        ),
    )
    document = render_document(resource, NOW)
    assert "Price" not in document
    assert "Starts" not in document
    assert document["Runs/Sessions"] == [
        {
            "start_date": "April 12, 2027",
            "location": "Online",
            "instructors": [],
            "duration": "2 days",
            "format": ["Online"],
            "price": "$5300.00",
        },
        {
            "start_date": "October 12, 2027",
            "location": "Cambridge, MA",
            "instructors": [],
            "duration": "2 days",
            "format": ["In person"],
            "price": "$5300.00",
        },
    ]


def test_podcast_episode_has_a_duration_and_no_price() -> None:
    resource = Resource(
        resource_type="podcast_episode",
        title="Insight to Impact, Ep. 4",
        description="",
        platform="Podcast",
        duration="PT16M28S",
        topics=("Biology", "Science & Math"),
    )
    assert render_document(resource, NOW) == {
        "Title": "Insight to Impact, Ep. 4",
        "Description": "",
        "Free": True,
        "Topics": ["Biology", "Science & Math"],
        "Certificate": "No Certificate",
        "Platform": "Podcast",
        "Duration": "0:16:28",
    }


def test_program_lists_child_courses_and_recurses_into_child_programs() -> None:
    course = ChildSummary(
        title="Microeconomics",
        readable_id="course-v1:MITxT+14.100x",
        description="",
        resource_type="course",
        topics=("Economics",),
    )
    sub_course = ChildSummary(
        title="Data Analysis",
        readable_id="course-v1:MITxT+14.310x",
        description="",
        resource_type="course",
        topics=(),
    )
    sub_program = ChildSummary(
        title="Track",
        readable_id="program-v1:MITx+TRACK",
        description="",
        resource_type="program",
        topics=(),
        relation_type=PROGRAM_PROGRAMS,
        children=(sub_course, course),
    )
    resource = Resource(
        resource_type="program",
        title="DEDP",
        description="",
        children=(course, sub_program),
        course_count=1,
        program_count=1,
    )
    document = render_document(resource, NOW)
    assert document["Number of Courses"] == 1
    assert document["Number of Programs"] == 1
    children = document["Child courses and programs included in this learning resource"]
    # The course already listed under the program is not listed again
    assert [child["readable_id"] for child in children] == [
        "course-v1:MITxT+14.100x",
        "program-v1:MITx+TRACK",
        "course-v1:MITxT+14.310x",
    ]
    assert children[2]["parent_program"] == "Track"


def test_best_run_prefers_an_open_run_then_the_next() -> None:
    archived = Run(start_date=_at(2025, 1, 1), end_date=_at(2025, 5, 1))
    open_run = Run(start_date=_at(2026, 9, 1), end_date=_at(2027, 1, 30))
    upcoming = Run(start_date=_at(2027, 2, 1))
    assert best_run((archived, upcoming, open_run), NOW) is open_run
    assert best_run((archived, upcoming), NOW) is upcoming
    assert best_run((archived,), NOW) is archived
    assert best_run((), NOW) is None


def test_best_run_prefers_english_within_a_tier() -> None:
    french = Run(start_date=_at(2027, 1, 1), languages=("fr",))
    english = Run(start_date=_at(2027, 3, 1))
    assert best_run((french, english), NOW) is english


def test_checksum_is_the_md5_of_the_documents_repr() -> None:
    expected = hashlib.md5(b"{'Title': 'A', 'Free': True}", usedforsecurity=False)
    assert document_checksum({"Title": "A", "Free": True}) == expected.hexdigest()


def _resource_row(**values: object) -> dict[str, object]:
    row: dict[str, object] = {
        "platform_code": "mitxonline",
        "readable_id": "course-v1:MITxT+14.100x",
        "resource_type": "course",
        "title": "Microeconomics",
        "description": "<p>Use <a href='x'>models</a>.</p>",
        "description_rule": "strip_tags",
        "full_description": None,
        "has_catalog_page": False,
        "page_about": None,
        "page_what_you_learn": None,
        "page_prerequisites": None,
        "page_faqs": None,
        "learn_path": "/courses/course-v1:MITxT+14.100x",
        "url": None,
        "professional": False,
        "certification": True,
        "certification_type": "completion",
        "availability": "dated",
        "delivery": ["online"],
        "location": "",
        "departments": None,
        "topics": ["Education Policy", "Education & Teaching"],
        "duration": None,
        "platform_name": "MITx Online",
        "offered_by_name": "MITx",
    }
    return {**row, **values}


def _run_row(**values: object) -> dict[str, object]:
    row: dict[str, object] = {
        "platform_code": "mitxonline",
        "readable_id": "course-v1:MITxT+14.100x",
        "resource_type": "course",
        "run_id": "course-v1:MITxT+14.100x+1T2027",
        "start_date": "2027-01-19T15:00:00Z",
        "end_date": "2027-05-01T15:00:00Z",
        "enrollment_start": "2026-11-01T00:00:00Z",
        "enrollment_end": None,
        "semester": None,
        "year": None,
        "location": "",
        "duration": "14 weeks",
        "availability": "dated",
        "prices": [Decimal(250), Decimal(0)],
        "currency": "USD",
        "delivery": ["online"],
        "instructors": ["Jonathan Gruber"],
        "ocw_instructors": None,
        "levels": None,
        "languages": None,
    }
    return {**row, **values}


def test_built_resource_has_learns_stored_values() -> None:
    key = ("mitxonline", "course-v1:MITxT+14.100x", "course")
    resource = build_resources(
        [_resource_row()], [_run_row()], [], "https://learn.mit.edu"
    )[key]

    assert resource.url == "https://learn.mit.edu/courses/course-v1:MITxT+14.100x"
    # MITx Online descriptions lose every tag
    assert resource.description == "Use models."
    # Postgres's collation, not code point order
    assert resource.topics == ("Education Policy", "Education & Teaching")
    assert resource.runs[0].prices == (Decimal(0), Decimal(250))
    assert render_document(resource, NOW)["Extra Price Information"] == (
        "Earn a certificate: $250.00"
    )


def test_mitx_full_description_is_the_page_sections_as_markdown() -> None:
    # The image is not on Learn's allowlist, so it is gone before html2text runs
    full = mitx_full_description(
        "<p>About <img src='x.png' alt='a chart'> it</p>",
        None,
        "<ul><li>Algebra</li></ul>",
        json.dumps([{"question": "Cost?", "answer": "<p>Free</p>"}]),
    )

    assert full == (
        "## About\n\nAbout it\n\n## Prerequisites\n\n  * Algebra\n\n\n\n"
        "## Frequently asked questions\n\n### Cost?\n\nFree"
    )


def test_episode_durations_become_iso_8601() -> None:
    assert iso8601_duration("16:28") == "PT16M28S"
    assert iso8601_duration("1:02:03") == "PT1H2M3S"
    assert iso8601_duration("3600") == "PT1H"
    assert iso8601_duration("0") == "PT0S"
    assert iso8601_duration("not a duration") is None


def test_ocw_instructors_get_their_salutation() -> None:
    names = ocw_instructor_names(
        json.dumps(
            [
                {"title": "Karen R. Polenske", "salutation": "Prof."},
                {
                    "title": "Prof. Apiwat Ratanawaraha",
                    "salutation": "Prof.",
                    "first_name": "Apiwat",
                    "last_name": "Ratanawaraha",
                },
                {"first_name": "Ada", "middle_initial": "B.", "last_name": "Lovelace"},
            ]
        )
    )

    assert names == (
        "Prof. Karen R. Polenske",
        "Prof. Apiwat Ratanawaraha",
        "Ada B. Lovelace",
    )


def test_youtube_descriptions_lose_their_boilerplate() -> None:
    description = (
        "A lecture on graphs.\n0:00 Intro\nLicense: CC BY-NC-SA\n"
        "More at https://ocw.mit.edu\nMIT 6.006 Introduction to Algorithms, Spring 2020"
    )

    assert learn_description(description, "youtube") == "A lecture on graphs."


def test_mitx_online_paragraphs_become_lines() -> None:
    description = (
        '<p data-block-key="a">Differential equations.</p>'
        '<p data-block-key="b">You can too.</p><p data-block-key="c"></p>'
    )

    assert learn_description(description, "strip_tags") == (
        "Differential equations.\nYou can too.\n"
    )


def test_a_video_without_a_description_has_none() -> None:
    assert learn_description("", "youtube") is None
    assert learn_description("https://ocw.mit.edu", "youtube") is None


def test_a_run_lists_a_repeated_instructor_once() -> None:
    key = ("mitxonline", "course-v1:MITxT+14.100x", "course")
    run = _run_row(instructors=["Chris Terman", "Chris Terman", "Silvina Wachman"])

    resource = build_resources([_resource_row()], [run], [], "https://learn.mit.edu")[
        key
    ]

    assert resource.runs[0].instructors == ("Chris Terman", "Silvina Wachman")

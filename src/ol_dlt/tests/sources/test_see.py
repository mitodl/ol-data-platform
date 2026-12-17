"""Unit + materialization tests for the Sloan Executive Education source."""

import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from ol_dlt import config, oauth
from ol_dlt.sources import see
from tests.conftest import FakeResponse, use_vault_oauth_client

COURSES = [
    {
        "Course_Id": "a0R3l00000AbCdE",
        "Title": "Leading Change",
        "URL": "https://executive.mit.edu/leading-change",
        "Topics": "Leadership: Change Management",
        "SourceLastModifiedDate": "2026-09-11T17:05:14.000Z",
    },
]
OFFERINGS = [
    {
        "CO_Title": "Leading Change (June 2026)",
        "Course_Id": "a0R3l00000AbCdE",
        "Delivery": "Online",
        "Format": "Asynchronous (On-Demand)",
        "Tuition_Cost(non-USD)": None,
    },
]
_RESPONSES = {
    f"{see.SEE_API_URL}courses": COURSES,
    f"{see.SEE_API_URL}course-offerings": OFFERINGS,
}


_COURSE_PAGE = b"""
<div id="maincontent"><nav>Menu</nav>
  <div class="tab-content" id="overview"><p>Lead change.</p></div>
  <div class="tab-content" id="schedule">
    <div><h3>Sample Schedule</h3><span class="js-copy-link">Copy Link</span></div>
    <div class="tab-content col-12"><h4>Day 1</h4><p>Welcome</p></div>
    <div class="tab-content" id="inner">Nested</div>
  </div>
  <div class="tab-content" id="">No id</div>
  <div class="tab-content" id="who-should-attend"><p>Managers</p></div>
  <div class="tab-content" id="faculty-and-team"><p>Staff</p></div>
  <div class="tab-content" id="reviews"><h2>Reviews</h2></div>
</div>
"""


def _fake_post(_url: str, **_kwargs: Any) -> FakeResponse:
    return FakeResponse(json_data={"access_token": "tok"})


def _fake_get(url: str, **_kwargs: Any) -> FakeResponse:
    if url == COURSES[0]["URL"]:
        return FakeResponse(content=_COURSE_PAGE)
    return FakeResponse(json_data=_RESPONSES[url])


@pytest.fixture
def fake_api(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SEE_API_CLIENT_ID", "cid")
    monkeypatch.setenv("SEE_API_CLIENT_SECRET", "secret")  # noqa: S105
    monkeypatch.setenv("SEE_API_ACCESS_TOKEN_URL", "https://see/token")
    monkeypatch.setattr(see.requests, "post", _fake_post)
    monkeypatch.setattr(see.requests, "get", _fake_get)


@pytest.mark.usefixtures("fake_api")
def test_records_are_loaded_whole() -> None:
    """The offering's Format is what the delivery extract dropped."""
    source = see.see_source()
    offerings = list(source.resources["raw__see__api__course_offerings"])
    assert offerings[0]["Format"] == "Asynchronous (On-Demand)"
    assert "retrieved_at" in offerings[0]
    assert offerings[0]["api_position"] == 0
    courses = list(source.resources["raw__see__api__courses"])
    assert [c["Course_Id"] for c in courses] == ["a0R3l00000AbCdE"]


@pytest.mark.usefixtures("fake_api")
def test_a_course_without_a_url_has_no_page(monkeypatch: pytest.MonkeyPatch) -> None:
    no_page = [{"Course_Id": "null-url", "URL": None}, {"Course_Id": "no-url"}]
    monkeypatch.setitem(_RESPONSES, f"{see.SEE_API_URL}courses", COURSES + no_page)

    pages = list(see.see_source().resources["raw__see__web__course_pages"])

    assert [page["course_id"] for page in pages] == [COURSES[0]["Course_Id"]]


@pytest.mark.usefixtures("fake_api")
def test_courses_sharing_a_page_each_get_it(monkeypatch: pytest.MonkeyPatch) -> None:
    shared = [*COURSES, {"Course_Id": "other", "URL": COURSES[0]["URL"]}]
    monkeypatch.setitem(_RESPONSES, f"{see.SEE_API_URL}courses", shared)
    guarded: list[tuple[str, int]] = []
    monkeypatch.setattr(
        see.config,
        "guard_against_replace_truncation",
        lambda table, rows: guarded.append((table, rows)),
    )

    pages = list(see.see_source().resources["raw__see__web__course_pages"])

    assert [page["course_id"] for page in pages] == [COURSES[0]["Course_Id"], "other"]
    assert guarded == [("raw__see__web__course_pages", 2)]


@pytest.mark.usefixtures("fake_api")
def test_course_pages_are_cut_into_their_tabs() -> None:
    """A tab inside a tab stays part of it, and the tab's heading is pulled out."""
    (page,) = list(see.see_source().resources["raw__see__web__course_pages"])

    assert page["course_id"] == COURSES[0]["Course_Id"]
    assert page["url"] == COURSES[0]["URL"]
    _, schedule, *_, reviews = json.loads(page["sections"])
    assert (schedule["name"], schedule["heading"]) == ("schedule", "Sample Schedule")
    assert "<h4>Day 1</h4><p>Welcome</p>" in schedule["html"]
    assert "Nested" in schedule["html"]
    assert "Copy Link" not in schedule["html"]
    assert reviews == {"name": "reviews", "heading": "Reviews", "html": ""}


@pytest.mark.parametrize("profile", ["qa", "production"])
def test_deployed_profiles_read_the_oauth_client_from_vault(
    monkeypatch: pytest.MonkeyPatch, profile: str
) -> None:
    reads = use_vault_oauth_client(
        monkeypatch,
        profile=profile,
        env_prefix="SEE_API",
        secret={
            "id": "vault-cid",
            "secret": "vault-secret",  # pragma: allowlist secret
            "token_url": "https://see/oauth/token",
            "url": "https://see",
        },
    )

    posted: dict[str, Any] = {}

    def _post(url: str, **kwargs: Any) -> FakeResponse:
        posted.update(url=url, data=kwargs["data"])
        return FakeResponse(json_data={"access_token": "tok"})

    monkeypatch.setattr(see.requests, "post", _post)
    monkeypatch.setattr(see.requests, "get", _fake_get)

    list(see.see_source().resources["raw__see__api__courses"])

    assert reads == [(oauth.KV_MOUNT, see.SEE_OAUTH_VAULT_PATH)]
    assert posted["url"] == "https://see/oauth/token"
    assert posted["data"]["client_id"] == "vault-cid"


@pytest.mark.integration
@pytest.mark.usefixtures("fake_api")
def test_see_materialization(test_profile: Path) -> None:
    pipeline = config.pipeline_for("see")
    info = pipeline.run(see.build_source())
    assert not info.has_failed_jobs

    offerings = pipeline.dataset()["raw__see__api__course_offerings"].arrow()
    assert offerings.num_rows == 1
    assert {"co_title", "course_id", "delivery", "format"} <= set(
        offerings.column_names
    )
    # Currency and Faculty_Name are absent or null in the fixture; staging reads them.
    assert set(see.COURSE_OFFERING_COLUMNS) <= set(offerings.column_names)
    courses = pipeline.dataset()["raw__see__api__courses"].arrow()
    assert set(see.COURSE_COLUMNS) <= set(courses.column_names)
    assert pa.types.is_string(courses.schema.field("retrieved_at").type)
    assert pa.types.is_string(courses.schema.field("source_last_modified_date").type)
    assert pa.types.is_int64(courses.schema.field("api_position").type)


@pytest.mark.integration
@pytest.mark.usefixtures("fake_api")
def test_empty_response_does_not_truncate_table(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipeline = config.pipeline_for("see")
    pipeline.run(see.build_source())

    monkeypatch.setattr(
        see.requests, "get", lambda *_a, **_k: FakeResponse(json_data=[])
    )
    with pytest.raises(PipelineStepFailed, match="refusing to replace"):
        pipeline.run(see.build_source())
    assert pipeline.dataset()["raw__see__api__courses"].arrow().num_rows == 1

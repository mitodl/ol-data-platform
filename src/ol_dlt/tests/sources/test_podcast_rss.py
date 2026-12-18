"""Unit + materialization tests for the podcast RSS source."""

import base64
import re
from pathlib import Path
from urllib.parse import urlparse
from xml.etree import ElementTree as ET

import pytest

from ol_dlt import config
from ol_dlt.sources import podcast_rss
from tests.conftest import FakeResponse

_RSS_XML = b"""<?xml version="1.0"?>
<rss version="2.0">
  <channel>
    <title>Test Podcast</title>
    <description>A test feed</description>
    <language>en</language>
    <item>
      <title>Episode 1</title>
      <link>https://example.com/ep1</link>
      <guid>ep-1</guid>
      <enclosure url="https://example.com/ep1.mp3" type="audio/mpeg"/>
    </item>
    <item>
      <title>No audio episode</title>
      <link>https://example.com/ep2</link>
    </item>
  </channel>
</rss>
"""

_YAML = b"rss_url: https://example.com/feed.xml\nwebsite: https://example.com\n"


def _channel_elem() -> ET.Element:
    root = ET.fromstring(_RSS_XML)  # noqa: S314
    channel = root.find("channel")
    assert channel is not None
    return channel


def test_parse_channel_record() -> None:
    record = podcast_rss._parse_channel_record(
        _channel_elem(), {"rss_url": "https://example.com/feed.xml", "website": "x"}
    )
    assert record["rss_url"] == "https://example.com/feed.xml"
    assert record["title"] == "Test Podcast"
    assert "readable_id" not in record
    assert "etl_source" not in record


def test_parse_episode_record_keeps_items_without_audio() -> None:
    channel = _channel_elem()
    items = channel.findall("item")
    ep1 = podcast_rss._parse_episode_record(items[0], "rss", None)
    ep2 = podcast_rss._parse_episode_record(items[1], "rss", None)
    assert ep1 is not None
    assert ep2 is not None
    assert (ep1["episode_key"], ep1["guid"], ep1["has_enclosure"]) == (
        "ep-1",
        "ep-1",
        True,
    )
    assert (ep2["episode_key"], ep2["guid"], ep2["has_enclosure"]) == (
        "https://example.com/ep2",
        None,
        False,
    )
    assert ep2["audio_url"] is None
    assert "readable_id" not in ep1
    assert "etl_source" not in ep1


_KEYLESS_RSS_XML = b"""<?xml version="1.0"?>
<rss version="2.0">
  <channel>
    <item>
      <title>Link-less, guid-less episode</title>
      <enclosure url="https://example.com/ep3.mp3" type="audio/mpeg"/>
    </item>
    <item>
      <title>Nothing identifies this one</title>
    </item>
  </channel>
</rss>
"""


def test_parse_episode_record_keys_on_the_audio_url_then_skips() -> None:
    """With no guid or link the audio URL keys the item, unchanged; with none, skip."""
    root = ET.fromstring(_KEYLESS_RSS_XML)  # noqa: S314
    items = root.findall("channel/item")
    ep3 = podcast_rss._parse_episode_record(items[0], "rss", None)
    assert ep3 is not None
    assert ep3["episode_key"] == "https://example.com/ep3.mp3"
    assert podcast_rss._parse_episode_record(items[1], "rss", None) is None


def test_parse_episode_record_treats_an_empty_enclosure_url_as_no_audio() -> None:
    """The Learn view drops items whose audio_url is null, so '' must be null."""
    item = ET.fromstring(  # noqa: S314
        b'<item><guid>g</guid><enclosure url="" type="audio/mpeg"/></item>'
    )
    record = podcast_rss._parse_episode_record(item, "rss", None)
    assert record is not None
    assert record["audio_url"] is None
    assert record["has_enclosure"] is False


_TRANSCRIPT_RSS_XML = b"""<?xml version="1.0"?>
<rss version="2.0" xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <item>
      <guid>ep-t</guid>
      <enclosure url="https://example.com/ept.mp3" type="audio/mpeg"/>
      <podcast:transcript url="https://example.com/ept.vtt" type="text/vtt"/>
    </item>
  </channel>
</rss>
"""


def test_parse_episode_record_keeps_the_podcast_transcript_prefix() -> None:
    """MIT Learn's transcript job drops any transcript tag not prefixed "podcast"."""
    root = ET.fromstring(_TRANSCRIPT_RSS_XML)  # noqa: S314
    item = root.find("channel/item")
    assert item is not None
    record = podcast_rss._parse_episode_record(item, "rss", None)
    assert record is not None
    assert "<podcast:transcript " in record["rss"]
    assert 'xmlns:podcast="https://podcastindex.org/namespace/1.0"' in record["rss"]
    reparsed = ET.fromstring(record["rss"])  # noqa: S314
    transcript = reparsed.find("{https://podcastindex.org/namespace/1.0}transcript")
    assert transcript is not None
    assert transcript.get("url") == "https://example.com/ept.vtt"


_CONTENT_DC_RSS_XML = b"""<?xml version="1.0"?>
<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/"
  xmlns:dc="http://purl.org/dc/elements/1.1/">
  <channel>
    <item>
      <guid>ep-c</guid>
      <enclosure url="https://example.com/epc.mp3" type="audio/mpeg"/>
      <content:encoded><![CDATA[<p>Show notes</p>]]></content:encoded>
      <dc:creator>MIT Open Learning</dc:creator>
    </item>
  </channel>
</rss>
"""


def test_parse_episode_record_keeps_the_content_and_dc_prefixes() -> None:
    """Without registered prefixes ElementTree writes ns0:encoded and ns1:creator."""
    root = ET.fromstring(_CONTENT_DC_RSS_XML)  # noqa: S314
    item = root.find("channel/item")
    assert item is not None
    record = podcast_rss._parse_episode_record(item, "rss", None)
    assert record is not None
    assert "<content:encoded>" in record["rss"]
    assert "<dc:creator>MIT Open Learning</dc:creator>" in record["rss"]
    assert not re.search(r"ns\d+:", record["rss"])


def _fake_get(url: str, **_kwargs: object) -> FakeResponse:
    if "contents" in url:
        return FakeResponse(
            json_data=[{"name": "test.yaml", "url": "https://api/file/test.yaml"}]
        )
    if "api/file" in url:
        return FakeResponse(
            json_data={"content": base64.b64encode(_YAML).decode("ascii")}
        )
    return FakeResponse(content=_RSS_XML)


def test_episodes_resource_keeps_audioless(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(podcast_rss.requests, "get", _fake_get)
    source = podcast_rss.podcast_rss_source()
    episodes = list(source.resources["raw__podcast__rss__episodes"])
    assert [(e["channel_rss_url"], e["episode_key"]) for e in episodes] == [
        ("https://example.com/feed.xml", "ep-1"),
        ("https://example.com/feed.xml", "https://example.com/ep2"),
    ]


def test_same_guid_in_two_feeds_is_two_episodes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A guid is unique only within its feed, so it doesn't key an episode alone."""
    configs = {
        "a.yaml": b"rss_url: https://a.example.com/feed.xml\n",
        "b.yaml": b"rss_url: https://b.example.com/feed.xml\n",
    }

    def _get(url: str, **_kwargs: object) -> FakeResponse:
        if "contents" in url:
            return FakeResponse(
                json_data=[
                    {"name": name, "url": f"https://api/file/{name}"}
                    for name in configs
                ]
            )
        name = url.rsplit("/", 1)[-1]
        if name in configs:
            return FakeResponse(
                json_data={"content": base64.b64encode(configs[name]).decode("ascii")}
            )
        return FakeResponse(content=_RSS_XML)

    monkeypatch.setattr(podcast_rss.requests, "get", _get)
    pipeline = podcast_rss.podcast_rss_source()
    episodes = list(pipeline.resources["raw__podcast__rss__episodes"])
    keys = [(e["channel_rss_url"], e["episode_key"]) for e in episodes]
    assert ("https://a.example.com/feed.xml", "ep-1") in keys
    assert ("https://b.example.com/feed.xml", "ep-1") in keys
    assert len(set(keys)) == len(keys)
    schema_keys = {
        name: pipeline.resources[name].compute_table_schema()["columns"]
        for name in ("raw__podcast__rss__channels", "raw__podcast__rss__episodes")
    }
    assert [
        c
        for c, v in schema_keys["raw__podcast__rss__episodes"].items()
        if v.get("primary_key")
    ] == ["channel_rss_url", "episode_key"]
    assert [
        c
        for c, v in schema_keys["raw__podcast__rss__channels"].items()
        if v.get("primary_key")
    ] == ["rss_url"]


def test_configs_and_feed_fetched_once_across_both_tables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """channels + episodes share one config listing and one feed fetch/parse.

    Both tables are derived from a single upstream ``podcast_feeds`` resource
    (see ``podcast_rss_source``) rather than each independently re-fetching
    GitHub configs and re-fetching/re-parsing every RSS feed.
    """
    feed_fetches = 0
    config_fetches = 0

    def _counting_get(url: str, **kwargs: object) -> object:
        nonlocal feed_fetches, config_fetches
        if "contents" in url or "api/file" in url:
            config_fetches += 1
        else:
            feed_fetches += 1
        return _fake_get(url, **kwargs)

    monkeypatch.setattr(podcast_rss.requests, "get", _counting_get)
    source = podcast_rss.podcast_rss_source()
    items = list(source)

    # One channel record, two episode records and one feed check.
    assert len(items) == 4  # noqa: PLR2004
    assert feed_fetches == 1
    # 1 listing call + 1 per-file fetch for the single configured podcast.
    assert config_fetches == 2


_MALICIOUS_YAML = (
    b"rss_url: https://malicious.example.com/feed.xml\n"
    b"website: https://malicious.example.com\n"
)
_MALICIOUS_RSS_XML = (
    b'<?xml version="1.0"?>'
    b'<!DOCTYPE rss [<!ENTITY xxe "pwned">]>'
    b"<rss><channel><title>&xxe;</title></channel></rss>"
)


def test_malicious_feed_is_skipped_not_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    """A feed defusedxml rejects must be skipped, not crash the whole run.

    defusedxml raises DefusedXmlException (e.g. EntitiesForbidden) for a
    hostile DOCTYPE/entity declaration -- a different exception class than
    ET.ParseError. Both must be caught so one bad feed doesn't abort every
    other configured podcast's channel/episode records.
    """

    def _get(url: str, **_kwargs: object) -> FakeResponse:
        if "contents" in url:
            return FakeResponse(
                json_data=[
                    {"name": "good.yaml", "url": "https://api/file/good.yaml"},
                    {"name": "evil.yaml", "url": "https://api/file/evil.yaml"},
                ]
            )
        if "good.yaml" in url:
            return FakeResponse(
                json_data={"content": base64.b64encode(_YAML).decode("ascii")}
            )
        if "evil.yaml" in url:
            return FakeResponse(
                json_data={"content": base64.b64encode(_MALICIOUS_YAML).decode("ascii")}
            )
        if urlparse(url).hostname == "malicious.example.com":
            return FakeResponse(content=_MALICIOUS_RSS_XML)
        return FakeResponse(content=_RSS_XML)

    monkeypatch.setattr(podcast_rss.requests, "get", _get)
    source = podcast_rss.podcast_rss_source()
    items = list(source)

    # Only the good feed's channel + episode records survive; the malicious
    # feed is logged and recorded as a failed check rather than raising out of
    # the whole run.
    loaded = [i for i in items if "outcome" not in i]
    assert len(loaded) == 3  # noqa: PLR2004
    assert {i.get("rss_url") or i.get("channel_rss_url") for i in loaded} == {
        "https://example.com/feed.xml"
    }
    assert sorted(
        (i["config_file"], i["outcome"]) for i in items if "outcome" in i
    ) == [
        ("evil.yaml", "feed_unparseable"),
        ("good.yaml", "fetched"),
    ]


def test_config_without_website_loads_and_without_rss_url_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only rss_url is required, as in MIT Learn's podcast ETL.

    mitodl/open-podcast-data #56 dropped ``website`` from three configs, and
    requiring it froze those feeds in raw while Learn kept loading them.
    """
    configs = {
        "no-website.yaml": b"rss_url: https://example.com/feed.xml\n",
        "no-rss.yaml": b"website: https://example.org\n",
        "blank-rss.yaml": b"rss_url: ''\nwebsite: https://example.net\n",
        "space-rss.yaml": b"rss_url: '  '\nwebsite: https://example.net\n",
        "int-rss.yaml": b"rss_url: 123\nwebsite: https://example.net\n",
    }

    def _get(url: str, **_kwargs: object) -> FakeResponse:
        if "contents" in url:
            return FakeResponse(
                json_data=[
                    {"name": name, "url": f"https://api/file/{name}"}
                    for name in configs
                ]
            )
        name = url.rsplit("/", 1)[-1]
        if name in configs:
            return FakeResponse(
                json_data={"content": base64.b64encode(configs[name]).decode("ascii")}
            )
        return FakeResponse(content=_RSS_XML)

    monkeypatch.setattr(podcast_rss.requests, "get", _get)
    channels = list(
        podcast_rss.podcast_rss_source().resources["raw__podcast__rss__channels"]
    )

    assert [(c["rss_url"], c["website"]) for c in channels] == [
        ("https://example.com/feed.xml", None)
    ]


def test_every_config_file_gets_a_feed_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """A config file the source can't load still gets a row, so the Learn views
    can tell a failing podcast from one removed from open-podcast-data."""
    configs = {
        "ok.yaml": b"rss_url: https://example.com/feed.xml\n",
        "broken.yaml": b"rss_url: [unclosed\n",
        "no-rss.yaml": b"website: https://example.org\n",
        "down.yaml": b"rss_url: https://down.example.com/feed.xml\n",
        "empty.yaml": b"rss_url: https://empty.example.com/feed.xml\n",
    }

    def _get(url: str, **_kwargs: object) -> FakeResponse:
        if "contents" in url:
            return FakeResponse(
                json_data=[
                    {"name": name, "url": f"https://api/file/{name}"}
                    for name in [*configs, "README.md"]
                ]
            )
        name = url.rsplit("/", 1)[-1]
        if name in configs:
            return FakeResponse(
                json_data={"content": base64.b64encode(configs[name]).decode("ascii")}
            )
        host = urlparse(url).hostname
        if host == "down.example.com":
            raise podcast_rss.requests.ConnectionError(url)
        if host == "empty.example.com":
            return FakeResponse(content=b"<rss/>")
        return FakeResponse(content=_RSS_XML)

    monkeypatch.setattr(podcast_rss.requests, "get", _get)
    source = podcast_rss.podcast_rss_source()
    checks = list(source.resources["raw__podcast__rss__feed_checks"])

    assert sorted((c["config_file"], c["rss_url"], c["outcome"]) for c in checks) == [
        ("broken.yaml", None, "config_unreadable"),
        ("down.yaml", "https://down.example.com/feed.xml", "fetch_failed"),
        ("empty.yaml", "https://empty.example.com/feed.xml", "no_channel"),
        ("no-rss.yaml", None, "config_unreadable"),
        ("ok.yaml", "https://example.com/feed.xml", "fetched"),
    ]
    assert (
        source.resources["raw__podcast__rss__feed_checks"].write_disposition == "append"
    )


@pytest.mark.integration
def test_podcast_rss_materialization(
    test_profile: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(podcast_rss.requests, "get", _fake_get)
    pipeline = config.pipeline_for("podcast", pipeline_name="podcast_rss")
    info = pipeline.run(podcast_rss.podcast_rss_source())
    assert not info.has_failed_jobs

    dataset = pipeline.dataset()
    assert dataset["raw__podcast__rss__channels"].arrow().num_rows == 1
    assert dataset["raw__podcast__rss__episodes"].arrow().num_rows == 2  # noqa: PLR2004
    assert dataset["raw__podcast__rss__feed_checks"].arrow().num_rows == 1

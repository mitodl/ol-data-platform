"""MIT Learn Podcast RSS ingestion via dlt.

Fetches podcast configuration from the mitodl/open-podcast-data GitHub
repository, then loads raw podcast channel and episode data from each configured
RSS feed.

Data flow:
    GitHub (mitodl/open-podcast-data/podcasts/*.yaml)
        -> RSS feed URLs
        -> raw__podcast__rss__channels     (one row per podcast)
        -> raw__podcast__rss__episodes     (one row per episode across all podcasts)
        -> raw__podcast__rss__feed_checks  (one row per config file per load)

Run standalone:
    DLT_PROFILE=dev python -m ol_dlt.sources.podcast_rss
"""

import base64
import logging
from collections.abc import Generator
from enum import StrEnum
from typing import Any
from xml.etree.ElementTree import Element, register_namespace, tostring

import dlt
import yaml
from defusedxml import ElementTree as ET  # noqa: N817
from defusedxml.common import DefusedXmlException
from dlt.sources.helpers import requests

from ol_dlt import config

logger = logging.getLogger(__name__)

GITHUB_API_BASE = "https://api.github.com"
ITUNES_NS = "http://www.itunes.com/dtds/podcast-1.0.dtd"
PODCAST_NS = "https://podcastindex.org/namespace/1.0"
CONTENT_NS = "http://purl.org/rss/1.0/modules/content/"
DC_NS = "http://purl.org/dc/elements/1.1/"

# MIT Learn's transcript job selects episodes whose stored <item> XML contains
# ":transcript" and then keeps only tags prefixed "podcast" (or unprefixed), so
# ElementTree's default "ns0:transcript" would be selected and then silently
# dropped. One URI per prefix: registering a second URI as "podcast" evicts the
# first, so the pre-2021 namespace URI still serializes as ns0. content and dc
# keep their conventional prefixes so a reader matching "content:encoded" or
# "dc:creator" as text finds them.
register_namespace("itunes", ITUNES_NS)
register_namespace("podcast", PODCAST_NS)
register_namespace("content", CONTENT_NS)
register_namespace("dc", DC_NS)
# Browser-like UA to avoid RSS feed bot-blocking
_RSS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    )
}


class FeedCheck(StrEnum):
    """What one load found for one podcast config file.

    The channels and episodes tables are merge-loaded, so a podcast that stops
    loading keeps its old rows either way. These results let the Learn views
    tell a podcast removed from open-podcast-data (its config file is gone)
    from one that is configured but failing.
    """

    FETCHED = "fetched"
    # The YAML doesn't parse, isn't a mapping, or names no rss_url.
    CONFIG_UNREADABLE = "config_unreadable"
    FETCH_FAILED = "fetch_failed"
    FEED_UNPARSEABLE = "feed_unparseable"
    NO_CHANNEL = "no_channel"


def _github_headers(token: str | None) -> dict[str, str]:
    headers = {"Accept": "application/vnd.github.v3+json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _fetch_podcast_configs(
    repo: str,
    folder: str,
    branch: str,
    token: str | None,
) -> list[tuple[str, dict[str, Any] | None]]:
    """Fetch and parse all podcast YAML config files from a GitHub repository.

    Returns each config file's name with its config, or with None when the file
    can't be used. A config needs only a non-empty ``rss_url``, as MIT Learn's
    podcast ETL requires; ``website`` is optional and lands as null when absent.
    """
    headers = _github_headers(token)
    listing_url = f"{GITHUB_API_BASE}/repos/{repo}/contents/{folder}?ref={branch}"
    resp = requests.get(listing_url, headers=headers, timeout=30)
    resp.raise_for_status()

    configs: list[tuple[str, dict[str, Any] | None]] = []
    for file_meta in resp.json():
        name = file_meta["name"]
        if not name.endswith(".yaml"):
            continue

        file_resp = requests.get(file_meta["url"], headers=headers, timeout=30)
        file_resp.raise_for_status()
        raw_content = base64.b64decode(file_resp.json()["content"]).decode("utf-8")

        try:
            podcast_config = yaml.safe_load(raw_content)
        except yaml.YAMLError:
            logger.exception("Failed to parse YAML config: %s", name)
            configs.append((name, None))
            continue

        if not isinstance(podcast_config, dict):
            logger.warning("Skipping non-dict podcast config: %s", name)
            configs.append((name, None))
            continue

        rss_url = podcast_config.get("rss_url")
        if not isinstance(rss_url, str) or not rss_url.strip():
            logger.warning("Skipping config without an rss_url: %s", name)
            configs.append((name, None))
            continue

        configs.append((name, podcast_config))

    logger.info("Loaded %d podcast configs from %s/%s", len(configs), repo, folder)
    return configs


def _elem_text(parent: Element, tag: str) -> str | None:
    """Return the text of the first matching child element, or None."""
    elem = parent.find(tag)
    return elem.text if elem is not None else None


def _parse_channel_record(
    channel_elem: Element, podcast_config: dict[str, Any]
) -> dict[str, Any]:
    """Extract channel-level fields from an RSS <channel> element."""
    # Prefer iTunes namespace image; fall back to standard <image><url>
    itunes_image = channel_elem.find(f"{{{ITUNES_NS}}}image")
    if itunes_image is not None:
        image_url: str | None = itunes_image.get("href")
    else:
        img_elem = channel_elem.find("image")
        url_elem = img_elem.find("url") if img_elem is not None else None
        image_url = url_elem.text if url_elem is not None else None

    return {
        "rss_url": podcast_config["rss_url"],
        "website": podcast_config.get("website"),
        # YAML config may override the RSS channel title
        "title": (
            podcast_config.get("podcast_title") or _elem_text(channel_elem, "title")
        ),
        "description": _elem_text(channel_elem, "description"),
        "language": _elem_text(channel_elem, "language"),
        "last_build_date": _elem_text(channel_elem, "lastBuildDate"),
        "image_url": image_url,
        "offered_by": podcast_config.get("offered_by"),
        "topics": podcast_config.get("topics"),
        "apple_podcasts_url": podcast_config.get("apple_podcasts_url"),
        "google_podcasts_url": podcast_config.get("google_podcasts_url"),
    }


def _parse_episode_record(
    item_elem: Element,
    channel_rss_url: str,
    channel_image_url: str | None,
) -> dict[str, Any] | None:
    """Extract episode fields from an RSS <item> element.

    An item with no audio file is kept, flagged by ``has_enclosure``, so a
    consumer other than MIT Learn can use it.

    :returns: the record, or None for an item with no guid, link or audio URL,
        since nothing identifies it.
    """
    enclosure = item_elem.find("enclosure")
    audio_url = (enclosure.get("url") or None) if enclosure is not None else None
    episode_link = _elem_text(item_elem, "link")
    guid = _elem_text(item_elem, "guid")
    # A guid is unique only within its feed, so the key is (channel_rss_url,
    # episode_key). RSS makes guid optional, and an item without one falls back
    # to its link, then its audio URL.
    episode_key = guid or episode_link or audio_url
    if not episode_key:
        logger.warning(
            "Skipping an item with no guid, link or audio URL in %s", channel_rss_url
        )
        return None

    itunes_duration = item_elem.find(f"{{{ITUNES_NS}}}duration")
    itunes_image = item_elem.find(f"{{{ITUNES_NS}}}image")
    episode_image_url = (
        itunes_image.get("href") if itunes_image is not None else channel_image_url
    )

    return {
        "channel_rss_url": channel_rss_url,
        "episode_key": episode_key,
        "guid": guid,
        "has_enclosure": bool(audio_url),
        "title": _elem_text(item_elem, "title"),
        "description": _elem_text(item_elem, "description"),
        "url": episode_link or audio_url,
        "audio_url": audio_url,
        "episode_link": episode_link,
        "duration": itunes_duration.text if itunes_duration is not None else None,
        "pub_date": _elem_text(item_elem, "pubDate"),
        "image_url": episode_image_url,
        # The <item> fragment, stored by MIT Learn as PodcastEpisode.rss. Its
        # transcript job reads the <podcast:transcript> tags back out of it.
        "rss": tostring(item_elem, encoding="unicode"),
    }


def _feed(config_file: str, rss_url: str | None, check: FeedCheck) -> dict[str, Any]:
    return {"config_file": config_file, "rss_url": rss_url, "outcome": check.value}


@dlt.source(name="podcast_rss_ingest")
def podcast_rss_source(  # noqa: C901
    github_access_token: str | None = None,
    github_repo: str = "mitodl/open-podcast-data",
    github_folder: str = "podcasts",
    github_branch: str = "master",
) -> Generator[Any]:
    """Load MIT Learn podcast data from RSS feeds configured in GitHub.

    Yields normalized records into three tables:
      raw__podcast__rss__channels - one record per configured podcast channel
      raw__podcast__rss__episodes - one record per episode across all channels
      raw__podcast__rss__feed_checks - one record per config file per load

    Args:
        github_access_token: Optional GitHub PAT to raise the API rate limit.
        github_repo: Repository containing the podcast YAML configs.
        github_folder: Folder within the repo containing YAML config files.
        github_branch: Git branch to read configs from.
    """

    @dlt.resource(name="_podcast_feeds", selected=False)
    def podcast_feeds() -> Generator[dict[str, Any]]:
        """Fetch each configured podcast's RSS feed exactly once.

        Upstream-only (``selected=False``): not loaded to a table itself, just
        piped into the transformers below so the GitHub config listing and each
        feed's RSS XML are each fetched and parsed a single time instead of once
        per output table. Yields every config file, with what checking it found.
        """
        configs = _fetch_podcast_configs(
            repo=github_repo,
            folder=github_folder,
            branch=github_branch,
            token=github_access_token,
        )
        for config_file, podcast_config in configs:
            if podcast_config is None:
                yield _feed(config_file, None, FeedCheck.CONFIG_UNREADABLE)
                continue
            rss_url = podcast_config["rss_url"]
            try:
                resp = requests.get(rss_url, headers=_RSS_HEADERS, timeout=30)
                resp.raise_for_status()
                root = ET.fromstring(resp.content)
            except requests.RequestException:
                logger.exception("Failed to fetch RSS feed: %s", rss_url)
                yield _feed(config_file, rss_url, FeedCheck.FETCH_FAILED)
                continue
            except (ET.ParseError, DefusedXmlException):
                # DefusedXmlException (e.g. EntitiesForbidden) is raised instead
                # of ParseError when defusedxml rejects a hostile/malformed
                # payload (entity expansion, external references, etc.) -- treat
                # it the same as a parse failure: skip this feed, keep going.
                logger.exception("Failed to parse RSS XML for: %s", rss_url)
                yield _feed(config_file, rss_url, FeedCheck.FEED_UNPARSEABLE)
                continue

            channel_elem = root.find("channel")
            if channel_elem is None:
                logger.warning("No <channel> element in RSS for: %s", rss_url)
                yield _feed(config_file, rss_url, FeedCheck.NO_CHANNEL)
                continue

            yield {
                **_feed(config_file, rss_url, FeedCheck.FETCHED),
                "channel_elem": channel_elem,
                "channel_record": _parse_channel_record(channel_elem, podcast_config),
            }

    @dlt.transformer(
        data_from=podcast_feeds,
        name="raw__podcast__rss__channels",
        write_disposition="merge",
        primary_key="rss_url",
        table_format=config.active_table_format(),
    )
    def podcast_channels(feed: dict[str, Any]) -> Generator[dict[str, Any]]:
        """Yield one record per configured podcast channel."""
        if feed["outcome"] == FeedCheck.FETCHED:
            yield feed["channel_record"]

    @dlt.transformer(
        data_from=podcast_feeds,
        name="raw__podcast__rss__episodes",
        write_disposition="merge",
        primary_key=["channel_rss_url", "episode_key"],
        table_format=config.active_table_format(),
    )
    def podcast_episodes(feed: dict[str, Any]) -> Generator[dict[str, Any]]:
        """Yield one record per episode across all configured podcasts."""
        if feed["outcome"] != FeedCheck.FETCHED:
            return
        channel_record = feed["channel_record"]
        for item_elem in feed["channel_elem"].findall("item"):
            episode = _parse_episode_record(
                item_elem,
                channel_rss_url=feed["rss_url"],
                channel_image_url=channel_record["image_url"],
            )
            if episode is not None:
                yield episode

    @dlt.transformer(
        data_from=podcast_feeds,
        name="raw__podcast__rss__feed_checks",
        write_disposition="append",
        table_format=config.active_table_format(),
    )
    def podcast_feed_checks(feed: dict[str, Any]) -> Generator[dict[str, Any]]:
        """Yield what this load found for each config file, failures included."""
        yield {key: feed[key] for key in ("config_file", "rss_url", "outcome")}

    yield podcast_channels
    yield podcast_episodes
    yield podcast_feed_checks


# Bucket prefix is "podcast" (not "podcast_rss") to preserve the existing
# s3://ol-data-lake-raw-<env>/podcast destination path.
podcast_rss_pipeline = config.pipeline_for("podcast", pipeline_name="podcast_rss")


def build_source() -> Any:  # noqa: ANN401
    """Instantiate the podcast source (uniform entrypoint for the wrapper)."""
    return config.with_nullable_load_id(podcast_rss_source())

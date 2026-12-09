# Audience analytics behind OCW, MIT Learn and the OL YouTube channels

The learner-reach work needs a count of the anonymous people Open Learning
reaches, and the warehouse half of that metric only counts identified
accounts. This is the inventory of what measures the anonymous half today,
what of it already reaches the data platform, and what is still unknown. It
was gathered on 2026-12-09 from the deployed configuration in
`mitodl/ol-infrastructure` main, the live Google Tag Manager containers, the
site themes and this repository.

Each fact below says how it was checked. "Unknown" means nothing readable
from code, config or the warehouse answers it, and it names who can.

## What measures each channel

| Channel | Google Tag Manager | GA4 measurement ID | Other analytics | In the warehouse |
| --- | --- | --- | --- | --- |
| ocw.mit.edu (www and course-v2 sites) | `GTM-NMQZ25T` | `G-NWDK3DX66P` | Legacy UA `UA-5145472-1`, Crazy Egg, PostHog | PostHog only |
| ocw.mit.edu course-v3 sites (`/courses/o`) | `GTM-NMJ2CT6T` | `G-7GP9SCF06C` | Google Ads, Bing UET, PostHog | PostHog only |
| learn.mit.edu | `GTM-NMJ2CT6T` | `G-7GP9SCF06C` | Google Ads `AW-18124108938`, Bing UET, PostHog | PostHog, and GA4 once its schedule runs |
| MIT OpenCourseWare YouTube channel | n/a | n/a | YouTube Analytics | Nothing |
| MITx YouTube channel | n/a | n/a | YouTube Analytics | Nothing |

### How the IDs were found

- The container IDs are deployed config: `OCW_GTM_ACCOUNT_ID`,
  `OCW_EXTRA_THEMES_GTM_IDS` and the PostHog settings in
  `src/ol_infrastructure/applications/ocw_studio/Pulumi.Production.yaml`, and
  `nextjs:gtm_tracking_id` in
  `src/ol_infrastructure/applications/mit_learn_nextjs/Pulumi.Production.yaml`.
  The served HTML of https://ocw.mit.edu/ and https://learn.mit.edu/ loads
  the same containers.
- The GA4, UA and Ads IDs come from the public container scripts
  (`https://www.googletagmanager.com/gtm.js?id=<container>`). GA4 is
  configured inside the containers, so no repository holds those IDs.
- MIT Learn's Django settings `GA_TRACKING_ID` and `GA_G_TRACKING_ID` are empty
  in production. Learn's GA4 runs only through the container.
- The YouTube channels are the two Learn ingests, listed in
  https://github.com/mitodl/open-video-data/blob/main/youtube/channels.yaml
  (`offered_by: ocw` and `offered_by: mitx`).

## ocw.mit.edu

GA4. The OCW container sends to `G-NWDK3DX66P`, and still carries a UA tag
for `UA-5145472-1`. OCW course sites built on the v3 theme use Learn's
container instead, so their pageviews land in Learn's property
(`G-7GP9SCF06C`), not OCW's. Any OCW figure taken from GA4 has to add the v3
share from Learn's property or it undercounts as courses move to v3.

Administration and access: unknown. No repository records who administers the
OCW GA4 property, its numeric property ID, or its retention setting. The
person who linked Learn's property to BigQuery (the request in
MIT-OL-Data-Platform/Data-Platform-Issues#52 on github.mit.edu) is the
nearest known contact.

BigQuery export: not linked to anything the platform reads. The only GA4
export in `mitol01` is Learn's (`analytics_540859532`). Whether the OCW
property exports anywhere else is unknown until someone with GA admin on it
looks. The export is not retroactive, so an OCW history from GA4 can only
start on the day a link is made; everything earlier stays a figure read from
GA4's reports.

UA history: OCW's UA property holds the long pre-2023 history a cumulative
figure would need. Google announced the deletion of UA data starting in July
2024, so unless someone exported it, that history is probably gone. Unverified:
needs whoever owns `UA-5145472-1` to check.

Consent: the OCW container has no consent-management template, no consent
defaults, and the served HTML has no cookie banner. Nothing suppresses
measurement by design. Ad blockers and browsers that block Google Analytics
still do, and no figure here measures that share.

PostHog. OCW sends events to the MIT Learn PostHog project through the
`ph.ol.mit.edu` proxy (`PUBLISH_POSTHOG_*` in the ocw_studio stack; the
project was identified from PostHog billing by a teammate on 2026-11-30). The
theme captures pageviews and autocapture events, and never calls
`posthog.identify`. Three theme changes alter what a PostHog `distinct_id`
means on OCW, and each only reaches a course site when the site is rebuilt:

- Capture on by default: ocw-hugo-themes 1.154.0, released 2026-07-20
  (mitodl/ocw-hugo-themes#1830).
- PostHog cookie scoped to `ocw.mit.edu` instead of `mit.edu`: 1.156.0,
  released 2026-08-25 (mitodl/ocw-hugo-themes#1840). Before this, OCW and
  Learn shared one PostHog cookie, so a visitor's OCW and Learn events
  carried the same `distinct_id`.
- No person profiles for anonymous visitors: mitodl/ocw-hugo-themes#1928,
  merged 2026-12-01.

The PostHog export lands in `raw__posthog__learn__s3__events` (#2642). On
2026-12-09 the table held 326,103,706 events, with event timestamps from
January 2025 to the hour before the query. (The minimum timestamp is in 1978,
a client clock; filter on a sane floor.) The table holds export
objects from `20250101` on, so the export's history has been loaded, not only
the hours since the ingest's 2026-09-18 cold start. Gaps between hours were
not checked.

OCW pageviews in that table, by month (`event = '$pageview'`, grouped on the
`$host` property; distinct IDs are `approx_distinct`, about 2% error):

| Month | `ocw.mit.edu` pageviews | `ocw.mit.edu` distinct IDs | `www.ocw.mit.edu` distinct IDs | `learn.mit.edu` distinct IDs |
| --- | --- | --- | --- | --- |
| 2026-07 | 2,706,729 | 406,466 | 6,282 | 191,817 |
| 2026-08 | 8,348,302 | 1,302,455 | 75,928 | 363,061 |
| 2026-09 | 11,681,003 | 1,667,040 | 30,678 | 745,608 |
| 2026-10 | 8,999,702 | 1,569,359 | 50,532 | 1,910,438 |
| 2026-11 | 11,425,377 | 3,658,814 | 478,982 | 931,791 |
| 2026-12 (to the 9th) | 2,055,153 | 446,949 | 7,957 | 135,571 |

OCW first appears in July 2026, which matches capture being turned on in the
1.154.0 theme. No OCW events exist before that, so PostHog cannot supply any
OCW history before mid-2026. November's distinct IDs are 2.3 times October's
while pageviews rise by about a quarter, which looks like identifiers
resetting rather than new people (not investigated). A monthly distinct-ID count is
not a distinct-person count, and this table shows why.

The same table also carries `draft.ocw.mit.edu`, `live.ocw.mit.edu`,
`ocw-preview.odl.mit.edu`, Google Translate proxy hosts and trailing-dot
variants (`ocw.mit.edu.`). Any reach figure has to choose which of these
count.

## learn.mit.edu

GA4. Learn's property is 540859532, and its stream is `learn.mit.edu`
(`ol_dlt.sources.ga4_events`). That the property behind `G-7GP9SCF06C` is
540859532 is inferred from the stream name; the container does not name the
property. Its daily BigQuery export goes to `mitol01.analytics_540859532`, and
#3566 added the dlt source, Dagster assets and inventory unit
(`ingestion/inventory/units/ga4__bigquery.yml`) that land it in
`raw__ga4__learn__bigquery__events`. The schedule
`ga4_events_ingest_daily_schedule` deploys stopped. On 2026-12-09 it was
running in production Dagster but had no ticks and no runs yet, and the raw
table did not exist, so its first load is the 14:00 UTC tick on 2026-12-10.

PostHog. Learn's frontend calls `posthog.identify` with the Keycloak
`global_id` on sign-in, so Learn's PostHog `distinct_id` becomes the user's
global ID. That is the only place in the platform where an anonymous web
identifier and an identified learner meet.

## YouTube

The channels are public and Learn already reads their video metadata through
the YouTube Data API. Audience figures are a different API: YouTube Analytics
reports need an OAuth token from a user who manages the channel, the same
constraint the captions work hit.

The data platform already holds a refresh token for the OCW channel, for the
`youtube` source's captions (`secret-data/pipelines/youtube`,
`captions_refresh_tokens`, label `ocw`; it is the only channel there). It was
granted `youtube.force-ssl` only. On 2026-12-09 a YouTube Analytics
`reports.query` for the channel (`ids=channel==MINE`, November 2026 views)
with that token returned 403 "Request had insufficient authentication
scopes". The `reports.query` reference lists `yt-analytics.readonly`,
`yt-analytics-monetary.readonly`, `youtube` and `youtubepartner`, and its
header says requests now also need `youtube.readonly`. So reading OCW channel
analytics needs the channel owner to consent again with the same OAuth
client, adding `yt-analytics.readonly` and `youtube.readonly`. No token exists
for the MITx channel.

The metrics reference has no unique-viewer metric. A `uniques` metric appears
only in the channel report of user activity by country, for a single day or
month. View and subscriber counts are the wrong shape for the reach seed,
because they are not distinct people, so a YouTube figure depends on the
estimation method as much as on access.

## What this changes in the project

- The premise that the warehouse holds no web analytics is out of date. The
  PostHog export (OCW since July 2026, Learn since January 2025) and the
  Learn GA4 export (from its first scheduled load) are both web analytics in
  the lake.
- Enabling GA4 export access is done for Learn and still open for OCW, where
  it needs the property's administrator first.
- Landing GA4 in the raw layer is done for Learn (#3566). Landing OCW's export
  reuses the same source with a second property ID.
- PostHog is the one source that covers OCW and Learn under one identifier
  scheme, and it is already landing. It cannot give a cumulative figure from
  before 2025 (the export's start) or before OCW turned capture on.
- For the overlap between anonymous audience and identified learners,
  PostHog's identify call ties Learn browsers to `global_id`. While OCW and
  Learn shared a cookie (until the 1.156.0 rebuilds), an OCW browser that
  later signed in to Learn carried that identity too.

## Still unknown, and who can answer

1. Who administers the OCW GA4 property `G-NWDK3DX66P`, its numeric ID, its
   data-retention setting, and whether it exports to BigQuery anywhere. OCW's
   GA administrator.
2. Whether any UA export of `UA-5145472-1` survives. The same person.
3. Who manages the MITx YouTube channel, and who can re-consent the OCW
   channel with the YouTube Analytics scopes. The OCW and MITx teams.

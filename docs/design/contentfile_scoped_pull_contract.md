# Cohort 4 — ContentFile Scoped-Pull Trigger Contract

Status: **spec** · Project: `wp-mit-learn-etl-migration-to-data-platform-bad80f`
Date: 2026-08-19 · Resolves `tk-define-contentfile-dagster-mit-learn-trigger-mec-8641eb`
Companion to [`learn_marts_contract.md`](../learn_marts_contract.md).

Spans two repos: the sender is `ol-data-platform`, the receiver is
[`mitodl/mit-learn`](https://github.com/mitodl/mit-learn).

---

## 0. What this replaces, and why a new endpoint

Today three Dagster locations already POST to `/api/v1/webhooks/content_files/`:

| Sender | Partitioned by |
|---|---|
| `dg_projects/openedx/openedx/assets/openedx.py:731` | `partitions_def` (per deployment, per course) |
| `dg_projects/edxorg/edxorg/assets/openedx_course_archives.py:332` | `course_and_source_partitions` |
| `dg_projects/delivery/delivery/assets/canvas.py:96` | `canvas_course_ids` (`DynamicPartitionsDefinition`) |

All three send a **pointer**: `{course_id, course_readable_id, content_path, source}`. On receipt
MIT Learn fires `ingest_edx_run_archive` (or `ingest_canvas_course` for Canvas) — i.e. the message
means *"a new archive is at this path, go extract it yourself."* **MIT Learn does the extraction.**

**Known gap in the current Canvas sender:** `course_readable_id` is only set when Canvas's
`sis_course_id` is truthy (`dg_projects/delivery/delivery/assets/canvas.py:85-88`) — Learn rejects a
null value, so some Canvas courses never carry this field today. The new endpoint closes this gap
rather than inheriting it: §2 has the Canvas sender compute `readable_id` itself from
`course_id`/`course_code`, so it no longer depends on `sis_course_id` being set.

Cohort 4 inverts that: the platform runs Tika extraction and publishes
`integrations__learn__ocw_content_files` / `integrations__learn__content_files`, and MIT Learn
*consumes* extracted text. The message has to change meaning from "go extract" to
"extraction is done, come get it."

**This is a new endpoint, not a reinterpretation of the existing one.** All three senders share
one path, so changing what `process_create_content_file_request` does would flip openedx, edxorg
and Canvas simultaneously — a big-bang cutover with no per-source rollback. Keeping them
independent under the old path means branching the handler per `ETLSource`, which is the same
dual-meaning problem in a different place. A new path lets sources migrate one at a time, with
the old one still serving whatever has not moved, and makes the coexistence explicit in routing.

Canvas migrates too, so the old path eventually retires rather than living on (§7).

---

## 1. Endpoint

```
POST /api/v1/webhooks/extracted_content_files/
```

Named for what it carries. `content_files/` stays live and unchanged until §7 retires it.

Auth and transport are unchanged from the existing webhooks: subclass `BaseWebhookView`, so
`require_POST` + `require_signature` (HMAC-SHA256 over the exact request body, header
`X-MITLearn-Signature`, shared Vault secret `secret-global/shared_hmac` → `learn` → `token`) +
`non_atomic_requests` + `csrf_exempt` all apply. Sender side is
`ol_orchestrate.resources.learn_api.MITLearnApiClient._post_signed_webhook`, which already signs
exactly the bytes it posts.

## 2. Payload

```jsonc
{
  "courses": [
    {
      "source": "mit_edx",                                  // required, ETLSource member
      "readable_id": "course-v1:MITx+6.00.1x+2T2024",        // required
      "content_file_count": 412,                             // required, see §4
      "extracted_at": "2026-08-19T04:31:07+00:00"            // optional, provenance only
    }
  ]
}
```

A **list**, always — even for one course. This is what lets §5's per-asset cadence choice be made
on the platform side without a second payload shape: a per-partition condition sends a
one-element list, a batched/scheduled run sends N.

**`content_path` is deliberately absent.** It points at a raw archive MIT Learn no longer reads.
Carrying it would invite exactly the confusion this endpoint exists to remove.

`readable_id` is the course/run identifier used as the pull's scope key, and must match
`ContentFile.run.run_id` on the MIT Learn side — **not** `LearningResource.readable_id`, which is
keyed at the course level and would unpublish every other run's files. This is what the existing
webhook already sends as `course_readable_id` (`process_create_content_file_request` passes it
straight through as `run_id=`), so the new payload keeps the same semantics under a new field name.
Getting this wrong is the failure mode from the podcast migration (`integrations__learn__podcasts`),
where a dlt-derived id differed from MIT Learn's own derivation by a trailing slash and would have
created duplicate resources instead of updating them. **Verify the derivation on both sides per
source before enabling.**

**Canvas:** the sender computes `readable_id`, not Learn. Learn's own derivation is
`f"{course_folder}-{course_code}"` (`learning_resources/etl/canvas.py:138`), where `course_folder`
is just `str(course_id)` — Learn's `canvas_course_folder()` derives it from the archive's S3 key,
but its own docstring says that value *is* the Canvas course id, it's just reached via the archive
path today. So the formula the new sender builds is `f"{course_id}-{course_code}"`, using the
`course_id` and `metadata["course_code"]` it already has; it does not need `course_folder` as a
separate lookup. That value is the Canvas `LearningResource.readable_id`, not the run id: Learn
creates the run with `run_id=f"{readable_id}+canvas"` (`learning_resources/etl/canvas.py:179`).
**Decision: the sender appends the suffix** and sends `f"{course_id}-{course_code}+canvas"`, so the
rule above (`readable_id` == `ContentFile.run.run_id`) holds for every source and the receiver
needs no per-source branch to translate it. Sending the resource-level id would make the §4 prune
match no Canvas files at all.

**Superseded 2026-12-01 for Canvas** (see §7): no Canvas sender posts this payload. The same id is
the views' `run_readable_id` / `run_id`, built by the `canvas_run_readable_id` dbt macro, and Learn's
Canvas sync reads it from there.

## 3. Receiver behaviour

For each entry, enqueue a **scoped** pull rather than doing work in the request:

```python
SyncOpenEdXContentFilesTask.apply_async(
    kwargs={
        "source": source,
        "readable_id": readable_id,
        "expected_count": content_file_count,
    },
)
```

with `SyncOCWContentFilesTask` for `ocw`. Respond `200` once enqueued — the webhook acknowledges
receipt, not completion, matching the existing handlers.

An entry naming an unknown/unsupported `source` is logged and skipped, not 500'd, so one bad
source cannot reject an otherwise-valid batch. (Same resilience rule the `learning_resources`
handler uses.)

**Per-run lock.** Two scoped pulls for the same `(source, readable_id)` can be in flight at once — a course
exported twice in quick succession, or a retried POST. Without coordination, an
earlier-started/later-finishing pull can prune based on a result set that predates a
later-started/earlier-finishing pull's upserts, unpublishing files the other pull just added, with
nothing to correct it until the next export. **Decision: serialize scoped pulls per
`(source, readable_id)`** (a lock keyed on the same pair the §4 prune filters on, since `run_id`
alone is not unique across sources) rather than a staleness check against a payload timestamp.

The lock is acquired **non-blocking**. A task that finds it held does not wait inside the worker:
it re-queues itself with a countdown (`self.retry(countdown=...)`) under a max-retries cap, and on
exhausting the cap logs and gives up, leaving that run to §7's daily reconciliation sweep. A
blocking acquire would hold a Celery worker slot for the length of the other pull, and an N-course
sweep landing on busy keys would starve the queue, the same shape as the §5 outage. Discarding the
second pull as redundant was considered and rejected: it is only redundant if the second publish
landed before the first pull read the view, and a re-export that lands mid-pull would otherwise be
lost until the daily sweep.

These tasks subclass `BaseWarehouseETLTask` from
[mit-learn#3807](https://github.com/mitodl/mit-learn/pull/3807)
(`learning_resources/lib/warehouse.py`), which already provides the StarRocks connection,
`iter_rows`, and the watermark bookkeeping (mit-learn#3566, the earlier Trino-backed version, was
closed in favor of #3807's StarRocks rewrite).

**Open for the implementer:** `iter_rows` currently only filters on `last_modified` (the
incremental path) and `BaseWarehouseETLTask.run()` discards `**kwargs`, so neither supports a scope
predicate yet. Landing the scoped pull needs new code on the mit-learn side: a scope predicate
parameter on `iter_rows`, `run()` forwarding `source`/`readable_id` through to it, and confirming a
scoped run does not advance the incremental watermark. Not designed here since it's mit-learn-side
work.

## 4. The scoping problem — the part that needs new code

`BaseWarehouseETLTask` has exactly two modes, and **neither is what this needs**:

| mode | `since` | prunes? |
|---|---|---|
| `full_refresh=True` | `None` | yes — "the only mode that ever sees deletes/unpublishes upstream" |
| `full_refresh=False` | last watermark | **no** — "a partial pull must never be treated as the complete state of the source" |

A per-course trigger needs a **third mode: scoped full refresh.** Within one course it *is* the
complete state — a file removed from that course must be unpublished — but globally it is not, and
pruning globally from a single-course pull would unpublish the entire corpus.

So the prune predicate must be scoped to the same key as the fetch:

> prune content files whose `run.run_id == readable_id` **and**
> `run.learning_resource.etl_source == source` **and** which are absent from this result set —
> never anything outside that course.

Both fields are needed: `run_id` alone is not unique across sources (Open edX run keys and Canvas
course/run pairs can collide), so the warehouse view must expose `etl_source` alongside the scope
key for the receiver to filter on (see §9).

**"Unpublish" is the same soft delete for every source.** A removed file is set
`published=False` by `load_content_files`'s prune, Canvas included: the legacy Canvas path
(`sync_canvas_archive` in `learning_resources/etl/canvas.py`) calls `load_content_files` like the
other sources and never hard-deletes a `ContentFile` (its tutor problem files, a separate model,
are replaced outright by `load_problem_files`). The sources differ in what reaps those rows:
- `cleanup_deleted_content_files` deletes unpublished files after `CONTENT_FILE_RETENTION_DAYS`
  for the sources in `RESOURCE_FILE_ETL_SOURCES` (`learning_resources/etl/constants.py`: `ocw`,
  `mitxonline`, `xpro`). `mit_edx` left that list when mit-learn #4193 retired its ingestion
  (2026-10-30), so nothing reaps an unpublished `mit_edx` file either.
- Canvas is not in that list, so on mit-learn main nothing reaps an unpublished Canvas file.
  mit-learn #4416 adds Canvas to the cleanup only while the warehouse owns both `canvas`/`course`
  and `canvas`/`content_file` (`cleanup_content_file_etl_sources` in
  `learning_resources/tasks.py`). Under the legacy pipeline the rows stay, because
  `run_for_canvas_archive` reloads a run whose files are all unpublished, and reaping them would
  leave that run empty until its archive changes.

The scoped prune therefore needs no per-source branch: it unpublishes, and the cleanup above decides
when the row goes. `RESOURCE_FILE_ETL_SOURCES` also scopes search reindexing (it is the base of
`REINDEX_CONTENT_FILE_ETL_SOURCES`, read by `learning_resources_search/tasks.py`), which is why #4416
adds Canvas to the cleanup with its own function and leaves that list alone.

_Corrected 2026-12-02:_ an earlier version of this section said Canvas hard-deletes its files and
had the prune hard-delete them too. Neither mit-learn main nor #4416 does that. It also listed
`mit_edx` in `RESOURCE_FILE_ETL_SOURCES`, which mit-learn #4193 removed.

This is the full-sync hazard of any pull that prunes what it did not read, at the
granularity of one course, and it needs a guard.
`content_file_count` in the payload is that guard: the platform states how many rows it published
for this course, and the task compares that against what it actually reads back from the warehouse
view for the same scope key. Since both numbers come from the same publish event, any gap between
them is a read-consistency skew (StarRocks/Iceberg catalog cache not yet refreshed, a dbt rebuild
of the view in flight, etc.), not a legitimate content change — a course that really did shrink
would already show the smaller count in `content_file_count` itself.

**Decision: any mismatch, not just a "material" one, skips the prune** (still upserts the rows it
did read). The task never aborts the pull outright on a count mismatch. This is the strict
direction on purpose — the alternative (tolerating a small gap) risks unpublishing files that
still exist but weren't visible yet in the read, which is exactly the podcast-migration failure
mode above; the cost of being strict is that pruning stalls on any catalog-timing hiccup rather
than unpublishing the same run's missing files, so a lingering-stale-file backlog needs some other
cleanup path (not designed here) rather than relying on this guard to eventually catch up.

**Where the count comes from, as built (2026-12-01).** Learn's content-file syncs
(`learning_resources/etl/warehouse_content_files.py`) read one aggregate row per run from the view
and pass its `row_count` to the run's load as the expected count, so for a sync-queued load both
numbers normally come from the same view build (a rebuild can land while a load waits on its run's
lock, and a mismatch then skips the prune): the check catches a read that comes back short of the
aggregate, not a build that dropped files. A same-size or shrinking build is caught instead by
the load's per-run key check (more than 10% of the run's published files, or 10 files for a run
under 100, by key) from mit-learn#4222. This is how open question 3 was settled.

**Still open:** a course legitimately going to zero files has no explicit override path — as
written, the strict-mismatch guard above also blocks that case (0 read vs. non-zero
`content_file_count` is the largest possible "mismatch"), so a real empty-course prune needs its
own signal, not decided here.

## 5. Cadence — per asset, not one global answer

Cadence is chosen per sending asset via Dagster automation conditions / freshness policies, not a
hardcoded cron. The three existing senders (openedx, edxorg, canvas) are already partitioned per
course, so per-partition triggering needs no restructuring there; OCW's new sending asset (§8) will
need this designed from scratch.

**⚠ Constraint learned the hard way.** `dg_projects/openedx/openedx/assets/openedx.py:194`
documents an outage caused by exactly this:

> Deliberately carries no `automation_condition`. An AutomationCondition is evaluated per
> *partition*, so an hourly cron on a 3,500-partition asset asks for 3,500 observation runs an
> hour — and because the observe function sweeps the whole deployment regardless of which
> partition its run was requested for, each of those runs re-fetched every course. That is O(N²)
> against the LMS and it saturated the run queue to the point where no export ran at all.

The mitigation was `courseware_observation_sensor`: one sweep per tick, reporting versions
directly, with no run in between.

**Rule:** a per-partition `AutomationCondition` is safe only where *evaluating* it is genuinely
per-partition and cheap. Where evaluation sweeps globally, use a single sensor that batches into
one N-element POST instead. Prove the evaluation cost before attaching a condition to a
high-cardinality partitioned asset — this asset graph has already been taken down by getting it
wrong.

Existing pattern to build on: `_DBT_AUTOMATION_CONDITION = upstream_or_code_changes()` in
`dg_projects/lakehouse/lakehouse/assets/lakehouse/dbt.py:39`.

**Canvas, decided 2026-12-01:** the cadence is per view build, not per sending asset. The Canvas
export asset fires before the export reaches the warehouse, so it is the wrong trigger (§7). The
batching the rule above asks for comes from `warehouse_views_rebuilt`, which sends one POST per set
of rebuilt views.

## 6. Deletes

`/api/v1/webhooks/content_files/delete/` (`ContentFileDeleteWebhookView` →
`process_delete_content_file_request`) deletes a whole `LearningResource` by `course_id` prefix.
That is course-level and orthogonal to extracted-file sync, so **it is out of scope here and stays
where it is.** Per-file removal within a still-live course is handled by §4's scoped prune, not by
a delete webhook.

The handler runs as the legacy pipeline: it returns without writing unless legacy owns the
source's `course`, so once a source's `course` flips it does nothing for that source, Canvas
included. That costs nothing known today, because nothing sends it:
- A GitHub code search of the mitodl org for `content_files/delete` (2026-12-02) finds mit-learn's
  route and OpenAPI diff ignore list, a generated client in `load-testing`, and this document.
- Production APISIX access logs (`{namespace="operations", container="apisix"}`) have one request
  to the path from 2026-11-02 to 2026-12-02: a `curl` POST from outside on 2026-11-13 with no
  valid signature, refused with a 403. The same logs have 83 requests to `content_files/` in the
  last day of that window, so the path would show if anything called it.

The endpoint came with mit-learn #2374 (hq#7810), which also scheduled `sync_canvas_courses`
weekly. That sweep unpublishes Canvas courses whose archives are gone. After the flip,
`SyncCanvasContentFilesTask`'s daily sweep unpublishes a course that
`integrations__learn__canvas_courses` no longer lists. Neither deletes the course the way the
webhook would (`resource_delete_actions`): an unpublished course and its files stay in the
database.

## 7. Coexistence and retirement

Both paths run simultaneously; each sender moves independently.

1. Land the endpoint + the two pull tasks. No sender changes. Nothing happens yet.
2. Move senders one at a time — swap `notify_course_export` for the new client method on that
   asset. Rollback is reverting one asset.
3. Once all four (openedx, edxorg, canvas, **and** OCW — see §8) are on the new path, delete
   `ContentFileWebhookView`, `process_create_content_file_request`, the `ETLSource.canvas` branch,
   and `notify_course_export`.
4. `content_files/delete/` survives that retirement (§6), though it writes nothing for a source
   whose `course` the warehouse owns.

Because Canvas migrates, the `ETLSource.canvas` branch in the current handler is transitional, not
permanent.

**Decided 2026-12-01: Canvas has no per-run sender, and keeps `content_files/`.**

- The trigger is the view rebuild, not the export. `delivery`'s `canvas/course_content_metadata`
  asset runs right after the Canvas export, before `canvas_content` loads it and before
  `integrations__learn__canvas_content_files` is rebuilt. A POST from there would make Learn pull
  the previous build, and the asset has no warehouse count to send. Instead
  `warehouse_views_rebuilt` (`dg_projects/delivery/delivery/assets/learn_warehouse_views.py`) names
  `integrations__learn__canvas_courses` and `integrations__learn__canvas_content_files` when they
  rebuild, and Learn maps them to `SyncCanvasContentFilesTask`. That sync reads the course view
  and one aggregate row per run from the content-file view (two warehouse queries), writes every
  course, sweeps the removed ones, and queues a load only for the runs whose fingerprint changed.
  Its daily beat stays as reconciliation.
- `content_files/` stays live for Canvas after the flip, for tutor problem files. They hold
  solutions, so no warehouse view carries them until there is a restricted layer for them, and we
  decided on 2026-12-01 that Learn keeps reading them from the archive until then. That needs a mit-learn
  change (branch `tmacey/canvas-tutor-files-stay-legacy`, not merged as of 2026-12-01) giving them
  their own ownership key, `canvas`/`tutor_problem_file`, which stays `legacy`, and making
  `ingest_canvas_course` load only the archive's tutor problem files once the course and content
  files move. Until it lands, `ingest_canvas_course` skips Canvas entirely after the flip and tutor
  problem files stop updating, so the Canvas flip waits for it. The export asset keeps calling
  `notify_course_export` either way. Step 3's retirement of the `ETLSource.canvas` branch waits for
  the restricted layer.
- Latency is the same as the per-run sender would have had: Learn sees a change after the daily
  `canvas_content` load and the view rebuild, up to a day after the export, where the legacy path
  takes minutes. Once the tutor-file change above lands, a new course's tutor problem files wait
  longer: at export time the warehouse has not written its run yet, so they load at the next
  export or the weekly `sync_canvas_courses`.
- `extracted_content_files/` has no Canvas sender. Whether OCW and Open edX use it or the same
  view-rebuild trigger is open.

**Self-healing after cutover.** This design is purely event-driven — nothing else re-triggers a
pull. mit-learn's `import_all_*_files` Celery beat sweeps currently provide a backstop against a
dropped webhook POST by periodically re-pulling everything regardless of what triggered it; once
those retire, a dropped POST would leave that run stale indefinitely with no automatic recovery.
**Decision: a daily reconciliation sweep on the Learn side**, not a platform-side re-announce —
now that the "ETL" on Learn's end is just a SQL pull against the warehouse view rather than
downloading and parsing an archive, a full sweep is cheap enough to run on a schedule without the
O(N²) hazard §5 warns about (that hazard is specific to re-triggering the *extraction* side, not
reading an already-materialized view).

## 8. OCW has no sender at all

**Update 2026-10-03: the extraction and the view exist; the sender still does not.** The
`ocw_content` dlt source in the `data_loading` location reads the OCW live bucket daily (04:35 UTC),
re-reads only the courses whose objects changed, and feeds `integrations__learn__ocw_content_files`.
That is the second trigger candidate below at a daily cadence: it learns of a publish or an unpublish
from the bucket, up to a day late. Nothing yet tells MIT Learn a course's files changed, and the
latency question below is still open.

The three senders are openedx, edxorg and canvas. **There is no OCW content-file sender anywhere
in `dg_projects`, and no OCW dg project** — OCW's only Learn-facing model is the course-level
`integrations__learn__ocw_courses` (Cohort 1). So OCW needs a *new* sending asset built regardless
of anything above; it cannot ride the existing mechanism.
Tracked by `tk-ocw-text-extraction-assets-integrations-learn-oc-8ff9b4`.

**What triggers it, and what happens to the existing Learn-facing webhook.** Today Concourse
notifies Learn directly when an OCW course publishes, and Learn downloads from S3 and extracts it
itself; after this change the platform does the extraction, so the platform — not Learn — needs to
learn a course published. Narrowed to two candidates, not yet decided between them:
- Concourse's publish step calls a new platform-side endpoint instead of (or alongside) Learn's.
- A Dagster sensor watches the OCW S3 bucket directly for new/changed course exports.

(Polling OCW Studio's `publish_date` column already in the warehouse was considered and set aside
— the two options above stay closer to the current push-based, low-latency model.)

**Decided 2026-10-19: the bucket sensor.** `ocw_content_publish_sensor` (data_loading,
`defs/ingestion/ocw_content_sensor.py`) polls every five minutes and requests one load scoped to
the courses published since its last tick. It ships stopped. The reasons:

- The platform can ship it alone. The webhook needs a receiver, and nothing in the platform
  accepts a call from ocw-studio today: it means a new authenticated endpoint (or a queue the
  sensor reads) built in ol-infrastructure. On the sending side ocw-studio needs no code: `OpenCatalogWebhookStep` posts
  `{"webhook_key", "prefix": "<site url>/", "version": "live"}` to every URL in
  `OPEN_CATALOG_URLS`, after the upload and the CDN purge, so adding a platform URL there is a
  config change in ocw-studio's environment.
- The bucket has a cheap publish signal. An online publish writes the course's
  `courses/<slug>/data.json` with the rest of its build (for the 39 courses published 2026-10-16
  to 2026-10-19 the last object landed at most 3 s after it), so the `LastModified` of that one
  object is the course's last publish. One HEAD per course (2,603 prefixes, 2,590 with a
  `data.json`) took 16 s from a laptop with 32 in flight, against 206 s and 456 requests for a
  listing of all 455,605 objects. At five minutes that is ~750,000 HEAD requests a day.
- `LastModified` only says _when_ to look. Whether a course changed is still decided by its ETag
  digest against the newest version in `raw__ocw__s3__course_content`, so a publish or a mass
  rebuild that rewrites identical bytes costs one listing of the course and no Tika calls.
- The bucket is in our AWS account (`ocw_site` stack in ol-infrastructure), so S3 event
  notifications to SQS are possible. They would cut the five minutes to seconds but need a queue,
  an EventBridge rule and IAM for the Dagster role. The scoped load below is what either trigger
  calls, so moving to events later changes only the sensor.

How a scoped load behaves (`ocw_content_source(courses=[...])`):

- It reads a named course only when its digest changed (`force={...}` reads the courses it names regardless, once
  each; the `ol/force_reread: true` run tag sets it to the run's partitions). The
  rows it writes carry the new digest, so the sweep, which reads the same rows, skips it.
- It never unpublishes. A named course gone from the bucket, or whose prefix has no `data.json`,
  is skipped: it does not mark the prefix empty, does not count toward the 10% limit, and runs on
  its own dlt pipeline, so it cannot move the sweep's resume point. Only the sweep, which has seen
  the whole bucket, settles those.
- It stops at the byte budget like the sweep, and the asset drains it, so a large named set is
  safe to request. A course's load is a partition of `ocw/course_content_load`, so one
  course or a named set is a materialization or a backfill from the UI, and a backfill of
  many is one run.

How the sensor and the sweep stay out of each other's way:

- A load learns what it knows about a course from that course's rows, which commit with the load
  that wrote them, so loads of different courses cannot lose each other's change detection. dlt
  state holds only what the sweep alone writes: its resume point, the unpublish count and the
  prefixes it saw empty.
- The raw table's asset stays unpartitioned, and a course's load is a partition of
  `ocw/course_content_load`, which reports a materialization of the table. With 100 or more
  upstream partitions Dagster drops a dependency from data versioning, and the models below the
  table rebuild on its data version.
- Runs still go one at a time, so they do not contend to commit to one Iceberg table. The sensor
  waits while a sweep or course load is running, and the schedule ticks hourly from 04:35 to 09:35
  and starts the day's one sweep at the first tick nothing is running. A load started by hand from
  the UI is not seen by either.
- More than 50 courses written per poll interval is a mass rebuild (138 courses per five minutes at
  the median on 2026-10-14; the busiest day of single publishes since had 30). The sensor skips
  those and the sweep reads them. The limit scales with the window, so the publishes that piled up
  while a load ran are not taken for a rebuild.
- The cursor moves when a run is requested, so the courses of a scoped run that fails wait for the
  next sweep.

The load does not reach the Learn views by itself. `stg__ocw__s3__course_content` was built only by
the 06:00 `non_airbyte_staging_daily` job, so a scoped load measured on 2026-10-23 sat in raw until
the next day's build. `ocw_learn_automation_sensor` (lakehouse, 1-minute tick) now owns the staging
model, both OCW intermediates and both Learn views (`integrations__learn__ocw_courses`,
`integrations__learn__ocw_content_files`), and requests all five in one dbt run on the tick after
any `ocw_content` load. Telling Learn a course changed is the sender this section is about, which is
still not built; Learn picks up the rebuilt views on its own sync schedule.

`int__ocw__live_courses` keeps a course only when ocw-studio's database has a site at its path with no
`unpublish_status`, and that database reaches staging through the Airbyte sync. ocw-studio sets
`url_path` on a site's first publish request (draft or live) and clears `unpublish_status` on a live
publish request. So a course whose first publish is a live one, or a course republished after an
unpublish, stays out of the views until the next ocw-studio staging build, and the sensor rebuilds
the views on the tick after it. That build ran at 00:08, 06:06 and 18:06 UTC on 2026-10-25, so the
wait can be up to 12 hours. Updates to a course that is already published are not affected.

Unpublish is unchanged: the platform learns of it from the sweep, up to a day late. Learn's own
webhook still unpublishes immediately.

Whichever is chosen, it needs to account for **unpublish**, which the existing Learn-facing webhook
also handles and which happens immediately today. If that webhook is retired outright, the platform
side needs an equivalent immediate signal for a course being unpublished — the §7 daily
reconciliation sweep is not a substitute for that latency. Not designed here.

## 9. Warehouse views the tasks read

| Task | View |
|---|---|
| `SyncOCWContentFilesTask` | `integrations.integrations__learn__ocw_content_files` |
| `SyncOpenEdXContentFilesTask` | `integrations.integrations__learn__content_files`, then `integrations.integrations__learn__content_file_units` for the run's units (`Unit`, `UnitContentFile`), which Learn's archive ETL builds after the files |
| Canvas's content-file task | `integrations.integrations__learn__canvas_content_files`, and `integrations.integrations__learn__canvas_courses` for the course and its run: `ingest_canvas_course` writes both from one archive, so `canvas`/`course` and `canvas`/`content_file` flip together |

Each content-file view must expose at minimum the scope key, `etl_source` (needed by the
§4 prune predicate to disambiguate scope keys across sources), plus the `ContentFile` fields MIT
Learn persists — `key`, `title`, `description`, `url`, `file_type`, `content`, `content_title`,
`content_author`, `content_language`, `content_type`, `image_src`, `uid`, `edx_module_id`,
`source_path`, `file_extension`, `checksum` — and a `last_modified` for the incremental (`since`)
path. Column names must match `learn_marts_contract.md` conventions.

**Naming: `run_readable_id`, not `readable_id`.** This view is one row per file, so its own
identity column is `key` (the `ContentFile` key). Calling the scope-key column `readable_id` here
would clash with §2's `readable_id`, which is the payload's course/run-level field — despite both
naming the same underlying value, this is one row per *file* using a column that reads like the
row's own key. Name it `run_readable_id` to keep the two unambiguous.

## 10. Checklist before enabling any source

- [ ] `readable_id` derivation verified identical on both sides for that source (§2)
- [ ] Scoped prune proven to touch only the named course (§4)
- [ ] `content_file_count` guard exercised against a deliberately short read (§4)
- [ ] Evaluation cost of the chosen automation condition measured, not assumed (§5)
- [ ] Parallel-validation diff between the Celery-extracted and platform-extracted text reviewed —
      Tika output will not be byte-identical to whatever the legacy path produced, so agree what
      counts as an acceptable delta *before* cutover rather than during it

---

## Open questions

1. ~~Abort vs skip-prune on count mismatch~~ — decided (§4): any mismatch skips the prune, never
   aborts.
2. **Batch size ceiling** for the N-element form. Unbounded lists make one failed POST lose a whole
   sweep; a cap turns it into partial progress.
3. ~~Does `expected_count` belong in the task signature or re-read from the view?~~ — decided
   2026-12-01 (§4, "Where the count comes from, as built"): the syncs re-read it from the view, and
   the per-run key check covers a build that drops files.
4. **Explicit override for a legitimate zero-file course** (§4). The strict count-mismatch guard
   has no way to distinguish "real content lost" from "this course now legitimately has zero
   files," so a genuine empty-course prune needs its own signal — not designed here.

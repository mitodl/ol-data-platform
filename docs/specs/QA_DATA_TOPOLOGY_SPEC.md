# QA/Production Data Topology — Spec Resolution

**Status:** Spec (accepted — resolves the RFC's blocking open questions; RFC moved Draft → Accepted 2026-08-05)
**Project:** `wp-qa-production-data-topology-per-layer-scoping-an-eaa435`
**Epic:** `tk-epic-rfc-12711-qa-production-data-topology-imple-cab58f`
**RFC:** [mitodl/hq#12711](https://github.com/mitodl/hq/discussions/12711) — QA/Production data
topology, per-layer source scoping and union-completeness contracts
**Related RFC:** [mitodl/hq#12319](https://github.com/mitodl/hq/discussions/12319) — the YAML
ingestion inventory this spec extends
**Code pinned at:** `0ce61fb8cbc0ab51547980e263f9e9da23333cbe`

RFC 12711 chose Option 3 (per-layer scoping + declared union-completeness contracts) but left
two questions marked **Blocking**, one gating step 5 and one gating step 6. This document
resolves both, specifies the Local-1 per-environment strategy schema, and records a third
config defect of the same class that the RFC audit did not capture.

It does not revisit the Option 3 decision.

---

## 1. Resolved: mirror freshness semantics (RFC open question 1 — blocking step 6)

> *Does a mirrored singleton track production on a schedule, or is it pinned to a snapshot
> that changes only on explicit refresh? A moving mirror makes QA results irreproducible; a
> pinned one goes stale in the same way the current lake did.*

**Decision (revised 2026-10-22): the mirror is a materialized copy, refreshed monthly on a
schedule and by hand when QA needs a newer one, with a declared maximum age asserted against the
current time.** The first version refreshed only on explicit request; see "Scheduled monthly"
below for why that changed.

### The RFC's dichotomy is false

"Pinned to a snapshot" is not an available option in the sense the question implies. Production
Iceberg snapshots are expired on a schedule — `RAW_LAYER_GROUP_CONFIGS` in
`packages/ol-orchestrate-lib/src/ol_orchestrate/lib/iceberg_maintenance.py:119-128` sets
3 days for the `raw__*__app` groups, 14 for `raw__thirdparty__salesforce` and
`raw__thirdparty__zendesk_support`, 7 by default, and `src/ol_dbt/dbt_project.yml:198-203`
sets `snapshot_retention_days: 7` for dbt-built models. A QA reference held against a pinned
production snapshot ID therefore dangles after 3–14 days. Iceberg time travel cannot express
the pin the question is asking for.

A physical CTAS copy into `ol_data_lake_qa` — which is what RFC step 6 already specifies — **is**
the pin, and it is the only durable one. So the real question is not "pinned or moving" but
"what refreshes the copy, and what makes its age visible".

### Scheduled monthly, not only on request

The first version of this decision refreshed only on explicit request. It gave three reasons:
a moving mirror makes a QA result impossible to re-derive, every refresh is another copy of
production PII into QA that should be attributable to a person, and the singleton sources change
slowly enough that tracking them buys nothing. It was reversed on 2026-10-22 because two
failures followed from it.

1. The copy logic was never exercised. A mirror selects a fixed column allowlist from
   production, so a production column dropped or renamed out from under it breaks the CTAS, and
   an on-request mirror finds out only when someone needs fresh data. #3004's studentmodule
   mirror merged on 2026-10-16, and the 2026-10-21 observation shows no QA copy of it.
2. The staleness backstop below never fired by itself. The contract check measures a copy's age
   at the committed observation's `observed_at`, that observation is refreshed by hand, and
   `qa_observation_drift` fails only when a table's emptiness changes. A copy that only gets
   older prompted nothing.

The original reasons hold up less well than they looked. Most of QA is loaded daily from QA's
own deployments, so QA results were not reproducible anyway. Only a model reading nothing but
mirrors gained from a fixed copy, and each copy's Iceberg snapshot time still records which copy
a result read. The PII reason holds in part: the copy sits in QA continuously either way, and
what a schedule adds is new production rows (masked by the allowlist) arriving without a person
deciding it.

What runs now, all from production:

- `qa_mirror_monthly_schedule` (06:00 UTC on the 1st) materializes every `qa_mirror` asset, at
  most 3 at a time within that run (a refresh by hand alongside it is not counted). Monthly sits
  inside every unit's `mirror_max_age_days` (90 for all twelve mirror units as of 2026-10-22).
- Each mirror asset carries a `copy_plans_against_production` check that renders and `EXPLAIN`s
  every table's copy without running it. `qa_mirror_plan_daily_schedule` runs the checks at
  11:00 UTC, so an allowlisted column production no longer has, or a `where` naming a column or
  function it cannot resolve, fails within a day. A `where` wrong only through an implicit cast
  still plans (§8) and fails first in the monthly CTAS. The check raises rather than returning a
  failed result, so it reaches Sentry through the failure hook.

A refresh by hand is still there for when QA needs a newer copy than the last tick.

### Staleness is declared and asserted

Undetected staleness is how the previous QA lake died, so the schedule is not the only guard.
The expectation is declared and asserted:

- The inventory entry for a `mirror` unit carries **`mirror_max_age_days`** (required; no default,
  so it is a decision per unit rather than an inherited accident).
- The copy's Iceberg snapshot time is its copy-completion time.
- The union-completeness check (§2) reads that time from the committed observation and reports a
  mirror older than its declared maximum as a **stale-mirror** finding, at the same severity as
  an empty branch.
- `qa_observation_drift`, daily in QA, fails when a copy is older than its unit's maximum
  measured from now. This is the half that fires without anyone refreshing the observation.

**Consequence for step 6:** the mirror asset is an unpartitioned Dagster asset with no
`AutomationCondition`. The schedules above are what refresh and exercise it.

---

## 2. Resolved: contract enforcement strength (RFC open question 5 — blocking step 5)

> *Should a declared-but-empty QA branch fail the build, or warn? Failing is safer but will
> block QA builds whenever any single upstream layer lapses, which given the observed failure
> rate may be frequent enough to encourage bypassing.*

**Decision: neither. A baselined ratchet — the pattern this repo already runs.**

`ol-dbt validate` has solved this exact tension once already.
`_check_dimensional_layering` (`src/ol_dbt_cli/ol_dbt_cli/commands/validate.py:547-602`)
treats new violations as `ERROR`, collapses known ones listed in
`dimensional_layering_baseline.txt` into a single `INFO` summary, and treats baseline
entries that no longer occur as `ERROR` so a removed entry cannot return unnoticed. `--update-baseline`
(`validate.py:997-1004`) rewrites the file. `_check_pk_test_coverage` documents the same
intent explicitly: warn now, "promote to ERROR once the outstanding models are covered
(mirrors the dimensional_layering baseline approach)".

The RFC's worry — that hard failure "may encourage bypassing" — is precisely what the baseline
defuses. A bypass becomes a reviewable line in a committed text file rather than a habit of
skipping the check.

### Two findings, deliberately different severities

The question conflates two things that fail for different reasons and deserve different
treatment:

| Finding | Cause | Severity | Baselineable |
|---|---|---|---|
| Model declares a `qa_branch` absent from the inventory, or whose `strategies.qa` is `omit` | Declaration contradicts declaration | `ERROR` | **No** |
| Model declares a `qa_branch` whose strategy is `ingest`/`mirror`, but the unit is empty, a table's rows can't be counted (uncounted), or the mirror is past `mirror_max_age_days` | Operational lapse upstream | `ERROR` if new, `INFO` if baselined | **Yes** |

The first is a spec bug. It is always fixable by editing text, needs no ingestion work, and
cannot be caused by an upstream outage — so there is no legitimate reason to tolerate it and
no bypass to accommodate. Making it unbaselineable keeps the two declarations honest against
each other, which the RFC identifies as "the actual deliverable".

The second is the case the RFC is worried about. Baselining it means a lapsed layer is
acknowledged in `qa_branch_baseline.txt` with a reviewable diff, QA builds keep running, and
the resolved-entry `ERROR` forces the baseline back down once a refreshed observation shows a layer repaired.

### Where it lives

A new `qa_branch_contract` check in `ol-dbt validate`, alongside checks 1–5. It already has
the `Severity` enum (`validate.py:58-61`), the error/warning/info split, `--format json` for
CI, and baseline load/write plumbing (`validate.py:1291-1374`). Step 5 wires a new check into
existing machinery rather than building a CI step from scratch.

**Consequence for step 4:** the per-model contract needs both halves of the distinction, so
`meta.qa_branches` entries name `(deployment, layer)` pairs — matching the inventory's key
exactly — and `meta.qa_buildable: false` suppresses the check entirely for models that have no
QA-buildable form. A model that is `qa_buildable: false` must not also declare `qa_branches`;
that combination is itself an unbaselineable `ERROR`.

### Step 4 as built (2026-09-16)

The keys live in `config.meta`. A model is a union, and so must declare one of them, when it
sits outside `staging/` and its manifest lineage reaches more than one inventory unit (a source
maps to the unit declaring its `raw_table`; retired and dbt-built sources map to none). The
`qa_branch_contract` check in `ol-dbt validate` enforces that, plus the shape rules above and one
more: a declared branch must be upstream of the model. It runs globally in `dbt_pr_ci.yaml`,
because a union gains a branch through an edit to an ancestor that `--changed-only` never selects.
Checking declarations against `strategies.qa` and against what QA holds is still step 5's, and
extends the same check.

The initial 168 declarations list the `scoped` units that can reach each model's output,
singletons excluded. Table lineage alone over-counts: `dim_contract` reads `dim_organization`
but keeps only `platform = 'mitxonline'`, so xPro rows never reach it. Each model's SQL was
read for its union arms, platform filters and platform-keyed joins (including joins on
platform-hashed keys such as `course_pk` and `instructor_pk`), and those facts were propagated
per platform through the DAG. That narrowed 25 models. A unit that only enriches columns still
counts: MicroMasters exam runs set semester and passing grade on MITx Online rows of
`dim_course_run`, so an empty MicroMasters branch changes that model's output. Joins the review
could not show to be platform-scoped were kept, so the lists err toward over-declaring. This is
the RFC's intended QA topology, not the measured one. Nearly every unit is still
`strategies.qa: omit`, so most declarations contradict the inventory today, on purpose: step 5's
unbaselineable finding is what forces step 3 to decide each branch, either by marking the unit
`ingest`/`mirror` from measured state or by dropping the branch from the models that declare it.

`irx/bigquery` was reclassified `scoped` → `singleton` in the same change. Its tables are
`raw__irx__edxorg__bigquery__*`, staged under `staging/edxorg`: edX.org data delivered through
IRx's BigQuery, with no QA counterpart. Left `scoped`, it would have been declared a QA branch
of 135 models.

### Step 5 as built (2026-09-18)

Both rows of the table above are now part of `qa_branch_contract`.

The first row needs only text. A declared branch that no unit declares, or whose unit is
`strategies.qa: omit`, is an ERROR on every model that declares it. After step 3 no declaration
hits this. Flipping `mitlearn/app_postgres` to `omit` fails 44 models.

The second row needs to know what QA holds, and the CI job has no AWS credentials. So
`ol-dbt inventory observe` reads the QA Glue database and each table's current Iceberg snapshot
(the same method as §7) for every table of an `ingest` or `mirror` unit, and writes
`ingestion/inventory/qa_observation.json`. That file is committed and CI reads it. A table counts
as empty when it is absent, not Iceberg, has no current snapshot, or has zero rows. Rows are
counted from the snapshot's `total-records`, or by a scan when it has position deletes. A table
whose rows can't be counted (equality deletes, a snapshot missing its record totals) is recorded
with its error and is an `uncounted` gap. A `qa_partial_tables` entry waives it as it waives an
empty one. A `mirror`
table is stale when its snapshot is older than `mirror_max_age_days` at observation time. Staleness
is measured against the observation time, not the CI run time, so an old observation can't
invent staleness. An observation older than 30 days is a WARNING. An observation of any database
other than `ol_warehouse_qa_raw` is an ERROR, because it would hide every gap.

A declared table the observation doesn't cover is an `unobserved` gap, not a warning. That is
what a branch looks like when a PR newly declares it, or flips its unit from `omit` to `ingest`,
which is when QA is least likely to hold it. The PR either refreshes the observation or baselines
the gap, and both are visible in review.

Only tables that a declaring model reads count, through manifest lineage. The baseline
(`ingestion/inventory/qa_branch_baseline.txt`) is keyed per table, not per branch: a model that
starts reading an empty table of an already-baselined branch is a new finding. New findings are
reported as one ERROR per branch. A baseline line that is no longer a gap is an ERROR as well,
so a closed gap cannot reopen unnoticed. `ol-dbt validate --update-qa-baseline` rewrites the baseline.

The first observation (2026-09-18) gives 48 baselined tables across 14 branches, all `empty`.
No `stale` finding can fire yet, because step 4 declared only scoped units and no model declares
a mirror branch. That changes once step 6 lands mirrors and models start declaring them.

The observation is refreshed by hand for now. A refresh that shows a table has emptied fails the
refresh PR, which is where the lapse should surface.

### Scheduled unions (2026-10-22)

`learn_integrations_qa_daily` builds `+tag:qa_scheduled` in QA unattended. Until now the check
refused the tag on any model reading more than one unit, because the baseline that lets a QA
build run past a lapsed branch is exactly what makes an unattended union come out partial.
MIT Learn's `SyncProgramCertificatesTask` needs `integrations__learn__program_certificates`,
which reads five units, so a tagged union is now accepted on three conditions:

- `qa_branches` names every unit the model reads, singletons included. Only a declared branch
  is compared with the observation, so a unit left out would be the silent one.
- Every table the model reads from those branches holds rows in the committed observation, and
  every mirror is within `mirror_max_age_days`. The baseline does not count here.
- An empty table may be listed in `qa_partial_tables` when the model's QA form can go without
  its rows. Each entry must be a table the model reads from a declared branch. The key is only
  valid on a tagged model (one reading a single unit is checked once it declares the key), and
  an entry QA holds again is an ERROR, so the next lapse of that table fails the check rather
  than building. It names tables rather than branches because the reason a lapse is harmless is
  specific to how the model reads that table: an upstream edit that starts reading another
  empty table of the same branch still fails.
- An entry waives only the missing rows. The table must still be observed as a present Iceberg
  table (no snapshot, or zero rows), because the model's staging parent selects from it and an
  absent relation fails the build. A mirror past `mirror_max_age_days` still fails too.

`ingest` units carry no age limit, so an ingested branch that stopped loading still passes; the
union is then consistent as of that branch's last load rather than missing it. A table that
empties after the observation is caught by `qa_observation_drift_daily` (05:00 UTC, before the
05:30 build), not by the build itself.

`integrations__learn__program_certificates` declares all five of its units. Until 2026-11-12 it
listed `raw__mitxonline__openedx__mysql__auth_user` as partial, because QA's whole MITx Online
Open edX unit was empty Iceberg shells from the 2026-09-08 conversion, and the view reads only
`auth_user` from it, through a left join in `int__mitxonline__users` that falls back to the
MITx Online app username. The `mitxonline_edxapp` dlt source loaded QA's own Open edX database
on 2026-11-12, so the entry was removed. Its other inputs held rows on 2026-10-21:
`mitxonline/app_postgres` loaded that day, `micromasters/app_postgres` last on 2026-09-14, and
the `edxorg/s3` and `irx/bigquery`
mirrors copied 2026-10-07, so they are inside their 90-day limit until 2027-01-05. Mirror age is
measured at observation time (§2), so nothing fails on that date by itself: the first observation
refreshed after it fails this model until the mirrors are refreshed. Without a refresh the
observation-age WARNING (30 days) is the signal. Since 2026-11-09 the edX.org input is
`edxorg/program_reports`, whose mirror copied 2026-11-01, in place of the retired `edxorg/s3`.
`irx/bigquery` was retired as frozen history on 2026-12-22, so its QA copy stays as of 2026-12-01
and neither the 90-day limit nor the QA observation covers it any more.

QA's copy of this view is not production's in kind, not only in size. The edX.org and IRx
inputs are masked mirrors of production (§8: usernames and emails hashed, names and addresses
redacted, year of birth nulled), while MITx Online and MicroMasters are QA's own apps. Learners
do not join across platforms the way they do in production. A QA rehearsal of the Learn task
checks that it reads, maps and writes rows, not certificate counts.

The edX.org tables this view's QA build reads from are also one learner in ten
(`user_id % 10 = 0` on the IRx `email_opt_in`, `mitx_person_course` and `mitx_user_info_combo`
and on the dlt `raw__edxorg__s3__program_learner_report`; the retired Airbyte
`raw__edxorg__program_learner_report` was sampled on `user id` the same way). The other edX.org
learner mirrors (`edxorg/mysql`, `edxorg/tracking_logs`) copy every learner, so a join from them
to these four is one-sided in QA.
QA's Trino cluster ran each stage of these queries as one task with a 4.48GB per-node limit,
and on 2026-10-27 the staging dedups of `mitx_user_info_combo` (15.1M rows) and
the program learner report (15.7M) each exceeded it when run alone. On the sample they peaked at
0.88GB and 0.93GB. The four take the same sample, so a sampled learner keeps all its rows in them.

---

## 3. Specified: per-environment strategy map (task Local-1)

Amends RFC step 2 before the inventory schema is finalized, so `local` is a first-class
environment rather than a retrofit. Per-entry shape:

```yaml
- deployment: mitxonline          # mitx | mitxonline | xpro | mitlearn | edxorg | ...
  layer: app_postgres             # mysql | mongodb | api | tracking_logs | fastly | app_postgres
  scope: scoped                   # scoped | singleton
  strategies:
    qa: ingest                    # ingest | mirror | omit
    local: fixture                # ingest | fixture | omit
  mirror_max_age_days: 30         # required iff any strategy is `mirror`
```

Three schema rules, each resolving a question Local-1 left open:

**`mirror` is not a legal `local` strategy** — rejected by the schema, not merely discouraged.
A laptop has no Vault path and no VPN route to a production read replica, and there should not
be one, so `local: mirror` is unimplementable rather than merely unwise. Encoding it as an
enum that omits the value answers the question once, in one place, instead of re-litigating it
per entry in review.

**`local: ingest` requires the unit to name a dlt source** — a validator rule, not a Step 5
cross-check. Airbyte cannot run in k3d, so `local: ingest` on an Airbyte-only unit is false on
its face. A unit that production still loads with Airbyte can declare it once its dlt source
exists, by carrying a `dlt:` block beside `airbyte:`. This belongs at inventory-parse time
because it is a property of the unit itself; it should fail even when no model references the
unit yet. Step 5's cross-check answers a different question (does a *model's* declaration
match the inventory).

**Singletons get `fixture` locally, and that is the intended forcing function.** With `mirror`
illegal and `ingest` impossible for a source with no local counterpart, `edxorg`, `emeritus`,
`global_alumni`, `salesforce`, and `zendesk` have exactly one legal local strategy. Local is a
cleaner forcing function for declaring seed data than QA was, because it has no production
escape hatch to fall back on.

---

## 4. New finding: the QA/production seam is a substring test on a target name

The RFC records two config defects. There is a third of the same class, and it widens defect 1
beyond what the RFC states.

`src/ol_dbt/models/b2b_analytics/_b2b_analytics__sources.yml:9-12` selects its source catalog
and schema with `{{ 'ol_data_lake_qa' if 'qa' in target.name else 'ol_data_lake_production' }}`
— a substring test. `STARROCKS_DBT_TARGET_MAP` maps **`"dev": "starrocks_qa_vault"`**
(`dg_projects/lakehouse/lakehouse/assets/lakehouse/dbt_starrocks.py:35-42`), and
`"starrocks_qa_vault"` contains `"qa"`. So a developer's local b2b build also reads the empty
`ol_data_lake_qa`, not just the QA deployment. The B2B models cannot be developed locally today
for the same reason they 500 in RC.

The root cause is that one string is being asked to answer two independent questions:

- **Which cluster do I connect to?** (`dev` → the QA StarRocks cluster, via port-forward)
- **Which catalog do I read?** (`dev` → production data, per the RFC's own observation that
  developing against production is the sanctioned working practice)

These genuinely differ for `dev`, which is why the substring test produces a wrong answer there.

**Consequence for step 1:** reconciling the two target maps is necessary but not sufficient.
Step 1 must also replace the substring test with an explicit variable — the source catalog
becomes a dbt var (e.g. `data_lake_env`) set per target, rather than inferred from the target's
name. Reconciling the maps while leaving `'qa' in target.name` in place fixes the QA deployment
and leaves `dev` broken.

### Direction for step 1

Map `qa` explicitly on both sides, to QA:

- `dbt.py:49-53` — add `"qa": "qa"` to the map and **remove the `default=` fall-through**,
  raising on an unrecognized `DAGSTER_ENVIRONMENT` instead. The fall-through is the actual
  defect; a future environment must not silently inherit production the way `qa` did.
- `dbt_starrocks.py:35-42` — already maps `"qa": "starrocks_qa_vault"`; apply the same
  no-default treatment, and set `data_lake_env` per target so `dev` reads production.

Two things to confirm before landing, neither visible from the repo:

1. `dbt_automation_sensor` (`dg_projects/lakehouse/lakehouse/definitions.py:441-453`) is
   defined with **no environment gate**. Combined with today's `default="production"`, a QA
   lakehouse code location running that sensor materializes dbt assets against the production
   Trino warehouse. Whether the sensor is actually running in the QA Dagster deployment is an
   instance setting and must be checked in the UI — if it is, this is a live production-write
   path from QA, and it is more urgent than the B2B failure that prompted the RFC.
2. QA dbt builds will produce empty or partial output until step 8 re-establishes the QA
   `app_postgres` layer. That is expected and is exactly the state the §2 contract is designed
   to make loud. Land step 1 with the baseline seeded from the measured gaps, not with QA
   builds expected to be green.

---

## 5. Remaining open questions (all non-blocking, unchanged)

RFC 12711's other three open questions are not resolved here and do not gate any step:

- **QA raw cleanup** (2,738 QA tables vs production's 2,090) — determines whether the inventory
  can be read as a completeness statement. Recommend deciding it during step 3, when the
  measured state is being transcribed anyway.
- **Per-user development schemas** (~40 `ol_warehouse_production_<username>_*`) — §3's
  `fixture`-only local topology is the constructive alternative, so this is best revisited
  after the Local-1..Local-5 chain lands rather than now.
- **`mitxresidential` scoping** — untouched by the pilot; needs a data-representativeness
  check on the QA Open edX deployment before `mitx` units can be marked `qa: ingest`.

---

## 6. Step status after this spec

| Step | Gate | Status |
|---|---|---|
| 1 — reconcile dbt targets | none | Ready; scope widened by §4 |
| 2 — inventory schema | RFC 12319 Terraform provider task | Blocked; §3 amends its schema |
| 3 — populate inventory | step 2 | Blocked |
| 4 — per-model contract | step 2 | Blocked; shape fixed by §2 |
| 5 — cross-check in CI | **was** open question 5 | **Unblocked by §2** |
| 6 — singleton mirror asset | **was** open question 1 | **Unblocked by §1** |
| 7 — narrow StarRocks grant | step 6 | Blocked |
| 8 — B2B pilot | step 1 | Blocked on step 1 only |
| 9 — engagement path | steps 5, 8 | Blocked |

---

## 7. Measured QA state and the strategies it set (step 3, 2026-09-17)

The tables below record QA as measured on 2026-09-17. They are not current: on 2026-11-12 dlt
sources began loading mitlearn, learn_ai and ocw studio's app databases and the mitx, xPro and
MITx Online Open edX databases into QA. `ingestion/inventory/qa_observation.json` holds what QA
raw holds now.

Every unit's `strategies.qa` now follows one rule:

- `ingest`: the unit is `scoped` and at least one model declares it in `meta.qa_branches`.
  keycloak is `ingest` too, since a dlt loader already writes it in QA.
- `mirror` with `mirror_max_age_days: 90`: the unit is a `singleton` with modeled tables. 90 days
  fits the quarterly partner drops; edxorg is frozen.
- `omit`: every other unit. No union model declares these, so they can't break a contract.

`ol-dbt inventory validate` now rejects `scoped` + `mirror` and `singleton` + `ingest`.

Most `ingest` and every `mirror` unit is empty or stale in QA. That's the gap step 5 baselines
(§2's second row), not a reason to mark the unit `omit`. Marking it `omit` would turn the `qa_branches`
declarations on 165 models into unbaselineable errors.

### How it was measured

- **Presence:** `aws glue get-tables` on `ol_warehouse_qa_raw` (2,766 tables) and
  `ol_warehouse_production_raw` (2,087), joined case-insensitively to each unit's
  `tables[].raw_table`. Glue stores names lowercased, and salesforce's inventory names are not.
- **Non-empty and snapshot date:** the current snapshot in each table's Iceberg
  `metadata_location` file, using `total-records` and `timestamp-ms` (`ol-dbt inventory observe`
  now scans a table with position deletes instead, since `total-records` counts deleted rows).
  Glue `UpdateTime` is
  useless here. 2,354 QA tables carry a 2026-09-08 `UpdateTime`, the date of the QA
  JSONL→Iceberg conversion (step 8), and 190 more carry 09-11 or 09-14. The conversion also wrote
  snapshot dates for the tables that held data. So a 2026-09-08 to 09-14 snapshot on
  a converted table dates the conversion, not the data. Converted empty shells have no snapshot
  at all.
- **QA loaders:** `bin/airbyte-inventory.py dump --environment qa`. The workspace has 28
  connections, 9 marked active. The public jobs API returns no job history for any of them. Only
  five target the Iceberg `S3 Data Lake` destination (xPro app DB, Bootcamps app DB, and the
  edxorg/Open edX course XML and API connections). The rest write the legacy JSONL Glue
  destination that neither StarRocks nor dlt can read. The QA Dagster sync schedules are stopped
  (step 8). So the only QA writers are the two dlt units.

### `ingest` (18)

"Present" counts tables in QA Glue out of those declared. "Non-empty" counts tables with a snapshot holding rows.

| Unit | Present | Non-empty | Modeled non-empty | QA loader | Gap |
|---|---|---|---|---|---|
| keycloak/app_postgres | 14/14 | 14 | — | dlt, writing 2026-09-17 | none |
| mitxonline/app_postgres | 64/64 | 64 | 50/50 | dlt, run by hand 2026-09-08; schedule stopped | not scheduled; unit still says `loader: airbyte` |
| micromasters/app_postgres | 39/39 | 39 | 28/28 | Airbyte, inactive, legacy destination | converted legacy data, no loader |
| xpro/app_postgres | 178/178 | 159 | 54/55 | Airbyte, active, Iceberg destination, no jobs | newest snapshot 2025-02-25 |
| ocw/app_postgres | 32/34 | 20 | 2/3 | Airbyte, inactive, legacy destination | converted legacy data, no loader |
| ovs/app_postgres | 25/26 | 0 | 0/6 | Airbyte, inactive, legacy destination | empty |
| mitx/mysql | 56/74 | 8 | 7/61 | Airbyte, inactive, legacy destination | nearly empty |
| mitxonline/mysql | 55/68 | 0 | 0/56 | Airbyte, active, legacy destination, no jobs | empty |
| xpro/mysql | 57/70 | 0 | 0/54 | Airbyte, inactive, legacy destination | empty |
| mitx/tracking_logs | 1/1 | not Iceberg | 0/1 | Airbyte, inactive | legacy JSON, data 2024-08-28 |
| mitxonline/tracking_logs | 1/1 | not Iceberg | 0/1 | Airbyte, inactive | legacy JSON, data 2024-08-28 |
| xpro/tracking_logs | 1/1 | not Iceberg | 0/1 | Airbyte, inactive | legacy JSON, data 2024-08-27 |
| mitx/api | 0/2 | 0 | 0/1 | none | never ingested |
| mitxonline/api | 0/2 | 0 | 0/2 | none | never ingested |
| xpro/api | 0/2 | 0 | 0/2 | none | never ingested |
| mitlearn/app_postgres | 0/98 | 0 | 0/9 | none | never ingested |
| learn_ai/app_postgres | 0/28 | 0 | 0/5 | none | never ingested |
| openedx/s3 | 0/1 | 0 | 0/1 | none | also absent from production raw |

### `mirror`, 90 days (11)

The step 6 mirror asset doesn't exist yet, so none of these has a mirror. What QA holds for
edxorg/s3 (2/6, non-empty) and irx/bigquery (4/4, legacy JSON) are pre-existing copies, not mirrors.

| Unit | Production present | Production newest snapshot |
|---|---|---|
| edxorg/api | 0/1 | absent |
| edxorg/course_structure | 4/5 | 2026-08-14 |
| edxorg/google_sheets | 1/1 | 2026-09-17 |
| edxorg/mysql | 3/7 | 2026-09-17 |
| edxorg/s3 | 6/6 | 2026-09-17 |
| edxorg/tracking_logs | 1/1 | 2026-09-14 |
| emeritus/bigquery | 1/1 | 2026-09-17 |
| global_alumni/bigquery | 1/1 | 2026-05-04 |
| irx/bigquery | 4/4 | 2026-09-17 |
| salesforce/api | 3/3 | 2026-06-16 |
| zendesk/api | 26/26 | 2026-09-17 |

A mirror copies production, so `mirror_max_age_days` measures time since the copy, not source
freshness. global_alumni and salesforce are already months stale in production. Both units were
retired as frozen history on 2026-12-08 (`retired.yml`), so their mirrors stopped and QA keeps
the copies it made on 2026-11-01. irx/bigquery and edxorg/google_sheets followed on 2026-12-22,
and QA keeps the copies made on 2026-12-01.

### `omit` (14)

mailgun/api, medium/rss, mit_climate/api, mitpe/api, mitxonline/hubspot, mitxonline/openedx_notes,
ocw/s3, oll/google_sheets, openlearning/api, podcast/rss, posthog/s3, see/api, xpro/hubspot,
youtube/api.

The three mongodb forum units moved to `retired.yml` on 2026-10-07, and
open_discussions/app_postgres on 2026-12-04. QA still holds converted
forum data for the mongodb units (3 non-empty tables each). Nothing reads it. Scope for mailgun, posthog,
podcast, oll, mit_climate and mitpe is still unaudited. It doesn't affect
anything until a model declares one of them.

### QA raw cleanup (§5)

The 43 units own 538 of QA raw's 2,766 tables. The other 2,228 belong to no unit, so no
`qa_branches` contract can depend on them. Whether a dbt source or anything outside dbt still
reads them was not checked here. That check is what the cleanup decision still needs.

---

## 8. The singleton mirror (step 6, 2026-09-18)

### It runs from production, not QA

The RFC assumed the QA StarRocks cluster would read production through the catalog it already
carries. That is no longer true. Since ol-infrastructure #5472 (2026-08-17) and #5670
(2026-08-31), the QA StarRocks IRSA role carries
`data-lake-cross-environment-glue-denial-policy-qa`. On 2026-09-18 the IAM policy simulator
returned `explicitDeny` for `glue:GetTable` on `ol_warehouse_production_raw` tables from
`data-qa-starrocks-lakehouse-trust-role`. The production role was allowed to read production
and to create and drop tables in `ol_warehouse_qa_raw`.

So the mirror runs on production StarRocks, from the production lakehouse code location. The
assets are registered only when `DAGSTER_ENV == "production"`. Production pushes an allowlisted
subset into QA, and QA never reads production. That changes step 7. The QA cluster has no
mirror role to narrow a grant to, and its production catalog is already unusable at the IAM
layer. What is left is to drop `ol_data_lake_production` from the QA cluster's
`_DATA_LAKE_ENVS`, so the SQL grants stop advertising access IAM denies.

### The declaration

Each mirrored table carries a `mirror:` block in its unit file:

```yaml
- name: api_enrollments
  raw_table: raw__emeritus__bigquery__api_enrollments
  mirror:
    columns:
      _airbyte_extracted_at: copy
      email: hash
      first_name: redact
      batch_id: copy
    where: "..."        # optional
```

`columns` is the allowlist. A production column it does not name is not copied. The modes:

- `copy` keeps the value.
- `hash` writes `sha2(value, 256)`, leaving blanks blank and NULLs NULL. It keeps a key
  distinct and joinable within mirrored data. It is pseudonymization, not anonymization: an
  unsalted digest of a known email can be matched, and a digest of a common name can be reversed
  from a name list. A blank is kept rather than hashed, or every blank username would share one
  digest, and rather than nulled, or emeritus full names built from blank parts would fail their
  `not_null` test (475 production rows have a blank first or last name).
- `redact` writes the literal `'redacted'` where the value is not NULL. It carries no
  information and keeps the column's NULLs where production has them, so a `not_null` test
  fails in QA exactly when it would in production.
- `nullify` keeps the column with every value NULL, typed through a dead `CASE` branch so QA
  gets production's type. For non-string and JSON-shaped columns, where a literal would break a
  cast or a JSON parse.
- `{json_keys: [...]}` rebuilds a JSON string from the named top-level keys and nothing else,
  for a column whose JSON holds PII beside a value a model needs. Each key keeps its whole
  value, so a key holding an object brings everything under it. A key the row lacks, and a
  value that is not JSON, become a JSON null, which a staging model reads back as NULL just as
  it reads the missing key in production. NULL stays NULL. Key names are restricted to
  `[A-Za-z_][A-Za-z0-9_]*`, because they are spliced into a string literal and a JSON path.

`hash`, `redact` and `json_keys` take string columns only, so a cast in a staging model never
meets a hex digest or the word `redacted`. Staging models select PII columns by name, so a dropped column
fails the QA build. A nullified column builds, but fails any `not_null` test on it, which is
why string PII uses `redact`.

`where` is one predicate. `{source}` stands for the production relation, so a filter can be
measured from the table's own newest row. A paused feed then still copies rows, which a filter
on `now()` would not.

`ol-dbt inventory validate` rejects a `mirror:` block on a unit whose `strategies.qa` is not
`mirror`, a `where` containing `;` or a set operator (a `UNION` there could read production
columns the allowlist leaves out), and an allowlist without the table's resolved raw metadata
column. The dedup macro reads that column through the inventory, so no analysis of the model's
SQL sees the read.

The asset checks every table's declaration in the unit against `DESCRIBE` of the production
table, then `EXPLAIN`s each rendered query, before it drops any QA copy. An allowlisted column
that production lacks, and `hash`, `redact` or `json_keys` on a non-string column, fail in the
declaration check. That check also rejects a `mirror.where` that is a statement rather than a predicate,
but it never resolves the predicate's own columns. The `EXPLAIN` is what covers those: a column
the `where` names, or that its `{source}` subquery names, is resolved against production here
rather than reaching StarRocks for the first time in the CTAS.

What `EXPLAIN` settles is whether every name and every function signature resolves. An
expression StarRocks has an implicit cast for is planned rather than rejected, so it is not a
type check. Measured on QA StarRocks 2026-09-21 (below): an unresolvable column, an unknown
function, a wrong argument count and an argument type no signature accepts (`array_length` on a
varchar) all raise `1064 Getting analyzing error` at plan time, while
`varchar >= varchar - 86400000`, `date_add` on a varchar and a bare non-boolean predicate all
plan without complaint. So a `where` wrong in that second way still fails from the CTAS, after
that table's `DROP`, leaving the unit partly refreshed and the failed table absent -- as does
any CTAS that fails while it runs. `EXPLAIN` plans the query and reads no data.

The `EXPLAIN` runs for every mirrored table, not only the seven that declare a `where`. For the
other 28 what it adds over the declaration check is that the masking expressions themselves
plan. That is one more connection and one more Vault dynamic credential per table per refresh.

### What was not built

A static check that no model reads a column the mirror drops. The sqlglot scope resolution in
`ol-dbt validate` expands `select *` to the whole schema it is given, so it cannot see a
dropped column. Strict qualification against the mirrored schema fails on 29 of the 32 models
that read a mirrored table even when given the full production schema, because it cannot see
through the dedup macro's CTE or other macro calls. A dropped column instead fails the QA dbt
build of that staging model with the column's name, which is loud and in the right place.

### The allowlists

34 tables across 12 units. Each allowlist is the columns the reading models name, found by
text-matching the production column list against each model and the macros it calls, plus the
raw metadata column. Unread columns are dropped, which is how `mitx_person_course`'s `ip`,
`city`, `postalcode` and coordinates never reach QA. Read columns that identify a person are
masked:

- `hash`: emails, usernames, tracking-log session ids, the certificate key and uuids in
  `mitx_user_info_combo` (edX's public certificate pages, keyed by those, show the learner's
  name), and emeritus first and last names. `stg__emeritus__api__bigquery__user_enrollments`
  deduplicates on `batch_id, email, first_name, last_name`, and every `'(blank)'` email hashes to
  one digest, so redacted names would collapse all blank-email learners in a batch into one
  row. A side effect: the model maps `'(blank)'` to a NULL `user_email`, and the digest of
  `'(blank)'` does not match, so in QA those rows carry a digest instead of NULL.
- `redact`: names, street address, city, zip code, job title and company, phone, alias,
  signature and zendesk user `details`, profile goals and mailing address, certificate name,
  zendesk organization and user notes, salesforce `nextstep` and line-item `description`.
- `nullify`: IP, year of birth, certificate download URLs, and the JSON-shaped `profile_meta`,
  zendesk user `photo` and `user_fields`, ticket `custom_fields`, and comment `uploads` and
  `attachments`.
- `json_keys`: zendesk `via` on tickets and ticket comments keeps `channel`, and ticket
  `satisfaction_rating` keeps `score` and `reason`. `via` also holds the requester's email at
  `$.source.from.address`, and the staging models parse `$.channel` into a column with a
  `not_null` test, so `copy` would leak the email and `redact` or `nullify` would fail the
  test. `satisfaction_rating` also holds the requester's free-text comment. Measured in
  production raw on 2026-10-06 (Athena): `channel` takes 6 values across 618,227 tickets and 9
  across 1,511,587 comments, `score` takes 4, `reason` takes 6 (Zendesk's fixed list) or is
  absent, `channel` is never an object, and `via` and `satisfaction_rating` are never NULL.
  Ticket subjects, descriptions and comment bodies are redacted, and the ticket `recipient`
  address is hashed. Ticket `tags` are copied: 2,447 distinct tags over the same tickets, none
  containing `@`, and the only ones with a run of seven or more digits are 24
  `content_cue_<uuid>` labels.

Four tables were filtered. The tracking-logs and Airbyte program-report filters went with
their units, so two still are:

- `raw__edxorg__program_learner_report`: 14.4B rows, 760 GB. The mirror kept the last day of
  syncs by `_airbyte_extracted_at` (epoch milliseconds), one learner in ten. It stopped on
  2026-11-09, when the dlt-loaded `raw__edxorg__s3__program_learner_report`
  (`edxorg/program_reports`) replaced the table (`retired.yml`). Airbyte read each new daily
  report, and for 1,963 of the 23,550 files it held 2 to 5 copies of the same rows. The dlt
  table's mirror keeps the newest 12 hours of reports, which is one full day, for the same
  one learner in ten.
- `raw__edxorg__s3__tracking_logs`: 2.2B rows, 245 GB. The mirror keeps 30 days of syncs and
  drops `edx.user.settings.changed` events. It stopped on 2026-10-28, when the unit was
  retired as frozen history (`retired.yml`). QA keeps the copy it made on 2026-10-07.
- `raw__edxorg__s3__tables__courseware_studentmodule`: 13.8B rows, 1,124 GB, in 30,373
  unpartitioned, unsorted data files (2026-10-15). The mirror keeps the `MITx/14.73x` runs, by
  a range on `course_id`. Iceberg truncates the file-level `course_id` bounds to 16
  characters, so a `course-v1:MITx+` id prunes to 19-300 GB of files, while the old-style
  `MITx/14.73x` range prunes to 42 files and 1.8 GB (read from the manifests, not from a
  StarRocks plan). Its course-v1 runs are not copied. `state` keeps only `attempts` and
  `seed`. `student_answers` is what the learner typed, and `correct_map`'s per-part `msg` and
  `hint` come from the grader, which can quote the answer back. No model reads
  `stg__edxorg__s3__courseware_studentmodule` yet. The mirror gives its QA build a source.

edxorg/mysql's other six tables are copied whole. The load appends every export, so raw holds
each row once per export it appeared in, and the staging models keep the newest by
`_file_modified_at`. A filter on that column would drop rows rather than duplicates: 312M of
`auth_user`'s 379M rows sit in data files whose newest `_file_modified_at` falls between
2026-02-21 and 2026-03-07, and most export dates since carry 1M to 4M, so a recent window holds
only the courses exported in it. The six total 74 GB (2026-10-07): `auth_user` 379M rows in 31 GB, `auth_userprofile` 333M
in 23 GB, `student_courseenrollment` 342M in 17 GB, `grades_persistentcoursegrade` 55M in 3 GB,
`certificates_generatedcertificate` 4.8M in 0.3 GB and `student_courseaccessrole` 103K rows.
Their masking follows `mitx_user_info_combo`, which carries the same fields.

Hashing `auth_user.email` changes two joins in QA, and neither fails a test:

- `int__combined__user_course_roles` hashes the edxorg email again and joins it to the
  `user_course_roles` seed's `hashed_user_email`, which is a hash of the real address. A digest
  of a digest matches nothing, so no edxorg user picks up a seed row in QA, and each seed row
  for an edxorg user is appended without its username, email and name.
- `bridge_user_courserun_role` joins on `lower(email)`. `dim_user`'s edxorg email comes from
  `mitx_user_info_combo`, hashed the same way, so the digests match only when the two raw
  addresses are identical byte for byte. Addresses that differ in case join in production and
  not in QA.

Tracking-log `event` and `context` payloads are copied as they are, because the staging model
parses them. `edx.user.settings.changed` is excluded because edx-platform logs the old and new
email, name and address in its payload, and no model reads it. Forum events carry post bodies
and are kept, because `tfact_discussion_events` reads them. That text is copied into QA. The
30-day filter bounds how much lands, but no column mode masks a value the model itself reads.

Not declared, so not mirrored:

- Tables absent from production raw: `raw__edxorg__s3__course_xml_blocks`
  (`raw__edxorg__discovery__api__programs`, also absent, has since been retired).
- Unmodeled tables (most of zendesk, salesforce `Account`), which nothing reads.

The salesforce `Opportunity` and `OpportunityLineItem` tables declared `_airbyte_emitted_at`
as their raw metadata column, as if they were still on Airbyte's v1 destination. Production
Glue shows the v2 quartet (`_airbyte_raw_id`, `_airbyte_extracted_at`, `_airbyte_meta`,
`_airbyte_generation_id`) and neither `_airbyte_ab_id` nor `_airbyte_emitted_at`. The override is
removed, and `_salesforce__sources.yml` no longer documents the two v1 columns. Neither staging
model read them, since both order by `systemmodstamp`.

### Refresh and staleness

Each unit is one asset, `qa_mirror/<deployment>/<layer>`, refreshed by
`qa_mirror_monthly_schedule` and by hand. There are no partitions and no
`AutomationCondition` (§1). A refresh drops each QA table with
`FORCE`, which deletes its data files, then runs the CTAS. StarRocks cannot rename an Iceberg
table, so there is no swap. A CTAS that fails inside StarRocks drops the table it created
(`StmtExecutor.handleCreateTableAsSelectStmt` on branch-4.1), and the next QA observation
reports it as empty. The CTAS is never retried by the StarRocks
resource: an FE lost mid-statement can leave the table behind, and a retry would fail on
"already exists" and hide the real error. The next run's `DROP` clears it.

Because that sequence drops before it creates, two runs of one unit must not overlap: the second
`DROP` can take the table out from under the first CTAS, and the row count either run reports can
be taken over the other's copy. Each asset therefore declares the pool
`qa_mirror_<deployment>_<layer>`. Per unit rather than one shared pool, since units touch disjoint
tables and a shared one would queue a small unit behind the 760 GB `program_learner_report` copy.

Naming the pool only makes the limit settable. The instance config sets no
`concurrency.pools.default_limit` (ol-infrastructure `dagster_instance.yaml`), so until each of
the twelve pools is given a slot limit of 1 under Deployment -> Concurrency, concurrent runs of one
unit are still unbounded. Setting those limits is a deploy-time step, not something this repo can
assert.

The `DROP` goes through the Iceberg catalog, so it cannot remove a Glue entry that is not an
Iceberg table, and the CTAS then fails on the name. One mirrored name had such an entry in QA:
`raw__irx__edxorg__bigquery__email_opt_in`, a legacy JSON table last written 2024-08-26. Its Glue
entry was deleted on 2026-09-19. The JSON files under
`s3://ol-data-lake-raw-qa/raw/irx/edxorg/bigquery/email_opt_in/` were left in place.

§1 called for a copy-time stamp in table metadata. The CTAS writes a single snapshot, and
`ol-dbt inventory observe` already reads that snapshot's time as the copy time. So no separate
property is written.

### Checked on QA StarRocks (2026-09-19)

The rendered SQL was run QA-to-QA, from `raw__edxorg__s3__mitx_course` into a scratch table,
through the `admin` Vault role the production resource uses:

- `DESCRIBE` on an Iceberg table returns `Field` and `Type`, which the asset reads.
- The CTAS with the `SET_VAR(query_timeout, insert_timeout)` hint and a `{source}` subquery in
  its `WHERE` created the table and copied all 448 rows as one `append` snapshot.
- A nullified `BIGINT` column stayed `BIGINT` with no non-NULL values, and a hashed column was
  64-character hex in every row.
- `DROP TABLE ... FORCE` removed the Glue entry and the data files. It left a zero-byte
  `data/load_spill/` marker, and because `ol-data-lake-raw-qa` is versioned the dropped files
  remain as noncurrent versions until the bucket's 90-day `expire-noncurrent-versions` rule
  removes them. So each refresh keeps the previous copy billed for up to 90 days.

### Checked on QA StarRocks (2026-10-06)

The `json_keys` expression, on StarRocks 4.1.6 through the `readonly` Vault role, over rows
built from `generate_series` so the backend evaluates it rather than the planner folding it:

- `CAST(json_object('channel', json_query(parse_json(v), '$.channel')) AS VARCHAR)` returns
  `{"channel": "email"}` and drops the sibling `source` object. `get_json_string(..., '$.channel')`
  on the result equals `get_json_string(v, '$.channel')` on the original in every case below.
- A missing key, a blank string and a string that is not JSON all return `{"channel": null}`
  rather than an error, and read back as NULL.
- A number stays a number (`{"n": 5}`). `get_json_string` in place of `json_query` would have
  written `"5"`.
- A key holding an object keeps the whole object.
- `EXPLAIN` plans the expression over a `BIGINT` column, casting it to `VARCHAR` for
  `parse_json`. So the string-column rule has to be the renderer's, as it is for `hash`.

Not checked: the two zendesk statements against production StarRocks. The asset `EXPLAIN`s
them before it runs either, and neither table has a QA copy for a failed refresh to remove.

### Checked on QA StarRocks (2026-09-21)

`EXPLAIN` of the same rendered SELECT, QA-to-QA against `raw__edxorg__s3__mitx_course`, through
the `readonly` Vault role, since planning reads no data:

- `EXPLAIN SELECT /*+ SET_VAR(query_timeout = 14400, insert_timeout = 14400) */ ...` over an
  Iceberg table is accepted with the hint in place and returns a plan. So is the same query
  with a `{source}` subquery in its `WHERE`, which is how both declared filters are shaped.
- Raised at plan time, as `1064 Getting analyzing error`: an unresolvable column in the select
  list, in the predicate, and inside the `{source}` subquery; an unknown function; a wrong
  argument count (`sha2(x)`); a wrong argument type (`array_length` on a varchar).
- Planned without complaint, so *not* caught: `varchar >= varchar - 86400000`, `date_add` on a
  varchar, and a bare non-boolean predicate. StarRocks coerces all three.
- A literal `%` in the predicate (`LIKE '%sandbox%'`) plans normally once the statement is sent
  with no parameter tuple. Sent with an empty one, pymysql's `query % args` raises
  `ProgrammingError: not enough arguments for format string` before StarRocks sees it, which is
  why `StarRocksResource.fetch` defaults `params` to None rather than `()`.

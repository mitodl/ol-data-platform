# Ingestion Inventory & Airbyte Config-as-Code — Spec

**Status:** Spec (accepted direction; implements RFC 12319 step 1 and unblocks RFC 12711 step 2)
**Project:** `wp-airbyte-dlt-migration-programmatic-airbyte-manag-14e813`
**Task:** `tk-airbyte-config-as-code-terraform-provider-via-pu-d71323`
**RFC:** [mitodl/hq#12319](https://github.com/mitodl/hq/discussions/12319) — Airbyte → dlt migration
and programmatic Airbyte management (**Accepted 2026-08-13**)
**Related RFC:** [mitodl/hq#12711](https://github.com/mitodl/hq/discussions/12711) §3 —
fixes the `(deployment, layer)` entry shape this spec extends
(`docs/specs/QA_DATA_TOPOLOGY_SPEC.md`)
**Code pinned at:** `1ff30dcae0a1b8a8562244f67f5946facb3ac332` (ol-data-platform),
`3ab56f5d3` (ol-infrastructure)

RFC 12319 decided *that* the interim Airbyte setup gets managed as code, that a YAML inventory
is the human source of truth, and that the inventory is a normal PR-reviewed file with a CI
check. RFC 12711 §3 fixed the key and the per-environment `strategies` map. This document
specifies the parts neither settled: what an entry contains below the unit level, where the
file lives, how it crosses the repo boundary into Pulumi, what generates what, and how the
first version of the file gets built without hand-transcribing 374 table declarations.

It does not revisit those decisions, and it does not cover the dlt cutover itself (RFC 12319
phase 2, strictly sequenced after this lands). The one part of phase 2 recorded here is the
order the units move in (§10).

---

## 1. Four measured findings that shape the schema

Each of these invalidates an obvious design, so they come before the schema rather than after.

### 1.1 Raw table names are not positionally parseable

The natural shortcut — derive `(deployment, layer)` from the `raw__<deployment>__<layer>__…`
table name — does not work. Across the 374 raw tables declared in `src/ol_dbt/models/**/_*sources.yml`
there are 23 distinct two-segment prefixes with at least four incompatible shapes:

| Prefix | Shape | Tables |
|---|---|---|
| `raw__mitx__openedx__mysql__*` | deployment, layer, system, table | 54 |
| `raw__ovs__postgres__ui_video` | deployment, **system**, table (no layer) | 6 |
| `raw__thirdparty__zendesk_support__tickets` | pseudo-deployment, vendor, table | 7 |
| `raw__thirdparty__salesforce___destination_v2__Opportunity` | vendor + Airbyte destination artifact, **mixed case**, triple underscore | 2 |
| `raw__edxorg__s3__tables__auth_user` | deployment, system, sub-namespace, table | 18 |

**Consequence:** each unit declares its `table_prefix` explicitly, and nothing parses names.
A prefix documents a unit rather than routing to it: prefixes may nest, and what makes
ownership total and unambiguous is that every `tables[].raw_table` is globally unique across
units (rule 8). An *undeclared* table therefore has no owner to infer — several prefixes may
cover it, and `reconcile` reports the candidates rather than picking the longest (§8.2).

**Confirmed against the live workspace (2026-08-14, §8.1).** There are exactly two naming
mechanisms, and neither is a positional parse:

- 31 connections set an Airbyte `prefix` (`raw__mitxonline__app__postgres__`) and carry short
  stream names (`users_user`). Raw table = prefix + stream name.
- 12 connections set **no prefix at all** and carry the fully-qualified name in the stream
  itself (`raw__mitx__openedx__tracking_logs`, `raw__edxorg__s3__program_course`). These are
  the S3/file and tracking-log sources.

So a unit's `table_prefix` is the connection's `prefix` where one exists, and the common
`raw__…__` head of its stream names where none does.

### 1.2 `loader:` in the dbt sources YAML is already wrong

`src/ol_dbt/models/staging/edxorg/_edxorg_sources.yml` declares `loader: airbyte`, but
`raw__edxorg__s3__tables__*` is produced by dlt — `src/ol_dlt/ol_dlt/sources/edxorg_s3/__init__.py:180`
builds exactly that resource name. edxorg is the one *completed* Airbyte→dlt migration and the
dbt metadata still says Airbyte. Eighteen `raw__edxorg__s3__*` tables sit under that wrong label,
and four other files already say `loader: dlt` (`mitpe`, `oll`, `mit_climate`,
`edxorg__discovery`), so the field is neither reliably right nor reliably absent.

**Consequence:** `loader` is an inventory field, and `ol-dbt generate` emits it rather than
`_adjust_source_schema_pattern` hard-coding `loader: airbyte`
(`src/ol_dbt_cli/ol_dbt_cli/commands/generate.py:91`). It also means the loader-agnostic dedup
macro (`tk-loader-agnostic-dbt-raw-metadata-macro-confirm-t-eec760`) must resolve through the
inventory, not through `source.loader` — today's values would route 18 dlt tables to the
Airbyte branch.

### 1.3 Connection names are load-bearing in Dagster, character for character

`dg_projects/lakehouse/lakehouse/definitions.py:197-199` selects connections with
`conn.name.lower().endswith("s3 data lake")`. `OLAirbyteTranslator`
(`definitions.py:164-182`) derives each asset's Dagster group name from the connection name by
stripping the U+2192 arrow and non-alphanumerics, and `group_name_to_interval`
(`definitions.py:219-254`) keys 32 sync cadences off those derived strings, defaulting to 24 h
for anything unlisted (`definitions.py:266`).

So a config-as-code rollout that "cleans up" connection names would silently re-group every
asset, orphan 32 schedule entries, and downgrade 6- and 12-hour syncs to daily — with no error
anywhere.

**Consequence:** import fidelity is a hard requirement, not a nicety. The generated
`airbyte_connection.name` must reproduce today's name byte-for-byte, arrow included. The
inventory carries the connection name as data, and a validator rule asserts every unit's name
still ends with `s3 data lake`. Renaming becomes a deliberate, separately reviewed change that
must move `group_name_to_interval` in the same commit — and step 5 below removes that hazard
entirely by generating the interval map from the inventory.

### 1.4 dbt sources are a projection of ingestion, not a census of it

The 17 sources files declare 374 raw tables — reproduce with
`rg --no-filename -o '^\s*- name: (raw__[A-Za-z0-9_]+)$' -r '$1' -g '_*sources.yml' src/ol_dbt/models | sort -u | wc -l`.
The mixed-case Salesforce tables mean a `[a-z0-9_]` character class undercounts by two.
`_b2b_analytics__sources.yml` and `_reporting__sources.yml` contribute nothing here: they
declare no `raw__*` tables at all. Production raw holds ~2,090 (2026-08-05 audit;
QA holds 2,738). The inventory is a statement about *what is loaded*, so it is roughly 5×
larger than what dbt declares, and generating dbt source YAML for all of it would bury the
curated column descriptions and trip the undocumented-column gate added in #2555.

**Consequence:** each table entry carries `modeled: true|false` (default `false`). Only
`modeled: true` tables are emitted into dbt sources YAML, and generation merges rather than
overwrites — `_merge_sources_content` (`generate.py:119-188`) already preserves existing
descriptions and does the right thing. The gap between loaded and modeled becomes a report
(`ol-dbt inventory report --unmodeled`), which is the constructive form of RFC 12711's open
"QA raw cleanup" question: a table loaded for two years and never modeled is a candidate for
retirement, and now it is countable.

---

## 2. The seam: what the inventory owns and what it does not

The inventory lives in ol-data-platform and is owned by data engineering. Connection *identity*
is infrastructure and stays in ol-infrastructure. The join key is the unit key.

| Fact | Owner | Why |
|---|---|---|
| Which deployments/layers we load | inventory (ol-data-platform) | It is the analytics contract |
| Which tables/streams, their cursor field, PK, sync mode | inventory | Changes with dbt models, reviewed by the same people |
| Which tables are modeled in dbt | inventory | Generates the sources YAML |
| Per-environment `strategies` (qa/local) | inventory | RFC 12711 §3 |
| Sync cadence | inventory | Today split between Dagster and Airbyte; §5 unifies it |
| DB host, port, SSL, Vault path, credentials | ol-infrastructure | Stack references and secrets; must never be in a data repo |
| Airbyte workspace ID, destination config, connector definition/version pins | ol-infrastructure | Airbyte-implementation detail, disposable with Airbyte |
| Airbyte source/destination/connection UUIDs | Pulumi state | Machine identity, not a human decision |

The practical test: **anything that would have to be rewritten when a source moves to dlt does
not belong in the inventory.** Host and credentials get rewritten (dlt reads them from Vault at
connect time — see `pat-reusable-ol-dlt-database-source-databasesourcesp-7cd605`); table lists,
cursors and primary keys do not. That is what makes the inventory survive the migration and
makes the later cutover a backend swap.

---

## 3. Inventory schema v1

### 3.1 Physical layout

```
ingestion/
  inventory/
    units/<deployment>__<layer>.yml     # one file per unit; ~40 files
    schema/unit.schema.json             # JSON Schema, version-stamped
    retired.yml                         # graveyard, see §7.2
```

One file per unit rather than one big file: units are the review granularity (a PR adds tables
to one layer), the largest unit is ~55 tables, and per-file ownership keeps merge conflicts off
the critical path when several source migrations run in sequence.

### 3.2 Unit entry

RFC 12711 §3's shape is the head of the entry and is reproduced verbatim; everything from
`loader:` down is new here.

```yaml
schema_version: 1

deployment: mitxonline            # mitx | mitxonline | xpro | mitlearn | edxorg | ...
layer: app_postgres               # see §3.7 — RFC 12711's six values are not enough
scope: scoped                     # scoped | singleton
strategies:
  qa: ingest                      # ingest | mirror | omit
  local: fixture                  # ingest | fixture | omit
# mirror_max_age_days: 30         # required iff any strategy is `mirror`

loader: airbyte                   # airbyte | dlt
table_prefix: raw__mitxonline__app__postgres__   # §1.1; must be unique across all units

airbyte:                          # required iff loader == airbyte; dropped at cutover
  connections:                    # a LIST — one unit can have several (§3.5),
                                  # in one or more environments (§3.8)
    - environment: production     # production | qa — which Airbyte, §3.8
      name: "MITx Online Open edX DB → S3 Data Lake"   # §1.3, byte-exact
      status: active              # active | inactive — §3.6
      sync_interval_hours: 12     # per connection (§3.5); drives the DAGSTER
                                  # schedule only — Airbyte renders as `manual`.
                                  # Required in production, null elsewhere §3.8
      streams: [assessment_assessment, …]             # which tables this one carries
    - environment: qa
      name: "MITx Online QA App DB → S3 Data Lake"
      status: inactive            # configured, then disabled — §3.8
      sync_interval_hours: null   # null outside production — §3.8
      streams: [assessment_assessment]
  source_kind: source-postgres
  replication_method: xmin        # xmin | cursor | cdc  — see §3.4

dlt:                              # required iff loader == dlt
  source_module: ol_dlt.sources.edxorg_s3
  write_disposition: merge        # merge | replace | append
  # staging: after_load           # optional: build staging after each load, not daily

tables:
  - name: ecommerce_basketdiscount        # stream name at the source
    raw_table: raw__mitxonline__app__postgres__ecommerce_basketdiscount
    sync_mode: incremental_append         # provider enum, §6.2
    cursor_field: [updated_on]            # required iff sync_mode starts with `incremental`
    primary_key: [[id]]                   # one entry per key column, each a path (list of segments)
    modeled: true                         # §1.4; default false
    # excluded_columns: [password]        # optional; enforced by both backends
    # renamed_from: raw__mitxonline__app__postgres__ecommerce_basket_discount   # full previous raw_table, §7.2
```

### 3.3 Rules the validator enforces

Carried over from RFC 12711 §3, unchanged:

1. `local: mirror` is rejected by the schema (the enum omits the value).
2. `local: ingest` requires a `dlt:` block — Airbyte cannot run in k3d. The rule keys on the
   unit naming a dlt source and not on `loader`, because `loader` records what loads
   production and a source runs locally before production is cut over to it (§10.1). For that
   reason `dlt:` is also allowed beside `airbyte:` on a `loader: airbyte` unit. Adding
   `dagster` (rule 7) does not widen this: dlt is the only supported local ingest target, and
   a `dagster` unit declaring `local: ingest` would name a local path nothing implements.
3. `mirror_max_age_days` is required iff any strategy is `mirror`, with no default.

New here:

4. Every `tables[].raw_table` starts with its unit's `table_prefix`. Prefixes **may nest**:
   the rule that forbade it was a proxy for rule 8, which enforces the real invariant
   directly. Since §1.1 fixed that raw tables are declared and never parsed, a prefix
   documents a unit rather than routing to it. Populating the inventory proved the proxy too
   strong — edxorg's namespace nests three loaders, with dlt's `raw__edxorg__s3__tables__`
   database dumps sitting inside Airbyte's `raw__edxorg__s3__` catalog files (§8.2).
5. `cursor_field` is required when `sync_mode` is incremental **and the unit's
   `replication_method` does not already explain its absence**. `xmin` does explain it (§3.4),
   and is then reported once per unit rather than once per table: all 514 cursorless
   incrementals sit in the eight xmin Postgres units, and writing a `cursor_field` to silence
   them would invent config Airbyte does not hold — precisely what breaks §6.4's empty preview.

   The converse does **not** hold, and this rule deliberately no longer says "iff". A
   full-refresh stream may carry a cursor, and 45 in the live workspace do — 42
   `full_refresh_overwrite`, 2 `full_refresh_overwrite_deduped`, 1 `full_refresh_append`
   (measured 2026-08-25). Airbyte keeps the cursor when a stream is switched off incremental,
   so the pairing is untidy but true. Deleting it to satisfy a neater rule is the same
   mistake in the other direction: `render airbyte` would then disagree with the live config
   on 45 streams, and §6.4's empty preview is what that breaks.
6. Every `airbyte.connections[].name` ends with `s3 data lake` (case-insensitive) — the
   Dagster selector's precondition (§1.3) — or the unit is marked `dagster_visible: false`,
   which is an assertion that no dbt model depends on it (§8.1 finding C).
7. `airbyte:` is present iff `loader: airbyte`. `dlt:` is required by `loader: dlt` and may
   also sit on a `loader: airbyte` unit whose source is built (rule 2). A third
   value, `loader: dagster`, carries neither block: some tables are produced by a bespoke
   asset pipeline under `dg_projects/` rather than pulled by a loader, and the inventory
   claims to record everything we load (§2), not everything a loader fetches.
8. Every `raw_table` is globally unique across units, and appears in exactly one connection's
   `streams` within its unit.

### 3.4 `replication_method` is deliberately recorded, and is not decorative

`airbyte.replication_method` records how the Postgres source detects change: `xmin`, an
explicit cursor column, or CDC. Two open questions read straight off it once the inventory is
populated:

- `tk-determine-per-source-incremental-cursor-viabilit-51f299` — which connections use xmin,
  and therefore which need a replacement cursor column, or a decision to re-read the table
  whole, before dlt can take over. Today
  that answer requires crawling the Airbyte UI; after this lands it is `rg replication_method: xmin`.

  Choosing the replacement is `ol-dbt inventory cursors`, which reads the LANDED column list
  from Glue and reports, per table, whether a modification timestamp exists to key on. It is a
  standing check rather than a one-off audit for two reasons: a new app is covered the moment
  its unit exists, nothing is hard-coded per source; and a declared `cursor_field` whose column
  is later dropped or renamed does not fail loudly — the load just stops advancing. That case
  (`cursor_missing`) exits non-zero. Note what it cannot tell you: whether the column is stamped
  on *every* mutation path. A write-once column yields a load that captures inserts and silently
  never reflects an edit, so a `cursor_available` finding is a shortlist entry, not an approval.
  The replacement is declared on the dlt source, as `DatabaseTable.cursor_column` in
  `ol_dlt.sources.<app>`, and not as `cursor_field` on the Airbyte unit (rule 5): `ol-dbt
  inventory drift` compares `cursor_field` with the live stream, so writing one there fails
  the daily check for as long as Airbyte still loads the unit.

  The two units with a dlt source, `mitxonline/app_postgres` and `xpro/app_postgres`, chose
  no cursor at all. Each replaces every table it loads (MITx Online all 66 the unit declares,
  xPro only its 61 `modeled: true` ones), because Django's `auto_now` does not fire on
  `queryset.update()`, the Wagtail page subclasses carry no timestamp, and replace is the only
  disposition that carries a source delete. The same choice is affordable for the other five
  active xmin units at xPro's scope. Their modeled tables, counted in production raw through
  Athena on 2026-10-06:

  | Unit | Modeled tables | Rows | Largest table |
  |---|---|---|---|
  | `mitlearn/app_postgres` | 11 | 3,236,889 | `users_user`, 899,713 |
  | `micromasters/app_postgres` | 28 | 1,862,217 | `grades_finalgrade`, 410,561 |
  | `learn_ai/app_postgres` | 5 | 1,631,455 | `ai_chatbots_djangocheckpoint`, 1,393,373 |
  | `ocw/app_postgres` | 4 | 228,774 | `websites_websitecontent`, 211,686 |
  | `ovs/app_postgres` | 6 | 100,289 | `ui_video`, 51,232 |

  For scale, xPro's 55 modeled tables were 2,493,174 rows the same day. These are rows in raw,
  which overstate the source wherever Airbyte appended: `ai_chatbots_djangocheckpoint` holds
  1,025,498 distinct ids. `open_discussions/app_postgres` has no modeled table and an inactive
  connection, so it needs no dlt source.

  One table needs a decision before its unit moves. `ai_chatbots_djangocheckpoint` is 2.75 GB
  of Parquet (`mitlearn`'s `users_user` is 92 MB), and a replace re-reads all of it on every
  load. Its only timestamp is `created_on` (`auto_now_add`), which
  is not a safe cursor: learn-ai writes checkpoints with `aupdate_or_create`
  (`AsyncDjangoSaver.aput`), so an existing row can change, the `repair_checkpoints` command
  bulk-updates `metadata`, and the scheduled `delete_stale_sessions` task deletes sessions,
  which cascades to their checkpoints. An append keyed on `created_on` or `id` misses all
  three. How often the first two happen was not measured.
- The Airbyte-side deadline: source-postgres 3.8+ refuses xmin mode outright on any database
  that has ever exceeded 2^32 lifetime transactions
  (`les-airbyte-source-postgres-3-8-refuses-xmin-mode-on-a5438b`). That deadline is independent
  of the dlt migration, and the inventory is where its blast radius becomes enumerable.

RFC 12319's resolution needs one correction of fact, which does not change its conclusion.
CDC *is* in use: the three MongoDB forum connections (`mongodb-v2`, which is change-stream
based by design) carry `_ab_cdc_cursor` on 13 streams. All three connections are **inactive**
and the source is not wanted, so the migration remains delete-capture-neutral in practice —
but the RFC's blanket "no Airbyte connection uses CDC" was established by grepping dbt models,
which cannot see a cursor that is never modelled. State it as "the only CDC connections are
the three MongoDB forum ones, all paused".

### 3.5 A unit has connections, plural — and cadence lives on the connection

Four prefixes are shared by two connections each, and all four are the same deliberate
pattern: one enormous table split into its own connection so it can run on a different
schedule.

| Unit prefix | Bulk connection | Split-out connection |
|---|---|---|
| `raw__mitx__openedx__mysql__` | MITx Residential Open edX DB (70) | …Studentmodule History (1) |
| `raw__mitxonline__openedx__mysql__` | MITx Online Open edX DB (64) | …Student Module History (1) |
| `raw__xpro__openedx__mysql__` | xPro Open edX DB (66) | …Studentmodule History (1) |
| `raw__irx__edxorg__bigquery__` | IRx BigQuery (3) | IRx BigQuery - Email Opt In (1) |

In three of the four the split-out stream is
`coursewarehistoryextended_studentmodulehistoryextended` — the largest table in Open edX.

This is not a defect to normalize away; it is the reason cadence cannot sit on the unit. The
interval map runs the bulk Open edX connections at 12h and the history ones separately, so
`sync_interval_hours` belongs on `airbyte.connections[]`, and the unit's `tables` are
partitioned across them by the connection's `streams` list. **This closes open question 3**,
which asked whether cadence was a unit or table property: it is neither — it is a property of
the connection, and the connection is the thing config-as-code creates.

**`sync_interval_hours` drives the Dagster schedule and nothing else.** The renderer emits
`schedule = { schedule_type = "manual" }` on every `airbyte_connection`, unconditionally.
Airbyte holding its own cron as well is the double-scheduling §6.4 warns about, and the
measured state confirms manual is today's reality: zero of 43 connections carry an Airbyte
cron (§8.1). Rendering the cadence into both places would create the problem this field exists
to describe.

### 3.6 Paused connections are inventory data, not absences

12 of 43 connections are `inactive`, and Dagster builds assets for 8 of them — including
Open Discussions (93 streams) and both HubSpot connections. A config-as-code import that
ignored `status` would either resurrect paused ingestion on apply or silently drop it from
the inventory, and both are wrong. `status` is therefore a required field on each connection,
and pausing something becomes a reviewable one-line diff rather than a UI click.

### 3.7 The `(deployment, layer)` vocabulary — resolved 2026-08-14

**Decision: vendor SaaS sources become deployments in their own right, with the existing
`api` layer, and `thirdparty` stops being a pseudo-deployment.** So `(salesforce, api)` and
`(zendesk, api)` are distinct keys instead of colliding under `(thirdparty, api)`.

That leaves five values to add rather than eleven: `hubspot`, `bigquery`, `google_sheets`,
`s3`, `openedx_notes`.

Two things dissolved on inspection rather than needing a decision. `raw__ovs__postgres__` and
`raw__ocw__studio__postgres__` do not need a `postgres` or `studio_postgres` layer, and do not
need renaming: §1.1 already established that names are never parsed and `table_prefix` is
declared, so the prefix and the layer are simply allowed to disagree. Both units are
`app_postgres` with their existing prefixes untouched.

`openedx_notes` is the one that had to be added rather than absorbed: MITx Online's edX Notes
is a different MySQL database from its Open edX one, so `mysql` cannot name both. The draft
renderer demonstrated the failure by folding 8 edX Notes tables into `mitxonline__mysql` —
RFC 12711 §3's own warning about source-level keys, one level down.

The vocabulary lives in `ingestion/inventory/vocabulary.yml` as **data, not code**: adding a
source is an edit there plus a unit file, with no change to `ol_dbt_cli`. The validator checks
membership; the JSON Schema only checks the shape, because a closed enum in the schema would
put the vocabulary in two places.

**Still to do:** raise the amendment on RFC 12711, since the key is shared and the
per-model `meta.qa_branches` contract in that RFC's step 4 names the same pairs.

### 3.7.1 The original finding, for the record

The six values (`mysql`, `mongodb`, `api`, `tracking_logs`, `fastly`, `app_postgres`) were
derived from the Open edX and app-database deployments. Against the real connection set, 20 of
35 draft units have no legal `layer`. The missing values are all vendor/SaaS or
second-database layers:

`hubspot`, `salesforce`, `zendesk`, `mailgun`, `github`, `bigquery`, `google_sheets`, `s3`,
`studio_postgres` (OCW), `postgres` (ODL Video Service, which has no `app` segment), and
`openedx_notes` (MITx Online's edX Notes MySQL, a distinct database from the Open edX one).

Two of those deserve attention rather than a mechanical addition: `postgres` for ODL Video
Service is the same thing `app_postgres` names elsewhere and should probably be renamed at the
source; and `openedx_notes` is genuinely a separate layer that a `mysql`-only enum silently
merges into the Open edX database — the draft renderer did exactly that, folding 8 edX Notes
tables into `mitxonline__mysql`, which is the failure mode RFC 12711 §3 warns about applied to
layers instead of deployments.

**This is a change to RFC 12711's schema, not just this spec's**, since the key is shared.
Raise it on 12711 before the inventory is populated (step 3), not after.

### 3.8 Each environment runs its own Airbyte, so `environment` is on the connection

The unit key is `(deployment, layer)` and stays environment-agnostic — a unit is the same
analytics object wherever it runs. What differs per environment is the *wiring*: production
and QA each run a separate Airbyte deployment (`api-airbyte.odl.mit.edu` and
`api-airbyte-qa.odl.mit.edu`, from ol-infrastructure's `airbyte:api_host_domain`), each with
its own connections against its own lake. So `environment` is a required field on each
connection, and one unit's `airbyte.connections` list legitimately holds both.

There is no `ci`. ol-infrastructure defines an `api-airbyte-ci.odl.mit.edu` host, but nothing
runs behind it — the CI code location sets `SKIP_AIRBYTE` and loads an empty workspace. The
enum omits the value rather than documenting it as always-empty, because an empty snapshot is
indistinguishable from a workspace whose connections were all deleted.

`bin/airbyte-inventory.py dump --environment <env>` writes `airbyte-snapshot-<env>.json`;
`render` merges however many exist into one inventory. **One environment per run**: each
deployment's client credential comes from its own Vault service, so no single invocation
can authenticate to both. Run `all --environment <env>` once per environment; the render step
reads whatever snapshots are on disk, so the merged inventory accumulates across runs rather
than requiring one pass with universal credentials.

Three consequences the validator and renderer encode:

1. **The duplicate-stream rule counts per environment, not per unit.** It exists to catch two
   connections writing one raw table; across environments the writes land in different lakes,
   so the same stream in a production and a QA connection is the normal case for a unit
   ingested in both.
2. **`sync_interval_hours` is null outside production.** The cadence lives in
   `group_name_to_interval` in `lakehouse/definitions.py`, which is guarded by
   `DAGSTER_ENV == "production"` and therefore says nothing about any other environment.
   Emitting a number there would invent one.
3. **`environment` crosses the repo boundary** in `render airbyte` (§4), so a consumer —
   Pulumi, or the drift check of §8 — can select one workspace's connections instead of
   being handed the union of two as though it were one.

Omission is the dangerous direction here, which is why the field is required rather than
defaulted: an untagged QA connection reads as production, and a silent fall-through to
production is precisely the class of bug RFC 12711 exists to end.

This is also what makes `strategies.qa` decidable from evidence. Outside production most
connections are `inactive` — configured once, then disabled as they fell out of use — and an
inactive connection produces no Dagster asset, so reading the asset graph makes QA look nearly
empty when it is merely switched off. A unit with **no** QA connection and a unit whose QA
connection exists but is disabled are different situations calling for different work, and
before this they looked identical here. The same distinction scopes the dlt migration: a
disabled connection still records the streams someone once wanted in QA.

---

## 4. Crossing the repo boundary: a committed, generated JSON

> **The consumer changed (2026-08-25, §6.0).** This section was written for a Pulumi stack in
> ol-infrastructure applying the rendered JSON. That stack is not being built. The render
> survives as the *expected state* step 8's drift check diffs live Airbyte against, so the
> reasoning below about committing a generated artifact rather than fetching it still applies —
> it is simply read by a check rather than by an apply, and nothing crosses the repo boundary
> any more.

The Pulumi program in ol-infrastructure must not import a Python package from ol-data-platform,
and Pulumi must not parse the YAML dialect directly. The contract between the repos is a
**rendered JSON document**, produced by `ol-dbt inventory render airbyte`, carrying
`schema_version` and only the Airbyte-relevant fields.

Two reasons this is a JSON render and not the YAML file:

1. The YAML is a source-of-truth format that will keep growing dlt-shaped fields; the render is
   narrow and stable, so ol-infrastructure does not break when the inventory schema grows.
2. The render is produced by a validated command. A malformed inventory fails in ol-data-platform
   CI, not halfway through a Pulumi apply against production Airbyte.

**The rendered JSON is committed into ol-infrastructure**, beside the stack that consumes it,
with a header naming its source and forbidding hand edits. It is not fetched, and no pipeline
renders it.

### Why there is no cross-repo pipeline

An earlier draft of this spec specified a Concourse job that watched
`ingestion/inventory/` in ol-data-platform, rendered the JSON and applied Pulumi. That was
machinery for an event that does not happen often enough to need it, and it duplicated
something that already exists.

`applications/airbyte` is already one of the 33 applications managed by the **`simple_pulumi`
meta-pipeline** (`src/ol_concourse/pipelines/infrastructure/simple_pulumi/`) — the pattern for
stacks with no build steps, "triggered solely by infrastructure code changes".
`applications/airbyte_connections` registers there like any other stack, and a change to the
committed JSON *is* an infrastructure code change, so it triggers with no new plumbing.

The cost is one extra pull request:

1. Inventory PR in ol-data-platform; CI validates it (§7.2).
2. Run the render; open a small PR in ol-infrastructure with the regenerated JSON.
3. The standard stack pipeline applies it on merge.

That is a fair trade for a file that changes a handful of times a year, and it puts the diff in
front of the people reviewing infrastructure changes, in the repo where it takes effect — which
is where an Airbyte connection change most wants a second pair of eyes. During the phase-2
migration, when units flip `loader: airbyte → dlt` one at a time, that review is the point.

### The automation that does earn its place: drift detection

Static configuration that silently stops describing reality is the failure this whole project
exists to end, and an auto-apply does nothing about it — the divergence it cannot catch is
someone editing a connection in the Airbyte UI.

So the recurring job runs the *other* direction: on a schedule, dump the live workspace, diff it
against the inventory, and report any difference. Same read-only path `bin/airbyte-inventory.py`
already uses. This is what makes the inventory trustworthy between changes, and it is the only
part of the Airbyte-as-code story that needs to run on a timer.

Retiring a connection disables it in Airbyte rather than deleting it, as a production cutover
does (§10.1), so the check stays silent about a connection no unit declares while that
connection is `inactive`. Resuming one brings the warning back.

A live stream that lands in a table `retired.yml` records (§7.2) is an `ERROR`, not the
warning an undeclared stream gets, whether or not a unit declares its connection. The
inventory says that table stopped loading, so a stream still selected means Airbyte keeps
writing it. On a declared connection the match is on the
unit and raw table; on an undeclared one, which has no unit, on the raw table alone. A
disabled (`inactive` or `deprecated`) connection writes nothing, so a retired stream it
still has selected stays a warning on a declared connection and silent on an undeclared
one. An undeclared connection that is not disabled and whose snapshot holds no stream configuration is an `ERROR`
while `retired.yml` lists any table, because the check could not see what it writes.

---

## 5. What the inventory generates

| Target | Command | Notes |
|---|---|---|
| dbt sources YAML | `ol-dbt generate sources --from-inventory` | Merges into existing files; emits `loader` from the unit (§1.2); only `modeled: true` tables (§1.4) |
| Airbyte config | `ol-dbt inventory render airbyte` → the expected state step 8's drift check compares against | §4, §6.0 — no longer applied by Pulumi |
| Dagster sync cadence | `ol-dbt inventory render dagster-intervals` | Replaces the hand-maintained `group_name_to_interval` literal (`definitions.py:219-254`) |
| dlt source specs | `ol-dbt inventory render dlt` | Phase 2 only; emits `DatabaseSourceSpec`/`DatabaseTable` inputs (`src/ol_dlt/ol_dlt/database.py`) |
| Raw history snapshots | `ol-dbt inventory history --write` | Snapshots, their docs, keyset sources and the delete filter map (§11) |

`render airbyte` and `render dagster-intervals` are built. Two things they settle that the table
above leaves open:

- **`primary_key` is stored exactly as Airbyte spells it.** `configurations.streams[].primaryKey`
  is a list of *paths*, and a path is itself a list of segments — so the inventory stores it as a
  list of lists too, rather than joining each path into one dotted string. A single segment
  containing a literal `.` is indistinguishable from two nested segments once joined, and that
  loss is invisible in the YAML and fatal to §6.4's empty preview.
- **`excluded_columns` is rendered as the exclusion, not as `selected_fields`.** Airbyte wants
  the complement, and computing it needs the source's discovered schema — which the inventory
  deliberately does not hold (§2). The consumer complements it against the catalog it already
  reads.

`render dagster-intervals` keys on the *derived* group name, reproducing `OLAirbyteTranslator`'s
derivation character for character, and keeps paused connections: Dagster selects on the
connection name alone, so a paused connection still produces a group, and omitting its interval
hands it the silent 24-hour default the moment somebody re-enables it (§1.3, §3.6).

### Where this lives: `ol-dbt inventory`, not a new package

The commands go under the existing CLI as an `inventory` sub-app, and the schema, loader and
validation rules go in a module beside them.

The case for a separate `ol_ingest` package rested on two consumers that would not want dbt in
their dependency tree. §4 removed the first — there is no Concourse task rendering JSON, so
nothing at the repo boundary needs a light install. The second is real but not yet here:
phase 2 builds dlt sources in `dg_projects/data_loading`, a separately packaged Dagster code
location, and making it depend on `ol_dbt_cli` (duckdb, dbt-core, dbt-trino) to read a YAML file
would be wrong — `src/ol_dlt` is already excluded from the workspace for exactly that reason.

Against that: `ol-dbt validate` already has the `Severity` enum, the error/warning/info split,
`--format json` for CI, and baseline load/write plumbing (`validate.py:1291-1374`), all of which
§7.2's check wants. Building a second CLI to reuse none of it is the more expensive mistake
today.

So: land it in `ol_dbt_cli`, keep the inventory module free of dbt and duckdb imports so the
split stays cheap, and split it out when phase 2 actually needs it — not before.

**Warehouse introspection does not disappear — it changes role.** `ol-dbt generate sources`
today discovers tables *downstream* of ingestion, from Trino or the local DuckDB registry
(`generate.py:196-216`, `380-395`). That path becomes `ol-dbt inventory reconcile`: a check that
compares what the warehouse actually holds against what the inventory says should be there,
reported in three buckets — *in inventory, missing from warehouse* (ingestion is broken),
*in warehouse, missing from inventory* (undeclared drift), *in both* (fine). It stays useful
precisely because it is an independent observation; making it the source of truth is the
current defect.

`reconcile` is built, and takes its warehouse side from either the local DuckDB registry
(`--duckdb-path`) or a dumped table list (`--warehouse-tables`) — the dbt side needs no
credentials and always runs, so the command is useful before anyone has warehouse access.
Only one finding is an ERROR: a dbt source table no unit declares, which is step 3's
acceptance criterion. Both warehouse directions are warnings, because a declared table the
warehouse lacks is also what a just-added entry looks like before its first sync, and an
undeclared table is also what years-old drift looks like — neither is fixable by editing the
pull request that trips it, which is the line §7.2 draws for what may be an ERROR. That is
also why `reconcile` is not in the PR workflow: it needs an observation CI does not have.

The Dagster interval map is worth calling out as the immediate win: it is a hand-maintained
32-entry dict of strings that must match names Airbyte generates, with a silent 24-hour default
for typos (§1.3). Generating it removes an entire class of "why did this source go stale"
incident.

---

## 6. Airbyte-as-code mechanics

### 6.0 Not being built — decided 2026-08-25

**Steps 5 and 6 are struck. Airbyte's configuration stays hand-managed until Airbyte is
retired.** The rest of §6 is kept as the record of why, and would be the starting point if the
decision is ever revisited — none of it was wrong, it just buys less than it costs.

Three measurements taken while starting the work moved the balance:

1. **Airbyte's API masks connector secrets server-side.** An imported source reads the mask
   into Pulumi state while the declared configuration holds the real value, so the two can
   never match. §6.4's acceptance test — "after importing, `pulumi preview` shows zero changes
   of any kind" — is unreachable for **33 of 50 sources**. It survives only for the 17
   secret-free sources, the 4 destinations, and the connections.
2. **The database sources authenticate with Vault *dynamic* roles**, which mint a new
   credential on every read. Declaring one rotates the database user on every apply and
   guarantees a dirty preview, so `tk-switch-source-read-replica-creds-from-vault-dyna-812a53`
   would have had to land first.
3. **Managing the configuration and rotating the credential are the same lever, and masking
   takes it away.** The way round (1) is `ignore_changes` on `configuration` — after which
   Pulumi can no longer push a rotated password into Airbyte either. The one benefit that
   would have justified the stack on its own is the one the workaround removes.

Against that: every connection here is scheduled to be deleted. The stack was always designed
to be destroyed unit by unit as sources move to dlt (§6.5), so the work is an investment in a
shrinking asset, and the migration itself is the thing that retires the risk.

**What still holds, and is worth more than the stack was.** The inventory keeps all three of
its other consumers — dbt source generation (step 7), the Dagster interval map (§5), and the
drift check (step 8). **Step 8 gets more important, not less**: with the configuration
hand-managed, a scheduled diff of live Airbyte against the inventory is the only thing that
notices a UI edit, and `ol-dbt inventory render airbyte` is already the shape to compare
against. The apply gate §6.3 describes has no preview to gate and is not needed.

One loose end deliberately left alone: `SENSITIVE_KEY_MARKERS` in `bin/airbyte-inventory.py`
contains a bare `auth`, which over-redacts `auth_type`, `database_config.auth_source` and
`entra_service_principal_auth` — ordinary configuration, not credentials. It was worth fixing
when a Pulumi artifact needed those values verbatim. With no consumer reading them, the
conservative redaction is the better default; narrow the marker if something ever needs them.

### 6.1 Provider, edition, auth

The official `airbytehq/airbyte` Terraform provider (v1.3.0, released 2026-08-11) supports OSS
self-managed instances and accepts **HTTP Basic** (`username` / `password`) alongside OAuth and
bearer auth. Since December 2026 the API host has no gateway basic-auth and Airbyte checks
tokens itself, so the provider uses OAuth with the instance admin client credential Dagster
already uses — `server_url = https://api-airbyte.odl.mit.edu/api/public/v1`, credentials from
the Vault KV v2 secret `dagster-api-client`, mount `secret-airbyte` (read in
`lakehouse/definitions.py`). No new ingress, no OIDC dance for machine access.

Consumed via Pulumi with `pulumi package add terraform-provider airbytehq/airbyte`, generating
a local SDK under `sdks/airbyte/` and a workspace member entry — the pattern already
established by `sdks/rootly` and `sdks/qdrant-cloud` (`pyproject.toml:45-46,323-327`).

### 6.2 Use the generic resources from day one

Typed connector resources (`airbyte_source_postgres`, …) were deprecated in provider 1.0 and
**removed in 1.1**. Since we have no existing Terraform state, there is nothing to migrate and
no reason to adopt a removed API: use `airbyte_source` / `airbyte_destination` with the
`airbyte_connector_configuration` data source, which resolves `definition_id` from a connector
name, validates configuration against the connector's JSONSchema at plan time, and splits
sensitive from non-sensitive values so diffs stay readable (the whole `configuration` attribute
is otherwise marked sensitive and shows as an opaque blob).

Pin `connector_version` explicitly, but be precise about what that buys: it fixes the
**registry schema the configuration is validated against**, so an unpinned data source
validates against whatever Airbyte published that morning. It does **not** govern the
connector version actually running in the workspace — `airbyte_source` receives only
`definition_id` and `configuration`, and neither carries an image tag.

Managing the deployed version is a separate resource: `airbyte_source_definition` /
`airbyte_destination_definition`, whose `docker_image_tag` is required. Until those are under
Pulumi, a connector upgrade is still an unreviewed change made in the Airbyte UI — which
matters more than usual here, since source-postgres 3.8 is exactly the upgrade that turns
xmin from working into a hard failure (§3.4). Bringing the definitions under management is
worth doing in step 5, and is called out there.

Connection streams map onto the inventory almost one-to-one: `configurations.streams[]` takes
`name`, `namespace`, `sync_mode` (one of `full_refresh_overwrite`, `full_refresh_append`,
`incremental_append`, `incremental_deduped_history`, …), `cursor_field` (list),
`primary_key` (list of lists), and `selected_fields`. The inventory's `excluded_columns` is
rendered as the complement into `selected_fields`.

`namespace` is not optional in practice: 790 of the 1,518 configured streams carry one
(`public`, `edxapp`, `forum`, `edxapp_csmh`, `edx_notes_api`, …). A render that omits it
cannot reproduce the imported connection, so §6.4's empty-preview gate would never pass — and
it is also the only thing distinguishing equal table names in two schemas of one source.

### 6.3 The replacement hazard, and the apply gate

`source_id` and `destination_id` on `airbyte_connection`, and `workspace_id` / `definition_id`
on `airbyte_source`, all **require replacement if changed**. A replaced connection is a new
connection: its sync state — the cursor position Airbyte has been advancing for years — is
gone, and the next sync either re-reads everything or, worse, starts from empty state on an
append destination.

This is the single largest operational risk in the whole config-as-code exercise, and it is
entirely a preview-time-detectable condition. Therefore:

**The apply job fails if the Pulumi preview contains any delete or replace of an
`airbyte_source`, `airbyte_destination`, or `airbyte_connection`.** Deliberate replacements are
performed by a human running the apply with an explicit override flag, never by the pipeline.
This gate goes in before the first import, not after.

`configuration` is *not* replacement-forcing, which is what makes §7's credential rotation an
in-place update.

### 6.4 Import, not recreate

Every existing source, destination and connection is imported into Pulumi state by UUID
(the provider supports `terraform import` / `import` blocks for all three; Pulumi's `import`
resource option carries the same). The acceptance test for the import phase is a **clean
preview**: after importing, `pulumi preview` shows zero changes of any kind. Any diff at that
point is a fidelity bug in the rendered config — a stream ordering, a namespace format, a
schedule type — and must be fixed in the renderer, not applied away.

Airbyte's connection schedules are expected to be manual (Dagster triggers syncs; the group
jobs and schedules are built at `definitions.py:259-283`). This must be confirmed per
connection during import: if any connection carries its own Airbyte-side cron, it is
double-scheduled today, and the inventory's `sync_interval_hours` has to reconcile the two
rather than silently pick one.

### 6.5 A separate, disposable stack

The connection config goes in a **new** Pulumi project, `applications/airbyte_connections`, not
into `applications/airbyte` (which deploys the server itself). The whole point is that this
stack is disposable: as each source migrates to dlt, its unit flips `loader: dlt`, the renderer
stops emitting it, and Pulumi removes the connection. When the last one goes, the stack is
destroyed and the Airbyte server stack outlives it only as long as it takes to shut down.

---

## 7. Two things that make the file honest

### 7.1 Credentials: Vault static roles

Airbyte stores connector config once and never renews a lease, so Vault *dynamic* database
roles structurally cannot work — the lease expires and the connection breaks. Switch source
read-replica credentials to Vault **static** roles: stable username, Vault-rotated password
(`tk-switch-source-read-replica-creds-from-vault-dyna-812a53`).

Because `configuration` is not replacement-forcing (§6.3), reconciling a rotated password is an
in-place update of `airbyte_source` — cheap and non-destructive. But it is not automatic:
Airbyte keeps using the old password until an apply runs. So the rotation period and the apply
cadence are one decision, not two. Specify them together in the same PR: a scheduled apply job
whose period is strictly shorter than the static role's rotation period, so a rotation is always
picked up before the next one lands.

Note what Airbyte's own external-secret-manager setting does *not* do: it governs where Airbyte
persists a secret it already holds. It does not consume Vault leases and does not rotate
database credentials. It is not an alternative to this.

### 7.2 Removals are acknowledged in the file, not in a review comment

RFC 12319's resolution requires CI to fail on any unacknowledged table removal or rename,
because the failure mode is silent: a dropped entry means the loader simply stops loading, with
no error anywhere and a dbt model that quietly goes stale.

Mechanism, following the ratchet pattern this repo already runs for dimensional layering
(`src/ol_dbt_cli/ol_dbt_cli/commands/validate.py:568-619`):

- The check diffs the inventory against the PR's merge base.
- Any `(unit, raw_table)` that disappears must appear either in `ingestion/inventory/retired.yml`
  with a date and a reason, or as `renamed_from:` on another entry in the same unit.
- Unacknowledged disappearance is an `ERROR` and is **not** baselineable — like RFC 12711 §2's
  declaration-contradicts-declaration finding, it is always fixable by editing text and has no
  legitimate upstream cause.
- `retired.yml` entries are never deleted. The graveyard is the record of what we used to load,
  and it is what makes "when did this table stop arriving" answerable.

Renames are the subtle half: a rename looks like a delete plus an add, and without
`renamed_from:` it passes an add-only check while silently orphaning every downstream model.

**As built** (`ol-dbt inventory check-removals`, `schema/retired.schema.json`):

```yaml
schema_version: 1
retired:
- deployment: bootcamps
  layer: app_postgres
  raw_tables:                       # a list, so retiring a whole unit is one
  - raw__bootcamps__app__postgres__applications_bootcampapplication   # dated, reasoned entry
  retired_on: "2026-02-12"          # when loading stopped, not when this was written
  reason: The bootcamps application is decommissioned.                # ≥20 chars; "not needed" is not a reason
  frozen: true                      # optional: the tables stay, and dbt still models them
```

Retiring a source does not always mean its data goes. `frozen: true` records the other case:
the source is gone, so nothing will load the tables again, but they stay in the raw layer,
read-only, because dbt still models their history. Bootcamps is the worked example. The app
was decommissioned, its last data landed on 2026-02-12 (the newest Airbyte commit across its
19 modeled tables, measured 2026-10-23), and its learners reach `dim_user`, `tfact_enrollment`
and `tfact_order` through those models, so on 2026-10-23 we kept the tables instead of
retiring the models with them. A reader of the raw layer finds the record twice: in this
entry, and in the description of the dbt sources block that declares the tables.

`reconcile` reads the flag in both directions. A frozen table that dbt declares is expected,
not a model going stale, so it is not reported. A frozen table dbt no longer declares, or the
warehouse no longer holds, is a `WARNING`: the first means the reason to keep the data has
gone, the second that history nothing can reload has. `drift` needs no exception: it reads
the graveyard only to fail a live connection that still syncs a retired table, and a frozen
table is still retired, so nothing should be loading it.

Iceberg maintenance needs none either. Snapshot expiry keeps the current snapshot and every
ref head whatever their age, except stale `airbyte_staging*` branches, which it removes. The
orphan-file pass deletes only files that no retained snapshot reaches, and the lake sweep
deletes only dbt-suffixed directories that no Glue table references. None of them drops a
table or a file a frozen table reads.

A frozen entry can also keep tables dbt never modeled. `modeled: false` says so and reverses
the dbt half: dbt not declaring them is expected, and dbt declaring one is the `WARNING`.
Bootcamps has one: `applications_bootcampapplicationline`, 44,102 rows dbt never read. It was
one of 93 such tables frozen on 2026-10-26 because nobody had decided to drop them. The other
92 held no rows, and on 2026-10-27 the owner decided to drop them from Glue, so their entries
lost `frozen:` (the two that shared an entry with `applications_bootcampapplicationline` moved
to an entry of their own, since the flag is per entry). The same decision kept the 19 JSONL
directories the pre-Iceberg connection left under `raw/bootcamps/app/postgres/public/`, which
no Glue table references; the 90-table entry's reason records them. A retired table *without*
`frozen:` that the warehouse still holds is reported as retired, not as undeclared: nothing
loads it and its entry does not say to keep it, so it is waiting to be dropped.

Not every stop is a removal. Bootcamps' `profiles_profile` stopped loading on 2025-02-25,
almost a year before the unit was retired on 2026-02-12. That day its siblings moved to an
Airbyte connection writing Iceberg, and it was not among the streams that moved: its Glue entry
stayed the JSONL table of that morning's load until `bin/migrate-raw-jsonl-to-iceberg.py`
converted it on 2026-09-11. Nothing flagged it. Trino kept reading the old JSON, so the dbt
models built without error on profiles as of 2025-02-24, and the check above had nothing to
catch, because the table and its dbt source both stayed. The unit's retirement was deliberate.
This was a silent per-table stall, and it is recorded as its own frozen entry dated when it
stopped (#3140).
Either of two checks would have caught it: an expected sync cadence per table, reporting a
table whose newest load is older than that cadence, or a check that every table a
`*__sources.yml` declares is `table_type=ICEBERG` in Glue, since a table still on JSON after its
connection moved to Iceberg is one nothing writes.

Three details the mechanism above does not spell out, each of which is a rule in the checker:

- `renamed_from:` holds the full previous `raw_table` — e.g.
  `raw__mitxonline__app__postgres__ecommerce_basket_discount` — not the bare stream name. The
  removal check diffs `raw_table` strings, so a bare stream name matches nothing and produces
  both an unacknowledged-removal error and an unmatched-rename warning.
- `renamed_from:` is **scoped to the unit**. A table moving between units is a removal from one
  and an addition to the other, and the removal side still has to be stated — otherwise moving a
  table is a way to launder a deletion past the check.
- A `renamed_from:` matching nothing that disappeared is a `WARNING`, not silence. Left alone it
  is inert, but it pre-authorises a future removal of the name it holds.
- The graveyard is ratcheted too: deleting a `retired.yml` entry is itself an `ERROR`, and
  `validate` rejects a retired `(unit, raw_table)` that some unit still declares — the file and
  the units are not allowed to contradict each other.

Deployment and layer in `retired.yml` are deliberately **not** checked against `vocabulary.yml`:
a deployment can be retired out of the vocabulary too, and the graveyard has to outlive it.

---

## 8. Steps and acceptance criteria

Strictly sequential, per RFC 12319's resolution 3. Steps 1–3 are ol-data-platform; 4–6 are
ol-infrastructure; 7 closes the loop.

| # | Step | Done when |
|---|---|---|
| 1 | `ol-dbt inventory` sub-app (§5): JSON Schema, dbt-free loader, `validate` | `ol-dbt inventory validate` passes on a hand-written two-unit fixture; all eight §3.3 rules have a failing test |
| 2 | Dump the live workspace and derive the findings — **`bin/airbyte-inventory.py` already does this**, and has been run (§8.1); folding it in is a move, not a rewrite | Generated inventory validates; connection names byte-identical to the API's (§1.3); `replication_method` captured per Postgres source |
| 3 | `ol-dbt inventory reconcile` — three-way diff of inventory vs warehouse vs dbt sources; land the reconciled inventory as a reviewed PR. **DONE.** Command and data both landed (§8.2), and the acceptance criterion was met on 2026-10-06 — see below | The three buckets of §5 are reported ✅; unmapped tables are explained, not deleted ✅; every dbt-declared raw table maps to exactly one unit or is explained by `retired.yml` ✅ — 348/374 when the inventory was populated; of the other 26, 7 `assessment_ai*` declarations were removed and 19 bootcamps tables are retired, so `reconcile` exits 0 |
| 4 | **DONE.** CI: schema validation, the §7.2 removal/rename check and `reconcile` on every PR touching `ingestion/inventory/` or a dbt YAML file (`.github/workflows/ingestion_inventory_ci.yaml`) | A PR deleting a table entry fails; the same PR with a `retired.yml` entry passes — verified end-to-end through the CLI. A PR declaring a raw source no unit loads fails `reconcile` |
| ~~5~~ | ~~Pulumi `applications/airbyte_connections` + `sdks/airbyte`, import every source/destination/connection~~ | **STRUCK 2026-08-25 — §6.0** |
| ~~6~~ | ~~Commit the rendered JSON into ol-infrastructure, register the stack in `simple_pulumi`~~ | **STRUCK 2026-08-25 — §6.0** |
| 7 | **DONE.** Flip generation: `ol-dbt generate sources --from-inventory`, generate `group_name_to_interval` (§5). dbt sets `loader` per source block, so `_edxorg_sources.yml` (Airbyte, dlt and Dagster tables) became three `ol_warehouse_raw_data` blocks, one per loader. The generated interval map changes no live group's cadence: two dead keys dropped, seven added at the 24-hour value they already defaulted to | Regenerating dbt sources from the inventory is a no-op diff except the corrected `loader:` values (§1.2). Met: 13 tables change loader (12 edxorg, 1 openedx), nothing else |
| 8 | Scheduled drift check: dump the live workspace, diff against the inventory, report differences (§4). **`ol-dbt inventory drift` is built**; what remains is scheduling it and choosing how it reports. Promoted to the load-bearing check by §6.0 — with the config hand-managed it is the only thing that notices a UI edit | A connection edited in the UI is reported within a day. Baseline 2026-08-25: **0 errors, 5 warnings**, all five deliberate — 3 connections pending deletion, 2 paused ones carrying an Airbyte schedule |

Steps 1–4 unblock `tk-step-2-extend-the-rfc-12319-ingestion-inventory--5a2841` (RFC 12711's
critical path) — that step needs the schema and the file, not the Pulumi half. Do not hold it
for step 6.

Step 8 is the one piece that runs on a timer, and it is deliberately last: it compares live
Airbyte against the inventory, so it only means something once the inventory is real.

**Step 4 deliberately lands before step 3.** The sequencing in this table is a dependency order,
not a merge order, and the removal gate has no dependency on the data: it is a diff against the
merge base, so an empty inventory is a valid starting point. Landing the gate first means the
27-unit reconciled inventory arrives *under* the ratchet rather than beside it — every table it
declares is protected from the first commit, instead of from whenever CI caught up.

### Step 2 is already runnable: `bin/airbyte-inventory.py`

Reading the live workspace does not need the `inventory` sub-app to exist first, and the
findings are what tell us whether the schema above survives contact with production. The
script is read-only — every call is a GET, apart from the token exchange — and takes the
client credential Dagster already uses:

```shell
export AIRBYTE_CLIENT_ID="$(vault kv get -mount=secret-airbyte -field=client_id dagster-api-client)"
export AIRBYTE_CLIENT_SECRET="$(vault kv get -mount=secret-airbyte \
    -field=client_secret dagster-api-client)"

uv run python bin/airbyte-inventory.py all --environment production
#   → airbyte-snapshot-production.json   redacted JSON snapshot
#   → airbyte-findings.md                findings A–F below
#   → ingestion/inventory/units/*.yml    draft units, TODO-marked
```

One environment per run — each Airbyte deployment's client credential comes from its own
Vault service, so no single invocation reaches both (§3.8). Repeat with `--environment qa` and
that environment's credential; `render` merges whatever snapshots are on disk, so the inventory
accumulates across runs rather than needing one pass with universal credentials.

`report` and `render` re-run offline against a saved snapshot, so iterating on the derivation
costs nothing and needs no further credentials. Findings produced:

| | Finding | Answers |
|---|---|---|
| A | Replication method per source | which connections are on xmin (§3.4, `tk-…-51f299`) |
| B | Sync modes, cursor fields, primary keys | which incremental streams have no explicit cursor, and which dedup streams have no PK to merge on |
| C | Dagster coupling | connections the selector drops, groups silently on the 24h default, dead interval-map entries (§1.3) |
| D | Schedules | connections carrying their own Airbyte cron, i.e. double-scheduled (§6.4) |
| E | dbt reconcile | loaded-but-unmodeled and modeled-but-unloaded tables (§1.4) |
| F | Table prefixes | the authoritative `prefix` per connection, and any prefix shared by two connections (§1.1, §3.3 rule 4) |

The draft units are for review, not for merging: `scope`, both `strategies`, and any layer the
prefix does not determine are emitted as `TODO`, and a unit fed by more than one connection
carries a `_todo` naming the conflict rather than silently keeping one connection's metadata.

### 8.1 Measured state, 2026-08-14

The first clean run against production. These numbers are the baseline the inventory has to
reproduce, and several of them changed this spec (§1.1, §3.4–§3.7).

| | |
|---|---:|
| Connections | 43 (31 active, **12 paused**) |
| Configured streams | 1,518 (**723 on active connections**) |
| Sources | 50 — of which several have no connection at all |
| Destinations | 4 (one live `s3-data-lake`, three legacy `s3`/`s3-glue`) |
| Sources on `xmin` | 11, covering 560 streams |
| Incremental streams with no explicit cursor | 514 — i.e. riding xmin |
| Distinct explicit cursor fields | 22, dominated by Salesforce's `SystemModstamp` (1,176) |
| Connections carrying their own Airbyte cron | **0 active** — Dagster is the sole trigger, as assumed. **Corrected 2026-08-25:** three *paused* connections do carry `scheduleType: basic` (Mailgun legacy, GitHub, HubSpot Bootcamps). Nothing runs twice while they are paused, but resuming one double-schedules it. Step 8's drift check reports them, at warning rather than error, for that reason. |

Findings that are work items rather than schema changes:

- **Bootcamps ingestion is gone, deliberately** — the app is no longer deployed (confirmed
  2026-08-14). The source exists with zero connections, its interval-map entry
  `bootcamps_production_app_db__s3_data_lake` matches nothing, and dbt still models 19
  `raw__bootcamps__app__postgres__*` tables against data that stopped arriving. Nothing was
  lost, but nothing was cleaned up either, and the tables read as current to anyone who does
  not already know. This is the case `retired.yml` exists for (§7.2) and it is the natural
  first entry: the check would not have prevented the retirement, it would have forced the
  decommission to be written down where a reader of the raw layer can see it.
- **9 connection groups fall through to the 24h default** because their derived name is absent
  from `group_name_to_interval` — including Zendesk, Open Discussions, GitHub, both HubSpots,
  and xPro's Studentmodule History. Generating the map from the inventory (step 7) removes the
  whole class.
- **2 interval-map entries are dead** (`bootcamps_production_app_db`, `edxorg_production_course_tables`).
- **4 connections are invisible to Dagster** — all four point at the legacy S3-Glue
  destinations and all four are paused, so this is dead config rather than a gap.
- **Both Salesforce connections are paused deliberately** — the data was not being used and
  keeping the connection active cost a seat licence (confirmed 2026-08-14). Salesforce is
  therefore the worked example of the other lifecycle: `status: inactive`, kept in the
  inventory rather than retired, because the decision is reversible and the reason is
  economic. It is also why paused units cannot simply be omitted (§3.6) — Salesforce still
  has a live interval-map entry, dbt models, and 568 configured streams, and all of that is
  correct and should stay, just not running.
- **1,185 loaded-but-unmodeled tables** against 374 modelled — the §1.4 ratio, now measured.

### 8.2 What populating it changed, 2026-08-25

43 units, 982 tables, validating clean — 34 `loader: airbyte` units from the snapshot plus
nine the snapshot structurally cannot see: seven dlt sources (`mit_climate`, `mitpe`, `oll`,
`keycloak`, `podcast`, `edxorg/api`, `edxorg/mysql`) and two Dagster asset pipelines
(`openedx/s3`, `edxorg/course_structure`). Four things the schema did not survive contact
with, each fixed above rather than worked around:

- **A raw namespace can hold more than one loader.** `raw__edxorg__*` is served by three:
  Airbyte (4 connections), dlt (`edxorg_s3`, `mit_edx_programs`), and a bespoke Dagster asset
  pipeline (`dg_projects/edxorg/edxorg/assets/openedx_course_archives.py`). Their prefixes nest, and
  `loader` had no value for the third. Hence rule 4's relaxation and rule 7's `dagster`.
- **`xmin` made the file unlandable.** 514 cursorless incremental streams, every one in an
  xmin Postgres unit — see rule 5.
- **`_destination_v2` is not a twin, it is a successor.** Both Salesforce connections carry
  the same stream names to different prefixes, so no single unit can hold them. dbt reads only
  the `_destination_v2` tables and no Mailgun table at all, and the legacy connections are
  paused against an S3-Glue destination we no longer read — so the v2 connection is the unit
  and 567 legacy tables are retired. This answers §9's first open question with measurement
  rather than deferring it to cutover.
- **A single-table unit has no `__`-terminated prefix.** A deployment's tracking logs are one
  table; requiring the trailing `__` left only `raw__<dep>__openedx__`, which swallows that
  deployment's mysql, api and mongodb units.

**Step 3's acceptance criterion was met on 2026-10-06, and `reconcile` is a CI gate.** When
the inventory was populated, 348 of 374 dbt-declared raw tables mapped to a unit. Of the 26
that did not, 19 bootcamps tables are retired in `retired.yml`, reported as a warning because
the graveyard explains them and the stale reader is the dbt model, not the inventory. The
other 7 were `assessment_ai*` sources under mitxonline and xpro
(`tk-7-assessment-ai-dbt-sources-under-mitxonline-and-e489de`). Those deployments never
loaded them: the tables are in neither the production nor the QA raw database, and no model
read the sources, so the declarations were removed rather than retired. `reconcile` now exits
0 on a clean checkout and runs in `ingestion_inventory_ci.yaml` on any change to the
inventory or to a dbt YAML file.

**`reconcile` cannot tell you the inventory is incomplete.** The `keycloak` and `podcast`
units were missing from the first populated draft, and both are actively scheduled daily in
`dg_projects/data_loading`. Neither half of the three-way diff could see it: no dbt model
reads either source, so the dbt half compares against nothing, and the warehouse half needs
an observation CI does not have. They were found by reading
`dg_projects/data_loading/data_loading/defs/ingestion/schedules.py` against the unit list.
Until step 8's scheduled drift check runs, **adding a loader means adding its unit by hand**,
and the only reliable check is that every scheduled ingestion asset maps to one.

One finding needs an action outside this repo: the paused Airbyte connection
`edx.org Production Course Metadata → S3 Data Lake` writes two raw tables that
`openedx_course_archives.py` also produces and that dbt reads. It is superseded dead config,
and re-enabling it would have two pipelines writing one table. Delete it in Airbyte before
step 5's import, or step 5 will faithfully import the hazard.

---

## 9. Open questions

None blocking. Three worth deciding as the steps that surface them land:

1. **Salesforce's `_destination_v2` table names** (§1.1) embed an Airbyte destination artifact
   and mixed case in the raw table name. Migrating that source to dlt cannot reproduce the
   name, so it is a rename with downstream model edits. Decide during step 3 whether to
   normalize now (while it is still Airbyte-owned and the rename is one PR) or at cutover.
2. **~1,700 loaded-but-unmodeled tables** (§1.4). The report exists after step 3; whether
   unmodeled tables get retired, and on what evidence, is RFC 12711's open QA-cleanup question
   and should be answered with the numbers in hand.
3. **Whether `sync_interval_hours` belongs on the unit or the table.** Today's cadence is per
   Airbyte connection, and connections are per unit, so unit-level is correct now. A dlt source
   can schedule per resource, so this may want to move later. Not worth pre-building.

---

## 10. dlt cutover sequence

RFC 12319 orders the per-source cutovers by connector difficulty: database and S3/file
sources first (step 6), SaaS APIs last (step 7). RFC 12711's local environment adds a second
input. Airbyte cannot run in k3d, so a contributor can only ingest from a locally running app
once that unit has a dlt source. This section merges the two. Of the 29 units that are still
`loader: airbyte`, it orders the 24 with an active connection and leaves out the other 5.

### 10.1 What a contributor waits on is the source, not the production cutover

A unit moves in two steps, and they are separate changes:

1. The dlt source is built and runs in `dev`, `ci` and `qa`. `mitxonline/app_postgres` and
   `xpro/app_postgres` passed through it and have moved on to step 2, and so has
   `micromasters/app_postgres` from `ci` and `qa`. `mitlearn/app_postgres`,
   `learn_ai/app_postgres`, `ocw/app_postgres` and the three `mysql` units run in `ci` and
   `qa` only (`QA_FIRST_APP_DATABASES`), because their local strategy is `fixture`. While
   Airbyte still loads production, the unit's `dlt:` block makes its QA staging dedup on
   `_dlt_load_id` (`raw_metadata_column_lake_overrides()`).
2. Production is cut over: every production Airbyte connection of the unit is paused,
   `production` joins that set and the unit flips to `loader: dlt`. A unit can have more than
   one connection (§3.5). Four in the order below have two: the three `mysql` units and
   `irx/bigquery`. One left running is a second writer on the unit's tables. Step 2 also
   carries the unit's history across (§10.4). It is not one change: the connections are
   paused and the archive is taken and counted first, and the change that adds `production`
   merges only after that, since a deploy that adds it can load before anyone archives.

Local ingest needs step 1 only. In the `dev` profile `ol_dlt.database` already reads the
local-dev CloudNativePG cluster with fixed credentials and no Vault. So the order below is
the order in which sources get built. Production cutovers follow in the same order, one at a
time with verification in between, as RFC 12319 resolved.

Until a unit's source is built, its local raw tables come from committed fixtures
(`ingestion/inventory/fixtures/`, loaded with `ol-dbt fixtures load`). Units 1 and 2 have
them. What the source adds is rows from the contributor's own running app.

A unit whose source is built, and whose app runs in local-dev, declares `local: ingest` and
names the source in a `dlt:` block, while `loader` goes on recording what loads production (§3.3 rule 2).
`ol-dbt ingest local` runs the source of every such unit under the `dev` dlt profile, which
writes Iceberg tables into the local lake's raw schema, the one `ol-dbt starrocks --env dev`
reads. The unit keeps its fixture for a contributor who is not running the app. Unit 2
(`xpro/app_postgres`) has a source and no local app, so it stays `local: fixture`.

### 10.2 The order

Models downstream is the count of dbt models, of 774, that reach a raw table of the unit
through `ref()` and `source('ol_warehouse_raw_data', ...)`. Learn views is how many of the 27
`integrations__learn__*` models do. Both were counted at `a2a43e4d0` by walking the model
SQL, not from a dbt manifest. The walk does not follow `source('dimensional', ...)` or refs
inside macros; following them raises most counts by 6 to 11 and leaves the order unchanged.
Local app is the directory under `ol-infrastructure/local-dev/apps/` that runs the source.

| # | Unit | Local app | Models downstream | Learn views | State |
|---|---|---|---|---|---|
| 1 | `mitxonline/app_postgres` | `mitxonline` | 220 | 3 | Production on dlt (cutover recipe, §10.5) |
| 2 | `xpro/app_postgres` | none | 183 | 3 | Production on dlt (cutover recipe, §10.5) |
| 3 | `micromasters/app_postgres` | to be added | 175 | 1 | Production on dlt (cutover recipe, §10.5); no local app today |
| 4 | `mitlearn/app_postgres` | `mit-learn` | 63 | 3 | The 3 Learn views depend on it for build order only (`int__learn__offeror_topic_lookup`) and read none of its rows |
| 5 | `ocw/app_postgres` | `ocw-studio` | 47 | 0 | |
| 6 | `learn_ai/app_postgres` | `learn-ai` | 19 | 0 | `ai_chatbots_djangocheckpoint` needs a load strategy first (PR #2879, open) |
| 7 | `ovs/app_postgres` | `odl-video-service` | 13 | 0 | |
| 8 | `mitxonline/mysql` | `openedx` | 169 | 1 | First MySQL source |
| 9 | `mitx/mysql` | none | 137 | 0 | |
| 10 | `xpro/mysql` | none | 120 | 0 | |
| 11 | `edxorg/s3` | none | 56 | 1 | |
| 12 | `mitxonline/tracking_logs` | none | 51 | 0 | |
| 13 | `mitx/tracking_logs` | none | 44 | 0 | |
| 14 | `xpro/tracking_logs` | none | 44 | 0 | |
| 15 | `edxorg/tracking_logs` | none | 44 | 0 | Retired. Frozen as the final copy, since MIT's courses moved off edX.org and no forward load is built (`retired.yml`) |
| 16 | `mitxonline/api` | none | 39 | 0 | Retired. Blocks load through dlt as `mitxonline/course_structure`; the whole-document table had no reader (`retired.yml`) |
| 17 | `xpro/api` | none | 34 | 0 | Retired. Blocks load through dlt as `xpro/course_structure`; the whole-document table had no reader (`retired.yml`) |
| 18 | `mitx/api` | none | 33 | 0 | Retired. Blocks load through dlt as `mitx/course_structure`; the whole-document table had no reader (`retired.yml`) |
| 19 | `edxorg/google_sheets` | none | 3 | 0 | Retired. Frozen as the final copy, last loaded 2026-11-10 (`retired.yml`) |
| 20 | `irx/bigquery` | none | 144 | 1 | Retired. Frozen as the final copy, since MIT's courses moved off edX.org; last loaded 2026-12-21 (`retired.yml`) |
| 21 | `emeritus/bigquery` | none | 59 | 0 | dlt source built (`ol_dlt.sources.emeritus`), in CI only until the partner's service account key is in Vault |
| 22 | `global_alumni/bigquery` | none | 59 | 0 | Retired. Frozen as the final copy, since the vendor feed ended on 2026-05-04 (`retired.yml`) |
| 23 | `zendesk/api` | none | 17 | 0 | Production on dlt (cutover recipe, §10.5), all 29 tables under their Airbyte names; the Glue entries were removed by hand, since `unregister-airbyte` refuses an api unit |
| 24 | `mailgun/api` | none | 0 | 0 | No modeled table |

Three units had no active connection and are not in the order: `mitxonline/hubspot`,
`xpro/hubspot` and `mitxonline/openedx_notes`. The two HubSpot units load with a dlt source
in production (`HUBSPOT_DLT_ENVIRONMENTS`), into tables named
`raw__<deployment>__hubspot__api__*`. The Airbyte HubSpot tables that hold rows stay frozen
as the archive (`retired.yml`). `mitxonline/openedx_notes` gets a dlt source only if its load
is wanted again. Two more inactive units have been retired:
`open_discussions/app_postgres` (#3648) and `salesforce/api`, which the owner decided on
2026-12-04 to retire (last load 2026-06-16). Salesforce's Opportunity and OpportunityLineItem stay
as frozen history for the 4 models that read them (`retired.yml`).

How the order was built:

- Connector kind sets the tiers, easiest first. Postgres (1 to 7) reuses `ol_dlt.database`,
  which the two built sources already run on. MySQL (8 to 10) needs that module's first
  non-Postgres source; no dlt source connects to MySQL today. The S3 sources (11 to 18) have
  two file sources to work from, `ol_dlt.sources.edxorg_s3` and `ol_dlt.sources.posthog_events`.
  The Google Sheet (19) and BigQuery (20 to 22) have no dlt source to copy from. The sheet is
  one table, so it goes ahead. Zendesk and Mailgun (23, 24) have no source either, though
  several HTTP API sources exist (`mitpe`, `see`, `youtube`).
- Within a tier, a unit whose source is already built goes first (1 and 2). After that a unit
  with a local app, or one that is to get one, goes ahead of one without, then by models
  downstream.
- The three `mysql` units share the Open edX schema, so 9 and 10 are configuration once 8
  exists. The local `openedx` app is one generic Open edX on lehrer's MariaDB and pairs with
  the local `mitxonline` app, which is why `mitxonline/mysql` is the one that goes first.

The local input changes the difficulty-only order in one place. MySQL goes ahead of S3 and
file sources. RFC 12319 puts both in its first tier without ordering them. No S3 unit has a
local producer, and the Open edX tables are read by more models than any S3 unit.

`micromasters/app_postgres` has no app under `local-dev/apps/` today. It is ranked as a unit
with one, because the MicroMasters app can be added to local-dev, and that puts it third on
models downstream. Until the app is added a contributor cannot ingest this unit locally, so
its dlt source can be built before anyone can run it against a local database.

### 10.3 What was not measured

How often contributors change each source's models was not used to rank, because the
staging directories are per deployment and not per unit. For reference, file changes (one per
file per commit) under `src/ol_dbt/models/staging/` from 2026-07-10 to `a2a43e4d0`, for the
directories an Airbyte unit feeds: `mitxonline` 139, `mitxpro` 55, `edxorg` 54,
`mitxresidential` 24, `openedx` 12, `zendesk` 11, `mitlearn` 11, `ocw` 10, `micromasters` 8,
`learn-ai` 6, `ovs` 2. That agrees with the head of the order and does not separate units 3
to 7.

Unit 1 has been run against a local-dev database and built on (2026-10-11, at `98ac575b1`):
`mitxonline_app` loaded a seeded MITx Online database into the local lake and
`+integrations__learn__mitxonline_courses` built on it. The other units' sources are not
built, so nothing is measured for them.

The per-source cutover recipe (`tk-per-source-dlt-cutover-recipe-sql-database-files-f7c0cf`)
should be proven on unit 1. Its source exists, it is the unit most models read, and it is the
first one a contributor can ingest locally. That proves the `sql_database` half of the recipe.
The file half is first exercised by unit 11.

### 10.4 Keeping history across a production cutover

A dlt database source writes the raw table names Airbyte writes
(`DatabaseSourceSpec.raw_table_name`), and with no `cursor_column` it replaces each table on
every load (`build_table_resource` in `ol_dlt.database`). So a unit's first production dlt
load overwrites its Airbyte tables. Raw expiry then removes the older Iceberg snapshots: 3 days
for the `mitxonline`, `xpro`, `mitlearn`, `learn_ai` and `ocw` app tables, and 7 days for the
other database units (`RAW_LAYER_GROUP_CONFIGS` in `ol_orchestrate.lib.iceberg_maintenance`).
Two kinds of data that Airbyte has accrued would go with them:

- Keys deleted at the source. An `incremental_deduped_history` table keeps one row per key
  and never drops a key, so it still holds every row deleted upstream since Airbyte first read
  it. Most tables of the Postgres units load this way. A replace drops those rows.
- Earlier versions. An `incremental_append` table keeps every version Airbyte read. Among
  the Postgres units that is `learn_ai/app_postgres`, which loads 27 of its 28 tables this
  way. Measured in production on 2026-10-16, counting rows against distinct ids:
  `ai_chatbots_djangocheckpoint` 1,610,728 and 1,242,506, `ai_chatbots_userchatsession`
  149,160 and 119,473, `users_user` 28,688 and 17,320, all since 2025-09-24. A history
  snapshot keeps one version per key, and append tables are outside the snapshot scope until
  their cutover makes them replaced tables, so only a copy of the raw table keeps these. The
  `mysql` units (the two studentmodule history tables each), tracking logs, the S3 and API
  units and Zendesk append too. A dlt source that appends still cannot write into a table
  Airbyte created (§10.5 step 4), so it loads tables of its own. Where those keep the Airbyte
  table's name, the copy is what keeps the rows Airbyte appended. Where they take a new name,
  the Airbyte table stays registered as the archive (below).

Neither is backfill in the sense the history design ruled out (rebuilding history from expired
Iceberg snapshots). Both are rows that exist today, and the cutover is what would delete them.
Each unit therefore takes these steps, in this order:

1. The unit's raw history snapshots
   (`tk-generate-raw-history-snapshots-from-the-ingestio-cb4f69`, turned on with
   `history.live: true`, §11.2) run in production on its
   Airbyte-loaded tables for at least one load cycle. Their first versions are then the
   Airbyte state, deleted-at-source keys included. They read raw and do not depend on the
   dlt source, so they can go live before it is built.
2. Every production Airbyte connection of the unit is paused.
3. Each raw table those connections load is copied into the history schema, modeled or not,
   with `ol-dbt inventory archive <deployment>/<layer> --target production --execute`
   (macro `archive_airbyte_raw_tables`). Snapshots cover modeled tables only, so for the
   rest this copy is the only record. Each table becomes
   `ol_warehouse_production_history.airbyte_archive__<raw table>`. The copy drops secret
   columns and the inventory's per-table excludes, as the snapshots do. It keeps the loader
   columns the snapshots drop, because `_airbyte_extracted_at` is the only order an append
   table's versions have. It gets no grants, so it is read like raw. The command refuses
   a production `--execute` while the unit's file still marks a production connection
   `status: active`, so step 2 includes that edit. Each copy's row count is checked
   against the source table, and a difference fails the run and drops that copy, which never
   became an archive, since with the connections paused the source cannot change. A table archived by an earlier
   run is checked against its source's columns and row count and otherwise left alone, so
   a run that failed part way is repeated as is. Archive tables are never rebuilt or
   dropped. A unit whose dlt source appends (`dlt.write_disposition: append`) is copied
   the same way when its dlt tables keep the Airbyte names. The command does not know about a
   rename, so a unit whose dlt tables take new names does not run it. Without `--execute` the command
   lists what it would copy. A `dev_production` target with `--schema-suffix` rehearses it
   into `ol_warehouse_production_<suffix>_history` (done for `learn_ai/app_postgres` on
   2026-11-19: 28 tables, `ai_chatbots_djangocheckpoint` 3,346,864 rows over 2,978,642
   ids, in about 6 minutes).
4. The unit's archive and cutover times are recorded in its inventory unit, as
   `history.markers` entries of kind `airbyte_archive` (the command prints it) and
   `loader_cutover` (§11.2). Reports use the cutover to discount
   the versions and deletes from the first snapshot run after it. A renamed column, or a type
   the snapshot compares differently, writes one new version of every row.
5. The first production dlt load runs. The snapshot run after it records each key that
   Airbyte kept and the source no longer has as deleted. The snapshot stamps that delete with
   its own run time, which is neither the source's delete time nor the recorded cutover
   time. That is expected, and it trips the snapshot's missing-key guard
   (`tk-guard-raw-history-snapshots-against-an-empty-or--b6d53b`), so this run uses the
   guard's per-run override. `dbt_automation_sensor` starts that run on its own after the
   load, so the override is set (or the sensor paused) before the load, not after. The
   load-side check (§11.3) fails on the same keys and holds the snapshot, so it is run again
   by hand with `allow_short` naming the unit's tables before the snapshot run. The
   missing-key count is first checked against the archive comparison (§10.5, step 7), whose
   keys found only in the archive are the most the snapshot can record as deleted.

A unit whose dlt table has a new name keeps its Airbyte table, which is then the archive.
`raw__edxorg__s3__course_blocks` is the first (#2986): `retired.yml` lists it, it stays
registered and read-only, and it holds earlier copies of 1,918 structure files that the dlt
table does not. A retired table's data is deleted only after someone has shown that another
retained table holds the same history.

`tk-history-gate-for-each-unit-s-production-dlt-cuto-5b7751` tracks these steps. §10.5 runs
them as part of each unit's cutover, and unit 1 is the first that has to pass it.

### 10.5 The per-unit cutover recipe

This is the production cutover of one database unit (`ol_dlt.database`, `write_disposition:
replace`), in order. It folds in §10.4's history steps. Unit 1, `mitxonline/app_postgres`, is
the first to run it. A unit whose dlt source appends runs it too when its dlt tables keep the
Airbyte names; step 4 says what differs.

There is no shadow load. Nothing loads the dlt source into production before the cutover.
The archive (§10.4 step 3) already holds every Airbyte table as it was when the connections
stopped. So the first production dlt load is compared with the archive before any dbt build
reads it, and a difference is fixed forward: a staging change, or a change to the dlt source,
merged before automation resumes. The cost is that the comparison comes after Airbyte has
stopped. The full-volume read through the production credential path and replica is also
first exercised by that load.

Before the cutover, in any order:

- The dlt source runs in `qa`, and QA staging builds on it. The unit has a `dlt:` block
  (§10.1, step 1).
- The production `<NAME>_DB_HOST` in the data_loading location is the read replica. The
  replica runs with `hot_standby_feedback = 1`, and one read of every table through the
  loader's own credential path has succeeded from the production data_loading pod.
- Staging compiles against either loader's metadata columns, through the unit's
  `raw_metadata_column` or the loader defaults (`ol-dbt inventory metadata-columns`).
- The unit's history snapshots have been live for at least one load cycle, with both guards
  (§10.4 step 1). A unit with keysets in production (`history.keyset_lakes` names
  `production`) has already recorded the deletes Airbyte accrued, so the first snapshot run
  after the cutover sees only deletes since the last keyset run.
- The dlt source's column names and types (from QA raw, which dlt loads) are compared with
  the production Airbyte table's, through each lake's `information_schema.columns`. dlt
  writes a table of its own (step 4 removes the Airbyte table's catalog entry), so a column
  the dlt source does not load is missing from raw, not null. A renamed or retyped column is
  listed in the cutover change, since each one writes one new version of every row (§10.4
  step 4). An `array(varchar)` column that dlt lands as `varchar` goes in the table's
  `history.varchar_array_columns` before the cutover, or the first snapshot run after it fails
  (§11.3).
- A unit Airbyte synced more often than daily (unit 1 every 6 hours) sets
  `dlt.staging: after_load`. Once a unit is not `loader: airbyte`, no `sync_and_stage_*` job
  covers its staging, and `dbt_automation_sensor` leaves staging out, so by default only
  `non_airbyte_staging_daily` builds it, once a day, and everything downstream drops from
  its load cadence to daily. With the setting, lakehouse's `dlt_staging_automation_sensor`
  builds the unit's staging on the tick after each load instead. It has no effect while the
  unit is `loader: airbyte`, so it goes in before the cutover change. `ol-dbt inventory
  validate` fails a unit with a `dlt:` block and a production connection, paused or not, syncing
  more often than daily that does not set it, since the cutover change removes the
  `airbyte:` block that records the interval. Seven units set it today: the `mitxonline`,
  `xpro`, `ocw` and `learn_ai` app databases and the three `mysql` units.
  `micromasters` and `mitlearn` sync daily. `ovs` syncs every 6 hours and has no `dlt:` block
  yet, so validate requires the setting when the block is added.
- The archive and its comparison are rehearsed into a dev schema:
  `ol-dbt inventory archive <unit> --target dev_production --schema-suffix <name> --execute`,
  then `ol-dbt inventory archive-diff <unit> --target dev_production --schema-suffix <name>`.
  With Airbyte still loading raw, the comparison should show only the syncs since the copy.
  Drop the dev archive tables afterwards; they are a copy of production raw. Done for unit 1
  on 2026-12-01: 74 tables archived in 41 minutes and compared in 14. Every value difference
  on a table with `updated_on` also differed in `updated_on` (the syncs during the run), and
  one `b2b_userorganization` key was in the archive only.

The cutover:

1. Pause every production Airbyte connection of the unit in Airbyte. Set each one's
   `status: inactive` in the unit file, in the working copy step 3 runs from. That edit
   merges with the cutover change in step 5, which removes the block. Merged alone it fails
   `ol-dbt inventory history` for a unit with keysets, whose stale-keyset age is two of its
   active production connection's intervals (`keyset_max_age_hours`).
2. Once the snapshot run after the connections' last sync has finished, stop
   `dbt_automation_sensor`, the `non_airbyte_staging_daily` schedule, and
   `dlt_staging_automation_sensor` where an earlier cutover registered it, in production.
   Nothing reads the unit's raw tables again until step 10, so a difference found at step 7
   reaches no staging table, snapshot or mart. Stopping them after the last sync's snapshot
   means the snapshots hold the archive's state.
3. Take the archive: `ol-dbt inventory archive <unit> --target production --execute`, and
   record its `airbyte_archive` marker (§10.4 step 3).
4. Reload the lakehouse code location, and confirm it no longer has the connections' asset
   group. Lakehouse builds assets only for `active` connections whose name ends in
   `S3 Data Lake` (`AirbyteOSSClient.get_connections` in `lakehouse/resources/airbyte.py`),
   but it reads the list when the location loads, so a connection paused since the last load
   is still in its graph. The location is a standalone `dagster api grpc` server, which builds
   its definitions once when its pod starts, so a reload from the UI or GraphQL does not
   re-read the list (Zendesk's reload on 2026-12-11 left the group in place). Restart the
   pods (`kubectl rollout restart deploy/dagster-lakehouse-dagster-user-deployments-lakehouse`
   in the `dagster` namespace), or stop the connection's `daily_sync_and_stage_*` schedule and
   let step 5's deploy restart them. The connection's assets carry the same keys as the dlt assets in data_loading,
   and Dagster only warns about a key materialized in two code locations ("Only one
   MATERIALIZATION node is allowed per asset key") and does not refuse it. The connections
   stay paused rather than deleted, as any retired connection does (§4), so the drift check
   stays silent about them. Resuming one puts its assets back in the graph at the next load.
   The archive is the record of what those connections loaded.

   Then take the unit's tables out of the raw Glue catalog:
   `ol-dbt inventory unregister-airbyte <unit> --environment production --backup <file>`,
   and again with `--execute`. dlt cannot load into a table Airbyte created. Airbyte declares
   `_airbyte_raw_id`, `_airbyte_extracted_at`, `_airbyte_meta` and `_airbyte_generation_id`
   required, and dlt's replace load overwrites through pyiceberg, which refuses data
   missing a required column. Unit 1's first load failed this way on 2026-12-02, after adding
   an empty `_dlt_load_id` column to about 25 of the tables. With no entry under the name,
   dlt creates its own table at `s3://ol-data-lake-raw-production/<source>/<dataset>/<raw
   table>`. The command removes only the entry, and only for an entry at Airbyte's location
   (`s3://ol-data-lake-raw-production/<raw table>`), so a repeated run or one after the load
   leaves dlt's tables alone. The Iceberg metadata and data stay in S3. Before removing
   anything, it adds each table's location and metadata location to the backup file, under
   the Glue database. pyiceberg puts a table back from it:
   `GlueCatalog("glue").register_table((<database>, <raw table>), <metadata location>)`, once
   no entry holds the name. Only the modeled tables go, because a database dlt source loads
   exactly those (ol_dlt's `test_spec_matches_the_modeled_tables_of_the_inventory_unit`;
   unit 1's source, which also loads its unmodeled tables, is the exception and was cut over
   by hand). The command refuses any other layer, whose sources nothing holds to that, and a
   unit with no `dlt:` block, whose tables nothing would recreate. An
   unmodeled Airbyte table keeps its entry and stays readable as the archive left it. Nothing
   reads the unit's raw tables between here and step 6, since step 2 stopped automation.
   Delete the Airbyte files once a week of dlt loads has run cleanly.

   An appending dlt source gets tables of its own too (decided 2026-12-03). pyiceberg's
   append runs the same required-column check as its overwrite
   (`_check_pyarrow_schema_compatible` in `Transaction.append`, pyiceberg 0.12), so a unit
   with `dlt.write_disposition: append` cannot append to its Airbyte tables either. Making the
   four `_airbyte_*` columns optional would let dlt append, but the table would then hold rows
   from two loaders that record their metadata in different columns (Airbyte's tracking-log
   table has `_ab_source_file_url` and `_ab_source_file_last_modified`, dlt's has
   `_source_file`, `_file_modified_at` and `_dlt_load_id`), so staging would have to order
   each row by whichever loader wrote it, and Airbyte's files could never be deleted. Every
   append unit already on dlt works this way: on 2026-12-03 none of the 25 production tables
   the 13 append units load had an `_airbyte_*` column, and each was at dlt's location. Three
   cases follow from what the source can re-read:

   - A source that can re-read everything it ever served (the S3 tracking logs) loads its
     full history under a new table name. Once a per-file comparison shows the dlt table
     holds the same files and events, the Airbyte table is retired in `retired.yml` and stays
     registered, read-only, as the archive (#3172 for xPRO). Nothing is copied or
     unregistered, since the names differ.
   - A source that cannot re-read what Airbyte appended (an API that returns each record's
     current state only, or keeps records for a limited time) keeps the table name and runs
     this recipe: archive, unregister, comparison. The archive is the only
     record of what Airbyte appended. The comparison reads both sides at their latest row per
     key (`_airbyte_extracted_at` in the archive, `_dlt_load_id` in raw). For a source that
     returns recent records only, most keys found only in the archive are records it no longer
     serves, not deletes. `unregister-airbyte` refuses a layer other than a database's, so for
     such a unit the Glue entries are removed by hand, after saving each one's location and
     metadata location to a backup file as the command does.
   - A source that cannot re-read rows staging still serves loads under a new table name,
     and staging reads both tables. Emeritus' enrollments feed is the one: on 2026-12-17,
     2,527 of the 41,101 distinct enrollments in the Airbyte table were missing from its
     latest sync. Under the same name, staging would lose them at the cutover. The cutover
     change adds the Airbyte table to `retired.yml` as frozen, and the table stays
     registered. Since the names differ, dlt can load production beside the Airbyte
     connection until the two match.
5. Merge the cutover change: `production` added to the unit's `<NAME>_DLT_ENVIRONMENTS` in
   data_loading. A unit in `QA_FIRST_APP_DATABASES` has no such set yet, so it leaves that
   table and `QA_FIRST_APP_DATABASE_CRONS` for a set of its own (`ci`, `qa`, `production`)
   and a schedule that keeps the name `<name>_ingest_schedule`, its cron and its
   running-in-QA default, so QA's stored schedule state carries over (MicroMasters was the
   first). The unit file gets `loader: dlt`, loses its `airbyte:` block (§3.3 rule 7) and
   gains a `loader_cutover` marker. The dbt source drops the columns the dlt source does not
   load (for unit 1, `users_user.password`). A unit with keysets retires them in the same
   change, in every environment: its keyset assets in data_loading and their automation
   sensor, its entry in `KEYSET_SPECS` (`ol_dlt/keyset/specs.py`), and
   `history.keyset_lakes`. data_loading reads the unit's keyset tables from
   `ol_dlt/keyset/tables.json`, so an asset left behind fails the location's import, and
   ol_dlt's tests require `KEYSET_SPECS` to name the same units that file does. A
   replace load drops a deleted key from raw by itself, so the snapshot records the delete
   without them. Regenerate with `ol-dbt inventory history --write` and
   `ol-dbt inventory keysets --write`. After it deploys, confirm that the production
   data_loading location lists the unit's dlt assets and that lakehouse no longer lists the
   connection's group. The unit's `<name>_ingest_schedule` deploys stopped, so it does not
   load before step 6. The first `dlt.staging: after_load` unit to flip registers
   `dlt_staging_automation_sensor`, also stopped.
6. Materialize the unit's dlt assets by hand (the selection of its `<name>_ingest_schedule`)
   for its first production load. For a `qa: mirror` unit, then materialize its
   `qa_mirror/<deployment>/<layer>` asset in lakehouse. QA reads the production loader's
   metadata column (`_raw_metadata_columns.sql` follows the production loader), and the QA
   copies keep Airbyte's `_airbyte_extracted_at` until the mirror copies the dlt tables, so a
   QA build of the unit's staging fails until then. The monthly mirror schedule would
   otherwise leave it failing for up to a month. Zendesk was the first unit this applied to.
7. Compare: `ol-dbt inventory archive-diff <unit> --target production` (macro
   `diff_airbyte_archive`). It reads only. For each table it reports the row counts, keys
   found in the archive only, keys found in raw only, and columns on one side only. For each
   other column it reports how many keys on both sides differ, how many of those keep the same
   `updated_on`, how many loaded values do not cast to the archive's type, and a column dlt
   left null in every row. Expected: keys in the archive only are deletes Airbyte kept (for a
   keyset unit, keys absent from the last keyset). Keys in raw only are rows created since the
   last sync before step 1, up to one sync interval earlier. A difference where `updated_on`
   differs too is a row changed since that sync. A difference with the same `updated_on` in
   a few keys may still be a source change: `updated_on` is Django's `auto_now`, which a
   `queryset.update()` does not stamp, while Airbyte's `xmin` replication saw those writes.
   Check those keys against the source. A difference in most keys of a column is a loader
   difference (e.g. float text `1.0` vs `1` on the edX.org course structure), fixed in
   staging or in the dlt source before step 10. A column in the archive only is most likely
   one the dlt source does not load, since dlt wrote a table of its own (step 4). Check the
   source's column list before relying on that. A column null in every raw row while
   archived rows hold values is a loader difference to check at the source.
8. If the load-side check `history_load_not_short` failed on the load, run it again with
   `allow_short` naming the tables, once step 7 accounts for the missing keys (§11.3).
9. Run the unit's history snapshots by hand. If the missing-key guard trips, run them again
   with `raw_history_allow_deletes` naming the snapshots (`snapshot_raw__...`). The guard's
   count must not exceed step 7's keys in the archive only.
10. Start `dbt_automation_sensor`, `non_airbyte_staging_daily`,
    `dlt_staging_automation_sensor` and the unit's `<name>_ingest_schedule`. Then launch the
    unit's staging models once by hand and watch that build and its tests. The sensor cannot
    request them for the step 6 load: an automation condition keeps its cursor per asset
    key, the unit's staging models joined the sensor's target at step 5 while it was
    stopped, and a key's first evaluation sees no data version change. Earlier units'
    staging catches up from their own cursors when the sensor restarts.
    `non_airbyte_staging_daily` covers every non-Airbyte unit without
    `dlt.staging: after_load`, so if 06:00 UTC passed while it was stopped, launch
    `non_airbyte_staging_job` by hand for the tick they missed.

## 11. Raw history snapshots

Every table in history scope gets a dbt snapshot of its raw table, generated from the
inventory by `ol-dbt inventory history --write` (`ol_dbt_cli.lib.raw_history`). Scope and
settings were decided on `tk-decide-the-scope-of-raw-table-history-scd2-snaps-8430c2`, keyset
consumption on `tk-delete-capture-for-dlt-migrated-sources-reconcil-826b18`.

Each unit's generated docs YAML lists the key, dbt's columns and every column the raw
table's dbt source declares that the macro stores (by the rules in "What the macro does"
below), so a model reading a snapshot passes `ol-dbt validate`. The macro reads the raw
table's columns when it runs, so a column raw has and the source YAML lacks is stored but
not listed (an `ignore_columns` entry is listed anyway), and a column the source YAML keeps
after raw dropped it is listed but not stored. A source YAML change to a history table
needs a regenerate, which CI checks. A history table no dbt source declares stops the
render.

### 11.1 Scope

A table is in scope when it is `modeled: true`, its `sync_mode` is `full_refresh_overwrite`,
`full_refresh_overwrite_deduped` or `incremental_deduped_history`, it declares a
`primary_key`, and it is not one of the seven learner-activity tables
(`LEARNER_ACTIVITY_TABLES`), whose history the tracking logs hold. That was 339 tables in 18
units on 2026-11-10. Append modes are out because raw already keeps every version. A table
without a key is left out until one is declared, and `validate` lists each one as INFO.

A table leaves scope only by saying so:

```yaml
history:
  in_scope: false
  reason: 40M rows, and the tracking logs hold its history
```

### 11.2 Settings

On the unit:

- `history.absence`: `deleted` (a record that stops appearing was deleted, and the snapshot
  writes a `dbt_is_deleted` `'True'` row) or `aged_out` (nothing is written, for a source that
  only returns recent records, such as a feed; the snapshot has no `dbt_is_deleted`). A
  database unit (`app_postgres`, `mysql`, `openedx_notes`) defaults to `deleted`; any other
  unit with a table in scope must state it, and `validate` fails until it does. Moving a live
  unit from `aged_out` to `deleted` needs `alter table <snapshot> add column dbt_is_deleted
  varchar` on each of its snapshots first. dbt fails the run otherwise ("Snapshot target is
  missing configured columns"), and the delete guard reads that column.
- `history.live`: whether dbt builds the unit's snapshots. Default false, so a unit's files are
  generated disabled until it is rolled out. History rolls out a unit at a time once its
  prerequisites hold (8430c2 items 26-27), and a unit's snapshots have to run for at least one
  load before its dlt cutover (§10.4 step 1).
- `history.keyset_lakes`: the lakes (`production`, `qa`, `ci`, `local`) where staging and the
  history snapshots apply the unit's keysets. A listed lake turns on the delete filter there
  (§11.4), and its first build drops every delete accrued in raw. The keyset assets run after
  each load wherever data_loading automates them, which can include a lake not listed yet (e.g.
  production for MITx Online). A listed lake other than `local` must have its keysets automated. `validate` fails
  it on a unit with no keyset tables.
- `history.markers`: `{at, kind: loader_cutover | schema_change | airbyte_archive, tables?,
  note}`. A loader cutover or a source schema change writes one extra version of every row,
  and a marker lets reports discount the versions that start then. `airbyte_archive` records
  when the unit's Airbyte tables were copied before its cutover (§10.4 step 3) and writes no
  version. Markers are copied into each snapshot's `meta.raw_history.markers`.

On a table, under `history`: `live` (overrides the unit; the eight xPRO pilot tables used
it until the unit went live), `absence` (overrides the unit), `exclude_columns` (not stored), `ignore_columns` (stored,
not compared, so a change to them alone writes no version), `varchar_array_columns` (stored
as an array of varchar whichever way the loader lands them, §11.3) and `max_delete_fraction` (the
share of current records one run may mark deleted, for both guards in §11.3, instead of the
default 0.1). xPRO's four basket tables set it: the application deletes a basket 15 days after its
last update, so a busy day leaves in one night, and a run the guard fails leaves more for the next
to delete. A gap long enough for 75% of a table to expire still needs the overrides in
§11.3. MITx Online's
`flexiblepricing_currencyexchangerate` sets `absence: aged_out`: the application replaces
every rate daily under new ids, so as `deleted` each replacement leaves every current key
missing, which the delete guard always refuses. Its superseded rates keep an open version, so
read the current rates from staging, not from the snapshot's open rows. Settings on a table out of scope, a key column excluded or
ignored, an array column that is a key or excluded, and a `max_delete_fraction` on an `aged_out`
table fail `validate`.

### 11.3 What the macro does

`raw_history_snapshot` (src/ol_dbt/macros/raw_history_snapshot.sql):

- stores every raw column except the loader's (`_airbyte_*`, `_ab_*`, `_dlt_*`), names
  containing a secret pattern (`raw_history_secret_patterns`: password, secret, token, api_key
  and the like) and the table's `exclude_columns`;
- collapses duplicate raw rows of one key to the newest, ordered as `deduplicate_raw_table`
  orders them, and logs the count. A table whose inventory declares no `raw_metadata_column`
  has nothing to order by, so duplicates there fail the run;
- compares every stored column (`check_cols: all`), or every one but `ignore_columns` through
  the `raw_history_check` strategy, which reads the column list at run time so a column the
  source adds later is compared;
- parses the JSON text of the table's `varchar_array_columns`. Airbyte lands a Postgres `text[]`
  as `array(varchar)` and dlt as the array's JSON text, and Trino refuses to compare the two
  (`TYPE_MISMATCH`), so a snapshot first built on the Airbyte table would fail on its first run
  after the cutover. A column that is already an array is stored as it is, and text that isn't a
  JSON array fails the run;
- maps `absence` to `hard_deletes: new_record` or `ignore`, and runs the delete guard
  (`raw_history_delete_guard`) only for `deleted`;
- narrows its input with `raw_delete_filter` so that a deleted record leaves it.

The delete guard is the snapshot-side half of two guards against a short load. The load-side
half is a Dagster check, `history_load_not_short`, on each raw table an `absence: deleted`
snapshot reads (dg_projects/lakehouse/lakehouse/assets/history_load_guard.py). It runs the
`raw_history_load_guard` macro, which counts the snapshot's open, undeleted records whose key
the load (the newest load, for a `latest_load` table) lacks, and fails on the delete guard's
rule, vars and the table's `max_delete_fraction` (`raw_history_guard_trips`). The snapshot's automation condition waits
for that check to pass against the latest load (`raw_load_check_passed`), so a short load
holds the snapshot and the next load that passes releases it. A deliberate mass delete passes
with the check's `allow_short` run config and the snapshot's `raw_history_allow_deletes` var,
which a Dagster run sets through the `full_dbt_project` asset's run config of the same name
(snapshot or raw table names; a name that is not a delete-recording snapshot in the run fails
it before dbt starts).
The check is defined in lakehouse for every loader, since it runs the macro through dbt.
For an Airbyte table it is one check step per connection, run after the sync in its
`sync_and_stage_*` job. A table whose inventory unit has another loader (dlt, in
`data_loading`, which has no dbt) gets one check per unit, which
`history_load_guard_automation_sensor` requests once the load's run has finished, in
production only, like the snapshots it holds. So a unit's cutover to dlt keeps its load-side
guard: the `loader: dlt` edit moves the check from the connection's group to the unit's. The
check is not `blocking`, so staging is unaffected.

### 11.4 Deletes the load does not show

`raw_delete_filter_map()` (src/ol_dbt/macros/_raw_delete_filters.sql, generated) names the
tables whose input has to be filtered:

- `keyset`: a table in scope synced `incremental_deduped_history` from a database unit not
  loaded by dlt replace. These are the tables `ol-dbt inventory keysets` writes for
  `ol_dlt.keyset` (124 on 2026-11-10). A raw row is kept when its key is in
  `<raw_table>__keyset`, or when the loader wrote it (`_airbyte_extracted_at`, or
  `_dlt_load_id` as a time) after the keyset read started, less
  `var('raw_keyset_trust_margin_minutes', 60)`. The filter applies only in the lakes the unit
  lists in `history.keyset_lakes`, where its keysets run. Elsewhere there is no filter. The
  build does not look the keyset table up, because dbt does not cache source schemas and the
  lookup lists the whole raw schema for every model (8-15 s to plan per model on QA
  StarRocks). A listed lake whose keyset table is missing fails the build; an empty keyset
  fails the run. A keyset older than two load intervals is still applied and logged:
  running unfiltered would bring every key already recorded as deleted back as an open version,
  because raw still holds its row (owner decision 2026-11-10, replacing 826b18 decision 3 for
  this filter).
- `latest_load`: a dlt `merge` unit whose tables re-read the whole source
  (`full_refresh_overwrite_deduped`) and whose absence is `deleted`. Only the newest
  `_dlt_load_id`'s rows are kept.

The macro is meant to be shared with staging (`tk-filter-deleted-keys-out-of-staging-for-keyset-ta-0bda08`).
The keyset tables are declared as dbt sources in the generated
`src/ol_dbt/models/staging/_raw_keysets__sources.yml`, and `reconcile` counts them as
accounted for. The snapshot reads the keyset by relation name, not through `source()`, so the
Dagster dependency comes from the snapshot's `meta.raw_history` instead (`keyset_table` and
`keyset_lakes`). In a lake its keyset runs in, the lakehouse location adds the keyset asset as
a dependency and gives the snapshot `keyset_snapshot_upstream_or_code_changes`: it runs on the
keyset's update, not the raw table's, so a load gives one keyset run and then one snapshot run.
The keyset assets depend on their raw tables and run after each load where data_loading
automates them, with a freshness policy that fails at the unit's `max_age_hours` (rendered
into `ol_dlt/keyset/tables.json`). No unit runs keysets today: the only one that did,
`mitxonline/app_postgres`, retired its assets and their automation sensor in its cutover
change (§10.5 step 5). A unit that adds them again restores both, and the
`KeysetDltTranslator` in data_loading that gives a keyset asset its condition and policy.
While that policy reads FAIL, a raw change starts the snapshot again, so a keyset that stops
running delays deletes but not changes.

### 11.5 Generated files and the CI check

| File | Contents |
|---|---|
| `src/ol_dbt/snapshots/raw_history/<deployment>__<layer>.sql` | One snapshot per table, named `snapshot_<raw_table>` (the pilot's names, which production tables carry) |
| `src/ol_dbt/snapshots/raw_history/_<deployment>__<layer>__snapshots.yml` | Docs, and `meta.raw_history` (unit, absence, delete capture, markers, `max_delete_fraction` where the table sets one, and for a keyset table its `keyset_table` and `keyset_lakes`) |
| `src/ol_dbt/models/staging/_raw_keysets__sources.yml` | The keyset tables as dbt sources |
| `src/ol_dbt/macros/_raw_delete_filters.sql` | `raw_delete_filter_map()` |

Every file under `raw_history/` is generated, so `--write` deletes one no unit produces any
more. The Ingestion inventory CI workflow runs `ol-dbt inventory history` without `--write`,
which fails on a hand edit or on an inventory change that was not regenerated.

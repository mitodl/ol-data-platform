# Notebooks on the OL Data Platform

A quick reference you can read without leaving the notebook. The full guide,
including how the environment is deployed and operated, lives at
<https://engineering.ol.mit.edu/application_specific_guides/jupyterhub/data_platform_notebooks/>.

## The three files

| File | Purpose |
|---|---|
| `getting_started.py` | Minimal template. Connects to the warehouse as you, registers the `engine`, loads the usual libraries. Copy it to start something new. |
| `demo.py` | Full tour: finding tables, both query styles, star-schema joins, reactive inputs, charts, and the traps. Read once, then raid for patterns. |
| `README.md` | This file. |

The platform keeps these files current: each time your server starts, any of
them that differs from the version the platform ships is replaced, and one the
platform stops shipping is removed. If you had changed one, your version is
moved to `notebooks/template-backups/<date and time>/` first. Work in a copy
(right-click > Duplicate in the file browser) or a notebook of your own. Those
are never replaced, even if a later template shares the name.

## Signing in

You sign in once, to JupyterHub. The warehouse is StarRocks, and the
`ol-notebook` package logs you in to it with the Keycloak token JupyterHub got
from that sign-in, asking the hub for the current token on every connection.
The hub renews the token while your hub login lasts, so there is no warehouse
login step and nothing to re-run after the kernel restarts.

Queries run as **you**: your access is exactly what your StarRocks roles grant,
and your queries are attributable.

```python
import os

from ol_notebook import warehouse

engine = warehouse.engine()  # for SQL cells; fills the data sources panel
catalog = os.environ["STARROCKS_CATALOG"]
```

`warehouse.connect()` returns a DB-API connection for the cases a SQL cell
can't cover (see "Two ways to query").

Configured for you:

| Variable | Meaning |
|---|---|
| `STARROCKS_HOST` | StarRocks frontend for this environment. `ol-notebook` connects to it. |
| `STARROCKS_PORT` | Not set; `ol-notebook` defaults to `9030`. |
| `STARROCKS_CATALOG` | The data lake catalog, e.g. `ol_governed_lake_production`. `ol-notebook` doesn't read it; the templates use it to qualify table names. |

A StarRocks connection starts in `default_catalog`, not the lake, so every table
name is `catalog.schema.table`. The templates build `dimensional` (e.g.
`ol_governed_lake_production.ol_warehouse_production_dimensional`) from
`STARROCKS_CATALOG`, so the same notebook runs in QA and production.

If a query raises `WarehouseAccessError`, the message says which of two things
went wrong:

- *Your JupyterHub login has expired.* Reload the JupyterHub page, sign in
  again, and re-run the cell.
- *JupyterHub returned no Keycloak token for this server.* Your server started
  before JupyterHub could hand tokens to it. Stop it from the control panel at
  `/hub/home`, start it again, and re-run the cell.

In the CI hub, StarRocks has no Keycloak login, so notebooks there can't query
it.

## Adding a package

Each notebook has its own isolated environment, built from the `/// script`
header at the top of the file. **`pip install` does not persist.** Add the
package to that list and restart the kernel:

```python
# /// script
# requires-python = ">=3.12"
# dependencies = [
#   "ol-notebook",
#   "polars>=1.0",
# ]
# ///
```

The templates ship with polars, pandas, numpy, pyarrow, and altair.
`ol-notebook` is the platform's own package, built into this image; uv finds
it there rather than on PyPI.

## Finding data

Open **Explore variables and data sources** in the sidebar, expand `engine`,
then the catalog named in `STARROCKS_CATALOG`. Schemas load when you expand
them, so an unexpanded tree is not an empty one.

The schema suffix names the dbt layer:

| Suffix | Contents | Query it? |
|---|---|---|
| `_raw` | Untransformed source loads, thousands of tables | No: no cleaning, no keys |
| `_staging` | One model per source table | Rarely: no conformed keys |
| `_intermediate` | Reusable joins | No: implementation detail |
| `_dimensional` | The star schema | **Start here** |
| `_mart` | Wide tables per business area | Yes, if one fits |
| `_reporting` | Shaped for dashboards | Only to reproduce a dashboard figure |

In `_dimensional`: `dim_*` groups or filters, `tfact_*` is one row per event,
`afact_*` is pre-summarised, `bridge_*` is a many-to-many link.

**Most of what you see in the panel is not on that list.** There are also dozens
of `ol_warehouse_production_<username>_*` schemas, developer sandboxes that are
not authoritative and not maintained. If a schema name has a person in it, it
is not for you.


## The one thing that will silently give you wrong numbers

Several dimensions are slowly-changing (type 2): editing a course run writes a
new row and keeps the old one, marked by `is_current`. The surrogate key is
*stable across versions*: the same `courserun_pk` is on the current row and on
every historical row.

So a join on the key alone matches every version, and counts multiply by the
number of times that row has been edited. **Every join to an SCD2 dimension
needs a version filter.** For current-state questions that is
`AND <dim>.is_current`; for a point-in-time question, match the fact's date
against the row's `effective_date`/`end_date` interval instead, because
`is_current` would assign today's attributes to a past fact. "The star schema,
and the trap in it" in `demo.py` measures the difference.

## Two ways to query

**SQL cells**: `mo.sql(f"SELECT ... FROM {dimensional}.dim_course", engine=engine)`.
SQL editing, result is a dataframe, cell joins the reactive graph. One
statement, whole result in memory, no parameter binding. `SHOW` and `EXPLAIN`
run here too; `EXPLAIN` is how you find out why a query is slow.

**The cursor**: `warehouse.connect()`. Ordinary Python: loops, dynamic SQL,
`fetchmany` streaming, and session state like `SET CATALOG`, which a SQL cell
cannot hold because the engine opens a new connection per statement. Returns
tuples. Open the connection in the cell that uses it and close it there
(`contextlib.closing`), so each cell logs in with your current token.

Reach for a SQL cell. Drop to the cursor for a loop, a stream, or session
state. "Two ways to run a query" in `demo.py` has the full trade-off.

## Personal data

`dim_user` holds names and email addresses, and neither template touches it.
Before you write a query that does: aggregate if you can (the facts carry
`user_fk`, so `count(DISTINCT user_fk)` answers most questions without
returning a person), select named columns rather than `*`, put a floor on group
sizes, and remember your home directory is a persistent volume: a CSV of
learner rows written there outlives the question you wrote it to answer.

## Claude

Claude runs on AWS Bedrock with no key to manage: the environment's AWS role is
already allowed to call it, and the AWS region is set in the environment.

**Writing notebooks**: marimo's AI assistant (the chat panel and AI edits to
cells) is set to Claude by default. Pick a different model under
Settings > AI and your choice sticks. Model names are
`bedrock/<inference profile>`, e.g. `bedrock/us.anthropic.claude-sonnet-5`.

**The data catalog**: in the chat panel's ask and agent modes, the assistant can
look things up in OpenMetadata: search for tables, read their columns and
descriptions, follow lineage. Ask it, e.g., "which table has one row per course
enrollment?" It looks them up as you, so it sees what you can see, and these
tools only read the catalog. To add another MCP server, put it under `[mcp.mcpServers]` in
`~/.config/marimo/marimo.toml` and restart your server.

**In a cell**: add `boto3` to the `/// script` header, then:

```python
import boto3

bedrock = boto3.client("bedrock-runtime")
response = bedrock.converse(
    modelId="us.anthropic.claude-sonnet-5",
    messages=[{"role": "user", "content": [{"text": "Summarise this table..."}]}],
)
response["output"]["message"]["content"][0]["text"]
```

Use the `us.`-prefixed inference profile ID. Newer models reject the bare model
ID. Models already enabled for the AWS account work straight away. A
third-party model nobody has used here yet may answer for a few minutes, then
returns `AccessDeniedException` until the platform team enables it, which is a
one-time step. Calls go through the environment's shared role, not your SSO
identity, so AWS doesn't record which user made them. The personal-data guidance above
applies to what you put in a prompt too.

## Limits

Standard is 2 CPU / 8 GB, Large is 4 CPU / 32 GB. Home is 5 GB and persists.
After 4 hours idle your whole server is stopped, not only its kernels; there is
no absolute session limit. Your home directory survives; anything only in memory
doesn't.

## Troubleshooting

| Symptom | Cause |
|---|---|
| `WarehouseAccessError: Your JupyterHub login has expired` | The hub could not renew your token because your hub login ended. Reload the JupyterHub page, sign in again, and re-run the cell. |
| `WarehouseAccessError: JupyterHub returned no Keycloak token for this server` | Your server started before JupyterHub could hand tokens to it. Stop it from `/hub/home`, start it again, and re-run the cell. |
| The assistant has no OpenMetadata tools, or they say your login has expired | Reload the JupyterHub page and sign in again, then restart your server from `/hub/home`. |
| `No database selected` or `Unknown database` | A table name without its catalog. Use `{dimensional}.table`, or the full `catalog.schema.table`. |
| `StarRocks planner use long time ... in logical phase` | StarRocks stopped planning at its time limit, which fetching a lake table's metadata can run past. Re-run the cell, or put `/*+ SET_VAR(new_planner_optimize_timeout = 10000) */` right after `SELECT`. |
| Counts look too high | A join to an SCD2 dimension missing `AND is_current`. |
| Panel looks empty | Expand `engine`, then the lake catalog; schemas load lazily. |
| Query never returns | Missing `LIMIT` on a fact table. Interrupt the kernel, add one, and `EXPLAIN` the query to see what it scans. |
| `ModuleNotFoundError` after `pip install` | Sandbox mode. Add the package to the `/// script` header and restart the kernel. |

## Sharing

**A link, for someone with a server here.** `~/shared_nb/` has one folder per
user, and you can write only to yours (named from your username, e.g.
`jdoe-mit-edu---1a2b3c4d`). Copy the notebook there and send
`https://<this hub>/hub/user-redirect/marimo/?file=shared_nb/<your folder>/<notebook>.py`.
It opens in the viewer's own server and runs as them.

**A published app, for anyone with an MIT OL login.** Click **Publish** on the
marimo editor tab's toolbar, right-click a `.py` file > **Publish notebook…**,
or run `ol-notebook publish <file>.py --name <name>` in a terminal. The app is
served at `https://apps.<this hub>/<name>/` with its code hidden, behind SSO.
Publishing waits until it serves, up to a few minutes while it installs the
`/// script` packages. Publishing again under the same app name updates it.

- Queries in the app run as the viewer, with their StarRocks roles, so they may
  see less than you do. The app's code runs with each viewer's token, so publish
  only code you would run on a colleague's behalf.
- Apps have no home directory: read data from the warehouse, not from files.
- Up to ten apps each. Manage them at `/services/notebook-publisher/` on the
  hub (status, logs, unpublish), or with `ol-notebook list`, `status`, `logs`
  and `unpublish`.
- Public apps (no login) aren't available yet.

You can also export to self-contained HTML, or to `.ipynb` for a Jupyter
collaborator.

## Versioning with GitHub

The **Git** panel in the left sidebar clones, commits, diffs, pushes and pulls.
Sign in to GitHub once, from a terminal (**File > New > Terminal**):

```bash
gh auth login --web --git-protocol https
```

Open the URL it prints and enter the code. git then uses that sign-in for every
`github.com` remote, from the panel and the terminal alike. The token is stored
under `~/.config/gh` in your home volume, so it survives restarts. It carries
gh's minimum scopes (`repo`, `read:org`, `gist`), which reach every repository
your GitHub account can. `gh auth logout` removes it, and you can revoke it
under GitHub Settings > Applications.

Your commits carry the name and email from your MIT OL login unless you set
your own, which is kept across restarts:

```bash
git config --global user.email "you@users.noreply.github.com"
```

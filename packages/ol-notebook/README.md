# ol-notebook

Helpers for marimo notebooks in the data platform JupyterHub
(images/marimo-jupyterlab) and for notebooks published with marimo-operator
(images/marimo-runtime). Both images carry this package's wheel and serve it
to uv as an index (`image-uv.toml`), so a notebook gets it by naming it in its
header:

```python
# /// script
# dependencies = ["marimo", "ol-notebook", "polars"]
# ///
```

## Publishing a notebook

In a JupyterHub terminal:

```sh
ol-notebook publish notebooks/enrollments.py --name enrollments
```

This checks the notebook (a `# /// script` header and `marimo check`), sends it
to the notebook publisher (services/notebook-publisher) with the server's
`JUPYTERHUB_API_TOKEN`, and waits until the app serves at
`https://<apps host>/enrollments/`, behind Keycloak login. `--name` defaults to
the file name. Running it again with the same name publishes a new version.
When the file is committed in a git repository, the app records the remote and
commit.

`ol-notebook list`, `ol-notebook status <name>`, `ol-notebook logs <name>` and
`ol-notebook unpublish <name>` act on the notebooks you published.

In JupyterLab, the Publish button on a marimo editor tab's toolbar, or
"Publish notebook…" in the file browser's context menu for a `.py` file or in
the command palette, does the same from a dialog
(packages/ol-notebook-jupyterlab). Both publish through
`ol_notebook.publisher`.

The command's dependencies are the `cli` extra, which images/marimo-jupyterlab
installs in the JupyterLab server's environment. Notebooks that name `ol-notebook` in their header don't
get them, so the `ol-notebook` script in a notebook's environment doesn't run.

## OpenMetadata in marimo's AI assistant

`ol-notebook openmetadata-mcp` is a stdio MCP server that marimo starts itself,
from the `[mcp.mcpServers.openmetadata]` entry that ol-infrastructure's
applications/jupyterhub_data seeds into each user's marimo config. It passes
requests on to OpenMetadata's MCP endpoint (`OPENMETADATA_MCP_URL`) with the
user's current ID token from the hub, so they run with the user's own
OpenMetadata permissions.

It offers only the tools OpenMetadata marks read-only, because marimo runs the
tool the model picks without asking first. It also refuses to send a token with
no `roles` claim, which OpenMetadata reads as a user with no roles and some of
its endpoints save to the user. The claim comes from a mapper on the hub's Keycloak client
(substructure/keycloak in ol-infrastructure).

## Querying StarRocks as the viewer

```python
@app.cell
def _():
    from ol_notebook import warehouse

    engine = warehouse.engine()
    return (engine,)


@app.cell
def _(engine, mo):
    mo.sql("SELECT current_user(), current_role()", engine=engine)
```

`engine()` logs in to StarRocks with the current user's Keycloak token on every
connection, so queries run under that person's StarRocks roles, and different
viewers of one published app can see different data. A top-level `engine` also
fills marimo's data sources panel with the warehouse catalogs.

Where the token comes from:

- Published app: the `X-Access-Token` header APISIX forwards after the viewer
  logs in, read from `mo.app_meta().request`. Code that marimo runs outside a
  page load or UI interaction (anywidget, `mo.ui.chat` and table callbacks)
  has no request, so it raises `WarehouseAccessError`; query from a cell
  instead.
- JupyterHub single-user server: the ID token the hub keeps from your hub
  login, read from the hub API with the server's `JUPYTERHUB_API_TOKEN` on
  every connection. The hub API URL has to be HTTPS, since the reply holds
  your refresh token; anything else raises `WarehouseAccessError` before the
  token is sent. The hub refreshes it before it expires, so there is no
  login step in the notebook. If the hub's Keycloak session has ended,
  `engine()` raises `WarehouseAccessError` and asks you to sign in to
  JupyterHub again. A server started before the hub could read your tokens
  gets none back, and the error asks you to stop it from the JupyterHub
  control panel (`/hub/home`) and start it again.
- Anywhere else: `bin/starrocks-auth` sets `STARROCKS_USER`, `STARROCKS_HOST`
  and `STARROCKS_ID_TOKEN_FILE`. `--output exec` keeps the port-forward open
  and the token file fresh while the command runs, and the forward ends at
  127.0.0.1, which the certificate doesn't name. From the repository root:

  ```sh
  STARROCKS_TLS_VERIFY_IDENTITY=false \
      bin/starrocks-auth --env qa --port-forward --output exec -- \
      uv run --no-project --with ./packages/ol-notebook python my_script.py
  ```

Configuration, all from the environment:

| Variable | Meaning |
| --- | --- |
| `STARROCKS_HOST` | FE host. Required. TLS is checked against this name, so it must be one the FE certificate covers. |
| `STARROCKS_PORT` | FE MySQL port, default 9030. |
| `STARROCKS_TLS_VERIFY_IDENTITY` | `false` skips the host name check, for a port-forward to 127.0.0.1. The chain is still verified. |
| `STARROCKS_ID_TOKEN_FILE`, `STARROCKS_USER` | Log in with this token file instead of the hub's token or the request header. |

StarRocks checks the token only at login, and `engine()` opens a new connection
for each query, so keep queries inside the cell that runs them rather than
holding a connection open across cells.

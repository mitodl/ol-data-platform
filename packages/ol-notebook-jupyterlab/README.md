# ol-notebook-jupyterlab

Adds "Publish notebook…" to JupyterLab on the data platform JupyterHub
(images/marimo-jupyterlab): as a Publish button on the toolbar of a marimo
editor tab opened on a file, in the file browser's context menu for `.py` files, and in the
command palette, where it acts on the current tab's file or the file selected
in the file browser. It asks for the app name, publishes the notebook
with the notebook publisher (services/notebook-publisher) and shows progress
until the app serves, then its URL. The app is served behind MIT Open Learning
Keycloak login, as `ol-notebook publish` serves it.

It's two halves in one Python package:

- A Jupyter server extension (`ol_notebook_jupyterlab/routes.py`). The browser
  holds this server's token, which the publisher doesn't accept, so the server
  publishes with its own `JUPYTERHUB_API_TOKEN` through `ol_notebook.publisher`,
  the client the `ol-notebook` command uses. A publish waits until the app
  serves, which can take several minutes, so `POST /ol-notebook-jupyterlab/publish`
  starts it in a thread and `GET /ol-notebook-jupyterlab/publish/<id>` reports
  its progress.
- A prebuilt labextension (`src/`) for the command, the menu entries and the
  dialog. It polls the server extension every 2s, so no browser request is held
  open while the app starts. Closing the dialog doesn't stop the publish; a
  notification says how it went.

## Development

The labextension is built with Node.js and `jlpm` (from the `build` dependency
group), and `uv build` refuses to build a wheel without it, so build it first:

```sh
uv run --only-group build jlpm install
uv run --only-group build jlpm build:prod
uv build --wheel
```

`uv sync` installs the package without the labextension, which is all the
server extension's tests need:

```sh
uv run pytest ol_notebook_jupyterlab_tests
```

To try it in JupyterLab, install the wheel next to `jupyterlab`, then check
that `jupyter labextension list` and `jupyter server extension list` both show
it enabled. images/marimo-jupyterlab installs it the same way, in the server's
environment.

This package isn't in the root uv workspace: it has its own `uv.lock`, so
Jupyter Server stays out of the root one. `bin/uv-operations.py lock` relocks
it with the rest.

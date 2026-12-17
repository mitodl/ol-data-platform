"""``ol-notebook``: publish marimo notebooks from a JupyterHub single-user server.

The commands call the notebook publisher, a JupyterHub service at
``/services/notebook-publisher/`` on the hub (ol-data-platform
services/notebook-publisher), with the server's own ``JUPYTERHUB_API_TOKEN``.
The publisher runs the same checks again; the local ones only fail faster.
"""

from pathlib import Path
from typing import Annotated, Any, NoReturn

from cyclopts import App, Parameter
from rich.console import Console

from ol_notebook.publisher import (
    PublisherError,
    api_path,
    check_name,
    default_name,
    request,
)
from ol_notebook.publisher import (
    publish as publish_notebook,
)

app = App(
    name="ol-notebook",
    help="Publish marimo notebooks as apps behind Keycloak login.",
)


# Markup, emoji codes and highlighting off: notebook logs and publisher
# messages are printed as they are, brackets and colons included.
_out = Console(markup=False, emoji=False, highlight=False, soft_wrap=True)
_err = Console(stderr=True, markup=False, emoji=False, highlight=False, soft_wrap=True)


def _fail(message: str) -> NoReturn:
    _err.print(f"error: {message}")
    raise SystemExit(1)


def _print_summary(notebook: dict[str, Any]) -> None:
    _out.print(f"{notebook['name']}: {notebook['url']}")
    _out.print(
        f"  published {notebook['published_at']} (revision {notebook['revision']})"
    )
    if notebook.get("phase"):
        _out.print(f"  phase: {notebook['phase']}")
    if notebook.get("git_remote"):
        commit = notebook.get("git_commit") or "uncommitted changes"
        _out.print(f"  from {notebook['git_remote']} at {commit}")


@app.command
def publish(
    notebook: Path,
    /,
    *,
    name: Annotated[str | None, Parameter(name=["--name", "-n"])] = None,
) -> None:
    """Publish a notebook, or a new version of one you already published.

    The app is served at `https://<apps host>/<name>/` to anyone who can log
    in with MIT Open Learning Keycloak. Its queries run as the person viewing
    it.

    :param notebook: The marimo notebook (.py) to publish.
    :param name: The app's path on the apps host: lowercase letters, digits and
        hyphens, starting with a letter. Defaults to the file name.
    """
    name = name or default_name(notebook)
    try:
        check_name(name)
    except PublisherError as error:
        _fail(f"{error} Pass another with --name.")

    def announce(updated: bool) -> None:  # noqa: FBT001  # publish's callback
        action = "Publishing a new version of" if updated else "Publishing"
        _out.print(
            f"{action} {notebook} as {name!r}. This waits for the app to start,"
            " which can take a few minutes while it installs its dependencies..."
        )

    try:
        published = publish_notebook(notebook, name, on_upload=announce)
    except PublisherError as error:
        _fail(str(error))
    _out.print(f"Published. Open {published.notebook['url']}")
    if not published.git_commit_recorded:
        _out.print(
            "Note: the app records no git commit, because the notebook isn't"
            " committed as it is on disk. Commit it (the Git panel) and publish"
            " again to record one."
        )


@app.command(name="list")
def list_notebooks() -> None:
    """List the notebooks you have published."""
    try:
        notebooks = request("GET")
    except PublisherError as error:
        _fail(str(error))
    if not notebooks:
        _out.print("You haven't published any notebooks.")
    for notebook in notebooks:
        _print_summary(notebook)


@app.command
def status(name: str, /) -> None:
    """Show one of your published notebooks, with its pod's state and events.

    :param name: The app's name.
    """
    try:
        notebook = request("GET", api_path(name))
    except PublisherError as error:
        _fail(str(error))
    _print_summary(notebook)
    ready = "ready" if notebook["ready"] else "not ready"
    _out.print(
        f"  pod: {notebook['pod_phase'] or 'none'}, {ready},"
        f" {notebook['restarts']} restarts"
    )
    for event in notebook["events"]:
        _out.print(f"  event: {event}")


@app.command
def logs(name: str, /) -> None:
    """Print the recent log of one of your published notebooks.

    :param name: The app's name.
    """
    try:
        notebook = request("GET", api_path(name))
    except PublisherError as error:
        _fail(str(error))
    _out.print(notebook["logs"], end="")


@app.command
def unpublish(name: str, /) -> None:
    """Take one of your published notebooks down.

    :param name: The app's name.
    """
    try:
        request("DELETE", api_path(name))
    except PublisherError as error:
        _fail(str(error))
    _out.print(f"Unpublished {name}.")


# By import path, so the other commands don't load the MCP SDK.
app.command("ol_notebook.openmetadata_mcp:serve", name="openmetadata-mcp")


def main() -> None:
    """Run the ``ol-notebook`` command."""
    app()

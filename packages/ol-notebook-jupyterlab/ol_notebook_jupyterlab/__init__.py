"""JupyterLab "Publish notebook" command for marimo notebooks on the data hub."""

from typing import Any

from jupyter_server.serverapp import ServerApp

from ol_notebook_jupyterlab._version import __version__
from ol_notebook_jupyterlab.routes import setup_route_handlers

__all__ = ["__version__"]


def _jupyter_labextension_paths() -> list[dict[str, str]]:
    return [{"src": "labextension", "dest": "ol-notebook-jupyterlab"}]


def _jupyter_server_extension_points() -> list[dict[str, Any]]:
    return [{"module": "ol_notebook_jupyterlab"}]


def _load_jupyter_server_extension(server_app: ServerApp) -> None:
    setup_route_handlers(server_app.web_app)
    server_app.log.info("Registered the ol_notebook_jupyterlab server extension")

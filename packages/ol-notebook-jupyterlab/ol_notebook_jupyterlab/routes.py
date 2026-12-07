"""Endpoints the "Publish notebook" command calls.

The browser holds this server's token, not a hub token the notebook publisher
accepts, so the server calls the publisher with its own JUPYTERHUB_API_TOKEN,
as the ``ol-notebook`` command does in a terminal.

A publish runs ``marimo check`` on this server for up to a minute, then holds
its request to the publisher open until the app serves, for up to
``PUBLISH_TIMEOUT_SECONDS`` (the publisher's own check and the rollout). A
browser request held that long would depend on every proxy between the browser
and this server waiting as long. So ``POST /publish`` starts the publish in a
thread and answers at once, and the frontend polls ``GET /publish/<id>``.
"""

import logging
import os
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

import tornado
from jupyter_server.base.handlers import APIHandler
from jupyter_server.utils import url_path_join
from ol_notebook.publisher import PublisherError, check_name, default_name, publish
from tornado.web import Application

NAMESPACE = "ol-notebook-jupyterlab"
JOBS_SETTING = "ol_notebook_jupyterlab_jobs"
# How long a finished publish stays pollable, well past the dialog's wait.
FINISHED_JOB_TTL_SECONDS = 60 * 60

log = logging.getLogger(__name__)


@dataclass
class PublishJob:
    """One publish, as the frontend sees it while it polls."""

    path: str
    name: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    #: checking: the local checks; publishing: waiting for the app to serve.
    state: Literal["checking", "publishing", "published", "failed"] = "checking"
    #: Set when the checks pass: True when this is a new version of a notebook
    #: the server's user already published.
    updated: bool | None = None
    url: str | None = None
    #: False when the notebook isn't committed as it is on disk, so the app
    #: records no git commit.
    git_commit_recorded: bool | None = None
    #: Why the publish failed.
    message: str | None = None
    #: When it finished, in seconds since the epoch.
    finished_at: float | None = None

    @property
    def running(self) -> bool:
        """Say whether the publish hasn't finished."""
        return self.state in {"checking", "publishing"}

    def run(self, notebook: Path) -> None:
        """Publish the notebook, recording progress on this job.

        Runs in its own thread. Each field is set before ``state`` moves on,
        so a poll never sees a finished state without its result.

        :param notebook: The notebook file.
        """

        def uploading(updated: bool) -> None:  # noqa: FBT001  # publish's callback
            self.updated = updated
            self.state = "publishing"

        try:
            published = publish(notebook, self.name, on_upload=uploading)
            self.url = published.notebook["url"]
            self.git_commit_recorded = published.git_commit_recorded
        except PublisherError as error:
            self._finish("failed", str(error))
        # Anything else, e.g. a reply with no URL, would end the thread with
        # the job still running, and the frontend polling it until it gives up.
        except Exception as error:
            log.exception("Publishing %s as %r failed", notebook, self.name)
            self._finish("failed", f"Publishing failed unexpectedly: {error!r}")
        else:
            self._finish("published")

    def _finish(
        self, state: Literal["published", "failed"], message: str | None = None
    ) -> None:
        self.message = message
        self.finished_at = time.time()
        self.state = state


class _Handler(APIHandler):
    @property
    def jobs(self) -> dict[str, PublishJob]:
        jobs: dict[str, PublishJob] = self.settings[JOBS_SETTING]
        return jobs

    def _refuse(self, status: int, message: str) -> None:
        # Not HTTPError: tornado %-formats its message when logging it, and
        # names and paths come from the user.
        self.set_status(status)
        self.finish({"message": message})

    def _notebook(self, path: str) -> Path | None:
        """Return the notebook at a contents API path, or refuse the request.

        :param path: Relative to the server's root directory.
        :returns: The file, or None after refusing the request.
        """
        # Resolved, so neither ".." nor a symlink reaches a file outside the
        # root. Stricter than Jupyter's FileContentsManager, which opens a
        # symlink pointing out of the root.
        root = os.path.realpath(self.settings["server_root_dir"])
        notebook = os.path.realpath(Path(root, path.lstrip("/")))
        if not notebook.startswith(root.rstrip(os.sep) + os.sep) or not (
            Path(notebook).is_file()
        ):
            self._refuse(404, f"No file at {path}.")
            return None
        if not notebook.endswith(".py"):
            self._refuse(400, f"{path} isn't a marimo notebook (.py).")
            return None
        return Path(notebook)


class DefaultNameHandler(_Handler):
    """The app name a notebook gets unless the user picks another."""

    @tornado.web.authenticated
    def get(self) -> None:
        """Answer ``{"name": ...}`` for the ``path`` query argument."""
        path = self.get_query_argument("path")
        # Named for the file the user picked, not a symlink's target.
        if self._notebook(path) is not None:
            self.finish({"name": default_name(Path(path))})


class PublishHandler(_Handler):
    """Start a publish."""

    @tornado.web.authenticated
    def post(self) -> None:
        """Start publishing ``path`` as ``name``; answer the job with a 202."""
        body: Any = self.get_json_body()
        if not (
            isinstance(body, dict)
            and isinstance(body.get("path"), str)
            and isinstance(body.get("name"), str)
        ):
            self._refuse(400, 'Send {"path": <notebook>, "name": <app name>}.')
            return
        name: str = body["name"]
        try:
            check_name(name)
        except PublisherError as error:
            self._refuse(400, str(error))
            return
        if (notebook := self._notebook(body["path"])) is None:
            return
        # The publisher would refuse a second update of the same app while
        # the first rolls out, after a wait.
        if any(job.running and job.name == name for job in self.jobs.values()):
            self._refuse(409, f"{name!r} is already being published.")
            return
        cutoff = time.time() - FINISHED_JOB_TTL_SECONDS
        for stale in [
            job_id
            for job_id, job in self.jobs.items()
            if job.finished_at is not None and job.finished_at < cutoff
        ]:
            del self.jobs[stale]
        job = PublishJob(path=body["path"], name=name)
        self.jobs[job.id] = job
        threading.Thread(
            target=job.run, args=(notebook,), name=f"publish-{name}", daemon=True
        ).start()
        self.set_status(202)
        self.finish(asdict(job))


class PublishJobHandler(_Handler):
    """Report on a publish."""

    @tornado.web.authenticated
    def get(self, job_id: str) -> None:
        """Answer the job's current state."""
        job = self.jobs.get(job_id)
        if job is None:
            # The server restarted since the publish started, so this server
            # no longer knows how it went.
            self._refuse(404, "This server has no record of that publish.")
            return
        self.finish(asdict(job))


def setup_route_handlers(web_app: Application) -> None:
    """Register the endpoints under ``<base_url>/ol-notebook-jupyterlab/``.

    :param web_app: The Jupyter server's tornado application.
    """
    web_app.settings[JOBS_SETTING] = {}
    base = url_path_join(web_app.settings["base_url"], NAMESPACE)
    web_app.add_handlers(
        ".*$",
        [
            (url_path_join(base, "default-name"), DefaultNameHandler),
            (url_path_join(base, "publish"), PublishHandler),
            (url_path_join(base, "publish", "([0-9a-f]{32})"), PublishJobHandler),
        ],
    )

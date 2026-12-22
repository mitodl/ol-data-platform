"""A QueuedRunCoordinator that records who launched each run.

Dagster doesn't store who launched a run through its GraphQL API, and the
webserver logs no requests. APISIX signs users in ahead of the webserver and
passes on who they are in the X-Userinfo header, so this copies the user to a
tag on the run and logs the launch.

The header is only as good as the network in front of the webserver: a pod that
reaches it directly can send any header. ol-infrastructure's
dagster-webserver-ingress NetworkPolicy admits only the gateway.

A backfill's runs are launched by the daemon, which has no request to read, so
they are tagged as such. Who started the backfill isn't recorded.
"""

import base64
import binascii
import json

from dagster._core.run_coordinator import QueuedRunCoordinator, SubmitRunContext
from dagster._core.storage.dagster_run import DagsterRun
from dagster._core.storage.tags import BACKFILL_ID_TAG
from dagster._core.workspace.context import WorkspaceRequestContext

LAUNCHED_BY_TAG = "ol/launched_by"
USERINFO_HEADER = "X-Userinfo"
# Keycloak's claims, most readable first. "sub" is always present.
USER_CLAIMS = ("email", "preferred_username", "sub")
MAX_USER_LENGTH = 200

NO_USER = "unknown: the request named no user"
UNREADABLE_USER = "unknown: the request's user was unreadable"
BACKFILL = "unknown: launched by a backfill"


def user_from_userinfo(header: str | None) -> str:
    """Read the signed-in user from the X-Userinfo header APISIX sets.

    :param header: The header's value, base64-encoded JSON claims.
    :returns: The user's email, username or subject, or why there is none.
    :rtype: str
    """
    if not header:
        return NO_USER
    try:
        claims = json.loads(base64.b64decode(header, validate=True))
    except (binascii.Error, ValueError):
        return UNREADABLE_USER
    if not isinstance(claims, dict):
        return UNREADABLE_USER
    for claim in USER_CLAIMS:
        if user := claims.get(claim):
            return str(user)[:MAX_USER_LENGTH]
    return UNREADABLE_USER


class AttributedRunCoordinator(QueuedRunCoordinator):
    """QueuedRunCoordinator that tags and logs who launched each run.

    A run keeps no launched-by tag its caller chose: the caller of a launch or a
    backfill sets its runs' tags, so this overwrites the tag on both.
    """

    def submit_run(self, context: SubmitRunContext) -> DagsterRun:
        run = context.dagster_run
        user = self._launched_by(context)
        if user is not None:
            self._instance.add_run_tags(run.run_id, {LAUNCHED_BY_TAG: user})
            # %r, because the user and job name come from the request.
            self._logger.info(
                "Run %s of job %r launched by %r", run.run_id, run.job_name, user
            )
        return super().submit_run(context)

    def _launched_by(self, context: SubmitRunContext) -> str | None:
        """Name a run's launcher, or None for a schedule's or sensor's run."""
        workspace = context.workspace
        if isinstance(workspace, WorkspaceRequestContext) and workspace.source:
            return user_from_userinfo(context.get_request_header(USERINFO_HEADER))
        if BACKFILL_ID_TAG in context.dagster_run.tags:
            return BACKFILL
        return None

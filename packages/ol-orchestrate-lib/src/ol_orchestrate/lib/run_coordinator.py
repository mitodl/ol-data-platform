"""A QueuedRunCoordinator that records who launched each run.

Dagster doesn't store who launched a run through its GraphQL API, and the
webserver logs no requests. APISIX signs users in ahead of the webserver and
passes on who they are in the X-Userinfo header, so this copies the user to a
tag on the run and logs the launch.

The header is only as good as the network in front of the webserver: a pod that
reaches it directly can send any header. ol-infrastructure's
dagster-webserver-ingress NetworkPolicy admits only the gateway.

A backfill's runs are launched by the daemon, which has no request to read, so
they are tagged as such. Who started the backfill isn't recorded, nor who turned
on a schedule or sensor.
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


def usable_claim(value: object) -> str | None:
    """Return a claim as a tag value, or None if a tag can't store it."""
    if not isinstance(value, str) or "\x00" in value:
        return None
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    return value[:MAX_USER_LENGTH] or None


def user_from_userinfo(header: str | None) -> tuple[str, str | None]:
    """Read the signed-in user from the X-Userinfo header APISIX sets.

    :param header: The header's value, base64-encoded JSON claims.
    :returns: The user's email, username or subject, or why there is none, and
        the subject, which stays the same when an account's email changes.
    :rtype: tuple[str, str | None]
    """
    if not header:
        return NO_USER, None
    try:
        claims = json.loads(base64.b64decode(header, validate=True))
    except (binascii.Error, ValueError, RecursionError):
        return UNREADABLE_USER, None
    if not isinstance(claims, dict):
        return UNREADABLE_USER, None
    subject = usable_claim(claims.get("sub"))
    for claim in USER_CLAIMS:
        if user := usable_claim(claims.get(claim)):
            return user, subject
    return UNREADABLE_USER, None


class AttributedRunCoordinator(QueuedRunCoordinator):
    """QueuedRunCoordinator that tags and logs who launched each run.

    The caller of a launch or a backfill sets its runs' tags, so this overwrites
    the tag on both. It leaves the tag alone on any other run: a retry copies its
    parent's, and code in a Dagster pod can set any value.
    """

    def submit_run(self, context: SubmitRunContext) -> DagsterRun:
        run = context.dagster_run
        launcher = self._launched_by(context)
        if launcher is not None:
            user, subject = launcher
            self._instance.add_run_tags(run.run_id, {LAUNCHED_BY_TAG: user})
            # %r, because the user and job name come from the request.
            self._logger.info(
                "Run %s of job %r launched by %r (subject %r)",
                run.run_id,
                run.job_name,
                user,
                subject,
            )
        return super().submit_run(context)

    def _launched_by(self, context: SubmitRunContext) -> tuple[str, str | None] | None:
        """Name a run's launcher, or None for a run no request or backfill made."""
        workspace = context.workspace
        if isinstance(workspace, WorkspaceRequestContext) and workspace.source:
            return user_from_userinfo(context.get_request_header(USERINFO_HEADER))
        if BACKFILL_ID_TAG in context.dagster_run.tags:
            return BACKFILL, None
        return None

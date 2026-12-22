"""Tests for ol_orchestrate.lib.run_coordinator."""

import base64
import json
import logging
from types import SimpleNamespace
from unittest import mock

import pytest
from dagster import DagsterRunStatus, job, op
from dagster._core.code_pointer import ModuleCodePointer
from dagster._core.origin import JobPythonOrigin, RepositoryPythonOrigin
from dagster._core.remote_origin import (
    GrpcServerCodeLocationOrigin,
    RemoteJobOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.run_coordinator import SubmitRunContext
from dagster._core.storage.tags import BACKFILL_ID_TAG
from dagster._core.test_utils import instance_for_test
from dagster._core.workspace.context import (
    BaseWorkspaceRequestContext,
    WorkspaceRequestContext,
)
from ol_orchestrate.lib.run_coordinator import (
    BACKFILL,
    LAUNCHED_BY_TAG,
    MAX_USER_LENGTH,
    NO_USER,
    UNREADABLE_USER,
    USERINFO_HEADER,
    AttributedRunCoordinator,
    user_from_userinfo,
)


def userinfo(claims: object) -> str:
    return base64.b64encode(json.dumps(claims).encode()).decode()


@pytest.mark.parametrize(
    ("header", "launcher"),
    [
        (userinfo({"sub": "1", "email": "a@example.com"}), ("a@example.com", "1")),
        (userinfo({"sub": "1", "preferred_username": "a"}), ("a", "1")),
        (userinfo({"sub": "1"}), ("1", "1")),
        (userinfo({"email": "a" * 500}), ("a" * MAX_USER_LENGTH, None)),
        (None, (NO_USER, None)),
        ("", (NO_USER, None)),
        ("not base64!", (UNREADABLE_USER, None)),
        ("\u00e9", (UNREADABLE_USER, None)),
        (base64.b64encode(b"\xff\xfe").decode(), (UNREADABLE_USER, None)),
        (userinfo(["a"]), (UNREADABLE_USER, None)),
        (userinfo({}), (UNREADABLE_USER, None)),
        # The run's tags can't store a NUL or an unpaired surrogate.
        (userinfo({"email": "a\x00", "sub": "1"}), ("1", "1")),
        (userinfo({"email": "\ud800", "sub": "1"}), ("1", "1")),
        (userinfo({"sub": "a\x00"}), (UNREADABLE_USER, None)),
        (userinfo({"sub": ["1"]}), (UNREADABLE_USER, None)),
        (base64.b64encode(b"[" * 200_000).decode(), (UNREADABLE_USER, None)),
    ],
)
def test_user_from_userinfo(header, launcher):
    assert user_from_userinfo(header) == launcher


@op
def do_nothing():
    pass


@job
def nothing_job():
    do_nothing()


# Dagster won't queue a run without both origins.
JOB_CODE_ORIGIN = JobPythonOrigin(
    job_name="nothing_job",
    repository_origin=RepositoryPythonOrigin(
        executable_path="python", code_pointer=ModuleCodePointer("m", "r")
    ),
)
JOB_ORIGIN = RemoteJobOrigin(
    repository_origin=RemoteRepositoryOrigin(
        code_location_origin=GrpcServerCodeLocationOrigin(host="h", port=1),
        repository_name="r",
    ),
    job_name="nothing_job",
)


@pytest.fixture
def instance():
    overrides = {
        "run_coordinator": {
            "module": "ol_orchestrate.lib.run_coordinator",
            "class": "AttributedRunCoordinator",
            "config": {"max_concurrent_runs": 5},
        }
    }
    with instance_for_test(overrides=overrides) as test_instance:
        yield test_instance


def submit(instance, tags, *, headers=None):
    """Submit a run, from an HTTP request when headers are given."""
    run = instance.create_run_for_job(
        nothing_job,
        status=DagsterRunStatus.NOT_STARTED,
        tags=tags,
        remote_job_origin=JOB_ORIGIN,
        job_code_origin=JOB_CODE_ORIGIN,
    )
    if headers is None:
        workspace = mock.Mock(spec=BaseWorkspaceRequestContext)
    else:
        workspace = mock.Mock(spec=WorkspaceRequestContext)
        workspace.source = SimpleNamespace(headers=headers)
    return instance.run_coordinator.submit_run(SubmitRunContext(run, workspace))


def test_a_request_run_is_queued_with_its_user(instance, caplog):
    assert isinstance(instance.run_coordinator, AttributedRunCoordinator)
    headers = {
        USERINFO_HEADER: userinfo({"email": "a@example.com", "sub": "subject-1"})
    }
    logger = "dagster.run_coordinator.queued_run_coordinator"
    with caplog.at_level(logging.INFO, logger=logger):
        run = submit(instance, {}, headers=headers)
    assert run.status == DagsterRunStatus.QUEUED
    assert run.tags[LAUNCHED_BY_TAG] == "a@example.com"
    assert run.run_id in caplog.text
    assert "a@example.com" in caplog.text
    assert "subject-1" in caplog.text


@pytest.mark.parametrize(
    ("tags", "headers", "launched_by"),
    [
        # A caller can't name someone else.
        ({LAUNCHED_BY_TAG: "forged"}, {}, NO_USER),
        ({LAUNCHED_BY_TAG: "forged", BACKFILL_ID_TAG: "b"}, None, BACKFILL),
        ({BACKFILL_ID_TAG: "b"}, None, BACKFILL),
    ],
)
def test_the_callers_own_tag_is_replaced(instance, tags, headers, launched_by):
    run = submit(instance, tags, headers=headers)
    assert run.tags[LAUNCHED_BY_TAG] == launched_by


def test_a_scheduled_run_gets_no_tag(instance):
    run = submit(instance, {"dagster/schedule_name": "s"})
    assert run.status == DagsterRunStatus.QUEUED
    assert LAUNCHED_BY_TAG not in run.tags

"""Tests for the surrogate-key drift check and its escalation in full_dbt_project.

The behavioural half exercises `lakehouse.lib.surrogate_key_drift` directly.
The ordering half reads `assets/lakehouse/dbt.py` statically, for the reason
test_definitions_schedule_ids.py gives: importing that module evaluates a
`@dbt_assets` decorator that needs /opt/dbt and a parsed manifest, which only
the container has. The invariants it checks are ones a wrong edit would
otherwise only break in production — a repair that runs before the build it is
repairing, or a state file written when the repair failed.
"""

import ast
import copy
import io
from typing import Any

import pytest
from botocore.exceptions import ClientError
from lakehouse.lib.surrogate_key_drift import (
    SURROGATE_KEY_STATE_ARTIFACT,
    detect_drift,
    full_refresh_build_args,
)
from lakehouse.resources import dbt_s3_artifacts
from lakehouse.resources.dbt_s3_artifacts import DbtS3ArtifactsResource

from lakehouse_tests.asset_source import parse_asset_module

# One re-keyed dimension (dim_thing.thing_pk) and one incremental fact that
# stores it, declared the way dbt records a `relationships` test.
MANIFEST = {
    "nodes": {
        "model.pkg.dim_thing": {
            "unique_id": "model.pkg.dim_thing",
            "name": "dim_thing",
            "resource_type": "model",
            "original_file_path": "models/dim_thing.sql",
            "config": {"materialized": "table"},
            "raw_code": (
                "{{ dbt_utils.generate_surrogate_key(['a', 'b']) }} as thing_pk"
            ),
            "depends_on": {"nodes": []},
            "columns": {},
        },
        "model.pkg.fact_thing": {
            "unique_id": "model.pkg.fact_thing",
            "name": "fact_thing",
            "resource_type": "model",
            "original_file_path": "models/fact_thing.sql",
            "config": {"materialized": "incremental"},
            "raw_code": "select thing_pk as thing_fk from {{ ref('dim_thing') }}",
            "depends_on": {"nodes": ["model.pkg.dim_thing"]},
            "columns": {"thing_fk": {}},
        },
        "test.pkg.relationships_fact_thing": {
            "unique_id": "test.pkg.relationships_fact_thing",
            "name": "relationships_fact_thing",
            "resource_type": "test",
            "original_file_path": "models/_schema.yml",
            "attached_node": "model.pkg.fact_thing",
            "column_name": "thing_fk",
            "config": {"materialized": "test"},
            "test_metadata": {
                "name": "relationships",
                "kwargs": {
                    "column_name": "thing_fk",
                    "to": "ref('dim_thing')",
                    "field": "thing_pk",
                },
            },
            "depends_on": {"nodes": []},
        },
    }
}

MATCHING_STATE = {"dim_thing": {"thing_pk": [["a", "b"]]}}
PRIOR_STATE = {"dim_thing": {"thing_pk": [["a"]]}}


def test_no_baseline_records_state_without_escalating():
    """The first run has nothing to compare against and must not rebuild the world."""
    drift = detect_drift(MANIFEST, None)
    assert drift.models == []
    assert drift.current_state == MATCHING_STATE


def test_unchanged_keys_escalate_nothing():
    assert detect_drift(MANIFEST, MATCHING_STATE).models == []


def test_a_re_key_escalates_the_incremental_models_holding_it():
    drift = detect_drift(MANIFEST, PRIOR_STATE)
    assert drift.models == ["fact_thing"]
    assert drift.current_state == MATCHING_STATE
    assert "dim_thing.thing_pk re-keyed" in drift.describe()
    assert "fact_thing" in drift.describe()


def test_state_recorded_after_a_repair_stops_it_repeating():
    """The escalation fires once: the state it writes matches on the next run."""
    first = detect_drift(MANIFEST, PRIOR_STATE)
    assert first.models == ["fact_thing"]
    assert detect_drift(MANIFEST, first.current_state).models == []


BOTH_BUILT = {"dim_thing", "fact_thing"}


def test_a_run_that_built_both_sides_repairs_and_records():
    models, complete = detect_drift(MANIFEST, PRIOR_STATE).resolved_against(BOTH_BUILT)
    assert models == ["fact_thing"]
    assert complete is True


def test_a_run_that_skipped_the_re_keyed_dimension_repairs_nothing():
    """Refreshing the fact now would just re-copy the old keys and call it fixed."""
    models, complete = detect_drift(MANIFEST, PRIOR_STATE).resolved_against(
        {"fact_thing"}
    )
    assert models == []
    assert complete is False


def test_the_ancestor_alone_is_enough_to_repair():
    """The repair names the facts in its own --select, so the run need not have
    built them -- and under `upstream_or_code_changes` it never will have.

    A dimension is selected on the tick its code version changes; its facts are
    gated behind `any_deps_updated`, which cannot be true until that build has
    finished, and `~any_deps_in_progress` keeps them out of the same run
    besides. Requiring both in one run deadlocks the repair: the first run has
    no facts to refresh and the second no dimension, forever.
    """
    models, complete = detect_drift(MANIFEST, PRIOR_STATE).resolved_against(
        {"dim_thing"}
    )
    assert models == ["fact_thing"]
    assert complete is True


def test_without_automation_the_repair_skips_facts_the_job_does_not_build():
    """QA's job never builds some facts, nor their upstreams, so refreshing
    them failed every run. Nothing else will build them either, so the drift
    counts as handled rather than repeating the repair forever.
    """
    models, complete = detect_drift(MANIFEST, PRIOR_STATE).resolved_against(
        {"dim_thing"}, automated=False
    )
    assert models == []
    assert complete is True


def test_without_automation_the_repair_still_refreshes_facts_the_job_built():
    models, complete = detect_drift(MANIFEST, PRIOR_STATE).resolved_against(
        BOTH_BUILT, automated=False
    )
    assert models == ["fact_thing"]
    assert complete is True


def test_without_automation_only_the_built_one_of_two_facts_is_refreshed():
    manifest: dict[str, Any] = copy.deepcopy(MANIFEST)
    nodes = manifest["nodes"]
    for kind in ("model", "test"):
        name = "fact_thing" if kind == "model" else "relationships_fact_thing"
        other = copy.deepcopy(nodes[f"{kind}.pkg.{name}"])
        other_name = name.replace("fact_thing", "fact_other")
        other["unique_id"] = f"{kind}.pkg.{other_name}"
        other["name"] = other_name
        if kind == "test":
            other["attached_node"] = "model.pkg.fact_other"
        nodes[other["unique_id"]] = other

    drift = detect_drift(manifest, PRIOR_STATE)
    assert drift.models == ["fact_other", "fact_thing"]
    models, complete = drift.resolved_against(
        {"dim_thing", "fact_other"}, automated=False
    )
    assert models == ["fact_other"]
    assert complete is True


def test_without_automation_the_repair_excludes_the_main_builds_stale_tests(
    dbt_asset_module,
):
    """Eager test selection would otherwise run relationships tests attached to
    models no QA job builds, and fail the repair on their missing tables.
    """
    repair = _function(dbt_asset_module, "_repair_surrogate_key_drift")
    [cli] = [
        node
        for node in ast.walk(repair)
        if isinstance(node, ast.Call) and getattr(node.func, "attr", "") == "cli"
    ]
    args = ast.unparse(cli)
    assert "full_refresh_build_args" in args
    assert (
        "[] if DBT_AUTOMATION_ENABLED else _stale_descendant_test_args(context)"
    ) in args


def test_without_automation_a_skipped_dimension_still_leaves_the_drift_pending():
    models, complete = detect_drift(MANIFEST, PRIOR_STATE).resolved_against(
        {"fact_thing"}, automated=False
    )
    assert models == []
    assert complete is False


def test_the_repair_follows_the_automation_setting(dbt_asset_module):
    repair = _function(dbt_asset_module, "_repair_surrogate_key_drift")
    call = next(
        node
        for node in ast.walk(repair)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "resolved_against"
    )
    automated = next(kw.value for kw in call.keywords if kw.arg == "automated")
    assert isinstance(automated, ast.Name)
    assert automated.id == "DBT_AUTOMATION_ENABLED"


def test_a_clean_run_records_the_baseline_whatever_it_built():
    models, complete = detect_drift(MANIFEST, MATCHING_STATE).resolved_against(set())
    assert models == []
    assert complete is True


def test_full_refresh_selector_is_one_space_separated_argument():
    assert full_refresh_build_args(["fact_a", "fact_b"]) == [
        "build",
        "--full-refresh",
        "--exclude-resource-type",
        "unit_test",
        "--select",
        "fact_a fact_b",
    ]


def test_full_refresh_carries_the_build_vars_through():
    """A repair against a different schema rebuilds the wrong relations."""
    args = full_refresh_build_args(["fact_a"], ["--vars", "schema_suffix: dev"])
    assert args[-2:] == ["--vars", "schema_suffix: dev"]


# ---------------------------------------------------------------------------
# Ordering invariants in the asset
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def dbt_asset_module() -> ast.Module:
    return parse_asset_module("dbt.py")


def _function(module: ast.Module, name: str) -> ast.FunctionDef:
    found = [
        n for n in ast.walk(module) if isinstance(n, ast.FunctionDef) and n.name == name
    ]
    assert found, f"{name} is no longer defined in dbt.py"
    return found[0]


def _called_names(node: ast.AST) -> list[tuple[int, str]]:
    """``(line, callee)`` for every call under *node*, in source order."""
    calls: list[tuple[int, str]] = []
    for child in ast.walk(node):
        if not isinstance(child, ast.Call):
            continue
        func = child.func
        name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
        calls.append((child.lineno, name))
    return sorted(calls)


def _first_call_lines(node: ast.AST) -> dict[str, int]:
    """``{callee: first line it is called on}``."""
    lines: dict[str, int] = {}
    for line, name in _called_names(node):
        lines.setdefault(name, line)
    return lines


def test_the_repair_runs_after_the_build_it_repairs(dbt_asset_module):
    """The dimension has to carry its new keys before the facts are rebuilt.

    Repairing first would rebuild them against the previous keys and orphan
    every FK again — a green run that fixed nothing.
    """
    lines = _first_call_lines(_function(dbt_asset_module, "full_dbt_project"))
    assert lines["_surrogate_key_drift"] < lines["stream"]
    assert lines["stream"] < lines["_repair_surrogate_key_drift"]


def test_state_is_written_only_after_a_complete_repair(dbt_asset_module):
    """A failed or partial repair must leave the drift pending, not marked handled."""
    asset = _function(dbt_asset_module, "full_dbt_project")
    lines = _first_call_lines(asset)
    assert lines["_repair_surrogate_key_drift"] < lines["write_json_artifact"]

    writes = [
        node
        for node in ast.walk(asset)
        if isinstance(node, ast.If)
        and "write_json_artifact" in {name for _, name in _called_names(node)}
    ]
    assert writes, "the key state write must stay conditional"
    # Gated on the repair's own return value, so a repair that raised or
    # reported an incomplete run can never reach the write.
    assert "_repair_surrogate_key_drift" in {
        name for _, name in _called_names(writes[0].test)
    }

    repair = _function(dbt_asset_module, "_repair_surrogate_key_drift")
    guarded = [node for node in repair.body if isinstance(node, ast.If)]
    assert guarded, (
        "the full-refresh build must stay conditional on the resolved models"
    )
    assert "full_refresh_build_args" in {name for _, name in _called_names(guarded[0])}


def test_the_warehouse_build_leaves_unit_tests_out(dbt_asset_module):
    """A `this` fixture naming a new column stops the model that would add it."""
    asset = _function(dbt_asset_module, "full_dbt_project")
    builds = [
        node.args[0]
        for node in ast.walk(asset)
        if isinstance(node, ast.Call)
        and getattr(node.func, "attr", "") == "cli"
        and isinstance(node.args[0], ast.List)
        and isinstance(node.args[0].elts[0], ast.Constant)
        and node.args[0].elts[0].value == "build"
    ]
    assert builds, "full_dbt_project no longer calls dbt build with a literal list"
    for build in builds:
        starred = {
            elt.value.id
            for elt in build.elts
            if isinstance(elt, ast.Starred) and isinstance(elt.value, ast.Name)
        }
        assert "SKIP_UNIT_TESTS_ARGS" in starred


def test_the_repair_is_scoped_to_what_this_run_actually_built(dbt_asset_module):
    """A subset build must not mark drift handled for models it never touched."""
    repair = _function(dbt_asset_module, "_repair_surrogate_key_drift")
    assert "resolved_against" in {name for _, name in _called_names(repair)}
    assert "built" in {arg.arg for arg in repair.args.args}

    asset = _function(dbt_asset_module, "full_dbt_project")
    assert "_models_built_by" in {name for _, name in _called_names(asset)}


def test_run_results_are_uploaded_when_the_build_fails(dbt_asset_module):
    """stream() raises on a failing test, the build OpenMetadata most needs.

    An upload placed after the stream is skipped by exactly those builds, which
    leaves OpenMetadata able to show a dbt test as passed or stale, never failed.
    """
    asset = _function(dbt_asset_module, "full_dbt_project")
    guarded = [
        node
        for node in ast.walk(asset)
        if isinstance(node, ast.Try)
        and "stream" in {name for _, name in _called_names(ast.Module(node.body, []))}
    ]
    assert guarded, "the build's stream must stay inside a try"
    handlers = guarded[0].handlers
    assert len(handlers) == 1
    # BaseException, so a cancelled run uploads what it finished too.
    assert isinstance(handlers[0].type, ast.Name)
    assert handlers[0].type.id == "BaseException"
    assert "upload_build_artifacts_best_effort" in {
        name for _, name in _called_names(ast.Module(handlers[0].body, []))
    }
    # The handler ends by re-raising the build's error.
    last = handlers[0].body[-1]
    assert isinstance(last, ast.Raise)
    assert last.exc is None

    # A successful build uploads after the try.
    after = asset.body[asset.body.index(guarded[0]) + 1 :]
    assert "upload_build_artifacts" in {
        name for _, name in _called_names(ast.Module(after, []))
    }


def test_a_failed_upload_cannot_replace_the_build_error(dbt_asset_module):
    """The upload after a failed build sits in its own try and never raises."""
    helper = _function(dbt_asset_module, "upload_build_artifacts_best_effort")
    upload_guard = helper.body[-1]
    assert isinstance(upload_guard, ast.Try)
    assert "upload_build_artifacts" in {
        name for _, name in _called_names(ast.Module(upload_guard.body, []))
    }
    assert [
        handler.type.id
        for handler in upload_guard.handlers
        if isinstance(handler.type, ast.Name)
    ] == ["Exception"]
    assert not any(isinstance(node, ast.Raise) for node in ast.walk(upload_guard))


def test_the_state_artifact_name_is_stable():
    """Renaming it silently orphans the baseline and re-fires every escalation."""
    assert SURROGATE_KEY_STATE_ARTIFACT == "surrogate-key-state.json"


# ---------------------------------------------------------------------------
# The state artifact must fail closed
# ---------------------------------------------------------------------------


class _FakeLog:
    def info(self, *args) -> None:
        pass

    def warning(self, *args) -> None:
        pass


class _FakeContext:
    log = _FakeLog()


def _resource_reading(monkeypatch, *, error=None, body=b""):
    """Build a resource whose get_object raises *error* or returns *body*."""

    class _Client:
        def get_object(self, **_kwargs):
            if error is not None:
                raise error
            return {"Body": io.BytesIO(body)}

    monkeypatch.setattr(dbt_s3_artifacts.boto3, "client", lambda _svc: _Client())
    return DbtS3ArtifactsResource(s3_bucket="bucket", s3_prefix="prefix")


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, "GetObject")


def test_a_missing_object_is_no_prior_state(monkeypatch):
    resource = _resource_reading(monkeypatch, error=_client_error("NoSuchKey"))
    assert resource.read_json_artifact("state.json", _FakeContext()) is None


def test_a_denied_read_raises_rather_than_faking_a_missing_baseline(monkeypatch):
    """A 403 reported as absent lets the run record a baseline it never compared
    against, hiding the drift it was supposed to repair.
    """
    resource = _resource_reading(monkeypatch, error=_client_error("AccessDenied"))
    with pytest.raises(ClientError):
        resource.read_json_artifact("state.json", _FakeContext())


def test_a_throttled_read_raises(monkeypatch):
    resource = _resource_reading(monkeypatch, error=_client_error("SlowDown"))
    with pytest.raises(ClientError):
        resource.read_json_artifact("state.json", _FakeContext())


def test_undecodable_state_raises_rather_than_blessing_a_new_baseline(monkeypatch):
    resource = _resource_reading(monkeypatch, body=b"{not json")
    with pytest.raises(ValueError, match="not valid JSON"):
        resource.read_json_artifact("state.json", _FakeContext())


def test_valid_state_decodes(monkeypatch):
    resource = _resource_reading(
        monkeypatch, body=b'{"dim_thing": {"thing_pk": [["a"]]}}'
    )
    assert resource.read_json_artifact("state.json", _FakeContext()) == {
        "dim_thing": {"thing_pk": [["a"]]}
    }

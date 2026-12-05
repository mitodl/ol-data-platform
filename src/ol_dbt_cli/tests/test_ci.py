"""Tests for `ol-dbt ci`: what a pull request's CI build selects, and how a build runs."""

from __future__ import annotations

import os
import signal
from collections.abc import Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from ol_dbt_cli.commands import _vault_auth, ci, starrocks
from ol_dbt_cli.commands import fixtures as fixtures_command
from ol_dbt_cli.lib.ci_plan import CiPlan, changed_nodes, plan_ci_build
from ol_dbt_cli.lib.manifest import ManifestRegistry, registry_from_manifest
from tests.manifest_fakes import macro_node, manifest_node

RAW = "ol_warehouse_ci_raw"
USERS = "raw__mitxonline__app__postgres__users_user"
ORDERS = "raw__mitxonline__app__postgres__ecommerce_order"
EDXORG = "raw__edxorg__s3__auth_user"


def _node(
    name: str,
    path: str,
    parents: Sequence[str] = (),
    *,
    resource_type: str = "model",
    patch_path: str | None = None,
    macros: Sequence[str] = (),
    schema: str = "ol_warehouse_ci_staging",
) -> dict[str, Any]:
    return manifest_node(
        f"{resource_type}.open_learning.{name}",
        name,
        resource_type,
        extra={
            "original_file_path": path,
            "schema": schema,
            "identifier": name,
            "patch_path": f"open_learning://{patch_path}" if patch_path else None,
            "depends_on": {"nodes": list(parents), "macros": list(macros)},
        },
    )


def _manifest() -> ManifestRegistry:
    """dim_user unions a covered and an uncovered staging model; a mart reads dim_user and a seed."""
    sources = [
        _node(table, "models/staging/_sources.yml", resource_type="source", schema=RAW)
        for table in (USERS, ORDERS, EDXORG)
    ]
    # A dbt-built source outside the raw schema: no fixture can stand in for it.
    sources.append(
        _node(
            "feedback", "models/intermediate/_feedback_sources.yml", resource_type="source", schema="ol_warehouse_ci_x"
        )
    )
    nodes = [
        _node(
            "stg_users",
            "models/staging/stg_users.sql",
            [f"source.open_learning.{USERS}"],
            patch_path="models/staging/_stg.yml",
            macros=["macro.open_learning.cast_id"],
        ),
        _node("stg_orders", "models/staging/stg_orders.sql", [f"source.open_learning.{ORDERS}"]),
        _node(
            "stg_edxorg",
            "models/staging/stg_edxorg.sql",
            [f"source.open_learning.{EDXORG}"],
            patch_path="models/staging/_stg.yml",
        ),
        _node("int_feedback", "models/intermediate/int_feedback.sql", ["source.open_learning.feedback"]),
        _node("platforms", "seeds/platforms.csv", resource_type="seed"),
        _node(
            "dim_user",
            "models/dimensional/dim_user.sql",
            ["model.open_learning.stg_users", "seed.open_learning.platforms"],
        ),
        _node(
            "dim_user_all",
            "models/dimensional/dim_user_all.sql",
            ["model.open_learning.stg_users", "model.open_learning.stg_edxorg"],
        ),
        _node(
            "fct_orders",
            "models/dimensional/fct_orders.sql",
            ["model.open_learning.dim_user", "model.open_learning.stg_orders"],
        ),
        _node(
            "snap_orders",
            "snapshots/snap_orders.sql",
            ["model.open_learning.stg_orders"],
            resource_type="snapshot",
            macros=["macro.open_learning.hash_row"],
        ),
        _node(
            "not_null_dim_user_user_pk",
            "models/dimensional/_dim.yml",
            ["model.open_learning.dim_user"],
            resource_type="test",
        ),
        _node(
            "assert_orders_positive",
            "tests/assert_orders_positive.sql",
            ["model.open_learning.fct_orders"],
            resource_type="test",
        ),
    ]
    macros = dict(
        [
            macro_node("cast_id", "macros/cast_id.sql", ["macro.open_learning.helper"]),
            macro_node("helper", "macros/helper.sql", []),
            macro_node("hash_row", "macros/hash_row.sql", []),
            # dbt calls it for every node without recording the dependency.
            macro_node("generate_schema_name", "macros/generate_schema_name.sql", []),
        ]
    )
    # A unit test in a file of its own, which dbt keeps outside "nodes".
    unit_test = _node(
        "fct_orders_counts_refunds",
        "models/dimensional/_fct_orders__unit_tests.yml",
        ["model.open_learning.fct_orders"],
        resource_type="unit_test",
    )
    return registry_from_manifest(
        {
            "nodes": {node["unique_id"]: node for node in nodes},
            "sources": {node["unique_id"]: node for node in sources},
            "macros": macros,
            "unit_tests": {unit_test["unique_id"]: unit_test},
        }
    )


EVERY_BUILT = {
    "stg_users",
    "stg_orders",
    "stg_edxorg",
    "int_feedback",
    "platforms",
    "dim_user",
    "dim_user_all",
    "fct_orders",
    "snap_orders",
}


def _names(manifest: ManifestRegistry, uids: set[str]) -> set[str]:
    return {manifest.nodes[uid].name for uid in uids}


@pytest.mark.parametrize(
    ("changed_file", "expected"),
    [
        ("models/dimensional/dim_user.sql", {"dim_user"}),
        # A properties YAML documents several nodes; its tests and config can change any of them.
        ("models/staging/_stg.yml", {"stg_users", "stg_edxorg"}),
        # A sources file: the nodes that read its sources.
        ("models/staging/_sources.yml", {"stg_users", "stg_orders", "stg_edxorg"}),
        # A macro reached only through another macro still changes its callers' models.
        ("macros/helper.sql", {"stg_users"}),
        ("seeds/platforms.csv", {"platforms"}),
        # A test, generic or singular, stands for the nodes it tests.
        ("models/dimensional/_dim.yml", {"dim_user"}),
        ("tests/assert_orders_positive.sql", {"fct_orders"}),
        ("models/dimensional/_fct_orders__unit_tests.yml", {"fct_orders"}),
        ("macros/hash_row.sql", {"snap_orders"}),
        ("README.md", set()),
        ("macros/_macros.yml", set()),
        # Project config, or a macro dbt calls implicitly, can change every node.
        ("dbt_project.yml", EVERY_BUILT),
        ("macros/generate_schema_name.sql", EVERY_BUILT),
        # A deleted macro file is gone from the manifest; it may have been an override dbt called.
        ("macros/starrocks_drop_relation.sql", EVERY_BUILT),
        ("tests/generic/acyclic.sql", EVERY_BUILT),
    ],
)
def test_changed_nodes(changed_file: str, expected: set[str]) -> None:
    manifest = _manifest()
    assert _names(manifest, changed_nodes(manifest, [changed_file])) == expected


def test_plan_selects_downstream_and_every_parent_of_it() -> None:
    """Dbt's `@`: fct_orders is downstream of dim_user, so its other parent stg_orders builds too."""
    manifest = _manifest()
    plan = plan_ci_build(manifest, {"model.open_learning.dim_user"}, RAW, {USERS, ORDERS})

    assert plan == CiPlan(
        changed=("dim_user",),
        build=("dim_user", "fct_orders", "platforms", "stg_orders", "stg_users"),
    )


def test_plan_leaves_out_what_reads_a_source_with_no_fixture() -> None:
    manifest = _manifest()
    plan = plan_ci_build(manifest, {"model.open_learning.stg_users"}, RAW, {USERS})

    # fct_orders also reads stg_orders, whose raw table has no fixture here.
    assert plan.build == ("dim_user", "platforms", "stg_users")
    assert plan.missing == {}
    assert plan.skipped == ("dim_user_all", "fct_orders", "stg_edxorg", "stg_orders")


def test_plan_reports_the_missing_tables_of_a_changed_node() -> None:
    manifest = _manifest()
    plan = plan_ci_build(manifest, {"model.open_learning.stg_edxorg", "model.open_learning.int_feedback"}, RAW, {USERS})

    assert plan.missing == {
        # A source outside the raw schema is named with its schema.
        "int_feedback": ("ol_warehouse_ci_x.feedback",),
        "stg_edxorg": (EDXORG,),
    }
    assert plan.build == ("stg_users",)


def test_render_plan_without_changes() -> None:
    assert ci.render_plan(CiPlan(changed=(), build=())) == ["No dbt models, snapshots or seeds changed."]


def test_render_plan_caps_the_lists() -> None:
    skipped = tuple(f"model_{i:02}" for i in range(ci.MAX_LISTED + 3))
    lines = ci.render_plan(
        CiPlan(changed=("stg_edxorg",), build=(), missing={"stg_edxorg": (EDXORG,)}, skipped=skipped)
    )

    assert f"- `stg_edxorg`: {EDXORG}" in lines
    assert lines[-1].endswith("model_09, and 3 more.")


def test_render_plan_caps_the_changed_nodes_it_cannot_build() -> None:
    missing: dict[str, tuple[str, ...]] = {f"model_{i:02}": (EDXORG,) for i in range(ci.MAX_LISTED + 2)}
    lines = ci.render_plan(CiPlan(changed=tuple(missing), build=(), missing=missing))

    assert f"- `model_{ci.MAX_LISTED - 1:02}`: {EDXORG}" in lines
    assert f"- `model_{ci.MAX_LISTED:02}`: {EDXORG}" not in lines
    assert lines[-1] == "- and 2 more"


@pytest.fixture
def aws_login(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any]]:
    """Record the Vault calls an AWS IAM login makes, against a fake hvac client."""
    calls: list[tuple[str, Any]] = []

    class _Credentials:
        access_key, secret_key, token = "AKIA", "secret", "session"  # pragma: allowlist secret

        def get_frozen_credentials(self) -> _Credentials:
            return self

    def client(url: str, token: str | None = None) -> SimpleNamespace:
        def iam_login(*args: Any, **kwargs: Any) -> dict[str, Any]:
            calls.append(("login", (url, args, kwargs)))
            return {"auth": {"client_token": "s.ci"}}

        def revoke_self() -> None:
            calls.append(("revoke", (url, token)))

        return SimpleNamespace(
            auth=SimpleNamespace(
                aws=SimpleNamespace(iam_login=iam_login), token=SimpleNamespace(revoke_self=revoke_self)
            )
        )

    import boto3  # noqa: PLC0415

    monkeypatch.setattr(boto3, "Session", lambda: SimpleNamespace(get_credentials=_Credentials))
    monkeypatch.setattr(_vault_auth, "_vault_client", client)
    monkeypatch.setattr(_vault_auth, "_aws_tokens", {})
    monkeypatch.setenv(_vault_auth.AWS_AUTH_ROLE_ENV_VAR, "concourse-dbt-ci")
    return calls


def test_aws_auth_logs_in_once_per_process(aws_login: list[tuple[str, Any]]) -> None:
    """Concourse has no browser: with VAULT_AWS_AUTH_ROLE set, OIDC is never tried."""
    first = _vault_auth.load_vault_token("https://vault-ci.odl.mit.edu", "ci")
    second = _vault_auth.load_vault_token("https://vault-ci.odl.mit.edu", "ci", "admin")

    assert first == second == "s.ci"
    assert aws_login == [
        (
            "login",
            (
                "https://vault-ci.odl.mit.edu",
                ("AKIA", "secret", "session"),  # pragma: allowlist secret
                {"role": "concourse-dbt-ci", "use_token": False, "mount_point": "aws"},
            ),
        )
    ]


def test_aws_auth_logs_in_again_as_another_role(
    monkeypatch: pytest.MonkeyPatch, aws_login: list[tuple[str, Any]]
) -> None:
    _vault_auth.load_vault_token("https://vault-ci.odl.mit.edu", "ci")
    monkeypatch.setenv(_vault_auth.AWS_AUTH_ROLE_ENV_VAR, "concourse-other")
    _vault_auth.load_vault_token("https://vault-ci.odl.mit.edu", "ci")

    assert [call[1][2]["role"] for call in aws_login] == ["concourse-dbt-ci", "concourse-other"]


def test_revoke_aws_tokens_revokes_what_was_issued(aws_login: list[tuple[str, Any]]) -> None:
    """Revoking the token revokes the leases of the StarRocks users issued under it."""
    _vault_auth.load_vault_token("https://vault-ci.odl.mit.edu", "ci")
    _vault_auth.revoke_aws_tokens()
    _vault_auth.revoke_aws_tokens()

    assert aws_login[1:] == [("revoke", ("https://vault-ci.odl.mit.edu", "s.ci"))]


@pytest.fixture
def build_steps(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[tuple[str, Any]]:
    """Stand in for every step of `ci build` that reaches dbt, StarRocks or Vault."""
    steps: list[tuple[str, Any]] = []
    monkeypatch.setattr(ci, "_find_dbt_dir", lambda _: tmp_path)
    monkeypatch.setattr(ci, "get_repo_root", lambda _: tmp_path)
    monkeypatch.setattr(fixtures_command, "load", lambda **kwargs: steps.append(("load", kwargs)))

    def teardown(pr: int, dbt_dir: Path, **_: Any) -> bool:
        # The project the build used, not one rediscovered from the working directory.
        assert dbt_dir == tmp_path
        steps.append(("teardown", pr))
        return True

    monkeypatch.setattr(ci, "_teardown", teardown)
    monkeypatch.setattr(ci, "revoke_aws_tokens", lambda: steps.append(("revoke", None)))
    return steps


def _dbt_exits(code: int, steps: list[tuple[str, Any]]) -> Any:  # noqa: ANN401
    def run(subcommand: str, **kwargs: Any) -> None:
        steps.append(("dbt", (subcommand, kwargs)))
        raise SystemExit(code)

    return run


@pytest.mark.parametrize("dbt_code", [0, 2])
def test_build_tears_down_and_exits_with_dbt_s_code(
    monkeypatch: pytest.MonkeyPatch, build_steps: list[tuple[str, Any]], tmp_path: Path, dbt_code: int
) -> None:
    plan = CiPlan(changed=("stg_users",), build=("stg_users", "dim_user"))
    monkeypatch.setattr(ci, "_plan", lambda *_: plan)
    monkeypatch.setattr(starrocks, "run", _dbt_exits(dbt_code, build_steps))
    summary = tmp_path / "summary.md"

    with pytest.raises(SystemExit) as exited:
        ci.build(pr=1234, base_ref="abc123", summary_file=summary)

    assert exited.value.code == dbt_code
    assert [name for name, _ in build_steps] == ["load", "dbt", "teardown", "revoke"]
    assert build_steps[0][1]["env"] == "ci"
    subcommand, kwargs = build_steps[1][1]
    assert subcommand == "build"
    assert kwargs["target"] == "ci"
    assert kwargs["vars"] == "{schema_suffix: pr_1234}"
    assert kwargs["select"] == "stg_users dim_user"
    assert build_steps[2][1] == 1234
    first_line = summary.read_text().splitlines()[0]
    assert first_line.startswith("dbt build on `ol_data_lake_ci.ol_warehouse_ci_pr_1234_*` ")
    assert ("passed" in first_line) == (dbt_code == 0)


def test_build_with_nothing_buildable_touches_no_lake(
    monkeypatch: pytest.MonkeyPatch, build_steps: list[tuple[str, Any]], tmp_path: Path
) -> None:
    plan = CiPlan(changed=("stg_edxorg",), build=(), missing={"stg_edxorg": (EDXORG,)})
    monkeypatch.setattr(ci, "_plan", lambda *_: plan)
    summary = tmp_path / "summary.md"

    with pytest.raises(SystemExit) as exited:
        ci.build(pr=7, summary_file=summary)

    assert exited.value.code == 0
    assert build_steps == [("revoke", None)]
    assert summary.read_text().startswith("1 changed node(s); the build makes 0")


def test_build_revokes_its_token_when_aborted(
    monkeypatch: pytest.MonkeyPatch, build_steps: list[tuple[str, Any]], tmp_path: Path
) -> None:
    """Concourse aborts with SIGTERM: revoke the token, and leave the schemas to `ci teardown`."""
    monkeypatch.setattr(ci, "_plan", lambda *_: CiPlan(changed=("stg_users",), build=("stg_users",)))

    def aborted(subcommand: str, **_: Any) -> None:
        build_steps.append(("dbt", subcommand))
        os.kill(os.getpid(), signal.SIGTERM)

    monkeypatch.setattr(starrocks, "run", aborted)
    previous = signal.getsignal(signal.SIGTERM)
    try:
        with pytest.raises(SystemExit) as exited:
            ci.build(pr=7, summary_file=tmp_path / "summary.md")
    finally:
        signal.signal(signal.SIGTERM, previous)

    assert exited.value.code == 128 + signal.SIGTERM
    assert [name for name, _ in build_steps] == ["load", "dbt", "revoke"]
    assert "was aborted; run `ol-dbt ci teardown`" in (tmp_path / "summary.md").read_text()


def test_build_reports_a_token_it_could_not_revoke(
    monkeypatch: pytest.MonkeyPatch, build_steps: list[tuple[str, Any]], tmp_path: Path
) -> None:
    """A Vault outage at revocation keeps dbt's result in the summary, and fails a passing build."""
    monkeypatch.setattr(ci, "_plan", lambda *_: CiPlan(changed=("stg_users",), build=("stg_users",)))
    monkeypatch.setattr(starrocks, "run", _dbt_exits(0, build_steps))

    def unreachable() -> None:
        raise ConnectionError("vault-ci unreachable")

    monkeypatch.setattr(ci, "revoke_aws_tokens", unreachable)
    summary = tmp_path / "summary.md"

    with pytest.raises(SystemExit) as exited:
        ci.build(pr=7, summary_file=summary)

    assert exited.value.code == 1
    text = summary.read_text()
    assert text.startswith("dbt build on `ol_data_lake_ci.ol_warehouse_ci_pr_7_*` passed.")
    assert "The Vault token was not revoked" in text


def test_build_fails_when_the_schemas_are_left_behind(
    monkeypatch: pytest.MonkeyPatch, build_steps: list[tuple[str, Any]]
) -> None:
    monkeypatch.setattr(ci, "_plan", lambda *_: CiPlan(changed=("stg_users",), build=("stg_users",)))
    monkeypatch.setattr(starrocks, "run", _dbt_exits(0, build_steps))
    monkeypatch.setattr(ci, "_teardown", lambda *_, **__: False)

    with pytest.raises(SystemExit) as exited:
        ci.build(pr=7)

    assert exited.value.code == 1


def test_teardown_drops_only_the_pull_request_s_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    class _Connection:
        def cursor(self) -> str:
            return "cursor"

        def close(self) -> None:
            calls["closed"] = True

    monkeypatch.setattr(fixtures_command, "connect_ci_lake", lambda role, **kwargs: _Connection())

    def list_copy(cursor: str, lake: Any, prefix: str, layers: set[str]) -> dict[str, list[str]]:  # noqa: ANN401
        calls["list"] = (lake.catalog, lake.schema, prefix)
        return {"ol_warehouse_ci_pr_42_staging": ["stg_users"]}

    monkeypatch.setattr(starrocks, "list_copy", list_copy)
    monkeypatch.setattr(starrocks, "drop_copy", lambda cursor, lake, tables: calls.setdefault("drop", tables) or True)

    assert ci._teardown(42, ci._find_dbt_dir(None), port_forward=False, vault_oidc_role="developer")  # noqa: SLF001
    assert calls["list"] == ("ol_data_lake_ci", "ol_warehouse_ci", "pr_42")
    assert calls["drop"] == {"ol_warehouse_ci_pr_42_staging": ["stg_users"]}
    assert calls["closed"]

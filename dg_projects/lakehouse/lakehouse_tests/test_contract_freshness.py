"""Freshness policies bounded by data contract SLAs, else the layer default."""

from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from dagster import AssetKey, AssetsDefinition, FreshnessPolicy
from dagster_dbt import DagsterDbtTranslator, dbt_assets
from lakehouse.lib import contract_freshness
from lakehouse.lib.contract_freshness import (
    CONTRACTS_FALLBACK,
    contract_freshness_bounds,
    dbt_model_key_lookup,
    default_policy_keys,
    find_contracts_dir,
    with_freshness_policies,
)
from ol_dbt_cli.lib.data_contracts import load_contracts

DEFAULT = timedelta(hours=26)
DEFAULT_POLICY = FreshnessPolicy.time_window(fail_window=DEFAULT)
DIM_USER = AssetKey(["dimensional", "dim_user"])
DIM_COURSE = AssetKey(["dimensional", "dim_course"])
STG_USER = AssetKey(["staging", "stg_user"])
# _manifest's models have one-part keys.
DIM_USER_MODEL = AssetKey(["dim_user"])
DIM_COURSE_MODEL = AssetKey(["dim_course"])
STG_USER_MODEL = AssetKey(["stg_user"])


def _project() -> AssetsDefinition:
    @dbt_assets(manifest=_manifest(["dim_user", "dim_course", "stg_user"]))
    def project(): ...

    return project


def _policies(assets: AssetsDefinition) -> dict[AssetKey, FreshnessPolicy | None]:
    return {key: spec.freshness_policy for key, spec in assets.specs_by_key.items()}


def _write_contract(
    directory: Path, name: str, entity: dict[str, str], sla: Any
) -> None:
    contract: dict[str, Any] = {"name": name}
    if sla is not None:
        contract["sla"] = sla
    (directory / f"{name}.yaml").write_text(
        yaml.safe_dump({"entity": entity, "contract": contract})
    )


class TestWithFreshnessPolicies:
    def test_contract_bound_replaces_the_default(self) -> None:
        # A weekly contract would otherwise pass while a 26-hour default
        # reported the asset stale.
        mapped = with_freshness_policies(
            _project(),
            default_keys=[DIM_USER_MODEL, DIM_COURSE_MODEL],
            default_policy=DEFAULT_POLICY,
            contract_bounds={DIM_USER_MODEL: timedelta(weeks=1)},
        )

        assert _policies(mapped) == {
            DIM_USER_MODEL: FreshnessPolicy.time_window(fail_window=timedelta(weeks=1)),
            DIM_COURSE_MODEL: DEFAULT_POLICY,
            STG_USER_MODEL: None,
        }

    def test_contracted_asset_outside_the_default_groups_gets_a_policy(
        self,
    ) -> None:
        mapped = with_freshness_policies(
            _project(),
            default_keys=[DIM_COURSE_MODEL],
            default_policy=DEFAULT_POLICY,
            contract_bounds={STG_USER_MODEL: timedelta(days=7)},
        )

        assert _policies(mapped) == {
            DIM_USER_MODEL: None,
            DIM_COURSE_MODEL: DEFAULT_POLICY,
            STG_USER_MODEL: FreshnessPolicy.time_window(fail_window=timedelta(days=7)),
        }

    def test_keys_and_checks_are_kept(self) -> None:
        project = _project()

        mapped = with_freshness_policies(
            project,
            default_keys=[DIM_USER_MODEL],
            default_policy=DEFAULT_POLICY,
            contract_bounds={},
        )

        assert mapped.keys == project.keys
        assert set(mapped.check_keys) == set(project.check_keys)


class TestContractFreshnessBounds:
    def test_only_dbt_model_contracts_with_a_refresh_sla_count(
        self, tmp_path: Path
    ) -> None:
        daily = {"refreshFrequency": {"interval": 1, "unit": "day"}}
        _write_contract(
            tmp_path, "dim_user", {"type": "table", "dbt_model": "dim_user"}, daily
        )
        _write_contract(
            tmp_path, "dim_course", {"type": "table", "dbt_model": "dim_course"}, None
        )
        _write_contract(
            tmp_path, "raw", {"type": "table", "dbt_source": "raw.users_user"}, daily
        )
        _write_contract(
            tmp_path, "dataset", {"type": "table", "fqn": "svc.db.s.t"}, daily
        )
        keys = {"dim_user": DIM_USER, "dim_course": DIM_COURSE}

        bounds = contract_freshness_bounds(load_contracts(tmp_path), keys.get)

        assert bounds == {DIM_USER: timedelta(days=1)}

    def test_model_without_an_asset_warns_and_is_skipped(self, tmp_path: Path) -> None:
        _write_contract(
            tmp_path,
            "b2b",
            {"type": "table", "dbt_model": "starrocks_only"},
            {"refreshFrequency": {"interval": 1, "unit": "hour"}},
        )

        with pytest.warns(UserWarning, match="starrocks_only"):
            bounds = contract_freshness_bounds(
                load_contracts(tmp_path), lambda _name: None
            )

        assert bounds == {}


def _manifest_node(name: str) -> dict[str, Any]:
    return {
        "unique_id": f"model.pkg.{name}",
        "name": name,
        "resource_type": "model",
        "package_name": "pkg",
        "original_file_path": f"models/{name}.sql",
        "path": f"{name}.sql",
        "fqn": ["pkg", name],
        "schema": "s",
        "database": "db",
        "alias": name,
        "config": {"materialized": "table", "meta": {}, "tags": [], "enabled": True},
        "meta": {},
        "tags": [],
        "depends_on": {"nodes": [], "macros": []},
        "description": "",
        "columns": {},
        "checksum": {"name": "sha256", "checksum": "x"},
        "raw_code": "select 1",
    }


def _manifest(names: list[str]) -> dict[str, Any]:
    return {
        "metadata": {"project_name": "pkg"},
        "nodes": {f"model.pkg.{n}": _manifest_node(n) for n in names},
        "sources": {},
        "exposures": {},
        "metrics": {},
        "semantic_models": {},
        "saved_queries": {},
        "selectors": {},
        "unit_tests": {},
        "child_map": {f"model.pkg.{n}": [] for n in names},
        "parent_map": {f"model.pkg.{n}": [] for n in names},
        "group_map": {},
        "groups": {},
    }


def test_dbt_model_key_lookup_only_resolves_selected_models() -> None:
    @dbt_assets(manifest=_manifest(["dim_user", "stg_user"]), exclude="stg_user")
    def project(): ...

    lookup = dbt_model_key_lookup(project)

    assert lookup("dim_user") == AssetKey(["dim_user"])
    # In the manifest but selected out of this definition: no asset for a policy.
    assert lookup("stg_user") is None
    assert lookup("missing") is None


def test_contract_sla_becomes_the_models_policy(tmp_path: Path) -> None:
    project = _project()
    _write_contract(
        tmp_path,
        "dim_user",
        {"type": "table", "dbt_model": "dim_user"},
        {"refreshFrequency": {"interval": 1, "unit": "week"}},
    )
    bounds = contract_freshness_bounds(
        load_contracts(tmp_path), dbt_model_key_lookup(project)
    )

    mapped = with_freshness_policies(
        project,
        default_keys=project.keys,
        default_policy=DEFAULT_POLICY,
        contract_bounds=bounds,
    )

    assert _policies(mapped)[DIM_USER_MODEL] == FreshnessPolicy.time_window(
        fail_window=timedelta(weeks=1)
    )
    assert _policies(mapped)[DIM_COURSE_MODEL] == DEFAULT_POLICY


class TestContractsDir:
    def test_resolves_the_repo_contracts_from_the_source_tree(self) -> None:
        found = find_contracts_dir()
        assert (found / "dim_user.yaml").is_file()

    def test_repo_dim_user_keeps_the_26_hour_bound(self) -> None:
        dim_user = [
            c
            for c in load_contracts(find_contracts_dir())
            if c.body["name"] == "dim_user"
        ]
        bounds = contract_freshness_bounds(dim_user, {"dim_user": DIM_USER}.get)
        assert bounds == {DIM_USER: DEFAULT}

    def test_finds_contracts_two_levels_up_as_in_the_image(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        module = tmp_path / "app" / "lakehouse" / "lib" / "contract_freshness.py"
        module.parent.mkdir(parents=True)
        module.touch()
        expected = tmp_path / "app" / "contracts"
        expected.mkdir()
        monkeypatch.setattr(contract_freshness, "__file__", str(module))

        assert find_contracts_dir() == expected

    def _nowhere(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        module = tmp_path / "nowhere" / "contract_freshness.py"
        module.parent.mkdir(parents=True)
        module.touch()
        monkeypatch.setattr(contract_freshness, "__file__", str(module))

    def test_missing_contracts_in_dev_warns_and_returns_the_fallback(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        self._nowhere(tmp_path, monkeypatch)
        monkeypatch.setattr(contract_freshness, "DAGSTER_ENV", "dev")

        with pytest.warns(UserWarning, match="default freshness policy"):
            assert find_contracts_dir() == CONTRACTS_FALLBACK

    @pytest.mark.parametrize("environment", ["qa", "production"])
    def test_missing_contracts_outside_dev_raises(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, environment: str
    ) -> None:
        # A changed image layout must not quietly put every contracted model
        # back on the default bound.
        self._nowhere(tmp_path, monkeypatch)
        monkeypatch.setattr(contract_freshness, "DAGSTER_ENV", environment)

        with pytest.raises(FileNotFoundError, match="default freshness policy"):
            find_contracts_dir()


class _LayerTranslator(DagsterDbtTranslator):
    """Key nodes by (schema, name), as the lakehouse keys dbt models by layer."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        return AssetKey([dbt_resource_props["schema"], dbt_resource_props["name"]])


def _lineage_manifest(
    nodes: dict[str, tuple[str, str, list[str], dict[str, Any]]],
) -> dict[str, Any]:
    """Build a manifest from unique_id -> (schema, resource type, parents, meta)."""
    parent_map: dict[str, list[str]] = {
        "source.pkg.raw.users": [],
        **{unique_id: parents for unique_id, (_, _, parents, _) in nodes.items()},
    }
    return {
        "nodes": {
            unique_id: {
                "unique_id": unique_id,
                "name": unique_id.split(".")[-1],
                "schema": schema,
                "resource_type": resource_type,
                "config": {"meta": meta},
            }
            for unique_id, (schema, resource_type, _, meta) in nodes.items()
        },
        "parent_map": parent_map,
    }


def _default_policy_keys(manifest: dict[str, Any]) -> list[AssetKey]:
    translator = _LayerTranslator()
    keys = [translator.get_asset_key(node) for node in manifest["nodes"].values()]
    return default_policy_keys(
        keys, manifest, translator, groups={"dimensional", "reporting"}
    )


class TestDefaultPolicyKeys:
    def test_only_tables_loaded_from_a_source_get_the_default(self) -> None:
        manifest = _lineage_manifest(
            {
                "seed.pkg.platforms": ("seeds", "seed", [], {}),
                "model.pkg.stg_users": (
                    "staging",
                    "model",
                    ["source.pkg.raw.users"],
                    {},
                ),
                # A source two hops up still counts.
                "model.pkg.dim_user": (
                    "dimensional",
                    "model",
                    ["model.pkg.stg_users"],
                    {},
                ),
                "snapshot.pkg.snapshot_dim_user": (
                    "dimensional",
                    "snapshot",
                    ["model.pkg.dim_user"],
                    {},
                ),
                # Constant SQL and seed-only models: nothing upstream ever changes.
                "model.pkg.dim_date": ("dimensional", "model", [], {}),
                "model.pkg.dim_platform": (
                    "dimensional",
                    "model",
                    ["seed.pkg.platforms"],
                    {},
                ),
                "model.pkg.platform_report": (
                    "reporting",
                    "model",
                    ["model.pkg.dim_platform"],
                    {},
                ),
            }
        )

        assert _default_policy_keys(manifest) == [
            AssetKey(["dimensional", "dim_user"]),
            AssetKey(["dimensional", "snapshot_dim_user"]),
        ]

    def test_meta_opt_out_drops_a_model_with_a_source(self) -> None:
        manifest = _lineage_manifest(
            {
                "model.pkg.dim_concept": (
                    "dimensional",
                    "model",
                    ["source.pkg.raw.users"],
                    {"freshness_policy": False},
                ),
                "model.pkg.dim_user": (
                    "dimensional",
                    "model",
                    ["source.pkg.raw.users"],
                    {"freshness_policy": True},
                ),
            }
        )

        assert _default_policy_keys(manifest) == [AssetKey(["dimensional", "dim_user"])]

    def test_a_quoted_opt_out_is_refused(self) -> None:
        # "false" is truthy; ignoring it would leave the policy on without a word.
        manifest = _lineage_manifest(
            {
                "model.pkg.dim_concept": (
                    "dimensional",
                    "model",
                    ["source.pkg.raw.users"],
                    {"freshness_policy": "false"},
                ),
            }
        )

        with pytest.raises(ValueError, match=r"dimensional/dim_concept"):
            _default_policy_keys(manifest)

"""Tests for the per-model QA branch contract (RFC 12711 steps 4 and 5)."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.schema import Schema
from pyiceberg.typedef import Record
from pyiceberg.types import BinaryType, ListType, LongType, NestedField, StringType

from ol_dbt_cli.commands.validate import _check_qa_branch_contract, _update_qa_baseline
from ol_dbt_cli.lib import qa_observation
from ol_dbt_cli.lib.dimensional_layering import load_baseline
from ol_dbt_cli.lib.inventory import Unit
from ol_dbt_cli.lib.manifest import ManifestModel, ManifestRegistry, registry_from_manifest
from ol_dbt_cli.lib.qa_contract import (
    QA_SCHEDULED_TAG,
    check_qa_contracts,
    check_qa_gaps,
    check_qa_scheduled,
    qa_gaps,
    render_qa_baseline,
    upstream_units,
)
from ol_dbt_cli.lib.qa_observation import (
    OBSERVATION_FILENAME,
    Observation,
    TableState,
    UncountedTableError,
    _count_column,
    _current_snapshot,
    _live_rows,
    _scan_row_count,
    _SnapshotSummary,
    load_observation,
    observation_drift,
    observe_glue,
    observed_tables,
    render_observation,
    uncounted_tables,
)
from ol_dbt_cli.lib.validation import Severity, ValidationReport


def _unit(deployment: str, layer: str, scope: str, *tables: str, qa: str | None = None) -> Unit:
    data: dict[str, Any] = {
        "deployment": deployment,
        "layer": layer,
        "scope": scope,
        "strategies": {"qa": qa or ("ingest" if scope == "scoped" else "mirror")},
        "tables": [{"raw_table": t} for t in tables],
    }
    if data["strategies"]["qa"] == "mirror":
        data["mirror_max_age_days"] = 90
    return Unit(path=Path(f"{deployment}__{layer}.yml"), data=data)


UNITS = [
    _unit("mitxonline", "app_postgres", "scoped", "raw__mitxonline__app__postgres__users_user"),
    _unit("xpro", "app_postgres", "scoped", "raw__xpro__app__postgres__auth_user"),
    _unit("emeritus", "bigquery", "singleton", "raw__emeritus__bigquery__api_enrollments"),
    _unit("mitlearn", "app_postgres", "scoped", "raw__mitlearn__app__postgres__users_user"),
]


def _source(name: str, identifier: str = "") -> ManifestModel:
    return ManifestModel(
        unique_id=f"source.pkg.raw.{name}",
        name=name,
        resource_type="source",
        original_file_path="models/staging/_sources.yml",
        schema="",
        database="",
        identifier=identifier or name,
    )


def _model(
    name: str,
    path: str,
    depends_on: list[str],
    meta: dict[str, Any] | None = None,
    tags: list[str] | None = None,
) -> ManifestModel:
    return ManifestModel(
        unique_id=f"model.pkg.{name}",
        name=name,
        resource_type="model",
        original_file_path=path,
        schema="",
        database="",
        depends_on=depends_on,
        meta=meta or {},
        tags=tags or [],
    )


def _registry(*nodes: ManifestModel) -> ManifestRegistry:
    registry = ManifestRegistry()
    registry.nodes = {n.unique_id: n for n in nodes}
    return registry


def _dag(dim_user_meta: dict[str, Any] | None) -> ManifestRegistry:
    """dim_user unions two scoped app databases and a singleton, via staging."""
    return _registry(
        _source("raw__mitxonline__app__postgres__users_user"),
        _source("raw__xpro__app__postgres__auth_user"),
        _source("emeritus_enrollments", identifier="raw__emeritus__bigquery__api_enrollments"),
        _source("raw__bootcamps__app__postgres__auth_user"),
        _model("stg_mitxonline", "models/staging/a.sql", ["source.pkg.raw.raw__mitxonline__app__postgres__users_user"]),
        _model("stg_xpro", "models/staging/b.sql", ["source.pkg.raw.raw__xpro__app__postgres__auth_user"]),
        _model("stg_emeritus", "models/staging/c.sql", ["source.pkg.raw.emeritus_enrollments"]),
        _model("stg_bootcamps", "models/staging/d.sql", ["source.pkg.raw.raw__bootcamps__app__postgres__auth_user"]),
        _model(
            "dim_user",
            "models/dimensional/dim_user.sql",
            ["model.pkg.stg_mitxonline", "model.pkg.stg_xpro", "model.pkg.stg_emeritus", "model.pkg.stg_bootcamps"],
            dim_user_meta,
        ),
        _model("marts_user", "models/marts/marts_user.sql", ["model.pkg.dim_user"]),
    )


def _findings(registry: ManifestRegistry) -> list[tuple[str, str]]:
    report = ValidationReport()
    check_qa_contracts(registry, UNITS, report)
    assert all(issue.severity == Severity.ERROR for issue in report.issues)
    return [(issue.model, issue.message) for issue in report.issues]


class TestUpstreamUnits:
    def test_transitive_through_models_by_identifier(self) -> None:
        lineage = upstream_units(_dag(None), UNITS)
        assert lineage["marts_user"] == {"mitxonline/app_postgres", "xpro/app_postgres", "emeritus/bigquery"}

    def test_source_no_unit_declares_contributes_nothing(self) -> None:
        assert upstream_units(_dag(None), UNITS)["stg_bootcamps"] == set()


class TestCheckQaContracts:
    def test_undeclared_union_models_are_errors(self) -> None:
        findings = _findings(_dag(None))
        assert [model for model, _ in findings] == ["dim_user", "marts_user"]

    def test_suggestion_names_only_scoped_units(self) -> None:
        report = ValidationReport()
        check_qa_contracts(_dag(None), UNITS, report)
        assert "qa_branches: [mitxonline/app_postgres, xpro/app_postgres]" in report.issues[0].detail

    def test_staging_is_never_a_union(self) -> None:
        registry = _registry(
            _source("raw__mitxonline__app__postgres__users_user"),
            _source("raw__xpro__app__postgres__auth_user"),
            _model(
                "stg_both",
                "models/staging/both.sql",
                [
                    "source.pkg.raw.raw__mitxonline__app__postgres__users_user",
                    "source.pkg.raw.raw__xpro__app__postgres__auth_user",
                ],
            ),
        )
        assert _findings(registry) == []

    def test_declared_subset_passes(self) -> None:
        registry = _dag({"qa_branches": ["mitxonline/app_postgres"]})
        assert [model for model, _ in _findings(registry)] == ["marts_user"]

    def test_not_buildable_passes(self) -> None:
        registry = _dag({"qa_buildable": False})
        assert [model for model, _ in _findings(registry)] == ["marts_user"]

    def test_both_declarations_contradict(self) -> None:
        registry = _dag({"qa_buildable": False, "qa_branches": ["mitxonline/app_postgres"]})
        assert ("dim_user", "declares both qa_buildable: false and qa_branches") in _findings(registry)

    def test_empty_branches_beside_not_buildable_is_reported_once(self) -> None:
        registry = _dag({"qa_buildable": False, "qa_branches": []})
        assert [found for model, found in _findings(registry) if model == "dim_user"] == [
            "qa_branches is empty; a model with no QA branches declares `qa_buildable: false`"
        ]

    def test_branch_not_upstream(self) -> None:
        registry = _dag({"qa_branches": ["mitxonline/app_postgres", "mitlearn/app_postgres"]})
        assert (
            "dim_user",
            "qa_branches names mitlearn/app_postgres, which is not upstream of this model",
        ) in _findings(registry)

    def test_branch_not_in_inventory(self) -> None:
        registry = _dag({"qa_branches": ["mitxonline/app_postgres", "bootcamps/app_postgres"]})
        assert (
            "dim_user",
            "qa_branches names bootcamps/app_postgres, which is not an inventory unit",
        ) in _findings(registry)

    def test_branch_whose_unit_qa_omits_is_an_error(self) -> None:
        units = [
            _unit("mitxonline", "app_postgres", "scoped", "raw__mitxonline__app__postgres__users_user"),
            _unit("xpro", "app_postgres", "scoped", "raw__xpro__app__postgres__auth_user", qa="omit"),
        ]
        report = ValidationReport()
        check_qa_contracts(_dag({"qa_branches": ["mitxonline/app_postgres", "xpro/app_postgres"]}), units, report)
        dim_user = [i for i in report.issues if i.model == "dim_user"]
        assert [(i.severity, i.message) for i in dim_user] == [
            (Severity.ERROR, "qa_branches names xpro/app_postgres, whose strategies.qa is omit")
        ]

    def test_declared_mirror_branch_passes(self) -> None:
        registry = _dag({"qa_branches": ["mitxonline/app_postgres", "emeritus/bigquery"]})
        assert [model for model, _ in _findings(registry)] == ["marts_user"]

    def test_declaration_on_a_non_union_model_is_still_checked(self) -> None:
        registry = _dag(None)
        registry.nodes["model.pkg.stg_xpro"].meta = {"qa_branches": ["mitxonline/app_postgres"]}
        assert (
            "stg_xpro",
            "qa_branches names mitxonline/app_postgres, which is not upstream of this model",
        ) in _findings(registry)

    def test_explicit_null_is_not_an_absent_key(self) -> None:
        # dbt keeps `qa_branches:` with nothing under it in config.meta as None,
        # so on a model that unions nothing there is no missing-declaration
        # finding to catch it.
        registry = _dag(None)
        registry.nodes["model.pkg.stg_xpro"].meta = {"qa_branches": None, "qa_buildable": None}
        findings = _findings(registry)
        assert ("stg_xpro", "qa_branches must be a list of `deployment/layer` strings") in findings
        assert (
            "stg_xpro",
            "qa_buildable only takes `false`; a buildable model says so by declaring qa_branches",
        ) in findings

    @pytest.mark.parametrize(
        ("meta", "message"),
        [
            ({"qa_branches": "mitxonline/app_postgres"}, "qa_branches must be a list of `deployment/layer` strings"),
            ({"qa_branches": None}, "qa_branches must be a list of `deployment/layer` strings"),
            (
                {"qa_buildable": None},
                "qa_buildable only takes `false`; a buildable model says so by declaring qa_branches",
            ),
            (
                {"qa_branches": []},
                "qa_branches is empty; a model with no QA branches declares `qa_buildable: false`",
            ),
            (
                {"qa_branches": ["mitxonline"]},
                "qa_branches entry 'mitxonline' is not a `deployment/layer` unit key",
            ),
            (
                {"qa_branches": ["xpro/app_postgres", "xpro/app_postgres"]},
                "qa_branches lists a branch more than once",
            ),
            (
                {"qa_buildable": True},
                "qa_buildable only takes `false`; a buildable model says so by declaring qa_branches",
            ),
        ],
    )
    def test_malformed(self, meta: dict[str, Any], message: str) -> None:
        dim_user = [found for model, found in _findings(_dag(meta)) if model == "dim_user"]
        assert message in dim_user
        # A malformed declaration is still a declaration; reporting it as missing
        # too would send the author looking for a key they already wrote.
        assert not any("declares no QA contract" in found for found in dim_user)


def test_manifest_reads_tags() -> None:
    registry = registry_from_manifest(
        {
            "nodes": {
                "model.pkg.int_x": {
                    "unique_id": "model.pkg.int_x",
                    "name": "int_x",
                    "resource_type": "model",
                    "tags": [QA_SCHEDULED_TAG],
                }
            },
            "sources": {},
        }
    )
    assert registry.nodes["model.pkg.int_x"].tags == [QA_SCHEDULED_TAG]


def test_manifest_reads_identifier_and_config_meta() -> None:
    registry = registry_from_manifest(
        {
            "nodes": {
                "model.pkg.dim_user": {
                    "unique_id": "model.pkg.dim_user",
                    "name": "dim_user",
                    "resource_type": "model",
                    "config": {"meta": {"qa_buildable": False}},
                }
            },
            "sources": {
                "source.pkg.raw.users": {
                    "unique_id": "source.pkg.raw.users",
                    "name": "users",
                    "source_name": "raw",
                    "resource_type": "source",
                    "identifier": "raw__mitxonline__app__postgres__users_user",
                }
            },
        }
    )
    assert registry.nodes["model.pkg.dim_user"].meta == {"qa_buildable": False}
    assert registry.nodes["source.pkg.raw.users"].identifier == "raw__mitxonline__app__postgres__users_user"


class TestValidateWiring:
    def test_missing_manifest_warns(self, tmp_path: Path) -> None:
        report = ValidationReport()
        _check_qa_branch_contract(None, tmp_path, report)
        assert [(i.severity, i.message) for i in report.issues] == [
            (Severity.WARNING, "Skipped: QA branch contracts need manifest lineage")
        ]

    def test_missing_inventory_warns_instead_of_passing(self, tmp_path: Path) -> None:
        report = ValidationReport()
        _check_qa_branch_contract(_dag(None), tmp_path / "ingestion" / "inventory", report)
        assert len(report.issues) == 1
        assert report.issues[0].severity == Severity.WARNING
        assert report.issues[0].message.startswith("Skipped: no ingestion inventory units found under")


OBSERVED_AT = datetime(2026, 9, 18, tzinfo=UTC)
HAS_ROWS = TableState(present=True, iceberg=True, rows=10, snapshot_at=OBSERVED_AT - timedelta(days=1))
DECLARED = {"qa_branches": ["mitxonline/app_postgres", "xpro/app_postgres", "emeritus/bigquery"]}


def _observation(**tables: TableState) -> Observation:
    base = {
        "raw__mitxonline__app__postgres__users_user": HAS_ROWS,
        "raw__xpro__app__postgres__auth_user": HAS_ROWS,
        "raw__emeritus__bigquery__api_enrollments": HAS_ROWS,
    }
    return Observation(glue_database="ol_warehouse_qa_raw", observed_at=OBSERVED_AT, tables=base | tables)


def _gap_report(
    observation: Observation, baseline: set[str] | None = None, now: datetime = OBSERVED_AT
) -> list[tuple[Severity, str, str]]:
    report = ValidationReport()
    check_qa_gaps(_dag(DECLARED), UNITS, observation, baseline or set(), now, report)
    return [(i.severity, i.model, i.message) for i in report.issues]


def _inventory(tmp_path: Path, qa: str) -> Path:
    inventory = tmp_path / "inventory"
    (inventory / "units").mkdir(parents=True)
    (inventory / "units" / "xpro__app_postgres.yml").write_text(
        f"deployment: xpro\nlayer: app_postgres\nscope: scoped\nstrategies: {{qa: {qa}}}\n"
        "tables: [{raw_table: raw__xpro__app__postgres__auth_user}]\n"
    )
    return inventory


XPRO_ABSENT = {"raw__xpro__app__postgres__auth_user": TableState(present=False)}
XPRO_SHELL = {"raw__xpro__app__postgres__auth_user": TableState(present=True, iceberg=True)}
XPRO_PARTIAL = DECLARED | {"qa_partial_tables": ["raw__xpro__app__postgres__auth_user"]}
XPRO_GAP = "xpro/app_postgres raw__xpro__app__postgres__auth_user: empty"
XPRO_TABLES = ("raw__xpro__app__postgres__auth_user", "raw__xpro__app__postgres__ecommerce_order")


def _scheduled(
    meta: dict[str, Any] | None, observation: Observation | None, registry: ManifestRegistry | None = None
) -> list[tuple[str, str]]:
    """Run check_qa_scheduled with dim_user tagged qa_scheduled and declaring *meta*."""
    registry = registry or _dag(meta)
    registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
    report = ValidationReport()
    check_qa_scheduled(registry, UNITS, observation, report)
    assert all(issue.severity == Severity.ERROR for issue in report.issues)
    return [(issue.model, issue.message) for issue in report.issues]


class TestQaScheduled:
    def test_tagged_union_without_branches_is_an_error(self) -> None:
        # qa_buildable: false says the model has no QA form; scheduling it in QA contradicts that.
        assert _scheduled({"qa_buildable": False}, _observation()) == [
            (
                "dim_user",
                f"is tagged {QA_SCHEDULED_TAG} but reads emeritus/bigquery, mitxonline/app_postgres, "
                "xpro/app_postgres outside its qa_branches",
            )
        ]

    def test_singleton_left_out_by_the_step_4_convention_is_an_error(self) -> None:
        # Only a declared branch is compared with the observation, so an
        # undeclared mirror could be empty or stale without anything saying so.
        meta = {"qa_branches": ["mitxonline/app_postgres", "xpro/app_postgres"]}
        assert _scheduled(meta, _observation()) == [
            ("dim_user", f"is tagged {QA_SCHEDULED_TAG} but reads emeritus/bigquery outside its qa_branches")
        ]

    def test_tagged_union_qa_holds_passes(self) -> None:
        assert _scheduled(DECLARED, _observation()) == []

    def test_untagged_union_is_not_checked(self) -> None:
        report = ValidationReport()
        check_qa_scheduled(_dag(None), UNITS, None, report)
        assert report.issues == []

    @pytest.mark.parametrize(
        ("tables", "detail"),
        [
            (XPRO_ABSENT, "xpro/app_postgres raw__xpro__app__postgres__auth_user (absent from QA raw)"),
            (
                {
                    "raw__emeritus__bigquery__api_enrollments": TableState(
                        present=True, iceberg=True, rows=5, snapshot_at=OBSERVED_AT - timedelta(days=91)
                    )
                },
                "emeritus/bigquery raw__emeritus__bigquery__api_enrollments (copied ",
            ),
        ],
    )
    def test_gap_errors(self, tables: dict[str, TableState], detail: str) -> None:
        registry = _dag(DECLARED)
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        report = ValidationReport()
        check_qa_scheduled(registry, UNITS, _observation(**tables), report)
        assert [(i.model, i.message) for i in report.issues] == [
            ("dim_user", f"is tagged {QA_SCHEDULED_TAG} but reads 1 table(s) QA does not hold or could not count")
        ]
        assert report.issues[0].detail.startswith(detail)

    @pytest.mark.parametrize(
        "state",
        [
            TableState(present=True, iceberg=True),
            TableState(present=True, iceberg=True, rows=0, snapshot_at=OBSERVED_AT),
            TableState(present=True, iceberg=True, error="has equality deletes"),
        ],
    )
    def test_declared_partial_table_passes(self, state: TableState) -> None:
        assert _scheduled(XPRO_PARTIAL, _observation(raw__xpro__app__postgres__auth_user=state)) == []

    @pytest.mark.parametrize(
        ("state", "reason"),
        [
            (TableState(present=False), "absent from QA raw"),
            (TableState(present=True), "not Iceberg (legacy JSON destination)"),
            (None, "not in the QA observation"),
        ],
    )
    def test_partial_table_still_needs_its_relation(self, state: TableState | None, reason: str) -> None:
        # The model selects from the table, so only an empty one builds; a missing relation fails the build.
        observation = _observation()
        if state is None:
            del observation.tables["raw__xpro__app__postgres__auth_user"]
        else:
            observation.tables["raw__xpro__app__postgres__auth_user"] = state
        report = ValidationReport()
        registry = _dag(XPRO_PARTIAL)
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        check_qa_scheduled(registry, UNITS, observation, report)
        assert [(i.model, i.message) for i in report.issues] == [
            ("dim_user", f"is tagged {QA_SCHEDULED_TAG} but reads 1 table(s) QA does not hold or could not count")
        ]
        assert report.issues[0].detail.startswith(f"xpro/app_postgres raw__xpro__app__postgres__auth_user ({reason}")

    def test_partial_mirror_table_past_its_age_is_an_error(self) -> None:
        stale = TableState(present=True, iceberg=True, rows=5, snapshot_at=OBSERVED_AT - timedelta(days=91))
        meta = DECLARED | {"qa_partial_tables": ["raw__emeritus__bigquery__api_enrollments"]}
        assert _scheduled(meta, _observation(raw__emeritus__bigquery__api_enrollments=stale)) == [
            ("dim_user", f"is tagged {QA_SCHEDULED_TAG} but reads 1 table(s) QA does not hold or could not count")
        ]

    def test_partial_uncounted_mirror_past_its_age_is_an_error(self) -> None:
        # The waiver covers the uncounted gap only; the expired copy still fails.
        state = TableState(
            present=True, iceberg=True, snapshot_at=OBSERVED_AT - timedelta(days=91), error="has equality deletes"
        )
        meta = DECLARED | {"qa_partial_tables": ["raw__emeritus__bigquery__api_enrollments"]}
        report = ValidationReport()
        registry = _dag(meta)
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        check_qa_scheduled(registry, UNITS, _observation(raw__emeritus__bigquery__api_enrollments=state), report)
        assert [(i.model, i.message) for i in report.issues] == [
            ("dim_user", f"is tagged {QA_SCHEDULED_TAG} but reads 1 table(s) QA does not hold or could not count")
        ]
        assert "past mirror_max_age_days" in report.issues[0].detail

    def test_partial_table_does_not_excuse_another_of_its_branch(self) -> None:
        # The reason a lapse is harmless is specific to how the model reads that
        # table, so an ancestor newly reading another empty table of the branch fails.
        units = [*UNITS[:1], _unit("xpro", "app_postgres", "scoped", *XPRO_TABLES), *UNITS[2:]]
        registry = _dag(XPRO_PARTIAL)
        registry.nodes["source.pkg.raw.raw__xpro__app__postgres__ecommerce_order"] = _source(
            "raw__xpro__app__postgres__ecommerce_order"
        )
        registry.nodes["model.pkg.stg_xpro"].depends_on.append(
            "source.pkg.raw.raw__xpro__app__postgres__ecommerce_order"
        )
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        report = ValidationReport()
        observation = _observation(
            **XPRO_SHELL, raw__xpro__app__postgres__ecommerce_order=TableState(present=True, iceberg=True)
        )
        check_qa_scheduled(registry, units, observation, report)
        assert [(i.message, i.detail.split(".")[0]) for i in report.issues] == [
            (
                f"is tagged {QA_SCHEDULED_TAG} but reads 1 table(s) QA does not hold or could not count",
                "xpro/app_postgres raw__xpro__app__postgres__ecommerce_order (no current snapshot)",
            )
        ]

    def test_partial_table_qa_holds_again_is_an_error(self) -> None:
        # The ratchet: left in place, the entry would let the next lapse of the table build partial.
        assert _scheduled(XPRO_PARTIAL, _observation()) == [
            ("dim_user", "qa_partial_tables names raw__xpro__app__postgres__auth_user, which QA now holds")
        ]

    @pytest.mark.parametrize(
        "observation",
        [
            None,
            Observation(glue_database="ol_warehouse_production_raw", observed_at=OBSERVED_AT, tables={}),
        ],
    )
    def test_no_usable_observation_is_an_error(self, observation: Observation | None) -> None:
        assert _scheduled(DECLARED, observation) == [
            (
                "dim_user",
                f"is tagged {QA_SCHEDULED_TAG} and reads 3 unit(s), but no QA observation shows them held",
            )
        ]

    def test_tagged_single_unit_model_passes_without_an_observation(self) -> None:
        registry = _registry(
            _source("raw__mitxonline__app__postgres__users_user"),
            _model(
                "stg_mitxonline", "models/staging/a.sql", ["source.pkg.raw.raw__mitxonline__app__postgres__users_user"]
            ),
            _model(
                "int_mitxonline",
                "models/intermediate/a.sql",
                ["model.pkg.stg_mitxonline"],
                tags=[QA_SCHEDULED_TAG],
            ),
        )
        assert _findings(registry) == []
        report = ValidationReport()
        check_qa_scheduled(registry, UNITS, None, report)
        assert report.issues == []

    def test_tagged_single_unit_model_declaring_partial_tables_is_checked(self) -> None:
        # check_qa_contracts accepts the key on any tagged model, so its ratchet has to reach this one too.
        registry = _registry(
            _source("raw__mitxonline__app__postgres__users_user"),
            _model(
                "stg_mitxonline", "models/staging/a.sql", ["source.pkg.raw.raw__mitxonline__app__postgres__users_user"]
            ),
            _model(
                "int_mitxonline",
                "models/intermediate/a.sql",
                ["model.pkg.stg_mitxonline"],
                tags=[QA_SCHEDULED_TAG],
                meta={
                    "qa_branches": ["mitxonline/app_postgres"],
                    "qa_partial_tables": ["raw__mitxonline__app__postgres__users_user"],
                },
            ),
        )
        assert _findings(registry) == []
        report = ValidationReport()
        check_qa_scheduled(registry, UNITS, _observation(), report)
        assert [(i.model, i.message) for i in report.issues] == [
            ("int_mitxonline", "qa_partial_tables names raw__mitxonline__app__postgres__users_user, which QA now holds")
        ]

    def test_partial_tables_on_an_untagged_model_is_an_error(self) -> None:
        registry = _dag(DECLARED | {"qa_partial_tables": ["raw__xpro__app__postgres__auth_user"]})
        assert ("dim_user", f"declares qa_partial_tables but is not tagged {QA_SCHEDULED_TAG}") in _findings(registry)

    @pytest.mark.parametrize(
        ("meta", "message"),
        [
            (
                {"qa_branches": ["mitxonline/app_postgres"]},
                "qa_partial_tables names raw__xpro__app__postgres__auth_user, whose branch xpro/app_postgres "
                "qa_branches does not",
            ),
            (
                DECLARED,
                "qa_partial_tables names raw__bootcamps__app__postgres__auth_user, which is not an inventory "
                "table upstream of this model",
            ),
        ],
    )
    def test_partial_table_must_be_read_from_a_declared_branch(self, meta: dict[str, Any], message: str) -> None:
        table = message.split()[2].rstrip(",")
        registry = _dag(meta | {"qa_partial_tables": [table]})
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        assert ("dim_user", message) in _findings(registry)

    @pytest.mark.parametrize(
        ("partial", "message"),
        [
            ([], "qa_partial_tables must be a non-empty list of raw table names"),
            ("raw__xpro__app__postgres__auth_user", "qa_partial_tables must be a non-empty list of raw table names"),
            (
                ["raw__xpro__app__postgres__auth_user", "raw__xpro__app__postgres__auth_user"],
                "qa_partial_tables lists a table more than once",
            ),
        ],
    )
    def test_malformed_partial_tables(self, partial: Any, message: str) -> None:
        registry = _dag(DECLARED | {"qa_partial_tables": partial})
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        assert ("dim_user", message) in _findings(registry)
        # Reported once, by check_qa_contracts; the scheduled check skips a contract that does not parse.
        assert _scheduled(None, _observation(), registry) == []


class TestQaGaps:
    @pytest.mark.parametrize(
        ("state", "reason"),
        [
            (TableState(present=False), "absent from QA raw"),
            (TableState(present=True), "not Iceberg (legacy JSON destination)"),
            (TableState(present=True, iceberg=True), "no current snapshot"),
            (TableState(present=True, iceberg=True, rows=0, snapshot_at=OBSERVED_AT), "no rows"),
        ],
    )
    def test_empty_conditions(self, state: TableState, reason: str) -> None:
        gaps = qa_gaps(_dag(DECLARED), UNITS, _observation(raw__xpro__app__postgres__auth_user=state))
        assert [(g.key, g.reason, g.models) for g in gaps] == [(XPRO_GAP, reason, ("dim_user",))]

    def test_uncounted_table_is_its_own_gap(self) -> None:
        error = "snapshot 1 of s3://lake/raw/t has equality deletes, so its row count cannot be read"
        state = TableState(present=True, iceberg=True, error=error)
        gaps = qa_gaps(_dag(DECLARED), UNITS, _observation(raw__xpro__app__postgres__auth_user=state))
        assert [(g.key, g.reason) for g in gaps] == [
            ("xpro/app_postgres raw__xpro__app__postgres__auth_user: uncounted", error)
        ]

    def test_uncounted_mirror_past_its_age_is_also_stale(self) -> None:
        state = TableState(
            present=True, iceberg=True, snapshot_at=OBSERVED_AT - timedelta(days=91), error="has equality deletes"
        )
        gaps = qa_gaps(_dag(DECLARED), UNITS, _observation(raw__emeritus__bigquery__api_enrollments=state))
        assert [g.key for g in gaps] == [
            "emeritus/bigquery raw__emeritus__bigquery__api_enrollments: uncounted",
            "emeritus/bigquery raw__emeritus__bigquery__api_enrollments: stale",
        ]

    def test_stale_mirror(self) -> None:
        old = TableState(present=True, iceberg=True, rows=5, snapshot_at=OBSERVED_AT - timedelta(days=91))
        gaps = qa_gaps(_dag(DECLARED), UNITS, _observation(raw__emeritus__bigquery__api_enrollments=old))
        assert [g.key for g in gaps] == ["emeritus/bigquery raw__emeritus__bigquery__api_enrollments: stale"]

    def test_old_ingested_table_is_not_stale(self) -> None:
        # mirror_max_age_days bounds a copy of production; an ingested branch has no such bound.
        old = TableState(present=True, iceberg=True, rows=5, snapshot_at=OBSERVED_AT - timedelta(days=400))
        gaps = qa_gaps(_dag(DECLARED), UNITS, _observation(raw__xpro__app__postgres__auth_user=old))
        assert gaps == []

    def test_undeclared_branch_is_not_checked(self) -> None:
        registry = _dag({"qa_branches": ["mitxonline/app_postgres"]})
        assert qa_gaps(registry, UNITS, _observation(**XPRO_ABSENT)) == []

    def test_omitted_branch_is_left_to_the_inventory_half(self) -> None:
        units = [UNITS[0], _unit("xpro", "app_postgres", "scoped", "raw__xpro__app__postgres__auth_user", qa="omit")]
        assert qa_gaps(_dag(DECLARED), units, _observation(**XPRO_ABSENT)) == []

    def test_unobserved_table_is_a_gap(self) -> None:
        # A branch declared or ingested after the observation was taken must not pass on a warning.
        observation = _observation()
        del observation.tables["raw__xpro__app__postgres__auth_user"]
        assert _gap_report(observation) == [
            (Severity.ERROR, "xpro/app_postgres", "1 table(s) that declaring models read are unobserved in QA")
        ]
        baseline = {"xpro/app_postgres raw__xpro__app__postgres__auth_user: unobserved"}
        assert [severity for severity, _, _ in _gap_report(observation, baseline)] == [Severity.INFO]

    def test_observation_of_another_database_errors(self) -> None:
        observation = Observation(
            glue_database="ol_warehouse_production_raw", observed_at=OBSERVED_AT, tables=_observation().tables
        )
        expected = [
            (
                Severity.ERROR,
                "(qa observation)",
                "The QA observation was taken from ol_warehouse_production_raw, not ol_warehouse_qa_raw",
            )
        ]
        assert _gap_report(observation) == expected
        # Stops there: production holding the table must not read as a resolved QA gap.
        assert _gap_report(observation, {XPRO_GAP}) == expected

    def test_new_gap_errors_per_branch(self) -> None:
        assert _gap_report(_observation(**XPRO_ABSENT)) == [
            (Severity.ERROR, "xpro/app_postgres", "1 table(s) that declaring models read are empty in QA")
        ]

    def test_baselined_gap_is_info(self) -> None:
        assert _gap_report(_observation(**XPRO_ABSENT), {XPRO_GAP}) == [
            (Severity.INFO, "(qa baseline)", "1 known QA gap(s) tolerated by baseline")
        ]

    def test_resolved_baseline_entry_errors(self) -> None:
        assert _gap_report(_observation(), {XPRO_GAP}) == [
            (Severity.ERROR, "(qa baseline)", f"Resolved baseline entry: {XPRO_GAP}")
        ]

    def test_old_observation_warns(self) -> None:
        assert _gap_report(_observation(), now=OBSERVED_AT + timedelta(days=31)) == [
            (Severity.WARNING, "(qa observation)", "The QA observation is 31 days old")
        ]

    def test_baseline_round_trip(self, tmp_path: Path) -> None:
        gaps = qa_gaps(_dag(DECLARED), UNITS, _observation(**XPRO_ABSENT))
        path = tmp_path / "qa_branch_baseline.txt"
        path.write_text(render_qa_baseline(gaps))
        assert load_baseline(path) == {XPRO_GAP}


class TestObservation:
    def test_round_trip(self, tmp_path: Path) -> None:
        observation = _observation(**XPRO_ABSENT)
        path = tmp_path / "qa_observation.json"
        path.write_text(render_observation(observation))
        assert load_observation(path) == observation

    def test_an_error_round_trips_and_is_written_only_when_set(self, tmp_path: Path) -> None:
        uncounted = TableState(present=True, iceberg=True, error="has equality deletes")
        observation = _observation(raw__xpro__app__postgres__auth_user=uncounted)
        path = tmp_path / "qa_observation.json"
        path.write_text(render_observation(observation))
        assert load_observation(path) == observation
        # Tables that were counted keep the committed file's existing line shape.
        assert path.read_text().count('"error"') == 1

    def test_observed_tables_skip_omitted_units(self) -> None:
        units = [*UNITS, _unit("mailgun", "api", "scoped", "raw__mailgun__api__events", qa="omit")]
        tables = observed_tables(units)
        assert "raw__mailgun__api__events" not in tables
        assert "raw__emeritus__bigquery__api_enrollments" in tables

    @staticmethod
    def _totals(records: int, position_deletes: int = 0, equality_deletes: int = 0) -> dict[str, str]:
        return {
            "total-records": str(records),
            "total-position-deletes": str(position_deletes),
            "total-equality-deletes": str(equality_deletes),
        }

    @staticmethod
    def _one_snapshot(summary: dict[str, str]) -> dict[str, Any]:
        return {
            "location": "s3://lake/raw/t",
            "current-snapshot-id": 1,
            "snapshots": [{"snapshot-id": 1, "timestamp-ms": 0, "summary": summary}],
        }

    def test_current_snapshot_reads_the_current_one(self) -> None:
        metadata = {
            "current-snapshot-id": 2,
            "snapshots": [
                {"snapshot-id": 1, "timestamp-ms": 0, "summary": self._totals(5)},
                {"snapshot-id": 2, "timestamp-ms": 1_758_153_600_000, "summary": self._totals(0)},
            ],
        }
        assert _current_snapshot(metadata) == _SnapshotSummary(0, 0, datetime(2025, 9, 18, tzinfo=UTC))

    def test_no_current_snapshot(self) -> None:
        assert _current_snapshot({"current-snapshot-id": -1, "snapshots": []}) is None

    def test_a_table_without_position_deletes_is_counted_from_its_summary(self) -> None:
        snapshot = _current_snapshot(self._one_snapshot(self._totals(10)))
        assert snapshot is not None
        assert _live_rows(snapshot, scan=lambda: pytest.fail("scanned a table with no deletes")) == 10

    def test_a_table_with_position_deletes_is_counted_by_scan(self) -> None:
        # Neither the total nor total minus deletes: a dangling delete file
        # (pyiceberg's overwrite keeps them) makes the subtraction too low.
        snapshot = _current_snapshot(self._one_snapshot(self._totals(10, position_deletes=12)))
        assert snapshot is not None
        assert _live_rows(snapshot, scan=lambda: 7) == 7

    def test_equality_deletes_fail_instead_of_over_counting(self) -> None:
        metadata = self._one_snapshot(self._totals(10, equality_deletes=3))
        with pytest.raises(UncountedTableError, match="has equality deletes"):
            _current_snapshot(metadata)

    @pytest.mark.parametrize("statistic", ["total-records", "total-position-deletes", "total-equality-deletes"])
    def test_missing_total_fails_instead_of_miscounting(self, statistic: str) -> None:
        summary = {key: value for key, value in self._totals(5).items() if key != statistic}
        with pytest.raises(UncountedTableError, match=f"has no {statistic} statistic"):
            _current_snapshot(self._one_snapshot(summary))

    def test_a_schema_without_a_primitive_column_names_the_table(self) -> None:
        schema = Schema(
            NestedField(1, "tags", ListType(2, StringType(), element_required=False), required=False),
        )
        with pytest.raises(UncountedTableError, match="s3://lake/raw/t has no top-level primitive column"):
            _count_column(schema, "s3://lake/raw/t")

    @pytest.mark.parametrize(
        ("fields", "column"),
        [
            ([NestedField(1, "payload", StringType()), NestedField(2, "id", LongType())], "id"),
            ([NestedField(1, "payload", StringType()), NestedField(2, "blob", BinaryType())], "payload"),
        ],
    )
    def test_the_count_reads_a_narrow_column_when_there_is_one(self, fields: list[NestedField], column: str) -> None:
        assert _count_column(Schema(*fields), "s3://lake/raw/t") == column

    def test_new_rows_and_new_snapshots_alone_are_not_drift(self) -> None:
        later = TableState(present=True, iceberg=True, rows=99, snapshot_at=OBSERVED_AT + timedelta(hours=6))
        live = _observation(raw__mitxonline__app__postgres__users_user=later)
        assert observation_drift(_observation(), live) == []

    def test_a_table_that_landed_or_emptied_is_drift(self) -> None:
        committed = _observation(**XPRO_ABSENT)
        live = _observation(
            raw__emeritus__bigquery__api_enrollments=TableState(
                present=True, iceberg=True, rows=0, snapshot_at=OBSERVED_AT
            )
        )
        assert observation_drift(committed, live) == [
            "raw__emeritus__bigquery__api_enrollments: committed observation holds 10 rows, QA now holds no rows",
            "raw__xpro__app__postgres__auth_user: committed observation holds no rows, QA now holds 10 rows",
        ]

    def test_one_kind_of_empty_turning_into_another_is_not_drift(self) -> None:
        committed = _observation(**XPRO_ABSENT, raw__emeritus__bigquery__api_enrollments=TableState(present=True))
        live = _observation(
            raw__xpro__app__postgres__auth_user=TableState(present=True, iceberg=True, rows=0),
            raw__emeritus__bigquery__api_enrollments=TableState(present=True, iceberg=True),
        )
        assert observation_drift(committed, live) == []

    def test_a_table_only_one_side_lists_is_drift(self) -> None:
        committed = _observation(raw__retired=HAS_ROWS)
        live = _observation(raw__new=TableState(present=False))
        assert observation_drift(committed, live) == [
            "raw__new: not in the committed observation; QA holds no rows",
            "raw__retired: in the committed observation, no longer an inventory table QA ingests or mirrors",
        ]

    def test_a_table_becoming_uncountable_is_drift_and_staying_so_is_not(self) -> None:
        uncounted = TableState(present=True, iceberg=True, error="has equality deletes")
        live = _observation(raw__xpro__app__postgres__auth_user=uncounted)
        assert observation_drift(_observation(), live) == [
            "raw__xpro__app__postgres__auth_user: committed observation holds 10 rows, "
            "QA now could not be counted (has equality deletes)"
        ]
        assert observation_drift(live, live) == []
        assert uncounted_tables(live) == ["raw__xpro__app__postgres__auth_user: has equality deletes"]


def _table_with_position_deletes(tmp_path: Path) -> str:
    """Create a 10-row Iceberg table with rows 0, 4 and 9 position-deleted; return its metadata location.

    pyiceberg only deletes copy-on-write, so the delete file is written and
    committed by hand, as a Trino merge-on-read update would leave it.
    """
    # Imported here so an environment without the dev group's sqlalchemy fails
    # only the tests that build a table.
    from pyiceberg.catalog.sql import SqlCatalog  # noqa: PLC0415

    catalog = SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=tmp_path.as_uri())
    catalog.create_namespace("raw")
    rows = pa.table({"id": pa.array(range(10), pa.int64()), "doc": [f"row {i}" for i in range(10)]})
    table = catalog.create_table("raw.t", schema=rows.schema)
    table.append(rows)
    (task,) = table.scan().plan_files()
    delete_path = tmp_path / "position-deletes.parquet"
    pq.write_table(
        pa.table({"file_path": [task.file.file_path] * 3, "pos": pa.array([0, 4, 9], pa.int64())}), delete_path
    )
    delete_file = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES,
        file_path=delete_path.as_uri(),
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=3,
        file_size_in_bytes=delete_path.stat().st_size,
    )
    with table.transaction() as transaction, transaction.update_snapshot().fast_append() as append:
        append.append_data_file(delete_file)
    table = catalog.load_table("raw.t")
    # The delete file rides in a data manifest, which only works because scan
    # planning sorts entries by their own content. Fail here, not in the code
    # under test, if pyiceberg stops doing that.
    (task,) = table.scan().plan_files()
    assert len(task.delete_files) == 1
    return table.metadata_location


class _FakeGlue:
    def __init__(self, tables: list[dict[str, Any]]) -> None:
        self.tables = tables

    def get_paginator(self, _operation: str) -> _FakeGlue:
        return self

    def paginate(self, **_kwargs: Any) -> list[dict[str, Any]]:
        return [{"TableList": self.tables}]


class _FakeS3:
    """Serve object bodies by ``<bucket>/<key>``; a ``file://`` URL parses to an empty bucket."""

    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = objects

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        return {"Body": io.BytesIO(self.objects[f"{Bucket}/{Key}"])}


class TestObserveGlue:
    def test_position_deletes_are_not_counted(self, tmp_path: Path) -> None:
        location = _table_with_position_deletes(tmp_path)
        metadata = json.loads(Path(urlparse(location).path).read_text())
        snapshot = _current_snapshot(metadata)
        assert snapshot is not None
        assert (snapshot.records, snapshot.position_deletes) == (10, 3)
        assert _scan_row_count(location, "us-east-1") == 7
        assert _live_rows(snapshot, lambda: _scan_row_count(location, "us-east-1")) == 7

    def test_an_uncountable_table_is_recorded_and_the_rest_observed(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        counted = _table_with_position_deletes(tmp_path)
        equality = {
            "location": "s3://lake/raw/eq",
            "current-snapshot-id": 1,
            "snapshots": [
                {
                    "snapshot-id": 1,
                    "timestamp-ms": 0,
                    "summary": {
                        "total-records": "5",
                        "total-position-deletes": "0",
                        "total-equality-deletes": "2",
                    },
                }
            ],
        }
        glue = _FakeGlue(
            [
                {"Name": name, "Parameters": {"table_type": "ICEBERG", "metadata_location": location}}
                for name, location in [("counted", counted), ("equality", "s3://lake/raw/eq/metadata/1.json")]
            ]
        )
        s3 = _FakeS3(
            {
                urlparse(counted).path: Path(urlparse(counted).path).read_bytes(),
                "lake/raw/eq/metadata/1.json": json.dumps(equality).encode(),
            }
        )
        monkeypatch.setattr(boto3, "client", lambda service, **_kwargs: {"glue": glue, "s3": s3}[service])

        observation = observe_glue({"counted", "equality", "absent"})

        assert observation.tables["counted"].rows == 7
        assert observation.tables["absent"] == TableState(present=False)
        assert uncounted_tables(observation) == [
            "equality: snapshot 1 of s3://lake/raw/eq has equality deletes, so its row count cannot be read"
        ]
        # The snapshot time survives, so the copy is still checked for staleness.
        assert observation.tables["equality"].snapshot_at == datetime.fromtimestamp(0, tz=UTC)

    @pytest.mark.parametrize("corrupt", ["metadata", "scan"])
    def test_an_unreadable_table_aborts_the_observation(
        self, corrupt: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Only the recognized reasons are recorded as uncounted, where
        # qa_partial_tables could waive them; a table dbt can't read must fail.
        location = _table_with_position_deletes(tmp_path)
        key = urlparse(location).path
        body = b"{not json" if corrupt == "metadata" else Path(key).read_bytes()
        glue = _FakeGlue([{"Name": "t", "Parameters": {"table_type": "ICEBERG", "metadata_location": location}}])
        monkeypatch.setattr(
            boto3, "client", lambda service, **_kwargs: {"glue": glue, "s3": _FakeS3({key: body})}[service]
        )

        def unreadable_data_file(*_args: Any) -> int:
            msg = "Parquet magic bytes not found in footer"
            raise pa.ArrowInvalid(msg)

        monkeypatch.setattr(qa_observation, "_scan_row_count", unreadable_data_file)

        with pytest.raises(ValueError):  # noqa: PT011 (JSONDecodeError and ArrowInvalid are both ValueErrors)
            observe_glue({"t"})

    def test_a_scan_failure_keeps_the_snapshot_time(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        # So a mirror copy that can't be counted is still checked for staleness.
        location = _table_with_position_deletes(tmp_path)
        glue = _FakeGlue([{"Name": "t", "Parameters": {"table_type": "ICEBERG", "metadata_location": location}}])
        s3 = _FakeS3({urlparse(location).path: Path(urlparse(location).path).read_bytes()})
        monkeypatch.setattr(boto3, "client", lambda service, **_kwargs: {"glue": glue, "s3": s3}[service])

        def no_primitive_column(*_args: Any) -> int:
            msg = "has no top-level primitive column"
            raise UncountedTableError(msg)

        monkeypatch.setattr(qa_observation, "_scan_row_count", no_primitive_column)

        state = observe_glue({"t"}).tables["t"]

        assert (state.rows, state.error) == (None, "has no top-level primitive column")
        assert state.snapshot_at is not None


class TestValidateGapWiring:
    def test_missing_observation_skips_only_the_gap_half(self, tmp_path: Path) -> None:
        report = ValidationReport()
        _check_qa_branch_contract(_dag({"qa_branches": ["xpro/app_postgres"]}), _inventory(tmp_path, "omit"), report)
        messages = [i.message for i in report.issues]
        assert any(m.startswith("Skipped the QA gap half") for m in messages)
        assert "qa_branches names xpro/app_postgres, whose strategies.qa is omit" in messages

    def test_observation_and_baseline_are_read_from_the_inventory_dir(self, tmp_path: Path) -> None:
        inventory = _inventory(tmp_path, "ingest")
        (inventory / OBSERVATION_FILENAME).write_text(render_observation(_observation(**XPRO_ABSENT)))
        (inventory / "qa_branch_baseline.txt").write_text(f"{XPRO_GAP}\n")
        report = ValidationReport()
        _check_qa_branch_contract(_dag({"qa_branches": ["xpro/app_postgres"]}), inventory, report, now=OBSERVED_AT)
        assert not report.errors
        assert [i.message for i in report.issues if i.model == "(qa baseline)"] == [
            "1 known QA gap(s) tolerated by baseline"
        ]

    def _union_inventory(self, tmp_path: Path, observation: Observation) -> Path:
        inventory = tmp_path / "inventory"
        (inventory / "units").mkdir(parents=True)
        for unit in UNITS:
            (inventory / "units" / unit.path.name).write_text(yaml.safe_dump(unit.data))
        (inventory / OBSERVATION_FILENAME).write_text(render_observation(observation))
        (inventory / "qa_branch_baseline.txt").write_text(f"{XPRO_GAP}\n")
        return inventory

    def test_baselined_gap_still_fails_a_scheduled_union(self, tmp_path: Path) -> None:
        # The baseline that lets the gap half pass is the one the scheduled check ignores.
        registry = _dag(DECLARED)
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        report = ValidationReport()
        inventory = self._union_inventory(tmp_path, _observation(**XPRO_ABSENT))
        _check_qa_branch_contract(registry, inventory, report, now=OBSERVED_AT)
        assert [(i.severity, i.model, i.message) for i in report.issues if i.model != "marts_user"] == [
            (
                Severity.ERROR,
                "dim_user",
                f"is tagged {QA_SCHEDULED_TAG} but reads 1 table(s) QA does not hold or could not count",
            ),
            (Severity.INFO, "(qa baseline)", "1 known QA gap(s) tolerated by baseline"),
        ]

    def test_missing_observation_fails_a_scheduled_union(self, tmp_path: Path) -> None:
        registry = _dag(DECLARED)
        registry.nodes["model.pkg.dim_user"].tags = [QA_SCHEDULED_TAG]
        inventory = self._union_inventory(tmp_path, _observation())
        (inventory / OBSERVATION_FILENAME).unlink()
        report = ValidationReport()
        _check_qa_branch_contract(registry, inventory, report, now=OBSERVED_AT)
        assert [(i.severity, i.model) for i in report.issues if i.model != "marts_user"] == [
            (Severity.ERROR, "dim_user"),
            (Severity.WARNING, "(qa observation)"),
        ]

    def test_update_qa_baseline_rejects_a_non_qa_observation(self, tmp_path: Path) -> None:
        inventory = _inventory(tmp_path, "ingest")
        observation = Observation(
            glue_database="ol_warehouse_production_raw", observed_at=OBSERVED_AT, tables=_observation().tables
        )
        (inventory / OBSERVATION_FILENAME).write_text(render_observation(observation))
        baseline = inventory / "qa_branch_baseline.txt"
        baseline.write_text(f"{XPRO_GAP}\n")
        with pytest.raises(SystemExit):
            _update_qa_baseline(_dag({"qa_branches": ["xpro/app_postgres"]}), inventory)
        assert baseline.read_text() == f"{XPRO_GAP}\n"

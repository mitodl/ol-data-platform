from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pytest

from ol_dbt_cli.commands import pii as pii_command
from ol_dbt_cli.lib.openmetadata import default_database
from ol_dbt_cli.lib.pii_lineage import ColumnTag, Origin, PiiTag, Resolution
from ol_dbt_cli.lib.pii_sync import clearing_ops, patch_ops, relation_tags, restore_ops, table_fqn
from tests.openmetadata_fakes import NOT_FOUND, RecordingOpenMetadata, install

SERVICE = "Starburst Galaxy"
SUGGESTED = {"tagFQN": "PII.Sensitive", "source": "Classification", "labelType": "Generated", "state": "Suggested"}
TIER = {"tagFQN": "Tier.Tier1", "source": "Classification", "labelType": "Manual", "state": "Confirmed"}
DECLARED = ColumnTag(PiiTag.SENSITIVE, Origin.DECLARED, "source.p.raw.users")


def _table(*columns: tuple[str, list[dict[str, Any]]]) -> dict[str, Any]:
    return {"id": "t-1", "columns": [{"name": name, "tags": tags} for name, tags in columns]}


def _label(tag: str, label_type: str) -> dict[str, str]:
    return {"tagFQN": tag, "source": "Classification", "labelType": label_type, "state": "Confirmed"}


def test_a_resolved_tag_replaces_the_classifier_suggestion_and_keeps_other_tags() -> None:
    ops = patch_ops(_table(("email", [TIER, SUGGESTED])), {"email": DECLARED})
    assert ops == [{"op": "add", "path": "/columns/0/tags", "value": [TIER, _label("PII.Sensitive", "Manual")]}]


def test_each_origin_has_its_own_label_type() -> None:
    wanted = {
        "a": ColumnTag(PiiTag.SENSITIVE, Origin.GLOSSARY, "term"),
        "b": ColumnTag(PiiTag.NON_SENSITIVE, Origin.PROPAGATED, "model.p.x.c"),
    }
    ops = patch_ops(_table(("a", []), ("b", [])), wanted)
    assert [op["value"] for op in ops] == [
        [_label("PII.Sensitive", "Automated")],
        [_label("PII.NonSensitive", "Propagated")],
    ]


def test_a_label_changing_only_its_type_is_cleared_first() -> None:
    table = _table(("email", [TIER, SUGGESTED]), ("id", []))
    ops = patch_ops(table, {"email": DECLARED, "id": DECLARED})
    assert clearing_ops(table, ops) == [{"op": "add", "path": "/columns/0/tags", "value": [TIER]}]


def test_derived_labels_openmetadata_adds_on_read_are_ignored() -> None:
    table = _table(("email", [_label("PII.Sensitive", "Derived"), _label("PII.Sensitive", "Manual")]), ("id", []))
    table["columns"][1]["tags"] = [_label("PII.NonSensitive", "Derived")]
    assert patch_ops(table, {"email": DECLARED}) == []


def test_restore_puts_back_only_columns_the_set_did_not_reach() -> None:
    table = _table(("email", [TIER, SUGGESTED]), ("name", [SUGGESTED]))
    ops = patch_ops(table, {"email": DECLARED, "name": DECLARED})
    clearing = clearing_ops(table, ops)
    live = _table(("email", [TIER, _label("PII.Sensitive", "Manual")]), ("name", []))
    assert restore_ops(table, live, clearing, ops) == [{"op": "add", "path": "/columns/1/tags", "value": [SUGGESTED]}]


def test_a_different_tag_needs_no_clearing() -> None:
    table = _table(("city", [{**SUGGESTED, "tagFQN": "PII.Sensitive"}]))
    downgrade = ColumnTag(PiiTag.NON_SENSITIVE, Origin.DECLARED, "source.p.raw.users")
    assert clearing_ops(table, patch_ops(table, {"city": downgrade})) == []


def test_matching_labels_need_no_patch() -> None:
    assert patch_ops(_table(("email", [_label("PII.Sensitive", "Manual")])), {"email": DECLARED}) == []


def test_a_label_the_sync_set_is_removed_when_its_tag_no_longer_resolves() -> None:
    ops = patch_ops(_table(("email", [TIER, _label("PII.Sensitive", "Propagated")])), {})
    assert ops == [{"op": "add", "path": "/columns/0/tags", "value": [TIER]}]


def test_label_order_from_openmetadata_does_not_cause_a_patch() -> None:
    table = _table(("email", [_label("PII.Sensitive", "Manual"), TIER]))
    assert patch_ops(table, {"email": DECLARED}) == []


def test_an_incomplete_resolution_only_adds_tags() -> None:
    table = _table(
        ("email", []),
        ("name", [_label("PII.Sensitive", "Propagated")]),
        ("city", [_label("PII.Sensitive", "Propagated")]),
    )
    downgrade = ColumnTag(PiiTag.NON_SENSITIVE, Origin.PROPAGATED, "model.p.x.city")
    ops = patch_ops(table, {"email": DECLARED, "city": downgrade}, remove_unresolved=False)
    assert [op["path"] for op in ops] == ["/columns/0/tags"]


def test_labels_the_sync_did_not_set_stay_on_unresolved_columns() -> None:
    table = _table(("email", [SUGGESTED]), ("name", [_label("PII.NonSensitive", "Manual")]))
    assert patch_ops(table, {}) == []


def test_classifier_suggestions_on_loader_bookkeeping_columns_are_removed() -> None:
    table = _table(("_airbyte_raw_id", [SUGGESTED]), ("_dlt_load_id", [TIER, SUGGESTED]))
    assert [op["value"] for op in patch_ops(table, {})] == [[], [TIER]]


def _node(resource_type: str, name: str, schema: str = "dimensional", database: str | None = "lake") -> dict[str, Any]:
    return {"resource_type": resource_type, "name": name, "database": database, "schema": schema}


def _resolution(tags: dict[str, dict[str, ColumnTag]], incomplete: set[str] | None = None) -> Resolution:
    return Resolution(tags=tags, conflicts=[], failures={}, incomplete=incomplete or set())


GLOSSARY = ColumnTag(PiiTag.SENSITIVE, Origin.GLOSSARY, "open-learning.identifiability.direct-identifier")
FROM_SOURCE = ColumnTag(PiiTag.NON_SENSITIVE, Origin.DECLARED, "source.p.dimensional.dim_user")


def test_a_model_read_back_as_a_source_is_one_relation_carrying_the_models_tags() -> None:
    nodes = {
        "model.p.dim_user": _node("model", "dim_user"),
        "source.p.dimensional.dim_user": _node("source", "dim_user"),
    }
    relations = relation_tags(nodes, _resolution({"model.p.dim_user": {"email": GLOSSARY}}), SERVICE)
    assert relations == {f"{SERVICE}.lake.dimensional.dim_user": ({"email": GLOSSARY}, True)}


def test_the_models_tag_wins_where_its_source_resolves_the_same_column() -> None:
    nodes = {
        "model.p.dim_user": _node("model", "dim_user"),
        "source.p.dimensional.dim_user": _node("source", "dim_user"),
    }
    tags = {
        "model.p.dim_user": {"email": GLOSSARY},
        "source.p.dimensional.dim_user": {"email": FROM_SOURCE, "id": FROM_SOURCE},
    }
    [(wanted, _)] = relation_tags(nodes, _resolution(tags), SERVICE).values()
    assert wanted == {"email": GLOSSARY, "id": FROM_SOURCE}


@pytest.mark.parametrize("incomplete", ["model.p.dim_user", "source.p.dimensional.dim_user"])
def test_a_relation_is_incomplete_when_any_of_its_nodes_is(incomplete: str) -> None:
    nodes = {
        "model.p.dim_user": _node("model", "dim_user"),
        "source.p.dimensional.dim_user": _node("source", "dim_user"),
    }
    resolution = _resolution({}, incomplete={incomplete})
    assert relation_tags(nodes, resolution, SERVICE) == {f"{SERVICE}.lake.dimensional.dim_user": ({}, False)}


def test_relations_skip_nodes_with_no_table_or_no_database() -> None:
    nodes = {
        "model.p.dim_user": _node("model", "dim_user"),
        "test.p.unique_dim_user": _node("test", "unique_dim_user"),
        "model.p.ephemeral": _node("model", "ephemeral", database=None),
    }
    assert list(relation_tags(nodes, _resolution({}), SERVICE)) == [f"{SERVICE}.lake.dimensional.dim_user"]


def test_table_fqn_is_lowercase_and_uses_the_identifier() -> None:
    node = {"name": "users", "identifier": "Users_Raw", "database": "Lake", "schema": "raw"}
    assert table_fqn(node, SERVICE) == "Starburst Galaxy.lake.raw.users_raw"


class FakeOpenMetadata(RecordingOpenMetadata):
    def __init__(self) -> None:
        super().__init__()
        self.tables = {f"{SERVICE}.lake.raw.users": _table(("email", [SUGGESTED]), ("id", []))}

    def route(self, method, parts, body, query, content_type):
        match (method, *parts):
            case ("GET", "tables", "name", fqn) if unquote(fqn) in self.tables:
                return self.tables[unquote(fqn)]
            case ("PATCH", "tables", _table_id):
                return {}
        return NOT_FOUND


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeOpenMetadata:
    fake = FakeOpenMetadata()
    install(monkeypatch, pii_command, fake, tmp_path)
    target = tmp_path / "dbt" / "target"
    target.mkdir(parents=True)
    users = {
        "unique_id": "source.p.raw.users",
        "name": "users",
        "resource_type": "source",
        "database": "lake",
        "schema": "raw",
        "identifier": "users",
        "columns": {"email": {"name": "email", "meta": {"openmetadata": {"tags": ["PII.Sensitive"]}}}},
    }
    missing = {**users, "unique_id": "source.p.raw.orders", "name": "orders", "identifier": "orders", "columns": {}}
    manifest = {
        "metadata": {"adapter_type": "trino"},
        "sources": {users["unique_id"]: users, missing["unique_id"]: missing},
        "nodes": {},
    }
    (target / "manifest.json").write_text(json.dumps(manifest))
    (target / "catalog.json").write_text(json.dumps({"nodes": {}, "sources": {}}))
    return fake


def _sync(service: str = SERVICE, **kwargs: Any) -> bool:
    try:
        pii_command.sync(service=service, dbt_dir="dbt", **kwargs)
    except SystemExit as exc:
        return exc.code != 0
    return False


def test_load_reports_the_upstream_builds_conflicts(
    server: FakeOpenMetadata, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    said: list[tuple[str, str]] = []
    monkeypatch.setattr(pii_command, "say", lambda _style, verb, subject, _detail: said.append((verb, subject)))
    built = json.loads((tmp_path / "dbt" / "target" / "manifest.json").read_text())
    built["nodes"]["model.p.m"] = {
        "unique_id": "model.p.m",
        "name": "m",
        "resource_type": "model",
        "database": "lake",
        "schema": "staging",
        "alias": "m",
        "compiled_code": "select email as contact from lake.raw.users",
        "depends_on": {"nodes": ["source.p.raw.users"]},
        "columns": {"contact": {"name": "contact", "meta": {"openmetadata": {"tags": ["PII.NonSensitive"]}}}},
    }
    (tmp_path / "upstream_manifest.json").write_text(json.dumps(built))
    (tmp_path / "upstream_catalog.json").write_text(json.dumps({"nodes": {}, "sources": {}}))
    pii_command._load(  # noqa: SLF001
        "dbt", None, None, str(tmp_path / "upstream_manifest.json"), str(tmp_path / "upstream_catalog.json")
    )
    assert said == [("conflict", "model.p.m.contact (upstream)")]


def test_sync_clears_the_suggestion_then_patches_the_declared_column(server: FakeOpenMetadata) -> None:
    assert _sync() is False
    [(_, clear_path, clear), (method, path, ops)] = server.writes()
    assert (clear_path, clear) == ("/v1/tables/t-1", [{"op": "add", "path": "/columns/0/tags", "value": []}])
    assert (method, path) == ("PATCH", "/v1/tables/t-1")
    assert ops == [{"op": "add", "path": "/columns/0/tags", "value": [_label("PII.Sensitive", "Manual")]}]


def test_a_set_failing_after_its_clear_restores_the_cleared_labels(
    server: FakeOpenMetadata, monkeypatch: pytest.MonkeyPatch
) -> None:
    patches = []

    def failing_set(method, parts, body, query, content_type):
        if method == "PATCH":
            patches.append(body)
            if len(patches) == 2:  # noqa: PLR2004
                return NOT_FOUND
            return {}
        if method == "GET" and parts[-1] == "t-1":
            return _table(("email", []), ("id", []))  # cleared, not set
        return FakeOpenMetadata.route(server, method, parts, body, query, content_type)

    monkeypatch.setattr(server, "route", failing_set)
    assert _sync() is True
    assert patches[-1] == [{"op": "add", "path": "/columns/0/tags", "value": [SUGGESTED]}]


def test_a_manifest_with_no_databases_is_refused(server: FakeOpenMetadata, tmp_path: Path) -> None:
    path = tmp_path / "dbt" / "target" / "manifest.json"
    manifest = json.loads(path.read_text())
    for node in manifest["sources"].values():
        node["database"] = None
    path.write_text(json.dumps(manifest))
    assert _sync() is True
    assert server.writes() == []


def test_a_read_back_source_does_not_remove_the_labels_its_model_resolves(
    server: FakeOpenMetadata, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "dbt" / "target" / "manifest.json"
    manifest = json.loads(path.read_text())
    model = {**manifest["sources"]["source.p.raw.users"], "unique_id": "model.p.users", "resource_type": "model"}
    manifest["nodes"] = {model["unique_id"]: model}
    path.write_text(json.dumps(manifest))
    server.tables[f"{SERVICE}.lake.raw.users"] = _table(("email", [_label("PII.Sensitive", "Automated")]), ("id", []))
    monkeypatch.setattr(pii_command, "resolve", lambda *_: _resolution({"model.p.users": {"email": GLOSSARY}}))
    assert _sync() is False
    assert server.writes() == []


def test_a_dry_run_writes_nothing(server: FakeOpenMetadata) -> None:
    assert _sync(dry_run=True) is False
    assert server.writes() == []


def test_a_source_reading_a_built_table_leaves_the_models_tags(server: FakeOpenMetadata, tmp_path: Path) -> None:
    # b2b_analytics declares the dimensional tables as a source with no tags; the model's tags must survive it.
    path = tmp_path / "dbt" / "target" / "manifest.json"
    manifest = json.loads(path.read_text())
    stg = {
        "unique_id": "model.p.stg_users",
        "name": "stg_users",
        "resource_type": "model",
        "database": "lake",
        "schema": "staging",
        "alias": "stg_users",
        "compiled_code": "select email from lake.raw.users",
        "depends_on": {"nodes": ["source.p.raw.users"]},
        "columns": {},
    }
    reread = {
        "unique_id": "source.b2b.dimensional.stg_users",
        "name": "stg_users",
        "resource_type": "source",
        "database": "lake",
        "schema": "staging",
        "identifier": "stg_users",
        "columns": {},
    }
    manifest["nodes"] = {stg["unique_id"]: stg}
    manifest["sources"][reread["unique_id"]] = reread
    path.write_text(json.dumps(manifest))
    # As an earlier sync left it: the model's tag is already in place, so nothing should touch the table.
    labelled = _table(("email", [_label("PII.Sensitive", "Propagated")]))
    server.tables[f"{SERVICE}.lake.staging.stg_users"] = {**labelled, "id": "t-stg"}
    assert _sync() is False
    assert [ops for _, table, ops in server.writes() if table == "/v1/tables/t-stg"] == []


def test_a_starrocks_manifest_syncs_under_the_database_given(server: FakeOpenMetadata, tmp_path: Path) -> None:
    # dbt-starrocks leaves database null on the lake's relations; --database names the Glue database.
    path = tmp_path / "dbt" / "target" / "manifest.json"
    manifest = json.loads(path.read_text())
    for node in manifest["sources"].values():
        node["database"] = None
    path.write_text(json.dumps(manifest))
    assert _sync(database="lake") is False
    assert [(method, table) for method, table, _ in server.writes()] == [("PATCH", "/v1/tables/t-1")] * 2


def _views_builds(tmp_path: Path) -> dict[str, str]:
    """Write a Trino build that makes ``dim_user`` from raw users, and a StarRocks build whose view reads it back.

    As in production: the StarRocks build's models name no database, its
    ``dimensional`` source names the lake, and it uploads no catalog.
    """
    trino = json.loads((tmp_path / "dbt" / "target" / "manifest.json").read_text())
    trino["nodes"]["model.p.dim_user"] = {
        "unique_id": "model.p.dim_user",
        "name": "dim_user",
        "resource_type": "model",
        "database": "lake",
        "schema": "warehouse_dimensional",
        "alias": "dim_user",
        "compiled_code": "select email from lake.raw.users",
        "depends_on": {"nodes": ["source.p.raw.users"]},
        "columns": {"email": {"name": "email"}},
    }
    read_back = {
        "unique_id": "source.p.dimensional.dim_user",
        "name": "dim_user",
        "resource_type": "source",
        "database": "lake",
        "schema": "warehouse_dimensional",
        "identifier": "dim_user",
        "columns": {},
    }
    view = {
        "unique_id": "model.p.mv_learner",
        "name": "mv_learner",
        "resource_type": "model",
        "database": None,
        "schema": "b2b",
        "alias": "mv_learner",
        "compiled_code": "select email as learner_email from `lake`.`warehouse_dimensional`.`dim_user`",
        "depends_on": {"nodes": [read_back["unique_id"]]},
        "columns": {},
    }
    # The StarRocks build compiles only its selection, so its dim_user has a tagged parent and no SQL. It
    # renders in another schema there, so the source that names the Trino build's table does not alias it.
    uncompiled = {
        **trino["nodes"]["model.p.dim_user"],
        "database": None,
        "schema": "dimensional",
        "compiled_code": None,
    }
    starrocks = {
        "metadata": {"adapter_type": "starrocks"},
        "sources": {**trino["sources"], read_back["unique_id"]: read_back},
        "nodes": {view["unique_id"]: view, uncompiled["unique_id"]: uncompiled},
    }
    paths = {
        "manifest_path": tmp_path / "starrocks_manifest.json",
        "upstream_manifest_path": tmp_path / "trino_manifest.json",
        "upstream_catalog_path": tmp_path / "trino_catalog.json",
    }
    paths["manifest_path"].write_text(json.dumps(starrocks))
    paths["upstream_manifest_path"].write_text(json.dumps(trino))
    paths["upstream_catalog_path"].write_text(json.dumps({"nodes": {}, "sources": {}}))
    return {name: str(path) for name, path in paths.items()}


def _sync_views(paths: dict[str, str], **kwargs: Any) -> bool:
    return _sync(service="StarRocks", without_catalog=True, **paths, **kwargs)


def test_compiled_only_keeps_an_uncompiled_model_a_view_reads_through_another(
    server: FakeOpenMetadata, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only the model with the tagged parent fails; the one between it and the view is only incomplete.
    said: list[str] = []
    monkeypatch.setattr(pii_command, "say", lambda _style, verb, subject, _detail: said.append(f"{verb} {subject}"))
    paths = _views_builds(tmp_path)
    manifest = json.loads(Path(paths["manifest_path"]).read_text())
    stage = {**manifest["nodes"]["model.p.dim_user"], "unique_id": "model.p.stage", "name": "stage", "alias": "stage"}
    middle = {
        **stage,
        "unique_id": "model.p.middle",
        "name": "middle",
        "alias": "middle",
        "depends_on": {"nodes": ["model.p.stage"]},
    }
    view = manifest["nodes"]["model.p.mv_learner"]
    view["compiled_code"] = "select email as learner_email from `dimensional`.`middle`"
    view["depends_on"] = {"nodes": ["model.p.middle"]}
    manifest["nodes"].update({"model.p.stage": stage, "model.p.middle": middle})
    Path(paths["manifest_path"]).write_text(json.dumps(manifest))
    assert _sync_views(paths, database="default_catalog", compiled_only=True) is True
    assert "unread model.p.stage" in said


def test_a_view_the_upstream_build_could_not_resolve_fails_the_sync(server: FakeOpenMetadata, tmp_path: Path) -> None:
    server.tables["StarRocks.default_catalog.b2b.mv_learner"] = {**_table(("learner_email", [])), "id": "t-mv"}
    paths = _views_builds(tmp_path)
    trino = json.loads(Path(paths["upstream_manifest_path"]).read_text())
    trino["nodes"]["model.p.dim_user"]["compiled_code"] = None
    Path(paths["upstream_manifest_path"]).write_text(json.dumps(trino))
    assert _sync_views(paths, database="default_catalog", compiled_only=True) is True
    assert server.writes() == []


def test_a_starrocks_view_takes_the_tags_of_the_table_the_trino_build_makes(
    server: FakeOpenMetadata, tmp_path: Path
) -> None:
    server.tables["StarRocks.default_catalog.b2b.mv_learner"] = {**_table(("learner_email", [])), "id": "t-mv"}
    assert _sync_views(_views_builds(tmp_path), database="default_catalog", compiled_only=True) is False
    # The sources name the lake under StarRocks, which OpenMetadata does not catalog: skipped.
    assert server.writes() == [
        (
            "PATCH",
            "/v1/tables/t-mv",
            [{"op": "add", "path": "/columns/0/tags", "value": [_label("PII.Sensitive", "Propagated")]}],
        )
    ]


def test_a_manifest_whose_models_name_no_database_is_refused_though_its_sources_do(
    server: FakeOpenMetadata, tmp_path: Path
) -> None:
    server.tables["StarRocks.default_catalog.b2b.mv_learner"] = {**_table(("learner_email", [])), "id": "t-mv"}
    assert _sync_views(_views_builds(tmp_path), compiled_only=True) is True
    assert server.writes() == []


def test_without_compiled_only_a_model_the_build_did_not_compile_fails_the_sync(
    server: FakeOpenMetadata, tmp_path: Path
) -> None:
    server.tables["StarRocks.default_catalog.b2b.mv_learner"] = {**_table(("learner_email", [])), "id": "t-mv"}
    assert _sync_views(_views_builds(tmp_path), database="default_catalog") is True


def test_compiled_only_does_not_visit_a_model_the_build_did_not_compile(
    server: FakeOpenMetadata, tmp_path: Path
) -> None:
    server.tables["StarRocks.default_catalog.b2b.mv_learner"] = {**_table(("learner_email", [])), "id": "t-mv"}
    assert _sync_views(_views_builds(tmp_path), database="default_catalog", compiled_only=True) is False
    visited = [unquote(path) for method, path, _ in server.calls if method == "GET"]
    assert not [path for path in visited if path.endswith(".dimensional.dim_user")]


def test_compiled_only_keeps_an_uncompiled_model_a_view_reads_through_a_source(
    server: FakeOpenMetadata, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Rendered in the schema the source names, the uncompiled model is what the source reads back.
    said: list[str] = []
    monkeypatch.setattr(pii_command, "say", lambda _style, verb, subject, _detail: said.append(f"{verb} {subject}"))
    paths = _views_builds(tmp_path)
    manifest = json.loads(Path(paths["manifest_path"]).read_text())
    manifest["nodes"]["model.p.dim_user"]["schema"] = "warehouse_dimensional"
    Path(paths["manifest_path"]).write_text(json.dumps(manifest))
    assert _sync_views(paths, database="default_catalog", compiled_only=True) is True
    assert "unread model.p.dim_user" in said


def test_compiled_only_keeps_an_uncompiled_model_a_compiled_one_reads(
    server: FakeOpenMetadata, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    said: list[str] = []
    monkeypatch.setattr(pii_command, "say", lambda _style, verb, subject, _detail: said.append(f"{verb} {subject}"))
    paths = _views_builds(tmp_path)
    manifest = json.loads(Path(paths["manifest_path"]).read_text())
    manifest["nodes"]["model.p.mv_learner"]["depends_on"]["nodes"].append("model.p.dim_user")
    Path(paths["manifest_path"]).write_text(json.dumps(manifest))
    assert _sync_views(paths, database="default_catalog", compiled_only=True) is True
    assert "unread model.p.dim_user" in said


def test_a_catalog_and_without_catalog_together_are_refused(server: FakeOpenMetadata, tmp_path: Path) -> None:
    assert _sync(without_catalog=True, catalog_path=str(tmp_path / "dbt" / "target" / "catalog.json")) is True
    assert server.writes() == []


@pytest.mark.parametrize("database", ["ol_data_lake_production", None], ids=["trino", "starrocks"])
def test_table_fqn_names_the_lake_service_from_either_engines_manifest(database: str | None) -> None:
    node = {"name": "dim_user", "database": database, "schema": "ol_warehouse_production_dimensional"}
    default_database([node], "ol_data_lake_production")
    assert (
        table_fqn(node, "Data Lake") == "Data Lake.ol_data_lake_production.ol_warehouse_production_dimensional.dim_user"
    )

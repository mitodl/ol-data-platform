from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from ol_dbt_cli.lib.pii_lineage import SEVERITY, Origin, PiiTag, Upstream, resolve, upstream

DB = "lake"
RAW = "raw"
STG = "staging"
USERS = "source.p.raw.users"
DBT_DIR = Path(__file__).resolve().parents[2] / "ol_dbt"


def _column(name: str, *, tags: list[str] | None = None, glossary: list[str] | None = None) -> dict[str, Any]:
    om: dict[str, Any] = {}
    if tags:
        om["tags"] = tags
    if glossary:
        om["glossary"] = glossary
    return {"name": name, "meta": {"openmetadata": om} if om else {}}


def _manifest(models: dict[str, tuple[str, list[str]]], model_columns: dict[str, list[dict[str, Any]]] | None = None):
    """Build a manifest whose source ``raw.users`` declares email Sensitive and city NonSensitive.

    :param models: name -> (compiled SQL, parent unique_ids).
    """
    users_columns = [
        _column("id"),
        _column("email", tags=["PII.Sensitive"]),
        _column("city", tags=["PII.NonSensitive"]),
        _column("is_active"),
    ]
    sources = {
        USERS: {
            "unique_id": USERS,
            "name": "users",
            "resource_type": "source",
            "database": DB,
            "schema": RAW,
            "identifier": "users",
            "columns": {c["name"]: c for c in users_columns},
        }
    }
    nodes = {}
    for name, (sql, parents) in models.items():
        columns = (model_columns or {}).get(name, [])
        nodes[f"model.p.{name}"] = {
            "unique_id": f"model.p.{name}",
            "name": name,
            "resource_type": "model",
            "database": DB,
            "schema": STG,
            "alias": name,
            "compiled_code": sql,
            "depends_on": {"nodes": parents},
            "columns": {c["name"]: c for c in columns},
        }
    return {"metadata": {"adapter_type": "trino"}, "sources": sources, "nodes": nodes}


def _catalog() -> dict[str, Any]:
    columns = {name: {"type": "varchar"} for name in ("id", "email", "city", "is_active")}
    return {
        "nodes": {},
        "sources": {USERS: {"metadata": {"database": DB, "schema": RAW, "name": "users"}, "columns": columns}},
    }


def _tags(sql: str) -> dict[str, PiiTag]:
    resolution = resolve(_manifest({"m": (sql, [USERS])}), _catalog())
    assert resolution.failures == {}
    return {column: tag.tag for column, tag in resolution.tags.get("model.p.m", {}).items()}


@pytest.mark.parametrize(
    "projection",
    [
        "email as user_email",
        "lower(trim(email)) as user_email",
        "coalesce(email, '') as user_email",
        "case when is_active then email end as user_email",
        "max_by(email, id) as user_email",
        "first_value(email) over (partition by id order by is_active) as user_email",
        "array_agg(email order by id) as user_email",
        "case when email = 'a@x' then 'A' when email in ('b@x', 'c@x') then 'B' end as user_email",
        "case email when 'a@x' then 'A' else 'other' end as user_email",
    ],
)
def test_a_value_carried_through_reaches_the_column(projection: str) -> None:
    sql = f"select {projection} from lake.raw.users group by id"  # noqa: S608
    assert _tags(sql)["user_email"] == PiiTag.SENSITIVE


@pytest.mark.parametrize(
    "projection",
    [
        "email is not null as user_email",
        "email like '%@mit.edu' as user_email",
        "case when email is null then 'none' else 'some' end as user_email",
        "count(distinct email) as user_email",
        "lower(to_hex(md5(to_utf8(email)))) as user_email",
        "lower(to_hex(sha256(cast(email as varbinary)))) as user_email",
        "length(email) as user_email",
        "row_number() over (partition by email order by id) as user_email",
        "max_by(id, email) as user_email",
        "array_agg(id order by email) as user_email",
        "case when email = 'a@x' then true else false end as user_email",
        "case when email = 'a@x' then id end as user_email",
        "case when email = 'a@x' then 1 else 0 end as user_email",
    ],
)
def test_a_property_of_the_value_does_not_carry_the_tag(projection: str) -> None:
    assert "user_email" not in _tags(f"select {projection} from lake.raw.users group by id")  # noqa: S608


def test_ctes_and_star_selects_carry_the_value() -> None:
    sql = """
    with source as (select * from lake.raw.users)
    , renamed as (select email as user_email, city as user_city, id from source)
    select * from renamed
    """
    assert _tags(sql) == {"user_email": PiiTag.SENSITIVE, "user_city": PiiTag.NON_SENSITIVE}


def test_a_hash_over_a_union_does_not_carry_the_tag() -> None:
    # sqlglot names each union branch's lineage node by its index, not the column.
    sql = """
    with combined as (
        select email from lake.raw.users
        union all
        select city as email from lake.raw.users
    )
    select lower(to_hex(md5(to_utf8(email)))) as hashed, email from combined
    """
    assert _tags(sql) == {"email": PiiTag.SENSITIVE}


def test_a_quoted_column_name_matches_its_declaration() -> None:
    manifest = _manifest({"m": ('select "Email" as user_email from lake.raw.users', [USERS])})
    assert resolve(manifest, _catalog()).tags["model.p.m"]["user_email"].tag == PiiTag.SENSITIVE


def test_the_most_severe_upstream_tag_wins() -> None:
    assert _tags("select coalesce(city, email) as place from lake.raw.users") == {"place": PiiTag.SENSITIVE}


def test_tags_propagate_across_models() -> None:
    manifest = _manifest(
        {
            "stg": ("select email as user_email from lake.raw.users", [USERS]),
            "dim": ("select upper(user_email) as email from lake.staging.stg", ["model.p.stg"]),
        }
    )
    tags = resolve(manifest, _catalog()).tags
    dim = tags["model.p.dim"]["email"]
    assert (dim.tag, dim.origin, dim.via) == (PiiTag.SENSITIVE, Origin.PROPAGATED, "model.p.stg.user_email")


def _starrocks(manifest: dict[str, Any]) -> dict[str, Any]:
    """Return *manifest* as dbt-starrocks writes a lake build's: no database on any relation."""
    for node in (*manifest["sources"].values(), *manifest["nodes"].values()):
        node["database"] = None
    manifest["metadata"]["adapter_type"] = "starrocks"
    return manifest


@pytest.mark.parametrize("catalog_has_source", [True, False])
def test_tags_propagate_through_a_starrocks_manifest(catalog_has_source: bool) -> None:
    manifest = _starrocks(
        _manifest(
            {
                "stg": ("select email as user_email, id from `raw`.`users`", [USERS]),
                "dim": ("select upper(user_email) as email from `staging`.`stg`", ["model.p.stg"]),
            }
        )
    )
    catalog = _catalog()
    catalog["sources"][USERS]["metadata"]["database"] = None
    if not catalog_has_source:
        catalog["sources"] = {}
    resolution = resolve(manifest, catalog)
    assert resolution.failures == {}
    dim = resolution.tags["model.p.dim"]["email"]
    assert (dim.tag, dim.origin, dim.via) == (PiiTag.SENSITIVE, Origin.PROPAGATED, "model.p.stg.user_email")


@pytest.mark.parametrize("hint", [" [broadcast]", "\n[broadcast]"])
def test_a_starrocks_join_hint_does_not_stop_lineage(hint: str) -> None:
    sql = (
        "select u.email as user_email from `raw`.`users` as u "
        "inner join (select distinct id from `raw`.`users`) as batch on u.id = batch.id"
    ).replace("join", "join" + hint)
    catalog = _catalog()
    catalog["sources"][USERS]["metadata"]["database"] = None
    resolution = resolve(_starrocks(_manifest({"m": (sql, [USERS])})), catalog)
    assert resolution.failures == {}
    assert resolution.tags["model.p.m"]["user_email"].tag == PiiTag.SENSITIVE


def test_a_declaration_on_a_model_column_overrides_lineage_and_is_reported() -> None:
    manifest = _manifest(
        {"m": ("select email as contact, email as alias_email from lake.raw.users", [USERS])},
        {"m": [_column("contact", tags=["PII.NonSensitive"])]},
    )
    resolution = resolve(manifest, _catalog())
    assert resolution.tags["model.p.m"]["contact"].tag == PiiTag.NON_SENSITIVE
    assert resolution.tags["model.p.m"]["contact"].origin == Origin.DECLARED
    [conflict] = resolution.conflicts
    assert (conflict.column, conflict.overridden.tag) == ("contact", PiiTag.SENSITIVE)


READ_BACK = "source.p.dimensional.dim"


def _read_back(dim_sql: str, reader_sql: str, source_columns: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Build a manifest where model ``dim`` is declared again as a source that model ``a_reader`` reads.

    The reader's name sorts before ``dim``, so nothing but the alias orders it after ``dim``.
    """
    manifest = _manifest(
        {
            "stg": ("select email as user_email, city, id from lake.raw.users", [USERS]),
            "dim": (dim_sql, ["model.p.stg"]),
            "a_reader": (reader_sql, [READ_BACK]),
        }
    )
    manifest["sources"][READ_BACK] = {
        "unique_id": READ_BACK,
        "name": "dim",
        "resource_type": "source",
        "database": DB,
        "schema": STG,
        "identifier": "dim",
        "columns": {c["name"]: c for c in source_columns or []},
    }
    return manifest


def test_a_model_reading_a_model_back_through_a_source_gets_its_tags() -> None:
    manifest = _read_back(
        "select user_email as email, id from lake.staging.stg",
        "select email as learner_email, id from lake.staging.dim",
    )
    resolution = resolve(manifest, _catalog())
    assert resolution.failures == {}
    tag = resolution.tags["model.p.a_reader"]["learner_email"]
    assert (tag.tag, tag.origin, tag.via) == (PiiTag.SENSITIVE, Origin.PROPAGATED, "model.p.dim.email")
    assert READ_BACK not in resolution.tags


def test_a_starrocks_lake_model_read_back_through_a_source_naming_its_catalog_gets_its_tags() -> None:
    # A lake model has no database; the sources still name the catalog the models build in.
    manifest = _starrocks(
        _read_back(
            "select user_email as email, id from `staging`.`stg`",
            "select email as learner_email, id from `lake`.`staging`.`dim`",
        )
    )
    for source in manifest["sources"].values():
        source["database"] = DB
    resolution = resolve(manifest, {"nodes": {}, "sources": {}})
    assert resolution.failures == {}
    tag = resolution.tags["model.p.a_reader"]["learner_email"]
    assert (tag.tag, tag.via) == (PiiTag.SENSITIVE, "model.p.dim.email")


def _views_build(reader_sql: str) -> dict[str, Any]:
    """Build the manifest of a StarRocks default_catalog build that reads ``dim`` back but does not build it.

    There ``dim`` renders as ``dimensional.dim``, a relation nothing builds,
    while the source names the lake table the upstream build makes.
    """
    manifest = _starrocks(_read_back("", reader_sql))
    manifest["nodes"]["model.p.dim"]["schema"] = "dimensional"
    manifest["sources"][READ_BACK]["database"] = DB
    return manifest


def _built_elsewhere(dim_sql: str = "select user_email as email, id from lake.staging.stg") -> Upstream:
    manifest = _read_back(dim_sql, "select 1 as x")
    catalog = _catalog()
    catalog["nodes"]["model.p.dim"] = {
        "metadata": {"database": DB, "schema": STG, "name": "dim"},
        "columns": {"email": {"type": "varchar"}, "id": {"type": "varchar"}},
    }
    return upstream(manifest, catalog, resolve(manifest, catalog))


@pytest.mark.parametrize("projection", ["email as learner_email", "*"])
def test_a_source_takes_the_tags_of_the_model_another_build_makes(projection: str) -> None:
    manifest = _views_build(f"select {projection} from `lake`.`staging`.`dim`")  # noqa: S608
    alone = resolve(manifest, {"nodes": {}, "sources": {}})
    assert "model.p.a_reader" not in alone.tags
    resolution = resolve(manifest, {"nodes": {}, "sources": {}}, _built_elsewhere())
    assert resolution.failures == {}
    assert resolution.tags[READ_BACK]["email"].via == "model.p.stg.user_email"
    column = "learner_email" if projection != "*" else "email"
    tag = resolution.tags["model.p.a_reader"][column]
    assert (tag.tag, tag.via) == (PiiTag.SENSITIVE, f"{READ_BACK}.email")


def test_a_source_reading_an_incomplete_model_from_another_build_makes_its_readers_incomplete() -> None:
    manifest = _views_build("select email from `lake`.`staging`.`dim`")
    built = _built_elsewhere("select user_email as email from lake.staging.stg where (")
    assert resolve(manifest, {"nodes": {}, "sources": {}}, built).incomplete == {READ_BACK, "model.p.a_reader"}


def test_a_source_that_breaks_a_cycle_is_not_aliased() -> None:
    # dim reads a_reader, which reads the previous build of dim through the source.
    # Aliasing the source would make the build order a cycle, which TopologicalSorter refuses.
    manifest = _read_back(
        "select s.user_email as email, r.id from lake.staging.stg s join lake.staging.a_reader r on s.id = r.id",
        "select email as learner_email, id from lake.staging.dim",
    )
    manifest["nodes"]["model.p.dim"]["depends_on"]["nodes"].append("model.p.a_reader")
    resolution = resolve(manifest, _catalog())
    assert resolution.failures == {}
    assert resolution.tags["model.p.dim"]["email"].tag == PiiTag.SENSITIVE


def test_a_model_reading_an_incomplete_model_back_is_incomplete() -> None:
    manifest = _read_back(
        "select user_email as email from lake.staging.stg where (", "select email from lake.staging.dim"
    )
    assert resolve(manifest, _catalog()).incomplete == {"model.p.dim", "model.p.a_reader"}


def test_a_read_back_source_declaration_fills_gaps_and_a_different_one_is_reported() -> None:
    manifest = _read_back(
        "select user_email as email, city as nickname, id from lake.staging.stg",
        "select id as learner_id, email from lake.staging.dim",
        [_column("email", tags=["PII.NonSensitive"]), _column("id", tags=["PII.Sensitive"])],
    )
    resolution = resolve(manifest, _catalog())
    dim = resolution.tags["model.p.dim"]
    assert (dim["email"].tag, dim["email"].origin) == (PiiTag.SENSITIVE, Origin.PROPAGATED)
    assert (dim["id"].tag, dim["id"].origin, dim["id"].via) == (PiiTag.SENSITIVE, Origin.DECLARED, READ_BACK)
    assert resolution.tags["model.p.a_reader"]["learner_id"].tag == PiiTag.SENSITIVE
    [conflict] = resolution.conflicts
    assert (conflict.unique_id, conflict.column) == (READ_BACK, "email")
    assert (conflict.kept.tag, conflict.overridden.tag) == (PiiTag.SENSITIVE, PiiTag.NON_SENSITIVE)
    assert conflict.overridden.origin == Origin.DECLARED


def test_pii_none_on_a_model_column_stops_lineage() -> None:
    manifest = _manifest(
        {
            "m": ("select split_part(email, '@', 2) as domain from lake.raw.users", [USERS]),
            "n": ("select domain from lake.staging.m", ["model.p.m"]),
        },
        {"m": [_column("domain", tags=["PII.None"])]},
    )
    resolution = resolve(manifest, _catalog())
    assert resolution.tags["model.p.m"]["domain"].tag == PiiTag.NONE
    assert "model.p.n" not in resolution.tags


def test_a_glossary_identifiability_term_implies_the_tag() -> None:
    manifest = _manifest(
        {"m": ("select id as user_id from lake.raw.users", [USERS])},
        {"m": [_column("user_id", glossary=["open-learning.identifiability.direct-identifier"])]},
    )
    tag = resolve(manifest, _catalog()).tags["model.p.m"]["user_id"]
    assert (tag.tag, tag.origin) == (PiiTag.SENSITIVE, Origin.GLOSSARY)


def test_two_pii_tags_on_one_column_are_refused() -> None:
    manifest = _manifest({})
    manifest["sources"][USERS]["columns"]["email"]["meta"]["openmetadata"]["tags"].append("PII.NonSensitive")
    with pytest.raises(ValueError, match="more than one PII tag"):
        resolve(manifest, _catalog())


def test_sql_that_does_not_parse_marks_it_and_its_descendants_incomplete() -> None:
    manifest = _manifest(
        {
            "m": ("select email from lake.raw.users where (", [USERS]),
            "n": ("select email from lake.staging.m", ["model.p.m"]),
            "o": ("select email from lake.raw.users", [USERS]),
        }
    )
    resolution = resolve(manifest, _catalog())
    assert set(resolution.failures) == {"model.p.m"}
    assert resolution.incomplete == {"model.p.m", "model.p.n"}


def test_a_model_without_compiled_sql_is_incomplete_not_untagged() -> None:
    manifest = _manifest({"m": ("", [USERS]), "n": ("select email from lake.staging.m", ["model.p.m"])})
    resolution = resolve(manifest, _catalog())
    assert resolution.failures == {"model.p.m": "no compiled SQL in the manifest"}
    assert resolution.incomplete == {"model.p.m", "model.p.n"}


def test_the_source_declarations_use_only_pii_tags() -> None:
    declared = 0
    for path in DBT_DIR.glob("models/**/_*sources.yml"):
        for source in yaml.safe_load(path.read_text()).get("sources") or []:
            for table in source.get("tables") or []:
                for column in table.get("columns") or []:
                    meta = (column.get("config") or {}).get("meta") or {}
                    tags = (meta.get("openmetadata") or {}).get("tags") or []
                    pii = [t for t in tags if t.startswith("PII.")]
                    assert set(pii) <= set(SEVERITY), f"{table['name']}.{column['name']}: {pii}"
                    assert len(pii) <= 1, f"{table['name']}.{column['name']}: {pii}"
                    declared += len(pii)
    assert declared > 0

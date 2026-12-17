"""Run raw_history_snapshot across a unit's move from Airbyte to dlt, on DuckDB.

dbt unit tests don't cover snapshots, and the generator's tests
(src/ol_dbt_cli/tests/test_raw_history.py) never run the macro. This runs `dbt
snapshot` on a Postgres text[] column that Airbyte lands as an array and dlt as
its JSON text. It can't reproduce Trino's refusal to compare the two, because
DuckDB casts text when it compares, so it checks the stored column type and the
versions written. Row 1 holds a newline because DuckDB's own cast of JSON text to
a list reads the escape as the letter n, so leaving the text unparsed writes a
version. On DuckDB a lenient parse still raises on malformed text, and parsing a
column that is already an array changes nothing. Neither can be relied on in
production, so the compiled SQL is checked too.

Parsing the whole project takes minutes, so each test builds a project of one
source and one snapshot, with the repo's macros.
"""

import json
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
import yaml

DBT_PROJECT = Path(__file__).resolve().parents[1]
RAW_TABLE = "raw__mitlearn__app__postgres__profiles_profile"
SNAPSHOT = f"snapshot_{RAW_TABLE}"
# As `ol-dbt inventory history --write` generates it, less the settings the
# inventory may change.
SNAPSHOT_SQL = f"""
{{% snapshot {SNAPSHOT} %}}
{{{{ raw_history_snapshot(
    '{RAW_TABLE}',
    unique_key='id',
    varchar_array_columns=['delivery', 'goals']
) }}}}
{{% endsnapshot %}}
"""
# Where override_source.sql reads a production raw table on a DuckDB target.
RAW_RELATION = f"main.glue__ol_warehouse_production_raw__{RAW_TABLE}"

# Every loader column is in both loads: the one staging orders by comes from the
# inventory, and changes when the unit's `loader` does.
COLUMNS = "id, goals, delivery, _airbyte_extracted_at, _dlt_load_id"
AIRBYTE_ROWS = """
    (1, ['academic' || chr(10) || 'growth', 'career'], ['online'], 1, '1')
    , (2, ['career'], ['online'], 1, '1')
    , (3, null, [], 1, '1')
"""


class Project:
    """A dbt project holding the one snapshot, and the DuckDB file it runs on."""

    def __init__(self, root: Path, snapshot_sql: str = SNAPSHOT_SQL) -> None:
        self.root = root
        self.database = root / "history.duckdb"
        self._write(
            "dbt_project.yml",
            {
                # The macros dispatch in this namespace.
                "name": "open_learning",
                "profile": "open_learning",
                "version": "1.0.0",
                "macro-paths": [str(DBT_PROJECT / "macros")],
                "snapshots": {"+schema": "history"},
                "vars": yaml.safe_load((DBT_PROJECT / "dbt_project.yml").read_text())[
                    "vars"
                ],
                "flags": {"send_anonymous_usage_stats": False},
            },
        )
        self._write(
            "profiles.yml",
            {
                "open_learning": {
                    "target": "test",
                    "outputs": {"test": {"type": "duckdb", "path": str(self.database)}},
                }
            },
        )
        self._write(
            "models/sources.yml",
            {
                "sources": [
                    {
                        "name": "ol_warehouse_raw_data",
                        "schema": "ol_warehouse_production_raw",
                        "tables": [{"name": RAW_TABLE}],
                    }
                ]
            },
        )
        snapshots = root / "snapshots"
        snapshots.mkdir()
        (snapshots / "raw_history.sql").write_text(snapshot_sql)

    def _write(self, name: str, content: dict[str, object]) -> None:
        path = self.root / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(yaml.safe_dump(content))

    def load_raw(self, rows: str, array_type: str) -> None:
        """Replace the raw table, its arrays stored as ``array_type``."""
        with duckdb.connect(str(self.database)) as connection:
            connection.execute(
                f"create or replace table {RAW_RELATION} as "  # noqa: S608
                "select id, cast(goals as {0}) as goals, "
                "cast(delivery as {0}) as delivery, _airbyte_extracted_at, "
                "_dlt_load_id from (values {1}) as raw_rows({2})".format(
                    array_type, rows, COLUMNS
                )
            )

    def snapshot(self) -> subprocess.CompletedProcess[str]:
        """Run `dbt snapshot`."""
        return self._dbt("snapshot")

    def short_loads(self, *max_delete_fractions: float | None) -> list[bool]:
        """Run the load-side guard once, with one entry per limit.

        An entry for ``None`` leaves ``max_delete_fraction`` out.
        """
        table = {"snapshot": SNAPSHOT, "raw_table": RAW_TABLE, "unique_key": ["id"]}
        tables = [
            table if fraction is None else {**table, "max_delete_fraction": fraction}
            for fraction in max_delete_fractions
        ]
        args = json.dumps({"tables": tables})
        result = self._dbt("run-operation", "raw_history_load_guard", "--args", args)
        assert result.returncode == 0, result.stdout
        return [
            json.loads(line[line.index("{") :])["short"]
            for line in result.stdout.splitlines()
            if '"max_fraction"' in line
        ]

    def _dbt(self, *command: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603
            [
                str(Path(sys.executable).parent / "dbt"),
                *command,
                "--project-dir",
                str(self.root),
                "--profiles-dir",
                str(self.root),
            ],
            capture_output=True,
            text=True,
            check=False,
        )

    def selected_columns(self) -> str:
        """Return the select list the last run compiled the snapshot to."""
        compiled = self.root / "target/compiled/open_learning/snapshots/raw_history.sql"
        sql = (compiled / f"{SNAPSHOT}.sql").read_text()
        return sql[sql.rindex("select ") :].split("from")[0].strip()

    def history(self) -> list[tuple[object, ...]]:
        """Return each stored version, oldest first within an id."""
        with duckdb.connect(str(self.database)) as connection:
            return connection.execute(
                "select id, goals, delivery, dbt_valid_to is null, dbt_is_deleted "  # noqa: S608
                f"from main_history.{SNAPSHOT} order by id, dbt_valid_from"
            ).fetchall()

    def column_types(self) -> dict[str, str]:
        """Return the history table's column types."""
        with duckdb.connect(str(self.database)) as connection:
            return dict(
                connection.execute(
                    "select column_name, data_type from information_schema.columns "
                    "where table_name = ?",
                    [SNAPSHOT],
                ).fetchall()
            )


def _dlt_rows(goals_of_second: str) -> str:
    """Return the Airbyte rows as dlt lands them, with row 2's goals replaced."""
    first = json.dumps(["academic\ngrowth", "career"])
    online = json.dumps(["online"])
    return f"""
        (1, '{first}', '{online}', 2, '2')
        , (2, '{goals_of_second}', '{online}', 2, '2')
        , (3, null, '[]', 2, '2')
    """


@pytest.fixture
def project(tmp_path: Path) -> Project:
    """Return the project after a snapshot of the unit's Airbyte load."""
    project = Project(tmp_path)
    project.load_raw(AIRBYTE_ROWS, "varchar[]")
    result = project.snapshot()
    assert result.returncode == 0, result.stdout
    return project


def test_a_column_that_is_already_an_array_is_not_parsed(project: Project) -> None:
    assert project.selected_columns() == 'select "id", "goals", "delivery"'


def test_only_a_changed_row_gets_a_version_across_the_loader_change(
    project: Project,
) -> None:
    project.load_raw(_dlt_rows(json.dumps(["academic"])), "varchar")
    result = project.snapshot()
    assert result.returncode == 0, result.stdout

    assert project.history() == [
        (1, ["academic\ngrowth", "career"], ["online"], True, "False"),
        (2, ["career"], ["online"], False, "False"),
        (2, ["academic"], ["online"], True, "False"),
        (3, None, [], True, "False"),
    ]
    types = project.column_types()
    assert (types["goals"], types["delivery"]) == ("VARCHAR[]", "VARCHAR[]")


def test_a_history_first_written_from_dlt_stores_arrays(tmp_path: Path) -> None:
    project = Project(tmp_path)
    project.load_raw(_dlt_rows(json.dumps(["career"])), "varchar")
    result = project.snapshot()
    assert result.returncode == 0, result.stdout

    types = project.column_types()
    assert (types["goals"], types["delivery"]) == ("VARCHAR[]", "VARCHAR[]")
    # The strict parse, which raises on malformed text on every engine.
    assert project.selected_columns() == (
        'select "id", cast(cast("goals" as json) as varchar[]) as "goals", '
        'cast(cast("delivery" as json) as varchar[]) as "delivery"'
    )


def test_text_that_is_not_a_json_array_fails_and_writes_nothing(
    project: Project,
) -> None:
    before = project.history()
    project.load_raw(_dlt_rows("academic, career"), "varchar")
    result = project.snapshot()

    assert result.returncode != 0
    assert "Malformed JSON" in result.stdout
    assert project.history() == before


def _rows(ids: range) -> str:
    return ", ".join(f"({i}, ['career'], ['online'], 1, '1')" for i in ids)


@pytest.mark.parametrize(
    ("max_delete_fraction", "kept", "passes"),
    [(None, 20, False), (0.75, 20, True), (0.75, 8, False), (0.75, 0, False)],
    ids=["default", "raised", "over-the-raised-limit", "empty-load"],
)
def test_both_guards_use_the_tables_delete_fraction(
    tmp_path: Path, max_delete_fraction: float | None, kept: int, *, passes: bool
) -> None:
    sql = SNAPSHOT_SQL
    if max_delete_fraction is not None:
        sql = sql.replace(
            "unique_key='id',",
            f"unique_key='id',\n    max_delete_fraction={max_delete_fraction},",
        )
    project = Project(tmp_path, sql)
    project.load_raw(_rows(range(40)), "varchar[]")
    assert project.snapshot().returncode == 0

    project.load_raw(_rows(range(40)), "varchar[]")
    with duckdb.connect(str(project.database)) as connection:
        connection.execute(f"delete from {RAW_RELATION} where id >= {kept}")  # noqa: S608

    # The second entry shows that one table's limit does not reach the next.
    assert project.short_loads(max_delete_fraction, None) == [not passes, True]
    result = project.snapshot()
    assert (result.returncode == 0) is passes, result.stdout
    assert "raw_history_delete_guard" in result.stdout
    deleted = [row for row in project.history() if row[4] == "True"]
    assert len(deleted) == (40 - kept if passes else 0)

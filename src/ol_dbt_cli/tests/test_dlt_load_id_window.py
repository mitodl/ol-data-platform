"""Render load predicates to cover StarRocks' empty-batch planning shortcut."""

import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from jinja2 import Environment, nodes, select_autoescape

MACRO_PATH = Path(__file__).resolve().parents[2] / "ol_dbt" / "macros" / "dlt_load_id_window.sql"
STORED_LOAD = "1797028791.0881157"
RAW_RELATION = "raw.studentmodule"


@pytest.mark.parametrize(
    ("engine", "resource_type", "unchanged", "stored_load", "variables", "rows", "expected", "probes"),
    [
        ("starrocks", "model", True, STORED_LOAD, {}, [], "false", 1),
        ("starrocks", "model", True, STORED_LOAD, {}, [(1,)], f"_dlt_load_id > '{STORED_LOAD}'", 1),
        ("starrocks", "unit_test", True, STORED_LOAD, {}, [], f"_dlt_load_id > '{STORED_LOAD}'", 0),
        ("trino", "model", True, STORED_LOAD, {}, [], f"_dlt_load_id > '{STORED_LOAD}'", 0),
        ("duckdb", "model", True, STORED_LOAD, {}, [], f"_dlt_load_id > '{STORED_LOAD}'", 0),
        ("starrocks", "model", False, STORED_LOAD, {}, [], "_dlt_load_id >= '1797017991'", 0),
        ("starrocks", "model", True, None, {}, [], "true", 0),
        (
            "starrocks",
            "model",
            True,
            STORED_LOAD,
            {"raw_load_id_before": "1797030000"},
            [],
            "_dlt_load_id >= '1797017991' and _dlt_load_id < '1797030000'",
            0,
        ),
        (
            "starrocks",
            "model",
            True,
            STORED_LOAD,
            {"raw_load_id_from": "1797030000"},
            [],
            "_dlt_load_id >= '1797030000'",
            0,
        ),
    ],
)
def test_load_window(
    engine: str,
    resource_type: str,
    unchanged: bool,
    stored_load: str | None,
    variables: dict[str, str],
    rows: list[tuple[int]],
    expected: str,
    probes: int,
) -> None:
    """Skip only a proven empty batch; preserve late loads and rebuild bounds."""
    run_query = Mock(return_value=SimpleNamespace(rows=rows))
    environment = Environment(
        autoescape=select_autoescape(default_for_string=False),
        extensions=["jinja2.ext.do"],
    )
    template = environment.parse(MACRO_PATH.read_text())
    template.body = [
        node for node in template.body if isinstance(node, nodes.Macro) and node.name == "dlt_load_id_window"
    ]
    module = environment.from_string(template).make_module(
        {
            "execute": True,
            "modules": SimpleNamespace(re=re),
            "target": SimpleNamespace(type=engine),
            "model": SimpleNamespace(resource_type=resource_type),
            "var": lambda name, default=None: variables.get(name, default),
            "raw_unchanged_since_last_build": lambda relation: unchanged,
            "dlt_load_id_floor": lambda load: "1797017991",
            "run_query": run_query,
        }
    )

    result = module.dlt_load_id_window(stored_load, raw_relation=RAW_RELATION)

    assert result.strip() == expected
    assert run_query.call_count == probes
    if probes:
        run_query.assert_called_once_with(
            "select 1 from raw.studentmodule where _dlt_load_id > '1797028791.0881157' limit 1"
        )

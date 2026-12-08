"""Tests for lib/yaml_registry.py — YAML schema registry."""

from __future__ import annotations

import re
import textwrap
from pathlib import Path

import pytest

from ol_dbt_cli.lib.yaml_registry import SchemaFileError, build_yaml_registry


@pytest.fixture()
def models_dir(tmp_path: Path) -> Path:
    """Create a temporary models directory with sample YAML schema files."""
    staging = tmp_path / "staging" / "myplatform"
    staging.mkdir(parents=True)

    (staging / "_myplatform__models.yml").write_text(
        textwrap.dedent("""
        version: 2
        models:
        - name: stg__myplatform__users
          description: User accounts
          columns:
          - name: user_id
            description: int, primary key
            tests:
            - unique
            - not_null
          - name: user_email
            description: str, email
            tests:
            - not_null
          - name: user_is_active
            description: boolean
        - name: stg__myplatform__orders
          description: Orders table
          columns:
          - name: order_id
            description: int, primary key
        """).strip()
    )

    (staging / "_myplatform__sources.yml").write_text(
        textwrap.dedent("""
        version: 2
        sources:
        - name: ol_warehouse_raw_data
          tables:
          - name: raw__myplatform__users
            description: Raw user table
            columns:
            - name: id
            - name: email
            - name: is_active
          - name: raw__myplatform__orders
            description: Raw orders table
            columns:
            - name: order_id
            - name: user_id
        """).strip()
    )
    return tmp_path


class TestYamlRegistry:
    def test_loads_models(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        assert "stg__myplatform__users" in registry.models
        assert "stg__myplatform__orders" in registry.models

    def test_column_names(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        m = registry.get_model("stg__myplatform__users")
        assert m is not None
        assert m.column_names == {"user_id", "user_email", "user_is_active"}

    def test_column_tests(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        m = registry.get_model("stg__myplatform__users")
        assert m is not None
        assert "unique" in m.columns["user_id"].tests
        assert "not_null" in m.columns["user_id"].tests

    def test_unknown_model_returns_none(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        assert registry.get_model("nonexistent_model") is None

    def test_file_to_models_mapping(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        yaml_file = models_dir / "staging" / "myplatform" / "_myplatform__models.yml"
        names = registry.file_to_models.get(yaml_file, [])
        assert "stg__myplatform__users" in names
        assert "stg__myplatform__orders" in names

    def test_empty_models_dir(self, tmp_path: Path) -> None:
        (tmp_path / "staging").mkdir()
        registry = build_yaml_registry(tmp_path)
        assert len(registry.models) == 0

    def test_invalid_yaml_raises_naming_the_file(self, tmp_path: Path) -> None:
        (tmp_path / "staging").mkdir()
        bad = tmp_path / "staging" / "_bad.yml"
        bad.write_text("{ invalid yaml: [")
        with pytest.raises(SchemaFileError, match=re.escape(str(bad))):
            build_yaml_registry(tmp_path)

    def test_indexes_schema_files_regardless_of_name_or_extension(self, tmp_path: Path) -> None:
        # A schema file that does not follow the _*.yml convention (no leading
        # underscore, or a .yaml extension) must still be indexed — otherwise
        # get_changed_yaml_models would detect it but validate --changed-only
        # could never map it to a model.
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "schema.yml").write_text("version: 2\nmodels:\n- name: no_underscore_model\n")
        (staging / "props.yaml").write_text("version: 2\nmodels:\n- name: yaml_ext_model\n")
        registry = build_yaml_registry(tmp_path)
        assert registry.get_model("no_underscore_model") is not None
        assert registry.get_model("yaml_ext_model") is not None


class TestColumnTestParsing:
    """Both the legacy `tests:` and dbt>=1.8 `data_tests:` spellings are parsed."""

    def test_data_tests_key_is_parsed(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            textwrap.dedent("""
            version: 2
            models:
            - name: dim_thing
              columns:
              - name: thing_pk
                data_tests:
                - unique
                - not_null
            """).strip()
        )
        registry = build_yaml_registry(tmp_path)
        m = registry.get_model("dim_thing")
        assert m is not None
        assert set(m.columns["thing_pk"].tests) == {"unique", "not_null"}

    def test_both_spellings_merge(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            textwrap.dedent("""
            version: 2
            models:
            - name: dim_thing
              columns:
              - name: thing_pk
                tests:
                - unique
                data_tests:
                - not_null
                - relationships
            """).strip()
        )
        registry = build_yaml_registry(tmp_path)
        m = registry.get_model("dim_thing")
        assert m is not None
        assert set(m.columns["thing_pk"].tests) == {"unique", "not_null", "relationships"}

    def test_data_tests_config_dict_flattens_to_name(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            textwrap.dedent("""
            version: 2
            models:
            - name: dim_thing
              columns:
              - name: thing_pk
                data_tests:
                - unique
                - relationships:
                    to: ref('other')
                    field: id
            """).strip()
        )
        registry = build_yaml_registry(tmp_path)
        m = registry.get_model("dim_thing")
        assert m is not None
        assert set(m.columns["thing_pk"].tests) == {"unique", "relationships"}


class TestModelLevelTests:
    """Model-level `tests:`/`data_tests:` are captured on YamlModel.tests."""

    def test_model_level_composite_test_parsed(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            textwrap.dedent("""
            version: 2
            models:
            - name: tfact_enrollment
              tests:
              - dbt_utils.unique_combination_of_columns:
                  combination_of_columns: [a, b]
              columns:
              - name: enrollment_key
            """).strip()
        )
        registry = build_yaml_registry(tmp_path)
        m = registry.get_model("tfact_enrollment")
        assert m is not None
        assert m.tests == ["dbt_utils.unique_combination_of_columns"]

    def test_no_model_tests_is_empty_list(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text("version: 2\nmodels:\n- name: dim_thing\n")
        registry = build_yaml_registry(tmp_path)
        m = registry.get_model("dim_thing")
        assert m is not None
        assert m.tests == []


class TestColumnCaseNormalization:
    """YAML column names are lowercased to match manifest/sql_parser output."""

    def test_column_names_lowercased(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            textwrap.dedent("""
            version: 2
            models:
            - name: stg__thing
              columns:
              - name: CEUs
              - name: User_ID
            """).strip()
        )
        registry = build_yaml_registry(tmp_path)
        m = registry.get_model("stg__thing")
        assert m is not None
        assert m.column_names == {"ceus", "user_id"}
        assert m.columns["ceus"].name == "ceus"

    def test_source_column_names_lowercased(self, tmp_path: Path) -> None:
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_sources.yml").write_text(
            textwrap.dedent("""
            version: 2
            sources:
            - name: raw
              tables:
              - name: thing
                columns:
                - name: CEUs
            """).strip()
        )
        registry = build_yaml_registry(tmp_path)
        assert registry.get_source_columns("raw", "thing") == {"ceus"}


class TestYamlRegistrySources:
    def test_loads_source(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        assert "ol_warehouse_raw_data" in registry.sources

    def test_source_tables(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        src = registry.sources.get("ol_warehouse_raw_data")
        assert src is not None
        assert "raw__myplatform__users" in src.tables
        assert "raw__myplatform__orders" in src.tables

    def test_get_source_columns(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        cols = registry.get_source_columns("ol_warehouse_raw_data", "raw__myplatform__users")
        assert cols == {"id", "email", "is_active"}

    def test_get_source_columns_unknown_source(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        assert registry.get_source_columns("nonexistent", "some_table") is None

    def test_get_source_columns_unknown_table(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        assert registry.get_source_columns("ol_warehouse_raw_data", "nonexistent") is None

    def test_get_source_table(self, models_dir: Path) -> None:
        registry = build_yaml_registry(models_dir)
        tbl = registry.get_source_table("ol_warehouse_raw_data", "raw__myplatform__users")
        assert tbl is not None
        assert tbl.source_name == "ol_warehouse_raw_data"
        assert "id" in tbl.columns


class TestNestedModelDefinitions:
    """Nested model definitions inside a columns: list are handled gracefully."""

    def test_nested_model_excluded_from_parent_columns(self, tmp_path: Path) -> None:
        """A column entry with its own columns: key is NOT added to the parent's columns."""
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            "version: 2\n"
            "models:\n"
            "- name: parent_model\n"
            "  columns:\n"
            "  - name: real_column\n"
            "    description: A real column\n"
            "  - name: nested_model\n"
            "    description: Accidentally nested model\n"
            "    columns:\n"
            "    - name: nested_col\n"
        )
        registry = build_yaml_registry(tmp_path)
        parent = registry.models.get("parent_model")
        assert parent is not None
        assert "real_column" in parent.columns
        assert "nested_model" not in parent.columns  # must NOT appear as a column

    def test_nested_model_rescued_as_top_level(self, tmp_path: Path) -> None:
        """A column entry with its own columns: key IS registered as its own model."""
        staging = tmp_path / "staging"
        staging.mkdir()
        (staging / "_models.yml").write_text(
            "version: 2\n"
            "models:\n"
            "- name: parent_model\n"
            "  columns:\n"
            "  - name: real_column\n"
            "  - name: nested_model\n"
            "    description: Accidentally nested model\n"
            "    columns:\n"
            "    - name: nested_col\n"
            "      description: A column in the nested model\n"
        )
        registry = build_yaml_registry(tmp_path)
        nested = registry.models.get("nested_model")
        assert nested is not None, "nested model should be rescued into the registry"
        assert "nested_col" in nested.columns

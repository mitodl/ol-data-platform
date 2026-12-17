"""Shared pytest fixtures for ol_dlt tests.

The ``test`` profile runs every pipeline hermetically against an ephemeral
filesystem destination in a tmp dir — no AWS, Glue, or Dagster required.
"""

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from ol_dlt import config, vault


class FakeResponse:
    """Minimal stand-in for ``requests.Response`` for mocked HTTP in tests."""

    def __init__(
        self,
        *,
        json_data: Any = None,
        content: bytes = b"",
        status_code: int = 200,
        url: str = "",
    ) -> None:
        self._json = json_data
        self.content = content
        self.status_code = status_code
        self.url = url

    def json(self) -> Any:
        return self._json

    def raise_for_status(self) -> None:
        if self.status_code >= 400:  # noqa: PLR2004
            msg = f"HTTP {self.status_code}"
            raise RuntimeError(msg)


@pytest.fixture
def test_profile(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Path]:
    """Activate the ephemeral ``test`` profile pointing at a per-test tmp dir.

    Yields the destination root path so materialization tests can inspect the
    written parquet files directly if needed.
    """
    dest_root = tmp_path / "dest"
    dest_root.mkdir()
    monkeypatch.setenv("DLT_PROFILE", "test")
    monkeypatch.setenv("OL_DLT_BUCKET_URL", dest_root.as_uri())
    # Keep dlt's working/pipeline state inside the tmp dir too.
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    os.environ.pop("DLT_PROJECT_DIR", None)
    yield dest_root


@pytest.fixture
def sqlite_iceberg_lake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point dlt's Iceberg catalog at SQLite on disk and return the lake root.

    The repo's .dlt/config.toml points dlt at the Glue catalog. dlt's in-memory
    fallback is rebuilt per client and loses the table between loads, which is
    exactly the state a test needs to survive in order to evolve an existing
    table rather than recreate one.
    """
    lake = tmp_path / "lake"
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.setenv("ICEBERG_CATALOG__ICEBERG_CATALOG_NAME", "evolution_test")
    monkeypatch.setenv("ICEBERG_CATALOG__ICEBERG_CATALOG_TYPE", "sql")
    monkeypatch.setenv(
        "ICEBERG_CATALOG__ICEBERG_CATALOG_CONFIG",
        json.dumps(
            {
                "type": "sql",
                "uri": f"sqlite:///{tmp_path}/catalog.db",
                "warehouse": lake.as_uri(),
            }
        ),
    )
    return lake


def use_vault_oauth_client(
    monkeypatch: pytest.MonkeyPatch,
    *,
    profile: str,
    env_prefix: str,
    secret: dict[str, str],
) -> list[tuple[str, str]]:
    """Run a deployed ``profile`` whose OAuth client comes from a fake Vault.

    Clears the ``<env_prefix>_*`` variables a local profile would read instead,
    and serves ``secret`` for every KV read.

    :returns: The (mount, path) of each Vault read, appended as they happen.
    :rtype: list[tuple[str, str]]
    """
    for name in ("CLIENT_ID", "CLIENT_SECRET", "ACCESS_TOKEN_URL"):
        monkeypatch.delenv(f"{env_prefix}_{name}", raising=False)
    monkeypatch.setenv("DLT_PROFILE", profile)
    reads: list[tuple[str, str]] = []

    def _read_kv_secret(mount: str, path: str, **_kw: Any) -> dict[str, str]:
        reads.append((mount, path))
        return secret

    monkeypatch.setattr(vault, "read_kv_secret", _read_kv_secret)
    return reads


def resource_state(
    pipeline_source: str, pipeline_name: str, source: str, resource: str
) -> dict[str, Any]:
    """Return the dlt state a pipeline holds for one resource of one source."""
    pipeline = config.pipeline_for(pipeline_source, pipeline_name=pipeline_name)
    return pipeline.state["sources"][source]["resources"][resource]

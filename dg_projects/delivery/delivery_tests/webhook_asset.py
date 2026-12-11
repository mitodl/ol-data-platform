"""Invoke a learning_resources webhook asset on in-memory tables."""

from collections.abc import Callable
from types import ModuleType, SimpleNamespace
from typing import Any

import polars as pl
import pytest
from dagster import build_asset_context


class FakeLearnClient:
    """Record each webhook batch instead of posting it."""

    def __init__(self) -> None:
        self.batches: list[dict[str, Any]] = []

    def notify_learning_resources(self, resources, **kwargs):
        self.batches.append({"resources": resources, **kwargs})
        return {"status": "success"}


def deliver(
    monkeypatch: pytest.MonkeyPatch,
    module: ModuleType,
    asset_fn: Callable[..., Any],
    tables: dict[str, list[dict[str, Any]]],
) -> FakeLearnClient:
    """Run ``asset_fn`` with its integrations tables read from ``tables``.

    :param module: the asset's module, where its table reads are patched
    :param asset_fn: the asset to invoke
    :param tables: rows for each table name the asset reads
    :returns: the client that recorded the batches the asset sent
    :rtype: FakeLearnClient
    """
    monkeypatch.setattr(
        module,
        "read_integrations_table",
        lambda _context, table: pl.DataFrame(tables[table], infer_schema_length=None),
    )
    # A directly invoked asset has no run to tag.
    monkeypatch.setattr(module, "skip_run_retries", lambda _context: None)
    client = FakeLearnClient()
    asset_fn(context=build_asset_context(), learn_api=SimpleNamespace(client=client))
    return client

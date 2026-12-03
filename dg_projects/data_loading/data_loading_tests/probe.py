"""Run a function of an asset's execution context inside a tagged run."""

from collections.abc import Callable
from typing import Any

from dagster import AssetExecutionContext, asset, materialize


def in_tagged_run(
    tags: dict[str, str], read: Callable[[AssetExecutionContext], Any]
) -> Any:
    """Materialize a one-asset run with ``tags`` and return ``read(context)``.

    An exception from ``read`` propagates.
    """
    seen: list[Any] = []

    @asset
    def probe(context: AssetExecutionContext) -> None:
        seen.append(read(context))

    assert materialize([probe], tags=tags).success
    return seen[0]

"""Freshness policies for dbt models, bounded by their data contract's SLA if any.

A contract in the repository's ``contracts/`` directory declares its asset's
refresh SLA. OpenMetadata stores that SLA but never evaluates it, so for a
``dbt_model`` contract the bound comes from the contract and Dagster's
freshness daemon enforces it. Every other covered model keeps the layer-wide
default policy, unless ``default_policy_keys`` finds it is not rebuilt on a
schedule.
"""

import warnings
from collections.abc import Callable, Collection, Iterable, Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

from dagster import AssetKey, AssetsDefinition, FreshnessPolicy
from dagster_dbt import DagsterDbtTranslator
from dagster_dbt.asset_utils import get_asset_key_for_model
from ol_dbt_cli.lib.data_contracts import DataContract, freshness_bound
from ol_orchestrate.lib.constants import DAGSTER_ENV

from lakehouse.lib.repo_paths import find_upward

# dg_projects/lakehouse/Dockerfile copies contracts/ here.
CONTRACTS_FALLBACK = Path("/app/contracts")

# dbt meta key. `freshness_policy: false` marks a model or snapshot that is not
# rebuilt on a schedule (only when its input changes, or not while its work is
# paused), so no time window fits it.
FRESHNESS_POLICY_META = "freshness_policy"


def _has_source_ancestor(parent_map: Mapping[str, list[str]], unique_id: str) -> bool:
    seen: set[str] = set()
    pending = list(parent_map[unique_id])
    while pending:
        node = pending.pop()
        if node.startswith("source."):
            return True
        if node not in seen:
            seen.add(node)
            pending.extend(parent_map[node])
    return False


def default_policy_keys(
    asset_keys: Iterable[AssetKey],
    manifest: Mapping[str, Any],
    translator: DagsterDbtTranslator,
    groups: Collection[str],
) -> list[AssetKey]:
    """Return the keys in *groups* that the layer-wide default policy fits.

    The default bound assumes a table is rebuilt on a schedule, which holds when
    something upstream of it is loaded on one. Two kinds are left out:

    - A model or snapshot with no dbt source upstream: a constant table such as
      ``dim_date``, or one built only from seeds. Nothing upstream ever changes,
      so the automation sensor never rebuilds it, and a time window fails a day
      after each deploy and stays failed.
    - One whose meta sets ``freshness_policy: false``, because it is not
      rebuilt on a schedule (e.g. the courseware knowledge graph tables: the
      ml graph asset skips a run when its input is unchanged).

    A data contract's SLA still gives either one a policy, in
    ``with_freshness_policies``.

    :param asset_keys: the dbt project's asset keys
    :param manifest: the dbt manifest the keys come from
    :param translator: the translator that keyed the manifest's nodes
    :param groups: the first key segments (dbt layers) the default applies to
    :returns: the keys to give the default policy
    :rtype: list[AssetKey]
    :raises ValueError: when a ``freshness_policy`` meta value is not a YAML
        boolean, since a quoted "false" would otherwise be ignored
    """
    nodes = {
        translator.get_asset_key(node): node
        for node in manifest["nodes"].values()
        if node["resource_type"] in {"model", "snapshot", "seed"}
    }
    in_groups = [key for key in asset_keys if key.path[0] in groups]
    meta = {
        key: nodes[key]["config"].get("meta", {}).get(FRESHNESS_POLICY_META)
        for key in in_groups
    }
    not_bool = sorted(
        key.to_user_string()
        for key, value in meta.items()
        if value is not None and not isinstance(value, bool)
    )
    if not_bool:
        msg = f"{FRESHNESS_POLICY_META} meta must be a YAML boolean: {not_bool}"
        raise ValueError(msg)
    parent_map = manifest["parent_map"]
    return [
        key
        for key in in_groups
        if meta[key] is not False
        and _has_source_ancestor(parent_map, nodes[key]["unique_id"])
    ]


def find_contracts_dir() -> Path:
    """Locate the repository's ``contracts/`` from the source tree or the image.

    Unlike a missing inventory, a missing contracts directory has no asset to
    fail on: every contracted model would quietly fall back to the default
    bound. So a deployed image without it fails to load; only dev, where a
    partial checkout is normal, gets a warning.

    :raises FileNotFoundError: outside dev, when no ``contracts/`` is found.
    """
    found = find_upward(Path(__file__), Path("contracts"), CONTRACTS_FALLBACK)
    if not found.is_dir():
        msg = (
            f"No contracts directory at {found}; every dbt model would get the "
            "default freshness policy."
        )
        if DAGSTER_ENV != "dev":
            raise FileNotFoundError(msg)
        warnings.warn(msg, stacklevel=2)
    return found


def dbt_model_key_lookup(
    dbt_assets: AssetsDefinition,
) -> Callable[[str], AssetKey | None]:
    """Map a dbt model name to its asset key in *dbt_assets*, or ``None`` if absent.

    A model the project selects out, or that only another target enables (e.g.
    the StarRocks-only models), has no asset here to hold a policy.
    """

    def lookup(model_name: str) -> AssetKey | None:
        try:
            key = get_asset_key_for_model([dbt_assets], model_name)
        except KeyError:
            return None
        return key if key in dbt_assets.keys else None

    return lookup


def contract_freshness_bounds(
    contracts: Iterable[DataContract],
    model_key: Callable[[str], AssetKey | None],
) -> dict[AssetKey, timedelta]:
    """Return the SLA freshness bound of each contracted dbt model, by asset key.

    Contracts without ``sla.refreshFrequency`` are left out, as are
    ``dbt_source`` and ``fqn`` contracts, whose assets are not dbt models.

    :param model_key: resolves a dbt model name to its asset key, ``None`` when
        the code location has no such asset.
    """
    bounds = {}
    for contract in contracts:
        bound = freshness_bound(contract)
        if bound is None:
            continue
        key = model_key(contract.entity.target)
        if key is None:
            warnings.warn(
                f"{contract.path.name} sets an SLA for dbt model "
                f"{contract.entity.target!r}, which this code location has no "
                "asset for; its freshness is not tracked.",
                stacklevel=2,
            )
            continue
        bounds[key] = bound
    return bounds


def with_freshness_policies(
    dbt_assets: AssetsDefinition,
    default_keys: Iterable[AssetKey],
    default_policy: FreshnessPolicy,
    contract_bounds: Mapping[AssetKey, timedelta],
) -> AssetsDefinition:
    """Give each of *default_keys*, and each contracted asset, one freshness policy.

    An asset with a contract bound fails once its last update is older than the
    bound, whether or not it is in *default_keys*: a default policy with its own
    windows would report it stale before a longer contract bound expires. Every
    other default key gets *default_policy*. ``map_asset_specs`` keeps the op,
    the hoisted dbt-test checks and every key.
    """
    policies = dict.fromkeys(default_keys, default_policy) | {
        key: FreshnessPolicy.time_window(fail_window=bound)
        for key, bound in contract_bounds.items()
    }
    return dbt_assets.map_asset_specs(
        lambda spec: (
            spec.replace_attributes(freshness_policy=policies[spec.key])
            if spec.key in policies
            else spec
        )
    )

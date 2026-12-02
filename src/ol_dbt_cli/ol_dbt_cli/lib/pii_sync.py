"""Write resolved PII tags onto OpenMetadata table columns.

Each resolved tag becomes a Confirmed label in the ``PII`` classification, with
a label type that says where it came from: ``Manual`` for a declaration in
git, ``Automated`` for a glossary identifiability term, ``Propagated`` for
lineage. (Not ``Derived``: OpenMetadata reserves that for the tags it computes
from glossary terms on read and never stores a ``Derived`` label it is sent.)
A resolved tag replaces whatever PII label the column had (the
auto-classifier's Suggested one, or a different tag set in the UI), so git is
the source of truth for every column it resolves. On a column it does not
resolve, the sync removes only the ``Automated`` and ``Propagated`` labels and
leaves the classifier's suggestions and labels people set, except on loader
bookkeeping columns (``_airbyte_*``, ``_ab_cdc_*``, ``_dlt_*``), where it
removes the classifier's suggestions: they hold load metadata, never personal
data, and the classifier no longer scans the raw schema they are in to replace
them.

OpenMetadata matches a column's labels by tag and source only, so a PATCH that
turns the classifier's ``PII.Sensitive`` suggestion into a confirmed
``PII.Sensitive`` changes nothing. :func:`clearing_ops` removes such a label
first, so the patch after it adds the new one.

OpenMetadata's auto-classifier skips a column that already carries any PII
tag, so a column tagged here is not suggested again.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ol_dbt_cli.lib.data_contracts import relation_fqn
from ol_dbt_cli.lib.pii_lineage import Origin

if TYPE_CHECKING:
    from ol_dbt_cli.lib.pii_lineage import ColumnTag, Resolution

PII_CLASSIFICATION_PREFIX = "PII."
LABEL_TYPES = {Origin.DECLARED: "Manual", Origin.GLOSSARY: "Automated", Origin.PROPAGATED: "Propagated"}
SYNC_LABEL_TYPES = {LABEL_TYPES[Origin.GLOSSARY], LABEL_TYPES[Origin.PROPAGATED]}
CLASSIFIER_LABEL_TYPE = "Generated"
BOOKKEEPING_PREFIXES = ("_airbyte_", "_ab_cdc_", "_dlt_")
TABLE_FIELDS = "columns,tags"
SYNCED_RESOURCE_TYPES = {"model", "snapshot", "seed", "source"}


def table_fqn(node: dict[str, Any], service: str) -> str:
    """Return OpenMetadata's FQN for the relation a raw manifest node builds or reads."""
    name = node.get("identifier") or node.get("alias") or node["name"]
    return relation_fqn(service, node["database"], node["schema"], name)


def relation_tags(
    nodes: dict[str, dict[str, Any]], resolution: Resolution, service: str
) -> dict[str, tuple[dict[str, ColumnTag], bool]]:
    """Return each relation's resolved column tags, and whether its resolution is complete, keyed by table FQN.

    Several manifest nodes can name one relation: a dimensional model is also
    declared as a source so that downstream models can read it. Syncing each
    node on its own would let the source, which resolves nothing, remove the
    labels the model's patch had just set. The nodes are merged instead, the
    built node's tag winning over the source's for a column both resolve, as
    in :func:`~ol_dbt_cli.lib.pii_lineage.resolve`. So a tag declared on a
    read-back source column does not override what the model resolves:
    declare it upstream of the model.

    :param nodes: manifest sources and nodes by unique id.
    """
    relations: dict[str, tuple[dict[str, ColumnTag], bool]] = {}
    built_first = sorted(nodes.items(), key=lambda item: (item[1]["resource_type"] == "source", item[0]))
    for unique_id, node in built_first:
        if node["resource_type"] not in SYNCED_RESOURCE_TYPES or not node.get("database"):
            continue
        fqn = table_fqn(node, service)
        wanted, complete = relations.get(fqn, ({}, True))
        for column, tag in resolution.tags.get(unique_id, {}).items():
            wanted.setdefault(column, tag)
        relations[fqn] = (wanted, complete and unique_id not in resolution.incomplete)
    return relations


def label(tag: ColumnTag) -> dict[str, str]:
    return {
        "tagFQN": tag.tag.value,
        "source": "Classification",
        "labelType": LABEL_TYPES[tag.origin],
        "state": "Confirmed",
    }


def _stored(column: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the column's labels without the ``Derived`` ones OpenMetadata adds on read and ignores on write."""
    return [t for t in column.get("tags") or [] if t.get("labelType") != "Derived"]


def _triple(label: dict[str, Any]) -> tuple[str, str, str]:
    return label["tagFQN"], label.get("labelType", ""), label.get("state", "")


def _identity(labels: list[dict[str, Any]]) -> list[tuple[str, str, str]]:
    """Return the labels' identities, in an order that ignores the order OpenMetadata returns them in."""
    return sorted(_triple(t) for t in labels)


def column_labels(
    name: str, current: list[dict[str, Any]], wanted: ColumnTag | None, *, remove_unresolved: bool = True
) -> list[dict[str, Any]]:
    """Return the labels column *name* should carry: its non-PII labels plus the PII label the sync decides.

    :param remove_unresolved: False for a table whose resolution is incomplete:
        the sync then only adds a label to a column that has no PII label,
        and changes or removes none.
    """
    kept = [t for t in current if not t["tagFQN"].startswith(PII_CLASSIFICATION_PREFIX)]
    if not remove_unresolved and (wanted is None or len(kept) < len(current)):
        return current
    if wanted is not None:
        return [*kept, label(wanted)]
    removed = set(SYNC_LABEL_TYPES)
    if name.lower().startswith(BOOKKEEPING_PREFIXES):
        removed.add(CLASSIFIER_LABEL_TYPE)
    return [
        *kept,
        *(
            t
            for t in current
            if t["tagFQN"].startswith(PII_CLASSIFICATION_PREFIX) and t.get("labelType") not in removed
        ),
    ]


def patch_ops(
    table: dict[str, Any], wanted: dict[str, ColumnTag], *, remove_unresolved: bool = True
) -> list[dict[str, Any]]:
    """JSON Patch operations that bring *table*'s top-level column labels to *wanted*.

    :param table: the table as OpenMetadata returns it with ``fields=columns,tags``.
    :param wanted: lowercase column name -> its resolved tag.
    :param remove_unresolved: see :func:`column_labels`.
    """
    ops = []
    for index, column in enumerate(table.get("columns") or []):
        current = _stored(column)
        labels = column_labels(
            column["name"], current, wanted.get(column["name"].lower()), remove_unresolved=remove_unresolved
        )
        if _identity(labels) != _identity(current):
            ops.append({"op": "add", "path": f"/columns/{index}/tags", "value": labels})
    return ops


def _key(label: dict[str, Any]) -> tuple[str, str]:
    """Return what OpenMetadata compares two labels by: the tag and its source, not the label type or state."""
    return label["tagFQN"], label.get("source", "")


def clearing_ops(table: dict[str, Any], ops: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """JSON Patch operations to send before *ops*, removing each label *ops* only changes the type or state of.

    OpenMetadata would read such a change as no change and keep the stored label.

    :param table: the table *ops* were computed against.
    :param ops: operations from :func:`patch_ops`.
    """
    columns = table.get("columns") or []
    clearing = []
    for op in ops:
        current = _stored(columns[int(op["path"].split("/")[2])])
        wanted = {_key(t): _triple(t) for t in op["value"]}
        changed = {_key(t) for t in current if _key(t) in wanted and wanted[_key(t)] != _triple(t)}
        if changed:
            clearing.append({**op, "value": [t for t in current if _key(t) not in changed]})
    return clearing


def restore_ops(
    table: dict[str, Any], live: dict[str, Any], clearing: list[dict[str, Any]], ops: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """JSON Patch operations that put back the labels *clearing* removed, on each column *ops* did not then set.

    :param table: the table as read before *clearing* was sent.
    :param live: the same table read again after the patch carrying *ops* failed.
    """
    wanted = {op["path"]: op["value"] for op in ops}
    restore = []
    for op in clearing:
        index = int(op["path"].split("/")[2])
        before, now = table["columns"][index], live["columns"][index]
        if before["name"] == now["name"] and _identity(_stored(now)) != _identity(wanted[op["path"]]):
            restore.append({**op, "value": _stored(before)})
    return restore

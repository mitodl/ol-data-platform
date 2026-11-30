"""Write resolved PII tags onto OpenMetadata table columns.

Each resolved tag becomes a Confirmed label in the ``PII`` classification, with
a label type that says where it came from: ``Manual`` for a declaration in
git, ``Derived`` for a glossary identifiability term, ``Propagated`` for
lineage. A resolved tag replaces whatever PII label the column had (the
auto-classifier's Suggested one, or a different tag set in the UI), so git is
the source of truth for every column it resolves. On a column it does not
resolve, the sync removes only the ``Derived`` and ``Propagated`` labels,
which nothing else writes, and leaves the classifier's suggestions and
labels people set, except on loader bookkeeping columns (``_airbyte_*``,
``_ab_cdc_*``, ``_dlt_*``), where it removes the classifier's suggestions:
they hold load metadata, never personal data, and the classifier no longer
scans the raw schema they are in to replace them.

OpenMetadata's auto-classifier skips a column that already carries any PII
tag, so a column tagged here is not suggested again.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ol_dbt_cli.lib.pii_lineage import Origin

if TYPE_CHECKING:
    from ol_dbt_cli.lib.pii_lineage import ColumnTag

PII_CLASSIFICATION_PREFIX = "PII."
LABEL_TYPES = {Origin.DECLARED: "Manual", Origin.GLOSSARY: "Derived", Origin.PROPAGATED: "Propagated"}
SYNC_LABEL_TYPES = {LABEL_TYPES[Origin.GLOSSARY], LABEL_TYPES[Origin.PROPAGATED]}
CLASSIFIER_LABEL_TYPE = "Generated"
BOOKKEEPING_PREFIXES = ("_airbyte_", "_ab_cdc_", "_dlt_")
TABLE_FIELDS = "columns,tags"


def table_fqn(node: dict[str, Any], service: str) -> str:
    """OpenMetadata's FQN for the relation a manifest node builds or reads.

    Lowercased because the lake's Glue catalog stores names lowercase, as in
    :func:`ol_dbt_cli.lib.data_contracts.om_fqn`.
    """
    name = node.get("identifier") or node.get("alias") or node["name"]
    return ".".join((service, *(part.lower() for part in (node["database"], node["schema"], name))))


def label(tag: ColumnTag) -> dict[str, str]:
    return {
        "tagFQN": tag.tag.value,
        "source": "Classification",
        "labelType": LABEL_TYPES[tag.origin],
        "state": "Confirmed",
    }


def _identity(labels: list[dict[str, Any]]) -> list[tuple[str, str, str]]:
    """Return the labels' identities, in an order that ignores the order OpenMetadata returns them in."""
    return sorted((t["tagFQN"], t.get("labelType", ""), t.get("state", "")) for t in labels)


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
        current = column.get("tags") or []
        labels = column_labels(
            column["name"], current, wanted.get(column["name"].lower()), remove_unresolved=remove_unresolved
        )
        if _identity(labels) != _identity(current):
            ops.append({"op": "add", "path": f"/columns/{index}/tags", "value": labels})
    return ops

#!/usr/bin/env python3
"""Create the platform's Learn embedding collections on a Learn Qdrant cluster.

The ml code location's projection writes ``{base}.platform_content_files`` and
``{base}.platform_topics`` with a key scoped to those two collections, which may
not create them. This creates each one, once per cluster, with the settings and
payload indexes of the Learn collection it stands beside (``content_files`` and
``topics``), as the cluster reports them. See docs/learn_embedding_config.md,
"The platform writes its own content-file collection on Learn's cluster".

The key must be allowed to create collections: Learn's manage key,
``qdrant.api_key_v2`` in the kv-v2 secret secret-mitlearn/secrets of the
environment's Vault. Read it into the environment, not the command line:

    export QDRANT_URL=$(vault read -field=host secret-data/pipelines/qdrant)
    export QDRANT_API_KEY=$(vault kv get -format=json secret-mitlearn/secrets \
        | jq -r .data.data.qdrant.api_key_v2)
    uv run bin/qdrant-platform-collections.py mitlearn-qa

Replication 1 while Learn does not read the collections; raise it before Learn
switches to them (the cost section of docs/learn_embedding_config.md).
"""
# ruff: noqa: T201

import os

from cyclopts import App
from ol_orchestrate.lib.embeddings.qdrant import (
    create_collection_like,
    create_missing_payload_indexes,
)
from qdrant_client import QdrantClient

# The platform's collection and the Learn collection whose settings it copies.
TEMPLATES = {
    "platform_content_files": "content_files",
    "platform_topics": "topics",
}

app = App(help=__doc__)


@app.default
def create(base: str, *, replication_factor: int = 1) -> None:
    """Create every platform collection that does not exist yet, and index any
    that exists without its template's payload indexes.

    :param base: the collections' prefix, e.g. mitlearn-qa
    :param replication_factor: replicas of each shard
    """
    client = QdrantClient(
        url=os.environ["QDRANT_URL"], api_key=os.environ["QDRANT_API_KEY"]
    )
    for collection, template in TEMPLATES.items():
        name = f"{base}.{collection}"
        if client.collection_exists(name):
            # A run stopped between creating a collection and its indexes.
            added = create_missing_payload_indexes(client, f"{base}.{template}", name)
            print(f"{name} exists; indexes added: {added or 'none'}")
            continue
        create_collection_like(
            client,
            f"{base}.{template}",
            name,
            replication_factor=replication_factor,
        )
        print(f"created {name} like {base}.{template}")


if __name__ == "__main__":
    app()

"""The S3 filesystem every ol_dlt source reads through."""

from typing import Any

import s3fs

STATIC_CREDENTIAL_ARGUMENTS = frozenset({"key", "secret", "token"})


def filesystem(**kwargs: Any) -> s3fs.S3FileSystem:
    """Return an s3fs filesystem with refreshing credentials and no listing cache.

    It takes no key, secret or token. dlt's
    ``AwsCredentials.to_session_credentials()`` snapshots the pod's IRSA
    credentials as static strings, and s3fs has no way to refresh those, so a
    run that outlives the STS token (about an hour) fails every later request
    with ExpiredToken. Given none, aiobotocore uses its own credential chain,
    which re-assumes the role when the token expires.

    It keeps no listing cache. fsspec returns the same instance for the same
    arguments within a process, so every batch of a ``load_in_batches`` run
    shares one cache, and s3fs keeps the first listing of each directory. A
    file written into a directory after a batch listed it is then missing from
    a later batch's listing, or fails to open with FileNotFoundError when the
    listing went around the cache (course_xml_blocks, Dagster run ca8480f7,
    2026-12-03). Each file's metadata is fetched with its own request instead.

    :param kwargs: Further ``S3FileSystem`` arguments, e.g. ``anon=True`` for a
        public bucket.
    :returns: The filesystem.
    :rtype: s3fs.S3FileSystem
    :raises ValueError: If ``kwargs`` passes static credentials.
    """
    if static := STATIC_CREDENTIAL_ARGUMENTS & kwargs.keys():
        msg = f"ol_dlt.s3.filesystem takes no static credentials: {sorted(static)}"
        raise ValueError(msg)
    return s3fs.S3FileSystem(use_listings_cache=False, **kwargs)

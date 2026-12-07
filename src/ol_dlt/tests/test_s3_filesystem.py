"""Every ol_dlt source builds its S3 filesystem through ``ol_dlt.s3``."""

import ast
from pathlib import Path
from typing import Any

import pytest

import ol_dlt
from ol_dlt import s3

PACKAGE = Path(ol_dlt.__file__).parent


def test_filesystem_turns_off_the_listing_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    built: list[dict[str, Any]] = []
    monkeypatch.setattr(s3.s3fs, "S3FileSystem", lambda **kwargs: built.append(kwargs))
    s3.filesystem()
    s3.filesystem(anon=True)
    assert built == [
        {"use_listings_cache": False},
        {"use_listings_cache": False, "anon": True},
    ]


@pytest.mark.parametrize("argument", sorted(s3.STATIC_CREDENTIAL_ARGUMENTS))
def test_filesystem_refuses_static_credentials(argument: str) -> None:
    """Static credentials can't refresh, so a long run would hit ExpiredToken."""
    with pytest.raises(ValueError, match=argument):
        s3.filesystem(**{argument: "value"})


def test_no_source_builds_an_s3_filesystem_itself() -> None:
    """A direct ``S3FileSystem()`` would share a listing cache across batches."""
    direct = [
        f"{path.relative_to(PACKAGE)}:{node.lineno}"
        for path in sorted(PACKAGE.rglob("*.py"))
        if path != PACKAGE / "s3.py"
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute | ast.Name)
        and getattr(node.func, "attr", getattr(node.func, "id", None)) == "S3FileSystem"
    ]
    assert direct == []

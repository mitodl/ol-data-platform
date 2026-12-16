"""Parse YAML with libyaml.

``ol-dbt validate`` runs about ten project-wide checks that each parse every schema
file under ``src/ol_dbt``. PyYAML's pure-Python ``SafeLoader`` takes about 9s per
pass over the project, and libyaml's ``CSafeLoader`` about 0.8s with the same
result for every file in it. A PyYAML built without libyaml has no
``CSafeLoader``, so that case falls back to the pure-Python loader.
"""

from __future__ import annotations

from typing import Any

import yaml

try:
    from yaml import CSafeLoader as _SafeLoader
except ImportError:
    from yaml import SafeLoader as _SafeLoader  # type: ignore[assignment]


def load_yaml(text: str) -> Any:
    """Parse one YAML document as ``yaml.safe_load`` would.

    :param text: The YAML document.
    :returns: The parsed document, ``None`` for an empty one.
    """
    return yaml.load(text, Loader=_SafeLoader)

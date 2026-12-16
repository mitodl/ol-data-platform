from typing import Any

import pytest

pytest_plugins = ("pytest_jupyter.jupyter_server",)


@pytest.fixture
def jp_server_config(jp_server_config: Any) -> dict[str, Any]:  # noqa: ARG001
    return {
        "ServerApp": {
            "jpserver_extensions": {"ol_notebook_jupyterlab": True},
            # Every endpoint has to require authentication.
            "allow_unauthenticated_access": False,
        }
    }

from unittest.mock import MagicMock

import pymysql.err
import pytest
from legacy_openedx.resources import mysql_db
from legacy_openedx.resources.mysql_db import VaultMySQLClientFactory


def test_failed_reconnect_drops_the_closed_client(monkeypatch):
    factory = VaultMySQLClientFactory.model_construct(
        vault=MagicMock(),
        vault_mount_point="mariadb-test",
        mysql_hostname="db.example",
        mysql_db_name="edxapp",
    )
    closed_client = MagicMock()
    factory._client = closed_client
    monkeypatch.setattr(
        VaultMySQLClientFactory, "_generate_credentials", lambda _: ("user", "pass")
    )
    monkeypatch.setattr(mysql_db.time, "sleep", lambda _: None)
    access_denied = pymysql.err.OperationalError(
        mysql_db._ER_ACCESS_DENIED_ERROR,
        "Access denied",
    )
    monkeypatch.setattr(mysql_db, "MySQLClient", MagicMock(side_effect=access_denied))

    with pytest.raises(pymysql.err.OperationalError):
        factory._connect()

    closed_client.connection.close.assert_called_once()
    assert factory._client is None

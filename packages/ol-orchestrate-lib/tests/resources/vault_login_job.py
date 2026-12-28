"""A two-step job whose definitions log in to Vault at import, as ours do.

test_vault.py runs it with Dagster's multiprocess executor, which imports this
module again in the process it starts for each step.
"""

import os
from pathlib import Path

from dagster import Definitions, job, multiprocess_executor, op
from ol_orchestrate.resources.secrets import vault as vault_module
from ol_orchestrate.resources.secrets.vault import Vault

vault_module.SERVICE_ACCOUNT_TOKEN_PATH = Path(os.environ["TEST_SA_TOKEN_PATH"])

vault = Vault(
    vault_addr=os.environ["TEST_VAULT_ADDR"], vault_role="dagster", auth_mount="k8s"
)
vault.authenticate()


@op
def first(vault: Vault) -> None:
    assert vault.client.is_authenticated()


@op
def second(vault: Vault) -> None:
    assert vault.client.is_authenticated()


@job(executor_def=multiprocess_executor)
def two_steps():
    first()
    second()


defs = Definitions(jobs=[two_steps], resources={"vault": vault})

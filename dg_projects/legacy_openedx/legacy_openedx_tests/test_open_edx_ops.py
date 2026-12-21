import pytest
from dagster import build_op_context
from legacy_openedx.ops.open_edx import export_single_edx_course


class _UnreadableCredentials:
    @property
    def client(self):
        msg = "permission denied reading the OAuth client from Vault"
        raise PermissionError(msg)


def test_credential_failure_fails_the_course_export_step():
    context = build_op_context(resources={"openedx": _UnreadableCredentials()})

    with pytest.raises(PermissionError):
        export_single_edx_course(context, "course-v1:MITx+1.00x+2026_Fall")

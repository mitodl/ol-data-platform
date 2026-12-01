"""Checks on the bundled RLS policy file."""

import json
import re
from pathlib import Path

import pytest

POLICY_FILE = Path(__file__).parents[1] / "policies" / "ol_rls_policies.json"
SAFE_EMAIL = "{{ [current_user_email()] | where_in }}"
JINJA_EXPRESSION = re.compile(r"\{\{.*?\}\}")

POLICIES = json.loads(POLICY_FILE.read_text())["rls_filters"]


def _assert_user_values_quoted_by_where_in(clause: str) -> None:
    # A quoted '{{ current_user_email() }}' lets an email containing a quote end
    # the string literal and rewrite the filter; where_in quotes it per dialect.
    for match in JINJA_EXPRESSION.finditer(clause):
        if "current_user" in match.group():
            assert match.group() == SAFE_EMAIL, match.group()
            assert not clause[: match.start()].rstrip().endswith("'"), clause


@pytest.mark.parametrize("policy", POLICIES, ids=lambda p: p["name"])
def test_policy_user_values_quoted_by_where_in(policy):
    _assert_user_values_quoted_by_where_in(policy["clause"])


@pytest.mark.parametrize(
    "clause",
    [
        "user_email = '{{ current_user_email() }}'",
        "user_email = '{{ current_user_email () }}'",
        "user_email = '{{current_user_email.__call__()}}'",
        "user_email IN '{{ [current_user_email()] | where_in }}'",
        "username = '{{ current_username() }}'",
    ],
)
def test_unsafe_clauses_are_refused(clause):
    with pytest.raises(AssertionError):
        _assert_user_values_quoted_by_where_in(clause)

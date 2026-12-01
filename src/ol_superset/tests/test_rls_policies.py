"""Checks on the bundled RLS policy file."""

import json
from pathlib import Path

import pytest

POLICY_FILE = Path(__file__).parents[1] / "policies" / "ol_rls_policies.json"
SAFE_EMAIL = "{{ [current_user_email()] | where_in }}"

POLICIES = json.loads(POLICY_FILE.read_text())["rls_filters"]


@pytest.mark.parametrize("policy", POLICIES, ids=lambda p: p["name"])
def test_current_user_email_only_rendered_through_where_in(policy):
    # A quoted '{{ current_user_email() }}' lets an email containing a quote end
    # the string literal and rewrite the filter; where_in quotes it per dialect.
    clause = policy["clause"]
    assert clause.count("current_user_email(") == clause.count(SAFE_EMAIL)

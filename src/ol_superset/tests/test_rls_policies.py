"""Checks on the bundled RLS policy file."""

import json
import re
from pathlib import Path

import pytest

POLICY_FILE = Path(__file__).parents[1] / "policies" / "ol_rls_policies.json"
SAFE_EMAIL = "{{ [current_user_email()] | where_in }}"
USER_CONTROLLED = ("current_user", "url_param", "filter_values", "get_filters")
# Each hides a quoted context from the single-quote count below.
REFUSED_SYNTAX = ("\\", '"', "--", "/*")

POLICIES = json.loads(POLICY_FILE.read_text())["rls_filters"]


def _assert_user_values_quoted_by_where_in(clause: str) -> None:
    # A user value inside a string literal lets an email containing a quote (or,
    # inside a LIKE pattern, where_in's own quotes) end the literal and rewrite
    # the filter. where_in quotes the value per dialect, so it must stand alone.
    for token in REFUSED_SYNTAX:
        assert token not in clause, f"{token!r} makes the quote count unreliable"
    for match in re.finditer(re.escape(SAFE_EMAIL), clause):
        assert clause[: match.start()].count("'") % 2 == 0, clause
    rest = clause.replace(SAFE_EMAIL, "")
    for name in USER_CONTROLLED:
        assert name not in rest, clause


@pytest.mark.parametrize("policy", POLICIES, ids=lambda p: p["name"])
def test_policy_user_values_quoted_by_where_in(policy):
    _assert_user_values_quoted_by_where_in(policy["clause"])


@pytest.mark.parametrize(
    "clause",
    [
        "user_email = '{{ current_user_email() }}'",
        "user_email = '{{ current_user_email () }}'",
        "user_email = '{{current_user_email.__call__()}}'",
        "user_email = '{{\ncurrent_user_email()\n}}'",
        "{% set e = current_user_email() %}user_email = '{{ e }}'",
        "user_email IN '{{ [current_user_email()] | where_in }}'",
        "user_email LIKE '%{{ [current_user_email()] | where_in }}%'",
        "username = '{{ current_username() }}'",
        "x = '{{ url_param(\"x\", escape_result=False) }}'",
        "x = 'a\\'' AND user_email IN {{ [current_user_email()] | where_in }}",
        'user_email LIKE "%{{ [current_user_email()] | where_in }}%"',
        "/* ' */ user_email LIKE '%{{ [current_user_email()] | where_in }}%'",
        "1=1 -- don't\nAND user_email LIKE '%{{ [current_user_email()] | where_in }}%'",
        "col = '{{ filter_values(\"col\")[0] }}'",
    ],
)
def test_unsafe_clauses_are_refused(clause):
    with pytest.raises(AssertionError):
        _assert_user_values_quoted_by_where_in(clause)

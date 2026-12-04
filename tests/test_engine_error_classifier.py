"""Stable error codes for provider/CLI failures.

When a subscription usage window is exhausted, the Claude CLI does not call the model.
It writes a synthetic assistant message such as
"You've hit your session limit · resets 5:20pm" instead. That wording must classify as
`rate_limited`: it is a quota wall that clears on its own, not an engine or model fault,
so a supervisor must not answer it with restarts, model changes, or engine fallbacks.
"""
import os
import sys

import pytest

_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import cc_headless  # noqa: E402


@pytest.mark.parametrize("text", [
    "rate_limit",
    "You've hit your session limit · resets 5:20pm (Asia/Tokyo)",
    "You've hit your weekly limit · resets Monday 9am",
    "You've hit your limit · resets 11pm",
    "Claude usage limit reached.",
])
def test_subscription_wall_is_rate_limited(text):
    assert cc_headless._classify_engine_error(text) == "rate_limited"


def test_auth_and_policy_keep_priority_over_rate_limit():
    assert cc_headless._classify_engine_error(
        "Not logged in · Please run /login", "usage limit") == "auth_required"
    assert cc_headless._classify_engine_error(
        "request was blocked", "session limit") == "policy_blocked"


def test_unrelated_text_is_not_classified():
    assert cc_headless._classify_engine_error("No response requested.") is None
    assert cc_headless._classify_engine_error(None, "") is None

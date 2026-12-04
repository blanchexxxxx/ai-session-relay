"""Real error detail on empty turns: sanitized provider text travels with the stable code.

A quota outage used to surface as a generic engine fault because the provider's own
message ("You've hit your session limit ...") was dropped and a specific code was
overwritten by the generic one.  These tests pin the detail contract and the redaction
rules.  Fake credentials are assembled at runtime so no credential shape is stored here.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import cc_headless  # noqa: E402
import codex_engine  # noqa: E402

QUOTA_TEXT = "You've hit your session limit · resets 5:20pm (Asia/Tokyo)"
_BOT = "123456789" + ":" + "AAH" + "x" * 32
_KEY = "sk-" + "ant-api03-" + "Z" * 40
_PW = "s3cr" + "et-pw"

sanitize = cc_headless._sanitize_error_detail


@pytest.mark.parametrize("raw,secret,keep", [
    (f"ConnectError: https://api.telegram.org/bot{_BOT}/sendMessage failed",
     _BOT.split(":")[1], "sendMessage"),
    (f"bad token {_BOT} rejected", _BOT.split(":")[1], "rejected"),
    (f"401 from provider key={_KEY}", "Z" * 40, "401"),
    (f"Authorization: Bearer {'Q' * 40}", "Q" * 40, "Authorization"),
    (f"connect failed postgresql://app:{_PW}@localhost:5432/app", _PW, "connect failed"),
    (f"proxy https://user:{_PW}@proxy.example:8080 refused", _PW, "refused"),
    (f"refresh_token={'r' * 24}&grant=refresh", "r" * 24, "grant"),
])
def test_sanitizer_redacts_secret_shapes(raw, secret, keep):
    out = sanitize(raw)
    assert secret not in out
    assert keep in out
    assert "[REDACTED]" in out


def test_sanitizer_keeps_provider_text_and_drops_login_instructions():
    assert sanitize(QUOTA_TEXT) == QUOTA_TEXT
    out = sanitize("authentication_failed: Not logged in · Please run /login")
    assert "Not logged in" in out and "/login" not in out


def test_sanitizer_collapses_caps_and_fails_closed():
    assert sanitize("  a\n\n b\t c ") == "a b c"
    long = sanitize("x " * 1000)
    assert len(long) <= 301 and long.endswith("…")

    class _Boom:
        def __str__(self):
            raise RuntimeError("boom")

    assert sanitize("ok", _Boom()) == ""


class _FakeStdout:
    def __init__(self, lines):
        self._queue = [(line + "\n").encode("utf-8") for line in lines]

    async def readline(self):
        return self._queue.pop(0) if self._queue else b""


class _FakeProc:
    def __init__(self, lines):
        self.stdout = _FakeStdout(lines)
        self.stderr = None
        self.returncode = 0

    def kill(self):  # pragma: no cover
        pass

    async def wait(self):
        return self.returncode


def test_synthetic_rate_limit_keeps_code_and_real_text(monkeypatch):
    lines = [
        json.dumps({
            "type": "assistant", "error": "rate_limit",
            "message": {"model": "<synthetic>",
                        "content": [{"type": "text", "text": QUOTA_TEXT}]},
        }),
        json.dumps({"type": "result", "subtype": "success", "is_error": True, "result": ""}),
    ]

    async def fake_exec(*_a, **_k):
        return _FakeProc(lines)

    monkeypatch.setattr(cc_headless.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setattr(cc_headless, "write_last_session", lambda *_a, **_k: None)
    monkeypatch.setattr(cc_headless, "_read_turn_thinking", lambda *_a, **_k: "")

    async def run():
        async for event in cc_headless._stream_one_spawn(["claude"], "sid-x"):
            if "_attempt" in event:
                return event["_attempt"]

    attempt = asyncio.run(run())
    # The specific code survives the unclassifiable result event...
    assert attempt["error_code"] == "rate_limited"
    # ...and the provider's own message travels with it.
    assert QUOTA_TEXT in attempt["error_detail"]

    done = cc_headless._build_done_ev(
        "", [], "", None, empty_reason="rate_limited",
        error_code="rate_limited", error_detail=attempt["error_detail"])
    assert QUOTA_TEXT in done["error_detail"]


def test_done_event_carries_detail_only_on_empty_turns():
    assert "error_detail" not in cc_headless._build_done_ev(
        "real reply", [], "", None, error_detail="unused")
    event = cc_headless._build_done_ev("", [], "", None, error_detail=f"boom {_KEY}")
    assert "Z" * 40 not in event["error_detail"]


def test_codex_turn_failure_detail_reads_common_shapes():
    f = codex_engine._turn_failure_detail
    assert f({"error": {"message": "usage limit reached", "codexErrorInfo": "usageLimitExceeded"}}) \
        == "usage limit reached · usageLimitExceeded"
    assert f({"turn": {"status": "failed", "error": {"message": "stream disconnected"}}}) \
        == "stream disconnected · failed"
    assert f({"error": "plain text"}) == "plain text"
    assert f({}) == "" and f(None) == "" and f("not a dict") == ""
    assert len(f({"error": {"message": "x" * 5000}})) <= 600

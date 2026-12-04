"""Pre-resume transcript repair and forge placeholder hygiene.

Failure mode: the assistant replied (the client received it), yet on the next turn
it believes it said nothing and only ever produced "No response requested.".

Cause: in turns with a tool round, Claude Code CLI (seen on 2.1.301) sometimes writes
the final assistant text row BEFORE the `deferred_tools_record` attachment row its
`parentUuid` points to.  On the next `--resume` the CLI drops that reply and appends a
`<synthetic>` "No response requested." row under the same parent.  Moving the child to
directly after its parent makes the next resume see the reply again.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import cc_headless  # noqa: E402
import forge  # noqa: E402

SID = "11111111-2222-4333-8444-555555555555"
REAL_REPLY = "Done, the lookup came back fine."


def _user(uuid, parent, text):
    return {"type": "user", "uuid": uuid, "parentUuid": parent, "sessionId": SID,
            "isSidechain": False, "message": {"role": "user", "content": text}}


def _tool_result(uuid, parent, tool_id):
    return {"type": "user", "uuid": uuid, "parentUuid": parent, "sessionId": SID,
            "isSidechain": False,
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": tool_id, "content": "ok"}]}}


def _assistant(uuid, parent, content, model="claude-opus-4-8", stop="end_turn", **top):
    row = {"type": "assistant", "uuid": uuid, "parentUuid": parent, "sessionId": SID,
           "isSidechain": False,
           "message": {"role": "assistant", "model": model, "stop_reason": stop,
                       "content": content}}
    row.update(top)
    return row


def _attachment(uuid, parent, kind="deferred_tools_record"):
    return {"type": "attachment", "uuid": uuid, "parentUuid": parent, "sessionId": SID,
            "isSidechain": False, "attachment": {"type": kind}}


def _placeholder(uuid, parent):
    return _assistant(uuid, parent, [{"type": "text", "text": "No response requested."}],
                      model="<synthetic>", stop="stop_sequence")


def _bad_tail():
    """The observed shape: row `reply` is written before its parent `att-late`."""
    return [
        _user("u1", None, "look this up"),
        _assistant("a-tool", "u1", [{"type": "tool_use", "id": "toolu_1", "name": "Bash",
                                     "input": {}}], stop="tool_use"),
        _tool_result("u-res", "a-tool", "toolu_1"),
        _attachment("att-early", "u-res", kind="hook_success"),
        _assistant("reply", "att-late", [{"type": "text", "text": REAL_REPLY}]),
        _attachment("att-late", "att-early"),
        {"type": "last-prompt", "lastPrompt": "look this up", "sessionId": SID},
    ]


def _poisoned():
    """The same tail after the next resume: placeholder under the same parent."""
    return _bad_tail() + [
        _placeholder("syn", "att-late"),
        _attachment("att-next", "syn", kind="hook_success"),
        _user("u2", "att-next", "what did you just say?"),
        _assistant("a2", "u2", [{"type": "text", "text": "I did not say anything."}]),
    ]


def _dump(rows):
    # Unusual separators on purpose: a repair that re-serialises JSON changes the bytes.
    return [json.dumps(r, ensure_ascii=False, separators=(", ", ": ")).encode("utf-8") + b"\n"
            for r in rows]


def _uuids(rows):
    return [r.get("uuid") for r in rows if isinstance(r, dict)]


def test_child_moves_directly_after_its_parent():
    rows = _bad_tail()
    fixed, moved = forge.repair_parent_order(rows)
    ids = _uuids(fixed)
    assert moved == 1 and ids.index("reply") == ids.index("att-late") + 1
    assert sorted(map(id, fixed)) == sorted(map(id, rows))
    assert forge.repair_parent_order(fixed) == (fixed, 0)


def test_ordered_rows_are_returned_untouched():
    rows = [_user("u1", None, "hi"), _assistant("a1", "u1", [{"type": "text", "text": "yo"}])]
    fixed, moved = forge.repair_parent_order(rows)
    assert moved == 0 and fixed is rows


def test_several_rows_chains_and_cycles():
    rows = [
        _user("u1", None, "hi"),
        _assistant("c1", "p", [{"type": "text", "text": "one"}]),
        _assistant("c2", "p", [{"type": "text", "text": "two"}]),
        _attachment("p", "pp"),
        _attachment("pp", "u1"),
    ]
    fixed, moved = forge.repair_parent_order(rows)
    assert moved == 3 and _uuids(fixed) == ["u1", "pp", "p", "c1", "c2"]

    junk = [
        {"uuid": "self", "parentUuid": "self"},
        {"uuid": "a", "parentUuid": "b"}, {"uuid": "b", "parentUuid": "a"},
        None, "junk", {"type": "summary"},
    ]
    fixed, moved = forge.repair_parent_order(junk)
    assert moved == 0 and fixed is junk


def test_file_repair_is_byte_preserving(tmp_path):
    lines = _dump(_bad_tail())
    garbage = b'{"type":"assistant","uuid":"broken\n'
    lines = lines[:1] + [garbage] + lines[1:]
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(lines))
    assert forge.repair_transcript_parent_order(str(path)) == 1
    expected = lines[:5] + [lines[6], lines[5]] + lines[7:]
    assert path.read_bytes() == b"".join(expected)
    assert os.listdir(tmp_path) == [SID + ".jsonl"]


def test_ordered_file_is_not_rewritten(tmp_path, monkeypatch):
    rows, _ = forge.repair_parent_order(_bad_tail())
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(_dump(rows)))
    before = (os.stat(path).st_mtime_ns, path.read_bytes())
    monkeypatch.setattr(forge.os, "replace",
                        lambda *_a, **_k: pytest.fail("must not rewrite"))
    assert forge.repair_transcript_parent_order(str(path)) == 0
    assert (os.stat(path).st_mtime_ns, path.read_bytes()) == before


def test_only_the_tail_window_is_inspected(tmp_path, monkeypatch):
    monkeypatch.setattr(forge, "_REORDER_TAIL_LINES", 6)
    monkeypatch.setattr(forge, "_REORDER_TAIL_CHUNK", 64)
    old = _dump([_assistant("old-child", "old-parent", [{"type": "text", "text": "old"}]),
                 _attachment("old-parent", None)])
    filler = _dump([_user(f"f{i}", None, "filler " * 30) for i in range(30)])
    tail = _dump(_bad_tail())
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(old + filler + tail))
    assert forge.repair_transcript_parent_order(str(path)) == 1
    fixed_tail = tail[:4] + [tail[5], tail[4]] + tail[6:]
    assert path.read_bytes() == b"".join(old + filler + fixed_tail)


def test_repair_abandoned_when_file_changes_underneath(tmp_path, monkeypatch):
    lines = _dump(_bad_tail())
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(lines))
    real_fsync = forge.os.fsync

    def _fsync_then_append(fd):
        real_fsync(fd)
        with open(path, "ab") as f:
            f.write(b'{"type":"summary"}\n')

    monkeypatch.setattr(forge.os, "fsync", _fsync_then_append)
    assert forge.repair_transcript_parent_order(str(path)) == 0
    assert path.read_bytes() == b"".join(lines) + b'{"type":"summary"}\n'
    assert os.listdir(tmp_path) == [SID + ".jsonl"]


def _wire(monkeypatch, tmp_path, spawned):
    monkeypatch.setattr(forge, "session_path",
                        lambda sid, *_a, **_k: str(tmp_path / (sid + ".jsonl")))
    monkeypatch.setattr(cc_headless, "_resolve_resume_sid", lambda *_a, **_k: SID)
    monkeypatch.setattr(cc_headless, "_session_policy_refusal_category", lambda *_a, **_k: None)
    monkeypatch.setattr(cc_headless, "_session_trigger_tokens", lambda *_a, **_k: 10)
    monkeypatch.setattr(cc_headless, "_session_rounds", lambda *_a, **_k: 1)
    monkeypatch.setattr(cc_headless, "_log_turn_usage", lambda *_a, **_k: None)
    monkeypatch.setattr(cc_headless, "write_last_session", lambda *_a, **_k: None)

    async def _fake_spawn(*args, **_k):
        spawned.append(args)
        yield {"_attempt": {
            "full": "ok", "parts": [{"type": "text", "text": "ok"}], "cc_thinking_full": "",
            "think_secs": None, "cc_turn_tokens": None, "cc_turn_usage": None,
            "actual_sid": SID, "emitted_any": True, "thinking_emitted": False,
            "activities": [], "visible_events": [], "rate_limited": False,
            "saw_synthetic": False, "error_code": None, "policy_category": None,
            "interrupted": False,
        }}

    monkeypatch.setattr(cc_headless, "_stream_one_spawn", _fake_spawn)


async def _collect(agen):
    return [ev async for ev in agen]


def test_engine_repairs_before_the_resume_spawn(tmp_path, monkeypatch, caplog):
    spawned, seen = [], []
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(_dump(_bad_tail())))
    _wire(monkeypatch, tmp_path, spawned)
    real = forge.repair_transcript_parent_order

    def _spy(p):
        seen.append(len(spawned))
        return real(p)

    monkeypatch.setattr(forge, "repair_transcript_parent_order", _spy)
    with caplog.at_level(logging.INFO, logger="cc_headless"):
        events = asyncio.run(_collect(cc_headless.stream_headless("hello", model="claude-opus-4-8")))
    assert seen == [0] and len(spawned) == 1
    assert events[-1].get("done") and events[-1].get("full") == "ok"
    ids = [json.loads(x).get("uuid") for x in path.read_bytes().splitlines()]
    assert ids.index("reply") == ids.index("att-late") + 1
    assert any("moved 1 row" in r.getMessage() for r in caplog.records)


def test_repair_failure_never_blocks_the_turn(tmp_path, monkeypatch, caplog):
    spawned = []
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(_dump(_bad_tail())))
    before = path.read_bytes()
    _wire(monkeypatch, tmp_path, spawned)

    def _boom(_p):
        raise OSError("read-only filesystem")

    monkeypatch.setattr(forge, "repair_transcript_parent_order", _boom)
    with caplog.at_level(logging.WARNING, logger="cc_headless"):
        events = asyncio.run(_collect(cc_headless.stream_headless("hello", model="claude-opus-4-8")))
    assert len(spawned) == 1
    assert events[-1].get("done") and events[-1].get("full") == "ok"
    assert path.read_bytes() == before
    assert any("reorder failed" in r.getMessage() for r in caplog.records)


@pytest.mark.parametrize("value", ["0", "false", "OFF", " no "])
def test_kill_switch(tmp_path, monkeypatch, value):
    path = tmp_path / (SID + ".jsonl")
    path.write_bytes(b"".join(_dump(_bad_tail())))
    before = path.read_bytes()
    monkeypatch.setattr(forge, "session_path",
                        lambda sid, *_a, **_k: str(tmp_path / (sid + ".jsonl")))
    monkeypatch.setenv("CC_TRANSCRIPT_REORDER", value)
    assert cc_headless._repair_transcript_order(SID) == 0
    assert path.read_bytes() == before
    monkeypatch.delenv("CC_TRANSCRIPT_REORDER")
    assert cc_headless._repair_transcript_order(SID) == 1


def test_placeholder_predicate_is_narrow():
    assert forge.is_resume_placeholder(_placeholder("s", "p"))
    assert not forge.is_resume_placeholder(
        _assistant("s", "p", [{"type": "text", "text": "No response requested."}]))
    assert not forge.is_resume_placeholder(_assistant(
        "s", "p", [{"type": "text", "text": "You've hit your session limit"}],
        model="<synthetic>", error="rate_limit", isApiErrorMessage=True))
    assert not forge.is_resume_placeholder(_assistant(
        "s", "p", [{"type": "text", "text": "No response requested."}],
        model="<synthetic>", error="authentication_failed"))
    assert not forge.is_resume_placeholder(_assistant(
        "s", "p", [{"type": "text", "text": "Not logged in · Please run /login"}],
        model="<synthetic>"))


def test_forge_drops_placeholder_keeps_real_reply_and_error_rows(tmp_path):
    quota = _assistant(
        "quota", "a2", [{"type": "text", "text": "You've hit your session limit"}],
        model="<synthetic>", stop="stop_sequence", error="rate_limit", isApiErrorMessage=True)
    rows = _poisoned() + [quota, _user("u3", "quota", "again"),
                          _assistant("a3", "u3", [{"type": "text", "text": "here"}])]
    src = tmp_path / (SID + ".jsonl")
    src.write_bytes(b"".join(_dump(rows)))                 # unrepaired file order
    new_sid = "99999999-2222-4333-8444-555555555555"
    new_path, stats = forge.forge(str(src), new_sid, retain_tokens=60000)
    out = forge.read_jsonl(new_path)
    ids = _uuids(out)
    assert "syn" not in ids and "quota" in ids and "reply" in ids
    text = json.dumps(out, ensure_ascii=False)
    assert REAL_REPLY in text and "No response requested" not in text
    chain = [e for e in out if "uuid" in e]
    assert chain[0]["parentUuid"] is None
    for prev, cur in zip(chain, chain[1:]):
        assert cur["parentUuid"] == prev["uuid"]
    assert ids.index("u1") < ids.index("reply") < ids.index("u2")
    assert stats["retained"] == len(out)

"""kanban-review-gate: a developer run cannot complete its own card on jobseek-review2.

One ``pre_tool_call`` callback. It refuses ``kanban_complete`` when the claim-bound process
environment says the profile is guarded, the board is configured and a dispatched task is
bound; every other tool returns on the first statement. The decision reads no database and
no network. Any internal fault (import, config file, args shape, audit write) returns ``None``
(allow) and writes one ``error_open`` row with the stdlib-only writer below -- a fault in this
plugin never blocks a tool call.
"""
from __future__ import annotations

import datetime as _datetime
import json
import os
from pathlib import Path

# One `armed` line per process, written at the first callback of any tool. After it, every
# tool except kanban_complete returns on the first statement with no further I/O.
_ARMED = False


def _fallback_audit_path() -> Path:
    """Same path rule as ``gate_core.audit_path``; self-contained so it works without gate_core."""
    override = os.environ.get("REVIEW_GATE_AUDIT_PATH", "").strip()
    return Path(override).expanduser() if override else Path.home() / ".hermes" / "logs" / "kanban-review-gate.jsonl"


def _fallback_audit(
    *,
    event: str,
    board: str | None = None,
    task: str | None = None,
    run_id: str | None = None,
    profile: str | None = None,
    session_id: str | None = None,
    reason: str | None = None,
) -> None:
    """Append one fixed-shape JSON row; never raises (the write is best effort)."""
    record = {
        "ts": _datetime.datetime.now(_datetime.timezone.utc).isoformat(timespec="seconds"),
        "event": event,
        "board": board,
        "task": task,
        "run_id": run_id,
        "profile": profile,
        "session_id": session_id,
        "pid": os.getpid(),
        "reason": reason,
    }
    try:
        target = _fallback_audit_path()
        target.parent.mkdir(parents=True, exist_ok=True)
        data = (json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, data)
        finally:
            os.close(fd)
    except BaseException:
        pass


def _env(value: str) -> str:
    return (os.environ.get(value) or "").strip()


def _on_pre_tool_call(tool_name=None, args=None, task_id="", **kwargs):
    global _ARMED
    if not _ARMED:
        _ARMED = True
        _fallback_audit(
            event="armed",
            board=_env("HERMES_KANBAN_BOARD"),
            task=_env("HERMES_KANBAN_TASK"),
            run_id=_env("HERMES_KANBAN_RUN_ID"),
            profile=_env("HERMES_PROFILE"),
            session_id=str(kwargs.get("session_id") or ""),
            reason="armed",
        )
    if tool_name != "kanban_complete":
        return None

    try:
        from . import gate_core

        config = gate_core.load_config(strict=True)
        decision = gate_core.decide(
            config=config,
            board=_env("HERMES_KANBAN_BOARD"),
            profile=_env("HERMES_PROFILE"),
            task=_env("HERMES_KANBAN_TASK"),
            run_id=_env("HERMES_KANBAN_RUN_ID"),
            session_id=str(kwargs.get("session_id") or ""),
        )
        gate_core.audit(
            event=decision["event"],
            board=decision["board"],
            task=decision["task"],
            run_id=decision["run_id"],
            profile=decision["profile"],
            session_id=decision["session_id"],
            reason=decision["reason"],
        )
        if decision["blocked"]:
            return {"action": "block", "message": decision["message"]}
        return None
    except (Exception, SystemExit):
        _fallback_audit(
            event="error_open",
            board=_env("HERMES_KANBAN_BOARD"),
            task=_env("HERMES_KANBAN_TASK"),
            run_id=_env("HERMES_KANBAN_RUN_ID"),
            profile=_env("HERMES_PROFILE"),
            session_id=str(kwargs.get("session_id") or ""),
            reason="error_open",
        )
        return None


def register(ctx) -> None:
    ctx.register_hook("pre_tool_call", _on_pre_tool_call)

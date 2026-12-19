"""Pure, stdlib-only decision core for the ``kanban-review-gate`` plugin.

The plugin's ``__init__.py`` imports this module lazily and package-relatively
(``from . import gate_core``) inside its guarded block; this module must stay free of
any import that can fail in the gateway (no Hermes, no third-party, no ``sys.path`` use).
"""
from __future__ import annotations

import copy
import datetime as _datetime
import json
import os
from pathlib import Path
from typing import Any, Mapping

# The only tool this plugin guards.
GUARDED_TOOL = "kanban_complete"

# Shipped operator defaults. A missing config file means these; a malformed one is a
# fault and never silently becomes an enforcing config (the hook reads with strict=True).
DEFAULT_CONFIG: dict[str, Any] = {
    "enabled": True,
    "mode": "enforce",
    "boards": ["jobseek-review2"],
    "guarded_profiles": ["kanban-jobseek-developer"],
}
_CONFIG_KEYS = frozenset(DEFAULT_CONFIG)
VALID_MODES = ("enforce", "shadow")

# Design section 3, verbatim. It names the review-handoff tool and the block tool.
REFUSAL = (
    "REFUSED: on jobseek-review2 a developer run cannot complete an implementation card; "
    "only a reviewer approval or an operator action does. Commit and verify the work, then call "
    'kanban_request_review(summary=..., metadata=..., reviewer="kanban-jobseek-reviewer"). '
    'If you cannot finish, call kanban_block(kind="needs_input", reason=...). If the operator '
    "ordered this card closed, say so in the block reason: the operator closes it from the CLI. "
    "Do not call kanban_complete again on this card."
)

_AUDIT_EVENTS = ("armed", "block", "would_block", "allow", "config_error", "error_open")


class ConfigError(ValueError):
    """A config file that exists but cannot be used; the hook treats it as a fault (allow)."""


def default_config() -> dict[str, Any]:
    """Return a fresh copy of the shipped operator defaults."""
    return copy.deepcopy(DEFAULT_CONFIG)


def _clean(value: Any) -> str:
    return str(value).strip() if isinstance(value, str) else ""


def config_path() -> Path:
    """The operator-owned config file, resolved from the invoking user's HOME."""
    override = _clean(os.environ.get("REVIEW_GATE_CONFIG_PATH"))
    return Path(override).expanduser() if override else Path.home() / ".hermes" / "kanban" / "review-gate.json"


def audit_path() -> Path:
    """The append-only best-effort audit log under the invoking user's HOME."""
    override = _clean(os.environ.get("REVIEW_GATE_AUDIT_PATH"))
    return Path(override).expanduser() if override else Path.home() / ".hermes" / "logs" / "kanban-review-gate.jsonl"


def audit_record(
    *,
    event: str,
    board: str | None = None,
    task: str | None = None,
    run_id: str | None = None,
    profile: str | None = None,
    session_id: str | None = None,
    reason: str | None = None,
    pid: int | None = None,
) -> dict[str, Any]:
    """The one fixed audit row shape shared by the core writer and the ``__init__`` fallback."""
    return {
        "ts": _datetime.datetime.now(_datetime.timezone.utc).isoformat(timespec="seconds"),
        "event": event,
        "board": board,
        "task": task,
        "run_id": run_id,
        "profile": profile,
        "session_id": session_id,
        "pid": os.getpid() if pid is None else pid,
        "reason": reason,
    }


def audit(
    *,
    event: str,
    board: str | None = None,
    task: str | None = None,
    run_id: str | None = None,
    profile: str | None = None,
    session_id: str | None = None,
    reason: str | None = None,
    path: str | Path | None = None,
) -> None:
    """Append one fixed-shape JSON record; logging failures never escape to the caller."""
    record = audit_record(
        event=event, board=board, task=task, run_id=run_id, profile=profile,
        session_id=session_id, reason=reason,
    )
    try:
        target = Path(path).expanduser() if path is not None else audit_path()
        target.parent.mkdir(parents=True, exist_ok=True)
        data = (json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        fd = os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, data)
        finally:
            os.close(fd)
    except Exception:
        return


def validate_config(raw: Any) -> dict[str, Any]:
    """Validate a raw config object; raise ``ConfigError``/``ValueError`` on any fault."""
    if not isinstance(raw, dict):
        raise ConfigError("config must be a JSON object")
    unknown = set(raw) - _CONFIG_KEYS
    if unknown:
        raise ConfigError("unknown config keys: " + ", ".join(sorted(map(str, unknown))))
    result = default_config()
    result.update(raw)
    if type(result["enabled"]) is not bool:
        raise ConfigError("enabled must be a boolean")
    if result["mode"] not in VALID_MODES:
        raise ConfigError("mode must be 'enforce' or 'shadow'")
    for key in ("boards", "guarded_profiles"):
        value = result[key]
        if not isinstance(value, list) or any(not isinstance(item, str) or not item.strip() for item in value):
            raise ConfigError(f"{key} must be a list of non-empty strings")
        result[key] = list(dict.fromkeys(item.strip() for item in value))
    return result


def load_config(
    path: str | Path | None = None,
    *,
    strict: bool = False,
    audit_context: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Read and validate the operator file on each call.

    Missing file -> the documented defaults. Malformed/unreadable/unknown-key/bad-type:
    ``strict=False`` returns the defaults and audits ``config_error``; ``strict=True``
    (the hook) raises ``ConfigError`` so the hook's ``except`` allows with one ``error_open``.
    """
    target = Path(path).expanduser() if path is not None else config_path()
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default_config()
    except Exception as exc:
        if strict:
            raise ConfigError(f"config unreadable: {exc}") from exc
        context = dict(audit_context or {})
        audit(
            event="config_error", board=context.get("board"), task=context.get("task"),
            run_id=context.get("run_id"), profile=context.get("profile"),
            session_id=context.get("session_id"), reason="config_error",
        )
        return default_config()
    try:
        return validate_config(raw)
    except Exception as exc:
        if strict:
            raise ConfigError(str(exc)) from exc
        context = dict(audit_context or {})
        audit(
            event="config_error", board=context.get("board"), task=context.get("task"),
            run_id=context.get("run_id"), profile=context.get("profile"),
            session_id=context.get("session_id"), reason="config_error",
        )
        return default_config()


def _result(
    *,
    event: str,
    reason: str,
    config: Mapping[str, Any],
    board: str | None,
    task: str | None,
    run_id: str | None,
    profile: str | None,
    session_id: str | None,
    blocked: bool = False,
    message: str | None = None,
) -> dict[str, Any]:
    return {
        "event": event,
        "reason": reason,
        "blocked": blocked,
        "action": "block" if blocked else None,
        "message": message,
        "board": board,
        "task": task,
        "run_id": run_id,
        "profile": profile,
        "session_id": session_id,
        "mode": config["mode"],
    }


def decide(
    *,
    config: Mapping[str, Any],
    board: Any = None,
    profile: Any = None,
    task: Any = None,
    run_id: Any = None,
    session_id: Any = None,
) -> dict[str, Any]:
    """Apply the design's ordered allow rules; the last row is the refusal.

    Order (design section 3): enabled -> task bound -> board configured -> profile guarded.
    """
    cfg = validate_config(dict(config))
    board_s = _clean(board)
    profile_s = _clean(profile)
    task_s = _clean(task)
    run_id_s = _clean(run_id)
    session_s = _clean(session_id)

    if not cfg["enabled"]:
        return _result(event="allow", reason="disabled", config=cfg, board=board_s, task=task_s,
                       run_id=run_id_s, profile=profile_s, session_id=session_s)
    if not task_s:
        return _result(event="allow", reason="no_task_bound", config=cfg, board=board_s, task=task_s,
                       run_id=run_id_s, profile=profile_s, session_id=session_s)
    if board_s not in cfg["boards"]:
        return _result(event="allow", reason="board_not_configured", config=cfg, board=board_s, task=task_s,
                       run_id=run_id_s, profile=profile_s, session_id=session_s)
    if profile_s not in cfg["guarded_profiles"]:
        return _result(event="allow", reason="profile_not_guarded", config=cfg, board=board_s, task=task_s,
                       run_id=run_id_s, profile=profile_s, session_id=session_s)
    if cfg["mode"] == "shadow":
        return _result(event="would_block", reason="guarded", config=cfg, board=board_s, task=task_s,
                       run_id=run_id_s, profile=profile_s, session_id=session_s,
                       message=REFUSAL)
    return _result(event="block", reason="guarded", config=cfg, board=board_s, task=task_s,
                   run_id=run_id_s, profile=profile_s, session_id=session_s,
                   blocked=True, message=REFUSAL)

"""Pure decision-table tests for kanban-review-gate's gate_core.

Ported from the private source's tests/review_gate/test_decide.py; the
hook-path, replay, ctl and census tests are not exported.
"""
from __future__ import annotations

from conftest import DESIGN_REFUSAL, load_gate_core


def test_default_config_values_are_literal():
    core = load_gate_core()
    assert core.DEFAULT_CONFIG == {
        "enabled": True,
        "mode": "enforce",
        "boards": ["jobseek-review2"],
        "guarded_profiles": ["kanban-jobseek-developer"],
    }
    assert core.default_config() == core.DEFAULT_CONFIG
    assert core.default_config() is not core.DEFAULT_CONFIG


def test_refusal_text_is_verbatim_and_names_both_lifecycle_tools():
    core = load_gate_core()
    assert core.REFUSAL == DESIGN_REFUSAL
    assert "kanban_request_review" in core.REFUSAL
    assert "kanban_block" in core.REFUSAL
    assert "kanban_complete" in core.REFUSAL


def test_decision_table_pure():
    core = load_gate_core()
    base = {"config": core.default_config(), "board": "jobseek-review2",
            "profile": "kanban-jobseek-developer", "task": "t_x", "run_id": "1", "session_id": "s"}
    blocked = core.decide(**base)
    assert blocked["event"] == "block" and blocked["blocked"] is True
    assert blocked["action"] == "block" and blocked["message"] == DESIGN_REFUSAL
    assert blocked["reason"] == "guarded"

    shadow = core.decide(**{**base, "config": {**core.default_config(), "mode": "shadow"}})
    assert shadow["event"] == "would_block" and shadow["blocked"] is False and shadow["action"] is None

    assert core.decide(**{**base, "config": {**core.default_config(), "enabled": False}})["reason"] == "disabled"
    assert core.decide(**{**base, "task": None})["reason"] == "no_task_bound"
    assert core.decide(**{**base, "task": "  "})["reason"] == "no_task_bound"
    assert core.decide(**{**base, "board": "other-board"})["reason"] == "board_not_configured"
    assert core.decide(**{**base, "board": None})["reason"] == "board_not_configured"
    for profile in ("kanban-jobseek-reviewer", "kanban-jobseek-developer-orchestrator", "default", None, ""):
        assert core.decide(**{**base, "profile": profile})["reason"] == "profile_not_guarded"

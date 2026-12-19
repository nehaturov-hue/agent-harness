"""Reference harness for the grading finalizer's gate order.

This file is new code written for the showcase; it is not a production file.
It composes the production order with synthetic plumbing::

    finalize_shape.normalize -> JSON-Schema validation of the grade ->
    the read gate -> an injected sink(entity_id, grade) write

The read gate below (``_worker_context_state``, ``_context_diagnostics`` and
the ``context_incomplete_unverified`` refusal) is copied verbatim from the
private ``pipeline-tools/__init__.py`` (sha256
a1df7e56c5e1a1322fdd80fd9d9e5ec584bad8ea0b497d952580d49acc2486ee, computed at export):
``_worker_context_state`` lines 7879-7897, ``_context_diagnostics`` lines
7900-7934, the refusal lines 9085-9111. The only adaptation is that
``_worker_context_state`` imports the exported ``plugins/wiki-tools/wiki_tools.py``
instead of the operator home path. The production handler
(``finalize_role_grade``) and the candidate grading policy it applies are
private and are not part of this extract.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, Callable, Mapping

import finalize_shape

Sink = Callable[[str, dict[str, Any]], None]


def contract_schema() -> dict[str, Any]:
    """The role-grade v2 contract beside this plugin (finalize_shape resolves it)."""
    return finalize_shape.load_contract_schema()


def validate_grade(grade: Mapping[str, Any], schema: Mapping[str, Any] | None = None) -> None:
    """Validate a grade against the contract before the gate sees it.

    The released contract requires ``rule_trace`` structurally, while its
    contents are tool-owned when the worker omitted the field.
    ``finalize_shape.normalize`` removes the model's trace unless it overrides
    a blocking language gate, so validation runs with the same temporary
    shape-only placeholder the production handler uses and never persists it
    (``pipeline-tools/__init__.py:2258-2265`` inserts it, ``2409-2412`` pops it).
    """
    import jsonschema

    candidate = dict(grade)
    if not candidate.get("rule_trace"):
        candidate["rule_trace"] = ["tool.rule_trace_pending"]
    jsonschema.validate(instance=candidate, schema=dict(schema or contract_schema()))


def _worker_context_state() -> dict[str, object]:
    """Read the shared source-reader budget and explicit unchecked ranges."""
    try:
        import importlib
        wiki_plugin_dir = str(Path(__file__).resolve().parents[1] / "wiki-tools")
        if wiki_plugin_dir not in sys.path:
            sys.path.insert(0, wiki_plugin_dir)
        wiki_tools = importlib.import_module("wiki_tools")
        budget = getattr(wiki_tools, "_context_budget_snapshot", lambda: {})()
        unchecked = getattr(wiki_tools, "get_unchecked_sections", lambda: [])()
        return {
            "budget": dict(budget) if isinstance(budget, dict) else {},
            "unchecked_sections": list(unchecked) if isinstance(unchecked, list) else [],
        }
    except Exception:
        # A missing optional wiki plugin must not turn a valid no-wiki grade
        # into a false context failure.  Registered worker deployments always
        # include wiki-tools, so this is an isolated compatibility fallback.
        return {"budget": {}, "unchecked_sections": []}


def _context_diagnostics(context_state: dict[str, object]) -> dict[str, object]:
    """Project budget and resumability state into finalizer diagnostics.

    The source reader owns the byte accounting; the finalizer must report that
    state without turning an incomplete read into positive evidence.  Keep the
    raw snapshot for operators and add a small stable state label for logs and
    tests.  ``resumable_cursors`` contains only cursors issued by the reader.
    """
    diagnostics: dict[str, object] = {}
    budget = context_state.get("budget")
    if isinstance(budget, dict):
        diagnostics["context_budget"] = dict(budget)
    if isinstance(budget, dict) and budget:
        exhausted = bool(budget.get("budget_exhausted"))
        try:
            remaining = int(budget.get("tool_response_bytes_remaining", 0))
            reserve = int(budget.get("response_reserve_bytes", 0))
        except (TypeError, ValueError):
            remaining, reserve = 0, 0
        diagnostics["context_budget_state"] = (
            "exhausted"
            if exhausted or remaining <= 0
            else "near_limit"
            if remaining <= max(1, reserve)
            else "within_budget"
        )
    unchecked = context_state.get("unchecked_sections")
    if isinstance(unchecked, list):
        diagnostics["unchecked_sections"] = list(unchecked)
        diagnostics["resumable_cursors"] = [
            str(item["next_cursor"])
            for item in unchecked
            if isinstance(item, dict) and item.get("next_cursor")
        ]
    return diagnostics


def finalize(
    entity_id: str,
    args: Mapping[str, Any],
    *,
    sink: Sink,
    ctx: Mapping[str, Any] | None = None,
    schema: Mapping[str, Any] | None = None,
) -> str:
    """Normalize, validate, gate, then write through the injected sink."""
    normalized = finalize_shape.normalize(args, ctx)
    transport = normalized["role_grade_v2"]
    grade = transport["grade"]
    slug = str(normalized.get("slug") or "")
    validate_grade(grade, schema)

    context_state = _worker_context_state()
    unchecked_sections = context_state.get("unchecked_sections", [])
    blocking_unchecked = [
        item for item in unchecked_sections
        if isinstance(item, dict)
    ]
    requested_viability = str(grade.get("viability") or "").strip().lower()
    if requested_viability in {"viable", "stretch", "long-shot"} and blocking_unchecked:
        return json.dumps({
            "slug": slug,
            "code": "context_incomplete_unverified",
            "error": (
                "Positive viability is not allowed while source sections remain "
                "unread or budget-exhausted."
            ),
            **_context_diagnostics(context_state),
            "remediation": (
                "Continue with the returned next_cursor until the required source "
                "ranges are complete, or submit viability=blocked with blocker=data_quality."
            ),
            "system_outcome": "system_error_needs_operator",
            "no_store_write": True,
            "no_task_state_change": True,
            "rejection_class": "missing_or_unverified_context",
            "retry_policy": "resume_or_operator",
            "note": "No store write was performed and no task state was changed.",
        }, ensure_ascii=False, default=str)

    evidence: dict[str, Any] = dict(grade.get("evidence")) if isinstance(grade.get("evidence"), dict) else {}
    if context_state.get("budget"):
        evidence["context_budget"] = context_state["budget"]
    # The harness records the empty list too, so an accepted write states the
    # checked state explicitly (production only writes it when non-empty,
    # __init__.py:9689).
    evidence["unchecked_sections"] = list(context_state.get("unchecked_sections") or [])
    grade["evidence"] = evidence
    sink(entity_id, grade)
    return json.dumps(
        {"written": True, "slug": slug, "entity_id": entity_id},
        ensure_ascii=False,
        default=str,
    )

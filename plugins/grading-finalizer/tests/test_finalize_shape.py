"""Shape behaviours of finalize_shape on synthetic arguments.

Ported from the finalize_shape test file of the GRADING-SKILL-DEBLOAT s1 card;
every argument set here is the structural fixture from conftest.
"""
from __future__ import annotations

import pytest

import finalize_shape
from conftest import finalize_args, grade


def _grade_of(normalized: dict) -> dict:
    return normalized["role_grade_v2"]["grade"]


def test_slug_is_filled_from_the_assigned_context():
    args = finalize_args()
    del args["slug"]
    normalized = finalize_shape.normalize(args, {"slug": "assigned-synthetic-role"})
    assert normalized["slug"] == "assigned-synthetic-role"


def test_slug_entity_mismatch_is_refused():
    with pytest.raises(finalize_shape.Refusal) as caught:
        finalize_shape.normalize(
            finalize_args(), {"slug": "another-synthetic-role"}
        )
    assert caught.value.code == "slug_entity_mismatch"


def test_top_level_key_is_hoisted_into_the_grade():
    payload = grade()
    payload.pop("strategy_note")
    args = finalize_args(payload, strategy_note="Synthetic hoisted note.")
    normalized = finalize_shape.normalize(args, {"slug": "synthetic-role"})
    assert _grade_of(normalized)["strategy_note"] == "Synthetic hoisted note."
    assert "strategy_note" not in normalized


@pytest.mark.parametrize(
    "key, grade_value, top_value",
    [
        ("language_gate", "pass", "block"),
        ("role_family", "other", "engineering"),
        ("evidence", {}, {"synthetic": "evidence"}),
        ("wiki_gaps", [], ["synthetic gap"]),
    ],
)
def test_top_level_conflict_for_each_key_the_finalizer_reads(key, grade_value, top_value):
    payload = grade()
    payload[key] = grade_value
    args = finalize_args(payload, **{key: top_value})
    with pytest.raises(finalize_shape.Refusal) as caught:
        finalize_shape.normalize(args, {"slug": "synthetic-role"})
    assert caught.value.code == "top_level_conflict"
    assert caught.value.payload["field"] == key


def test_rule_trace_is_stripped():
    normalized = finalize_shape.normalize(finalize_args(), {"slug": "synthetic-role"})
    assert "rule_trace" not in _grade_of(normalized)


def test_rule_trace_is_kept_when_the_grade_overrides_a_blocking_language_gate():
    payload = grade(language_gate="pass")
    normalized = finalize_shape.normalize(
        finalize_args(payload), {"slug": "synthetic-role", "language_gate": "block"}
    )
    assert _grade_of(normalized)["rule_trace"]


def test_contract_version_defaults_to_2():
    payload = grade()
    del payload["contract_version"]
    normalized = finalize_shape.normalize(finalize_args(payload), {"slug": "synthetic-role"})
    assert _grade_of(normalized)["contract_version"] == 2

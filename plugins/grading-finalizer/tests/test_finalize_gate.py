"""The read gate: positive grades wait for the required source ranges.

The wiki reader runs on the synthetic fixture page; the grade is the
structural fixture from conftest. Nothing is recorded from a real call.
"""
from __future__ import annotations

import json

import pytest

import finalizer_gate
from conftest import ENTITY_ID, finalize_args, grade, read_args


class _Sink:
    def __init__(self):
        self.calls = []

    def __call__(self, entity_id, payload):
        self.calls.append((entity_id, payload))


@pytest.fixture()
def truncated_read(wiki, monkeypatch):
    wiki_mod, tools, result = wiki
    monkeypatch.setenv("JOBSEEK_CONTEXT_BUDGET_BYTES", "2500")
    wiki_mod._CONTEXT_STATE.clear()
    page = json.loads(tools["read_wiki_document"]["handler"](read_args(result)))
    assert page["truncated"] is True, page
    assert page["unchecked_sections"], page
    assert page["next_cursor"], page
    return wiki_mod, tools, page


def _finalize(sink: _Sink, payload: dict):
    return json.loads(finalizer_gate.finalize(ENTITY_ID, finalize_args(payload), sink=sink))


def test_positive_grade_is_refused_while_a_section_is_unread(truncated_read):
    sink = _Sink()
    outcome = _finalize(sink, grade())
    assert outcome["code"] == "context_incomplete_unverified"
    assert outcome["no_store_write"] is True
    assert outcome["unchecked_sections"]
    assert outcome["resumable_cursors"]
    assert sink.calls == []


def test_positive_grade_is_accepted_after_the_cursor_completes_the_read(
    truncated_read, monkeypatch
):
    wiki_mod, tools, page = truncated_read
    monkeypatch.setenv("JOBSEEK_CONTEXT_BUDGET_BYTES", "50000")
    wiki_mod._CONTEXT_STATE.clear()
    last = page
    cursor = page["next_cursor"]
    seen = []
    while cursor:
        last = json.loads(tools["read_wiki_document"]["handler"]({"cursor": cursor}))
        assert "error" not in last, last
        seen.append(last.get("content", ""))
        cursor = last.get("next_cursor")
    assert last["complete"] is True
    assert last["unchecked_sections"] == []

    sink = _Sink()
    outcome = _finalize(sink, grade())
    assert outcome["written"] is True, outcome
    assert len(sink.calls) == 1
    entity_id, payload = sink.calls[0]
    assert entity_id == ENTITY_ID
    assert payload["evidence"]["unchecked_sections"] == []


def test_blocked_data_quality_is_accepted_while_sections_remain(truncated_read):
    sink = _Sink()
    outcome = _finalize(sink, grade(viability="blocked", blocker="data_quality"))
    assert outcome["written"] is True, outcome
    assert len(sink.calls) == 1

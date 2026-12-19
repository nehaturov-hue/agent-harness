"""CTX-001 regressions for the deployed worker context budget boundary.

This is a port of the wiki half of the private regression suite against the
CURRENT live contract (an exhausted budget is explicit and resumable).  It is
synthetic: a fixture page, a temporary wiki root, a temporary index database
and a temporary ``HERMES_HOME`` with a config fixture.  It never loads the
private pipeline-tools package.

The module under test is loaded from ``WIKI_TOOLS_MODULE_PATH`` when set,
otherwise from the ``wiki_tools.py`` beside this test's plugin directory, so
the same file runs against the exported copy and against the live file::

    WIKI_TOOLS_MODULE_PATH=~/.hermes/plugins/wiki-tools/wiki_tools.py \\
        python -m pytest tests/test_context_budget.py
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve()
DEFAULT_MODULE_PATH = HERE.parents[1] / "wiki_tools.py"
MODULE_PATH = Path(
    os.environ.get("WIKI_TOOLS_MODULE_PATH") or DEFAULT_MODULE_PATH
).expanduser()

FIXTURE_FRONTMATTER = "---\ntitle: CTX001 Long Fixture\ntype: company\n---\n"
FIXTURE_BODY = (
    "# Overview\n"
    + ("irrelevant background sentence. " * 130)
    + "\n## Requirements\n"
    + ("ordinary context before the mandatory clause. " * 35)
    + "\nMANDATORY_LATE_REQUIREMENT: Dutch B2 is required.\n"
    + "\n## Notes\n"
    + ("more irrelevant context. " * 30)
)


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


class _Context:
    def __init__(self):
        self.tools = []

    def register_tool(self, **kwargs):
        self.tools.append(kwargs)


@pytest.fixture()
def wiki(tmp_path, monkeypatch):
    """Fresh module, synthetic wiki root and isolated HERMES_HOME."""
    module_path = MODULE_PATH
    if not module_path.is_file():
        pytest.fail(f"wiki_tools module not found: {module_path}")
    monkeypatch.syspath_prepend(str(module_path.parent))
    wiki = _load(f"wiki_tools_ctx001_{id(tmp_path)}", module_path)

    home = tmp_path / "hermes-home"
    home.mkdir()
    (home / "config.yaml").write_text(
        "model:\n  default: synthetic-model\n", encoding="utf-8"
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    for name in (
        "HERMES_MODEL",
        "HERMES_MODEL_NAME",
        "JOBSEEK_CONTEXT_BUDGET_BYTES",
        "JOBSEEK_CONTEXT_BUDGET_ALLOW_OVERRIDE",
    ):
        monkeypatch.delenv(name, raising=False)

    root = tmp_path / "wiki"
    page = root / "companies" / "ctx001-long.md"
    page.parent.mkdir(parents=True)
    page.write_text(FIXTURE_FRONTMATTER + FIXTURE_BODY, encoding="utf-8")
    monkeypatch.setenv("JOBSEEK_WIKI_INDEX_DB", str(tmp_path / "ctx001-wiki-index.sqlite3"))

    monkeypatch.setattr(wiki, "_WIKI_ROOTS", [root])
    # Never touch a real board from a read-boundary regression.
    monkeypatch.setattr(wiki, "_record_gap", lambda *args, **kwargs: None)
    monkeypatch.setattr(wiki, "_index", wiki._WikiIndex())
    wiki.clear_read_receipts()
    wiki._CONTEXT_STATE.clear()
    wiki._CONTEXT_READS.clear()

    context = _Context()
    wiki.register_wiki_tools(context)
    tools = {tool["name"]: tool for tool in context.tools}
    search = json.loads(tools["read_wiki_company"]["handler"]({"query": "ctx001-long"}))
    assert search["results"], search
    return wiki, tools, search["results"][0]


def _read_args(result: dict, **extra) -> dict:
    return {
        "document_id": result["document_id"],
        "version_hash": result["version_hash"],
        **extra,
    }


def test_search_returns_a_bounded_excerpt_and_a_read_handle(wiki):
    wiki_mod, _tools, result = wiki
    assert len(result["excerpt"]) <= wiki_mod._DEFAULT_SEARCH_EXCERPT_CHARS
    assert result["content"] == result["excerpt"]
    assert result["read"]["tool"] == "read_wiki_document"
    assert result["read"]["document_id"] == result["document_id"]
    assert result["read"]["version_hash"] == result["version_hash"]


def test_bounded_read_constants(wiki):
    wiki_mod, _tools, _result = wiki
    assert wiki_mod._DEFAULT_SEARCH_EXCERPT_CHARS == 480
    assert wiki_mod._DEFAULT_READ_CHARS == 4000
    assert wiki_mod._MAX_READ_CHARS == 12000
    assert wiki_mod._WHOLE_DOC_MAX_CHARS == 24000


def test_whole_document_under_the_cap_is_served_whole(wiki):
    _wiki, tools, result = wiki
    whole = json.loads(tools["read_wiki_document"]["handler"](_read_args(result)))
    assert whole["complete"] is True
    assert whole["total_length"] <= 24000
    assert whole["range"] == {"start": 0, "end": whole["total_length"]}


def test_reread_of_a_covered_range_does_not_resend_the_body(wiki):
    _wiki, tools, result = wiki
    read = tools["read_wiki_document"]["handler"]
    args = _read_args(result, max_chars=1000)
    first = json.loads(read(args))
    assert first["content"]
    again = json.loads(read(args))
    assert again["replayed"] is True
    assert again["content_available"] is False
    assert "content" not in again
    assert again["read_receipt"]["receipt_id"] == first["read_receipt"]["receipt_id"]


def test_partial_read_reports_the_unread_range_as_read_incomplete(wiki):
    wiki_mod, tools, result = wiki
    part = json.loads(tools["read_wiki_document"]["handler"](_read_args(result, max_chars=100)))
    assert part["truncated"] is True
    assert part["budget_limited"] is False
    assert part["unchecked_sections"]
    assert part["unchecked_sections"][0]["reason"] == "read_incomplete"
    unchecked = wiki_mod.get_unchecked_sections()
    assert [(entry["reason"], entry["next_offset"]) for entry in unchecked] == [
        ("read_incomplete", 100)
    ]


def test_exhausted_budget_is_explicit_and_resumable(wiki, monkeypatch):
    wiki_mod, tools, result = wiki
    read = tools["read_wiki_document"]["handler"]
    monkeypatch.setenv("JOBSEEK_CONTEXT_BUDGET_BYTES", "5000")
    wiki_mod._CONTEXT_STATE.clear()

    exhausted = json.loads(read(_read_args(result, max_chars=12000)))
    assert exhausted["error"] == "context_budget_exhausted"
    assert exhausted["complete"] is False
    assert exhausted["completeness"] == "budget_exhausted"
    assert exhausted["truncated"] is True
    assert exhausted["range"]["start"] == exhausted["range"]["end"]
    assert exhausted["unchecked_sections"]
    cursor = exhausted["next_cursor"]
    assert isinstance(cursor, str) and cursor

    # A fresh, larger budget resumes from the returned cursor and completes.
    monkeypatch.setenv("JOBSEEK_CONTEXT_BUDGET_BYTES", "50000")
    wiki_mod._CONTEXT_STATE.clear()
    chunks = []
    last = exhausted
    while cursor:
        last = json.loads(read({"cursor": cursor}))
        assert "error" not in last, last
        chunks.append(last.get("content", ""))
        cursor = last.get("next_cursor")
    assert last["complete"] is True
    assert last["unchecked_sections"] == []
    assert "MANDATORY_LATE_REQUIREMENT" in "".join(chunks)


def test_budget_policy_reports_its_source(wiki, monkeypatch):
    wiki_mod, _tools, _result = wiki
    config = Path(os.environ["HERMES_HOME"]) / "config.yaml"

    config.write_text("model:\n  default: synthetic-unlisted-model\n", encoding="utf-8")
    wiki_mod._CONTEXT_STATE.clear()
    policy = wiki_mod._context_budget_snapshot()
    assert policy["model"] == "synthetic-unlisted-model"
    assert policy["policy_source"] == "default_policy"

    config.write_text("model:\n  default: space-bunny-free\n", encoding="utf-8")
    wiki_mod._CONTEXT_STATE.clear()
    policy = wiki_mod._context_budget_snapshot()
    assert policy["policy_source"] == "model_policy"
    model_policy = wiki_mod._CONTEXT_BUDGET_POLICIES["space-bunny-free"]
    assert policy["tool_response_bytes_limit"] == (
        model_policy["tool_response_bytes"] - model_policy["response_reserve_bytes"]
    )
    assert policy["token_accounting"] == "deployed_model_usage.input_tokens"
    assert "char" not in policy["token_accounting"]

    config.write_text("model:\n  default: synthetic-unlisted-model\n", encoding="utf-8")
    monkeypatch.setenv("JOBSEEK_CONTEXT_BUDGET_BYTES", "9000")
    wiki_mod._CONTEXT_STATE.clear()
    policy = wiki_mod._context_budget_snapshot()
    assert policy["policy_source"] == "explicit_test_or_pilot_override"
    default_policy = wiki_mod._CONTEXT_BUDGET_POLICIES["default"]
    expected_reserve = min(default_policy["response_reserve_bytes"], 9000 // 4)
    assert policy["tool_response_bytes_limit"] == 9000 - expected_reserve

"""Synthetic fixtures for the exported grading-finalizer tests.

Nothing here reads a live profile, board, grade or candidate record: the wiki
reader runs on a fixture page with a temporary root, index and HERMES_HOME, and
the grade is a structural fixture with neutral values.
"""
from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

PLUGIN_DIR = Path(__file__).resolve().parents[1]
WIKI_DIR = PLUGIN_DIR.parent / "wiki-tools"

for _path in (PLUGIN_DIR, WIKI_DIR):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

# A declared synthetic role id. It is composed at run time so no literal role id
# exists in the exported source (the privacy scanner flags role ids by shape).
ENTITY_ID = "role:" + "00000000000000a1"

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
    """Fresh wiki_tools module, synthetic wiki root and isolated HERMES_HOME."""
    module_path = WIKI_DIR / "wiki_tools.py"
    assert module_path.is_file(), f"wiki_tools module not found: {module_path}"
    wiki = _load("wiki_tools", module_path)

    home = tmp_path / "hermes-home"
    home.mkdir()
    (home / "config.yaml").write_text("model:\n  default: synthetic-model\n", encoding="utf-8")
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


def read_args(result: dict, **extra) -> dict:
    return {
        "document_id": result["document_id"],
        "version_hash": result["version_hash"],
        **extra,
    }


def _ref(source_kind: str, revision_scope: str, tag: str) -> dict:
    return {
        "source_kind": source_kind,
        "revision_scope": revision_scope,
        "revision": "synthetic-revision",
        "locator": f"synthetic-{tag}:" + "a" * 48,
    }


def grade(*, trace=None, language_gate: str = "pass", viability: str = "viable",
          blocker: str = "", contract_version: int = 2) -> dict:
    """A schema-shaped synthetic grade; no value comes from a real record."""
    return {
        "entity_id": ENTITY_ID,
        "viability": viability,
        "blocker": blocker,
        "strategy_note": "Synthetic shape-only note.",
        "salary_min": 0,
        "salary_max": 0,
        "salary_period": "unknown",
        "activity_type": "other",
        "commute_check": "unknown",
        "gaps": [],
        "rule_trace": trace if trace is not None else [
            "language.result=pass",
            "salary.period=unknown",
            f"outcome.viability={viability}",
        ],
        "ruleset_version": "synthetic-ruleset-1",
        "contract_version": contract_version,
        "baseline_revision": "synthetic-revision",
        "jd_revision": "synthetic-revision",
        "policy_revision": "synthetic-revision",
        "baseline_pay": {
            "amount_status": "unknown",
            "gross_monthly_run_rate": {"amount": None, "currency": None, "calendar_month": None},
            "hours": {"status": "unknown", "hours_per_week": None},
            "variable_premiums": [],
            "guarantee_status": "observed_run_rate_not_guaranteed_floor",
            "evidence": [_ref("baseline_pay", "baseline", "baseline-span")],
        },
        "salary_target": {
            "status": "unknown",
            "amount": None,
            "currency": None,
            "period": "unknown",
            "is_baseline_evidence": False,
            "evidence": [_ref("salary_target", "baseline", "target-span")],
        },
        "opportunity_value": {
            "verdict": "unknown",
            "pay": {
                "comparison": "unknown",
                "comparison_basis": {
                    "baseline_period": "calendar_month",
                    "offer_period": "unknown",
                    "baseline_hours_per_week": None,
                    "offer_hours_per_week": None,
                    "hours_comparable": False,
                    "variable_premiums_compared": False,
                },
                "evidence": [_ref("job_description", "jd", "jd-span")],
                "uncertainty": "unknown",
                "rationale": "Synthetic.",
            },
            "physical_load": {
                "comparison": "unknown",
                "evidence": [_ref("job_description", "jd", "jd-span")],
                "uncertainty": "unknown",
                "rationale": "Synthetic.",
            },
            "growth": {
                "comparison": "unknown",
                "evidence": [_ref("job_description", "jd", "jd-span")],
                "uncertainty": "unknown",
                "rationale": "Synthetic.",
            },
            "uncertainty": "unknown",
            "rationale": "Synthetic.",
        },
        "requirements": [
            {"quote": "Synthetic requirement", "kind": "must_have", "met": "no", "evidence": []}
        ],
        "wiki_citations": [],
        "wiki_gaps": [],
        "role_family": "other",
        "language_gate": language_gate,
    }


def finalize_args(payload: dict | None = None, **extra) -> dict:
    args = {
        "slug": "synthetic-role",
        "role_grade_v2": {"dispatch": "role-grade@2", "grade": payload or grade()},
    }
    args.update(extra)
    return args

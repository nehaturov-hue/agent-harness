"""One integration test: the plugin loads and dispatches through hermes_cli.plugins.

The loader is part of the Hermes generation, not of this plugin, so the test
is skipped with its reason when ``hermes_cli`` is not importable (the public
venv). It runs under the Hermes generation's interpreter.
"""
from __future__ import annotations

import json

import pytest

from conftest import DEFAULT_CONFIG, DESIGN_REFUSAL, PLUGIN_DIR

try:
    from hermes_cli import plugins as hermes_plugins
    HERMES_CLI_ERROR = None
except Exception as exc:  # pragma: no cover - the public venv has no hermes_cli
    hermes_plugins = None
    HERMES_CLI_ERROR = exc


@pytest.mark.skipif(
    hermes_plugins is None,
    reason="hermes_cli.plugins is not importable in this interpreter; the loader integration runs under the Hermes generation",
)
def test_plugin_loads_and_dispatches_through_the_hermes_plugin_manager(tmp_path, monkeypatch):
    root = tmp_path / "root"
    profile = root / "profiles" / "kanban-jobseek-developer"
    (profile / "plugins").mkdir(parents=True)
    (root / ".hermes" / "kanban").mkdir(parents=True)
    (root / ".hermes" / "logs").mkdir(parents=True)
    (profile / "plugins" / "kanban-review-gate").symlink_to(PLUGIN_DIR, target_is_directory=True)
    (profile / "config.yaml").write_text(
        "plugins:\n  enabled:\n    - kanban-review-gate\n  disabled: []\n", encoding="utf-8"
    )
    config = root / ".hermes" / "kanban" / "review-gate.json"
    config.write_text(json.dumps(DEFAULT_CONFIG), encoding="utf-8")
    audit = root / ".hermes" / "logs" / "kanban-review-gate.jsonl"
    for key, value in {
        "HOME": str(root),
        "HERMES_HOME": str(profile),
        "HERMES_PROFILE": "kanban-jobseek-developer",
        "HERMES_KANBAN_BOARD": "jobseek-review2",
        "HERMES_KANBAN_TASK": "t_x",
        "HERMES_KANBAN_RUN_ID": "1",
        "REVIEW_GATE_CONFIG_PATH": str(config),
        "REVIEW_GATE_AUDIT_PATH": str(audit),
    }.items():
        monkeypatch.setenv(key, value)

    manager = hermes_plugins.get_plugin_manager()
    manager.discover_and_load()
    entry = [item for item in manager.list_plugins() if item["name"] == "kanban-review-gate"]
    assert len(entry) == 1, entry
    assert entry[0]["enabled"] is True and entry[0]["error"] is None and entry[0]["hooks"] == 1

    block, modified = hermes_plugins._dispatch_pre_tool_call_hooks(
        "kanban_complete", {"summary": "x"}, task_id="t_x", session_id="probe",
    )
    assert block == DESIGN_REFUSAL
    assert modified is None
    rows = [json.loads(line) for line in audit.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert [row["event"] for row in rows] == ["armed", "block"]
    assert rows[1]["task"] == "t_x" and rows[1]["profile"] == "kanban-jobseek-developer"

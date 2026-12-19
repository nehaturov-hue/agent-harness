"""Shared helpers for the exported kanban-review-gate decision tests.

The plugin is loaded from its own directory and the decision core is
stdlib-only: no live board, state database or Hermes generation is read.
``REVIEW_GATE_PLUGIN_DIR`` points the tests at another copy of the plugin
Directory (used to run the recorded mutation against a scratch copy).
"""
from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path

PLUGIN_DIR = Path(
    os.environ.get("REVIEW_GATE_PLUGIN_DIR") or Path(__file__).resolve().parents[1]
).expanduser()

DEFAULT_CONFIG = {
    "enabled": True,
    "mode": "enforce",
    "boards": ["jobseek-review2"],
    "guarded_profiles": ["kanban-jobseek-developer"],
}

# The design's refusal text, kept as a literal so the test is not circular.
DESIGN_REFUSAL = (
    "REFUSED: on jobseek-review2 a developer run cannot complete an implementation card; "
    "only a reviewer approval or an operator action does. Commit and verify the work, then call "
    'kanban_request_review(summary=..., metadata=..., reviewer="kanban-jobseek-reviewer"). '
    'If you cannot finish, call kanban_block(kind="needs_input", reason=...). If the operator '
    "ordered this card closed, say so in the block reason: the operator closes it from the CLI. "
    "Do not call kanban_complete again on this card."
)


def load_gate_core():
    """Load gate_core.py by path under a test-only module name."""
    path = PLUGIN_DIR / "gate_core.py"
    assert path.is_file(), f"gate_core.py not found at {path}"
    spec = importlib.util.spec_from_file_location("gate_core_under_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module

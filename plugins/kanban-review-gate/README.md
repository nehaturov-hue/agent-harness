# kanban-review-gate

A Hermes `pre_tool_call` plugin: on the guarded board a developer run cannot complete its own
implementation card.

- **What it enforces.** `kanban_complete` is refused when the claim-bound process environment
  names the guarded board (`jobseek-review2`), a guarded profile (`kanban-jobseek-developer`) and
  a dispatched task. The refusal names the two lifecycle tools the run may use instead:
  `kanban_request_review` to hand the card to review, `kanban_block` to stop with a reason.
  Reviewer, orchestrator, operator-chat and operator-CLI closes are structurally unaffected.
- **Why.** Separation of build and approval: the run that implemented a card never closes it.
  A reviewer approval or an operator action closes it.
- **How Hermes is involved.** Hermes provides the plugin hook (`pre_tool_call`, registered by
  `register()` in `__init__.py`); the policy is this plugin. `gate_core.py` is the pure,
  stdlib-only decision (allow rules in order, then the refusal); `__init__.py` is the hook and
  the fail-open audit writer.

Configuration is operator-owned and read on every call: `REVIEW_GATE_CONFIG_PATH`
(default `~/.hermes/kanban/review-gate.json`, shape in `config.example.json`) and
`REVIEW_GATE_AUDIT_PATH` (default `~/.hermes/logs/kanban-review-gate.jsonl`). A missing config
file means the shipped defaults; a malformed one never becomes an enforcing config. Any internal
fault allows the tool call and writes one `error_open` audit row: this is a policy, not a
security boundary.

## Tests

- `tests/test_decide.py` keeps only the pure `gate_core` decision tests (default config, refusal
  text, decision table).
- `tests/test_plugin_load.py` is one integration test that loads the plugin through
  `hermes_cli.plugins` and dispatches `kanban_complete`; it is skipped with its reason when
  `hermes_cli` is not importable.
- The private source's hook-path, replay, ctl and census tests are not exported: they need the
  Hermes generation, the live board and the developer state database.

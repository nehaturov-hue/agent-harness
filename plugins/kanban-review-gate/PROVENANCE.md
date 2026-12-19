# Provenance: `kanban-review-gate`

This directory is a sanitised copy of live Hermes plugin sources,
produced by `tools/showcase/build_export.py` from the private build
repository. It is a clean copy, never a git history export.

## Copied sources

| Exported file | Live source | sha256 | Size (bytes) |
| --- | --- | --- | --- |
| `gate_core.py` | `kanban-review-gate/gate_core.py` | `2ff58f163d188b9de6a3faf77aede7283f38222f6b774ebeef3675ab40a17364` | 9507 |
| `__init__.py` | `kanban-review-gate/__init__.py` | `b79c278117fe6141f99fd558d5aa864e5f89a0ab0a73f154956d134e18acc942` | 4224 |
| `plugin.yaml` | `kanban-review-gate/plugin.yaml` | `3f0a2ffc5c02b02c2f189d92c5bc9e981bbbad8e37ceb54b6d9b3899cf14f468` | 244 |

## Transforms

Each row is a sanitising change applied to the copied file. The removed
text is deliberately not reproduced here.

| File | Transform | Category | Lines removed | Lines added |
| --- | --- | --- | --- | --- |
| - | - | none | 0 | 0 |

## Notes

- Source card t_ff2da94a (host-audit branch wt/t_ff2da94a), approved in review round 1.
- gate_core.py, __init__.py and plugin.yaml are copied verbatim from the live plugin; no transform changed a line. The public README is authored for the showcase: the live README documents the private repository layout and the full private test set, so it is not exported.
- The only configuration input is REVIEW_GATE_CONFIG_PATH (default ~/.hermes/kanban/review-gate.json); config.example.json documents the shape. The audit log path is REVIEW_GATE_AUDIT_PATH.

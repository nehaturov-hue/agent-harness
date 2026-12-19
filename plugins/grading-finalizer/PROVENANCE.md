# Provenance: `grading-finalizer`

This directory is a sanitised copy of live Hermes plugin sources,
produced by `tools/showcase/build_export.py` from the private build
repository. It is a clean copy, never a git history export.

## Copied sources

| Exported file | Live source | sha256 | Size (bytes) |
| --- | --- | --- | --- |
| `contracts/role-grade-v2.schema.json` | `repo:contracts/role-grade-v2.schema.json` | `7f8d0ef5c3eb63468dbee507331fb91cc1b429d10868097bd128bbae14aab4a1` | 19829 |
| `finalize_shape.py` | `pipeline-tools/finalize_shape.py` | `fa765b0db1fdcd0e67ab97d608ecce538f8b60da6d91bd1647909c3774baecb9` | 24622 |

## Transforms

Each row is a sanitising change applied to the copied file. The removed
text is deliberately not reproduced here.

| File | Transform | Category | Lines removed | Lines added |
| --- | --- | --- | --- | --- |
| `contracts/role-grade-v2.schema.json` | `neutral_evidence_locator_marker` | application-data path marker -> neutral locator wording | 1 | 1 |
| `finalize_shape.py` | `package_relative_contract_path` | operator home path -> package-relative contract path | 1 | 1 |
| `finalize_shape.py` | `neutral_evidence_locator_marker` | application-data path marker -> neutral locator wording | 1 | 1 |

## Notes

- The two layers (finalize_shape.py and the role-grade v2 contract) are production files copied from the live sources with the declared transforms only. The transforms are: _contract_path() resolves the contract beside the plugin instead of under the operator home; and one prose phrase naming an application-data path marker is reworded (no logic line changes).
- finalizer_gate.py is new code written for the showcase. It mirrors the production gate order (normalize -> schema validation -> read gate -> write). Its read gate is the production block from pipeline-tools/__init__.py (81 of 81 lines) with exactly one declared import adaptation: the state helper imports the exported wiki-tools module instead of the operator home path. The docstring in finalizer_gate.py names the production lines and the live sha256.
- The production handler finalize_role_grade, the candidate grading policy it applies (grading_policy_gate.py) and its PostgreSQL writes are private and are not part of this extract.

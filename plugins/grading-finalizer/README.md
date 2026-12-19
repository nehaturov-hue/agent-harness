# grading-finalizer (extract)

Three pieces of the production grading finalizer that stand alone, plus a
reference gate harness. The finalizer itself (`finalize_role_grade`) lives in a
private plugin that applies the candidate's grading policy and writes
PostgreSQL; it is not part of this extract.

- `finalize_shape.py` - production file with declared neutral transforms listed
  in `PROVENANCE.md`: `_contract_path()` resolves the contract beside this
  plugin (`contracts/role-grade-v2.schema.json`) instead of under the operator
  home, and one prose phrase naming an application-data path marker is
  reworded. The `JOBSEEK_ROLE_GRADE_CONTRACT` override is kept. It normalizes the
  finalizer arguments: fills the assigned slug, hoists model-authored keys into
  `role_grade_v2.grade`, refuses a conflicting top-level value for the keys the
  finalizer reads, strips the model's `rule_trace`, and defaults
  `contract_version` to 2.
- `contracts/role-grade-v2.schema.json` - the released role-grade v2 contract.
  It holds structural constraints only.
- `finalizer_gate.py` - new harness code. It composes the production order:
  `finalize_shape.normalize` -> JSON-Schema validation of the grade -> the read
  gate -> an injected `sink(entity_id, grade)` write. Its read gate
  (`_worker_context_state`, `_context_diagnostics` and the
  `context_incomplete_unverified` refusal) is the production block from the
  private `pipeline-tools/__init__.py` (81 of 81 lines) with one declared
  import adaptation: the state helper imports the exported wiki-tools module
  instead of the operator home path. `PROVENANCE.md` records it. The refusal returns
  `no_store_write: True` for a positive viability while source sections are
  unread or the budget is exhausted, and names the remediation:
  finish the read with the returned cursor, or submit
  `viability=blocked` with `blocker=data_quality`.

## Tests

`tests/` is synthetic: fixture wiki pages, a temporary wiki root, index and
`HERMES_HOME`, and a declared synthetic role id. No recorded grade, replay
fixture or candidate data is used.

- `test_finalize_gate.py` - the gate: a positive grade is refused while a
  section is unread (sink not called); after the cursor completes the read the
  same grade is accepted (sink called once, `evidence.unchecked_sections == []`);
  `viability=blocked` with `blocker=data_quality` is accepted while sections
  remain unread.
- `test_finalize_shape.py` - the shape behaviours: slug filled from the
  assigned context, `slug_entity_mismatch`, hoisting, `top_level_conflict` for
  each finalizer-read key, `rule_trace` stripped, `contract_version` default.
- `test_contract.py` - the contract rejects a missing required key and an
  additional property.

# wiki-tools

Wiki lookup and bounded document reads for Hermes grading workers.

The plugin registers nine tools: seven typed search tools (`read_wiki_skill`,
`read_wiki_company`, `read_wiki_sector`, `read_wiki_cert`, `read_wiki_concept`,
`read_wiki_cao`, `read_wiki_reference`), one version-bound reader
(`read_wiki_document`) and `list_sectors`.

## The bounded-read contract

A search never returns a source body: each result carries `document_id`,
`version_hash`, a short excerpt (at most `_DEFAULT_SEARCH_EXCERPT_CHARS` = 480
characters) and a `read` handle. The body is fetched separately with
`read_wiki_document` in a range bound to that exact content hash.

- Default read size is 4,000 characters and a section read is capped at
  12,000. A whole document of up to 24,000 characters is served in one call;
  a longer one is paged at 12,000 characters with `next_offset` /
  `continue_with`.
- Every reply carries a `context_budget` receipt (the per-model policy table
  with a `default` entry, the effective transport limit, bytes used and
  remaining) and the `unchecked_sections` still unread in this worker process.
- A re-read of an already delivered range returns its read receipt instead of
  the body.
- When the transport budget runs out the reply is an explicit
  `context_budget_exhausted` error that still carries a resumable
  `next_cursor`; a fresh context can continue from it.
- Cursors and receipts are bound to the document version: a changed page is a
  `version_mismatch`, never silently stitched.

## Layout

- `wiki_tools.py` - the tools and the read/budget boundary.
- `wiki_slug.py` - the canonical slug module.
- `_standalone.py` - fallbacks used when the private pipeline-tools package is
  not installed; research-task creation is disabled there.
- `tests/` - the context-budget regression suite.

## Running the tests

From the repository root:

```
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest
```

`tests/test_context_budget.py` loads `wiki_tools.py` from
`WIKI_TOOLS_MODULE_PATH` when it is set, so the same suite can run against
another copy of the module:

```
WIKI_TOOLS_MODULE_PATH=/path/to/wiki_tools.py .venv/bin/python -m pytest
```

The fixture is synthetic: a temporary wiki root, a temporary index database
and a temporary `HERMES_HOME` with a config file.

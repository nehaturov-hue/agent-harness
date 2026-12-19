# Provenance: `wiki-tools`

This directory is a sanitised copy of live Hermes plugin sources,
produced by `tools/showcase/build_export.py` from the private build
repository. It is a clean copy, never a git history export.

## Copied sources

| Exported file | Live source | sha256 | Size (bytes) |
| --- | --- | --- | --- |
| `wiki_tools.py` | `wiki-tools/wiki_tools.py` | `f2c303465a3075859d3aea7e287983fe97a475ea10133d43070f881a51252795` | 187299 |
| `__init__.py` | `wiki-tools/__init__.py` | `c5c83a1184d3cdc936407d4eefef1b3865c4beb6564de8025164b53d665a531f` | 810 |
| `plugin.yaml` | `wiki-tools/plugin.yaml` | `ff3de3d766e27af858d16fb32fcb9126d3336b7fd6074429c55aebe9df5b1f81` | 565 |
| `wiki_slug.py` | `wiki-shared-schema/wiki_slug.py` | `d3b04ead5e321cc4b799dc1fd47952be194b8d0c542f178f088ac14dd17a0b7d` | 7562 |

## Credit

The bounded-read and context-budget contract in `wiki_tools.py` was
built on the jobseek board by CTX-001 t_3396f8d5, CTX-001 r2 t_1d0808cd, with later
index work (CTX-003).

## Transforms

Each row is a sanitising change applied to the copied file. The removed
text is deliberately not reproduced here.

| File | Transform | Category | Lines removed | Lines added |
| --- | --- | --- | --- | --- |
| `wiki_tools.py` | `relative_wiki_slug` | absolute plugin path -> plugin-relative path | 1 | 1 |
| `wiki_tools.py` | `optional_private_imports` | private-module import -> optional import with standalone fallback | 11 | 20 |
| `wiki_tools.py` | `neutral_examples` | employer-name examples -> neutral examples | 2 | 2 |
| `plugin.yaml` | `plugin_author` | generated author string -> nehaturov-hue | 1 | 1 |
| `wiki_slug.py` | `neutral_slug_examples` | employer-name slug examples -> neutral examples | 13 | 13 |

"""wiki_tools.py — read_wiki_* tools for the pipeline-tools plugin.

Provides typed search tools that let grading workers look up wiki pages by
topic instead of navigating indexes manually, plus one version-bound document
reader. Search fuzzy-matches a specific wiki directory and returns compact
metadata/excerpts; full source text is fetched separately by document ID and
cursor.

The wiki index is built lazily on first call and persisted in a profile-scoped
SQLite database. Subsequent sessions reuse unchanged file metadata and only
reparse files whose fingerprints changed; the measurement harness records the
initial build and reuse latency for the configured wiki.
"""

from __future__ import annotations

import json
import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import date as _date
import hashlib
import logging
import math
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
from pathlib import PurePosixPath
from typing import Any

import yaml

# Canonical slugifier (from wiki-shared-schema, the single source of truth).
_slugify_dir = str(Path(__file__).resolve().parent)
if _slugify_dir not in sys.path:
    sys.path.insert(0, _slugify_dir)
try:
    from wiki_slug import jobseek_slugify, make_slug, path_safe_slug  # noqa: E402
except ImportError:
    def jobseek_slugify(name: str) -> str:
        return re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")

    make_slug = jobseek_slugify

    def path_safe_slug(slug: str) -> str:
        return re.sub(r"[^a-z0-9-]+", "", slug.lower()).strip("-")

try:
    from jobseek_domain import (  # noqa: E402
        canonical_research_slug,
        is_research_stub,
        research_identity,
        research_identity_aliases,
        resolve_research_slug,
    )
except ImportError:  # the private pipeline-tools package is not installed
    from _standalone import (  # noqa: E402
        canonical_research_slug,
        is_research_stub,
        research_identity,
        research_identity_aliases,
        resolve_research_slug,
    )
try:
    from jobseek_repositories import create_research_task_transactional  # noqa: E402
except ImportError:  # the private pipeline-tools package is not installed
    from _standalone import create_research_task_transactional  # noqa: E402

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Wiki root — resolve via symlink chain
# ---------------------------------------------------------------------------

_WIKI_ROOTS = [
    Path.home() / "Documents" / "jobseekwiki",
    Path.home() / ".hermes" / "profiles" / "jobseek-worker" / "wiki",
    Path.home() / ".hermes" / "profiles" / "jobseek" / "wiki",
]
_PUBLISHED_POLICY_REFERENCE_FILES = frozenset({
    "role-grade-v2.md",
    "grading-decision-guide.md",
    "sector-language-gates.md",
    "commute-guide.md",
})
_PUBLISHED_POLICY_DOCUMENT_IDS = frozenset(
    f"reference/{filename}" for filename in _PUBLISHED_POLICY_REFERENCE_FILES
)
_GRADE_CONTEXT_MANIFEST_NAME = "jobseek-grade-context-manifest.json"
_PUBLISHED_GRADING_POLICY_ROOT = "jobseek-grading/published"
_CANONICAL_JOBSEEK_ROOT = Path.home() / "Documents" / "jobseekwiki"
_DEFAULT_HERMES_HOME = Path.home() / ".hermes"
_READINESS_BOARD = "wiki-jobseek"
_RESEARCH_KEY_PREFIX = "research:jobseekwiki:"
_READINESS_PAGE_DIRS = frozenset({
    "skills", "companies", "sectors", "certs", "concepts",
})

# CTX-003: the wiki remains the source of truth, while this derived index is
# reusable between worker processes.  The path is profile-scoped through
# HERMES_HOME and can be overridden by tests/pilots without touching wiki data.
_WIKI_INDEX_SCHEMA_VERSION = "ctx003-v2"
# WIKI-INDEX-FRONTMATTER-CAP: the lite frontmatter parser is bounded by bytes,
# not by a line count, so a long `sources:` list no longer hides a page from
# search.  The parser version records which parser produced the stored
# `indexed` flags: one refresh after an upgrade re-evaluates every file row an
# older parser stored as ignored (same path, mtime and size are not enough).
_WIKI_INDEX_PARSER_VERSION = "frontmatter-byte-bound-v1"
_FRONTMATTER_MAX_BYTES = 64 * 1024
_WIKI_INDEX_DB_ENV = "JOBSEEK_WIKI_INDEX_DB"
_WIKI_INDEX_DEFAULT_NAME = "jobseek-wiki-index.sqlite3"
_WIKI_INDEX_REFRESH_INTERVAL_ENV = "JOBSEEK_WIKI_INDEX_REFRESH_SECONDS"
# Freshness is the default contract: each lookup checks source fingerprints.
# Operators may set JOBSEEK_WIKI_INDEX_REFRESH_SECONDS for a measured, bounded
# latency trade-off in a read-only workload.
_WIKI_INDEX_REFRESH_INTERVAL_SECONDS = 0.0

# Search deliberately returns metadata and a small excerpt.  Full source text
# is available through ``read_wiki_document`` in bounded, version-bound
# ranges.  Keep these limits here rather than in individual tool handlers so
# every wiki category shares one transport contract.
_DEFAULT_SEARCH_EXCERPT_CHARS = 480
_DEFAULT_READ_CHARS = 4000
_MAX_READ_CHARS = 12000
# Whole-document reads (no section, no cursor, no explicit max_chars): a
# document of up to _WHOLE_DOC_MAX_CHARS is served whole in one call; a longer
# document is served in _PAGE_CHARS_LARGE pages that continue with a plain
# offset (next_offset / continue_with).  A tail of 1.._TAIL_ABSORB_CHARS left
# after a requested range is absorbed into that range, so a short remainder
# never costs a separate call.  An explicit max_chars is honoured up to
# _MAX_EXPLICIT_READ_CHARS, with one grading-only exception: in a verified
# jobseek-worker grading context an explicit count on the first page of an
# unsectioned document is a preferred page size, so a document of up to
# _WHOLE_DOC_MAX_CHARS is completed when its whole decorated reply fits the
# remaining effective bytes with _GRADE_COMPLETE_HEADROOM_BYTES to spare.
# Section reads keep _MAX_READ_CHARS.
_WHOLE_DOC_MAX_CHARS = 24000
_PAGE_CHARS_LARGE = 12000
_TAIL_ABSORB_CHARS = 2000
_GRADE_COMPLETE_HEADROOM_BYTES = 8192
_GRADING_WORKER_PROFILE = "jobseek-worker"
_MAX_EXPLICIT_READ_CHARS = 24000
_OUTLINE_THRESHOLD_CHARS = 12000
_CURSOR_PREFIX = "wiki-read-v1."

# Freshness is a source-evidence contract, not an invented age window.  A page
# opts into one of these explicit type policies by carrying an ISO date in its
# frontmatter.  Empty/missing dates remain visible as incomplete metadata;
# they are never silently interpreted as a fresh fact.
_WIKI_FRESHNESS_POLICY: dict[str, tuple[str, ...]] = {
    "company": ("valid_until", "review_after"),
    "sector": ("valid_until", "review_after"),
    "certification": ("valid_until", "review_after"),
    "skill": ("valid_until", "review_after"),
    "concept": ("valid_until", "review_after"),
    "cao": ("valid_until", "review_after"),
    "reference": ("valid_until", "review_after"),
}
_WIKI_FRESHNESS_TYPE_ALIASES = {
    "entity": "company",
    "cert": "certification",
}
_WIKI_FRESHNESS_DATE_FIELDS = ("valid_until", "review_after")
_READ_RECEIPTS: dict[tuple[str, str, int, int, str], dict[str, object]] = {}
_READ_RECEIPTS_LOCK = threading.Lock()

# Context policy is deliberately owned by the source-reading boundary.  The
# worker model is resolved from the active profile rather than using one
# arbitrary process-wide character cap.  The transport budget is measured in
# UTF-8 response bytes; inference token counts are measured by the deployed
# model runtime (the measurement harness records provider usage separately).
_CONTEXT_BUDGET_POLICIES = {
    # The active jobseek-worker profile uses space-bunny-free.  Keep its
    # conservative transport and input limits explicit rather than silently
    # treating a known model as an arbitrary process-wide default.  The values
    # preserve the existing default policy while making the model binding
    # observable in every context-budget receipt.
    "space-bunny-free": {
        "tool_response_bytes": 24576,
        "response_reserve_bytes": 6144,
        "input_token_budget": 8000,
    },
    "meituan/longcat-2.0:free": {
        "tool_response_bytes": 32768,
        "response_reserve_bytes": 8192,
        "input_token_budget": 12000,
    },
    # longcat-2.5-preview-free is the deployed jobseek-worker model.  Recent
    # worker logs measured 132,762 / 139,430 / 162,081 logged tool-response
    # characters for context-incomplete positive grades; the largest of the
    # last 20 longcat worker sessions was 202,010.  A 262,144-byte transport
    # envelope leaves 245,760 effective bytes after the 16,384-byte reserve,
    # which covers that observed need without pretending that the pilot
    # JOBSEEK_CONTEXT_BUDGET_BYTES value is a model limit.  Models.dev lists
    # this exact OpenCode Go model at a 1,000,000-token context window.
    "longcat-2.5-preview-free": {
        "tool_response_bytes": 262144,
        "response_reserve_bytes": 16384,
        "input_token_budget": 131072,
    },
    "default": {
        "tool_response_bytes": 24576,
        "response_reserve_bytes": 6144,
        "input_token_budget": 8000,
    },
}
_CONTEXT_STATE: dict[str, object] = {}
_CONTEXT_READS: dict[tuple[str, str, str], dict[str, object]] = {}
_CONTEXT_STATE_LOCK = threading.RLock()


def _context_model_name() -> str:
    """Resolve the deployed model name without reading credentials or secrets."""
    for key in ("HERMES_MODEL", "HERMES_MODEL_NAME"):
        value = str(os.environ.get(key) or "").strip()
        if value:
            return value
    homes = []
    configured_home = str(os.environ.get("HERMES_HOME") or "").strip()
    if configured_home:
        homes.append(Path(configured_home))
    homes.append(Path.home() / ".hermes" / "profiles" / "jobseek-worker")
    for home in homes:
        config_path = home / "config.yaml"
        if not config_path.is_file():
            continue
        try:
            config = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        except (OSError, yaml.YAMLError):
            continue
        model = config.get("model") if isinstance(config, dict) else None
        if isinstance(model, dict) and model.get("default"):
            return str(model["default"]).strip()
    return "unknown"


def _context_policy() -> dict[str, object]:
    model = _context_model_name()
    exact = _CONTEXT_BUDGET_POLICIES.get(model)
    policy = dict(exact or _CONTEXT_BUDGET_POLICIES["default"])
    source = "model_policy" if exact else "default_policy"
    # Tests and bounded pilots may use an explicit non-secret byte override.
    # Production workers use the model policy above; an override is surfaced in
    # every receipt so it cannot be mistaken for a deployed default.
    override = str(os.environ.get("JOBSEEK_CONTEXT_BUDGET_BYTES") or "").strip()
    try:
        override_bytes = int(override) if override else 0
    except ValueError:
        override_bytes = 0
    # An explicit byte override remains available for tests and unknown-model
    # pilots.  Once a deployed model has an explicit policy, a stale
    # profile-level pilot variable must not silently replace that policy; a
    # deliberate production override requires the explicit opt-in below.
    allow_model_override = str(
        os.environ.get("JOBSEEK_CONTEXT_BUDGET_ALLOW_OVERRIDE") or ""
    ).strip().lower() in {"1", "true", "yes", "on"}
    if override_bytes > 0 and (not exact or allow_model_override):
        policy["tool_response_bytes"] = override_bytes
        policy["response_reserve_bytes"] = min(
            int(policy["response_reserve_bytes"]), max(1, override_bytes // 4)
        )
        source = "explicit_test_or_pilot_override"
    total = max(1, int(policy["tool_response_bytes"]))
    reserve = min(max(0, int(policy["response_reserve_bytes"])), total - 1)
    return {
        "model": model,
        "policy_source": source,
        "tool_response_bytes": total,
        "response_reserve_bytes": reserve,
        "effective_tool_response_bytes": total - reserve,
        "input_token_budget": int(policy["input_token_budget"]),
        "token_accounting": "deployed_model_usage.input_tokens",
    }


def _grading_worker_context() -> bool:
    """Return True only in a verified jobseek-worker grading process.

    wiki-tools is shared by several Hermes profiles, so the affordable
    first-page completion must not silently change every consumer's read
    contract.  A grading worker is identified by its profile pin and by the
    grade-context manifest that attests the active published grading policy.
    Missing or invalid evidence means "not verified": the reader keeps its
    bounded paging contract.
    """
    profile = str(os.environ.get("HERMES_PROFILE") or "").strip()
    home = str(os.environ.get("HERMES_HOME") or "").strip()
    home_profile = Path(home).name if home else ""
    if profile and home_profile and profile != home_profile:
        # Conflicting launch evidence: never let one matching variable vouch
        # for a process that is actually running under another profile.
        return False
    identity = profile or home_profile
    if identity != _GRADING_WORKER_PROFILE:
        return False
    manifest_path = Path.home() / ".hermes" / _GRADE_CONTEXT_MANIFEST_NAME
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return False
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 2:
        return False
    policy = manifest.get("grading_policy")
    if not isinstance(policy, dict):
        return False
    attestation = policy.get("attestation")
    return isinstance(attestation, dict) and attestation.get("approved") is True


def _ensure_context_state() -> dict[str, object]:
    with _CONTEXT_STATE_LOCK:
        if not _CONTEXT_STATE:
            policy = _context_policy()
            _CONTEXT_STATE.update({
                **policy,
                "tool_response_bytes_used": 0,
                "tool_calls": 0,
                "budget_exhausted": False,
            })
        return _CONTEXT_STATE


def _context_budget_snapshot_for(
    *,
    used: int,
    tool_calls: int,
    budget_exhausted: bool,
) -> dict[str, object]:
    """Project a budget receipt for a hypothetical charge state.

    ``_context_budget_snapshot`` reports the live state.  The read handler
    uses this projection to size a candidate reply exactly as the response
    finalizer will serialize it, without charging the shared budget.
    """
    state = _ensure_context_state()
    effective = int(state["effective_tool_response_bytes"])
    used = int(used)
    return {
        "model": state["model"],
        "policy_source": state["policy_source"],
        "tool_response_bytes_limit": effective,
        "tool_response_bytes_used": used,
        "tool_response_bytes_remaining": max(0, effective - used),
        "response_reserve_bytes": state["response_reserve_bytes"],
        "input_token_budget": state["input_token_budget"],
        "token_accounting": state["token_accounting"],
        # Keep the existing cumulative scope explicit.  parse_grade_card and
        # every registered wiki handler use the same decorator, so a receipt
        # cannot claim that only the current wiki call was counted.
        "accounting_scope": "all_decorated_tool_responses",
        "tool_calls": int(tool_calls),
        "budget_exhausted": bool(budget_exhausted),
    }


def _context_budget_snapshot() -> dict[str, object]:
    state = _ensure_context_state()
    return _context_budget_snapshot_for(
        used=int(state["tool_response_bytes_used"]),
        tool_calls=int(state["tool_calls"]),
        budget_exhausted=bool(state["budget_exhausted"]),
    )


def _record_tool_response(tool_name: str, response: str) -> None:
    """Account one complete tool response in the shared worker budget."""
    size = len(str(response).encode("utf-8"))
    with _CONTEXT_STATE_LOCK:
        state = _ensure_context_state()
        state["tool_response_bytes_used"] = int(state["tool_response_bytes_used"]) + size
        state["tool_calls"] = int(state["tool_calls"]) + 1
        if int(state["tool_response_bytes_used"]) >= int(state["effective_tool_response_bytes"]):
            state["budget_exhausted"] = True


def _adjust_tool_response_bytes(delta: int) -> None:
    if not delta:
        return
    with _CONTEXT_STATE_LOCK:
        state = _ensure_context_state()
        state["tool_response_bytes_used"] = max(
            0, int(state["tool_response_bytes_used"]) + int(delta)
        )
        if int(state["tool_response_bytes_used"]) >= int(state["effective_tool_response_bytes"]):
            state["budget_exhausted"] = True


def _context_response_budget_remaining() -> int:
    state = _ensure_context_state()
    return max(
        0,
        int(state["effective_tool_response_bytes"])
        - int(state["tool_response_bytes_used"]),
    )


def _grading_first_page_eligible(
    *,
    explicit_limit: bool,
    cursor: object,
    section_token: str,
    offset: int,
    total_length: int,
) -> bool:
    """True when an explicit first-page count may be completed affordably.

    Only a verified jobseek-worker grading context qualifies.  The explicit
    count keeps page ownership; whether the whole decorated reply actually
    fits is decided on its exact serialized size by the caller.
    """
    if not explicit_limit or cursor is not None or section_token or offset != 0:
        return False
    if total_length > _WHOLE_DOC_MAX_CHARS:
        return False
    return _grading_worker_context()


def _decorated_reply_bytes(
    payload: dict[str, object],
    *,
    document_id: str,
    version_hash: str,
    section_token: str,
    start: int,
    end: int,
    total_length: int,
    next_cursor: str | None,
    budget_limited: bool,
) -> int:
    """Exact UTF-8 size of the final decorated reply, without side effects.

    Mirrors ``_decorate_context_response``: the unchecked-section list as it
    will read after this range is recorded, and the budget receipt as it will
    read after the provisional reply is charged.  No receipt is registered and
    no byte is charged.
    """
    unchecked = _unchecked_sections_after_read(
        document_id,
        version_hash,
        section_token,
        start,
        end,
        total_length,
        next_cursor,
        budget_limited,
    )
    state = _ensure_context_state()
    pre_charge = _context_budget_snapshot()
    preview = dict(payload)
    preview["unchecked_sections"] = unchecked
    preview["context_budget"] = pre_charge
    provisional = json.dumps(preview, ensure_ascii=False, default=str)
    charged = len(provisional.encode("utf-8"))
    effective = int(state["effective_tool_response_bytes"])
    used = int(state["tool_response_bytes_used"]) + charged
    post_charge = _context_budget_snapshot_for(
        used=used,
        tool_calls=int(state["tool_calls"]) + 1,
        budget_exhausted=bool(state["budget_exhausted"]) or used >= effective,
    )
    # Only context_budget changes between the provisional and final dumps, so
    # the exact final size is the provisional size plus that field's delta.
    pre_text = json.dumps(pre_charge, ensure_ascii=False, default=str)
    post_text = json.dumps(post_charge, ensure_ascii=False, default=str)
    return charged + len(post_text.encode("utf-8")) - len(pre_text.encode("utf-8"))


def _fit_prefix_to_bytes(text: str, limit: int) -> str:
    if limit <= 0 or not text:
        return ""
    if len(text.encode("utf-8")) <= limit:
        return text
    low, high = 0, len(text)
    while low < high:
        mid = (low + high + 1) // 2
        if len(text[:mid].encode("utf-8")) <= limit:
            low = mid
        else:
            high = mid - 1
    return text[:low]


def _record_context_read(
    document_id: str,
    version_hash: str,
    section: str,
    start: int,
    end: int,
    total_length: int,
    next_cursor: str | None,
    budget_limited: bool,
) -> None:
    key = (document_id, version_hash, section or "")
    with _CONTEXT_STATE_LOCK:
        entry = _CONTEXT_READS.setdefault(key, {
            "document_id": document_id,
            "version_hash": version_hash,
            "section": section or None,
            "total_length": int(total_length),
            "ranges": [],
            "next_cursor": None,
            "budget_limited": False,
        })
        entry["total_length"] = int(total_length)
        entry["ranges"].append([int(start), int(end)])
        entry["next_cursor"] = next_cursor
        entry["budget_limited"] = bool(entry["budget_limited"] or budget_limited)


def _merged_ranges(ranges: list[list[int]]) -> list[list[int]]:
    merged: list[list[int]] = []
    for start, end in sorted(ranges):
        if not merged or start > merged[-1][1]:
            merged.append([start, end])
        else:
            merged[-1][1] = max(merged[-1][1], end)
    return merged


def _contiguous_prefix_end(ranges: list[list[int]]) -> int:
    """Return the plain offset where a continuation must start.

    ``ranges`` must be merged and sorted.  The first unread character is the
    end of the verified range that starts at 0; nothing from the start is
    verified yet when there is no such range, and the answer is 0.
    """
    if ranges and int(ranges[0][0]) <= 0:
        return int(ranges[0][1])
    return 0


def _continue_with(
    document_id: str,
    version_hash: str,
    section: str | None,
    offset: int,
) -> dict[str, object]:
    """Plain-integer handle that continues a partial read (no cursor needed)."""
    handle: dict[str, object] = {
        "document_id": document_id,
        "version_hash": version_hash,
        "offset": int(offset),
    }
    if section:
        handle["section"] = section
    return handle


def _partial_continuation(
    document_id: str,
    version_hash: str,
    section: str | None,
    end: int,
    truncated: bool,
) -> dict[str, object]:
    """Continuation fields for a response that is not complete."""
    if not truncated:
        return {}
    return {
        "next_offset": int(end),
        "continue_with": _continue_with(document_id, version_hash, section, end),
    }


def _project_unchecked_sections(
    entries: list[dict[str, object]],
    exhausted: bool,
) -> list[dict[str, object]]:
    """Project unchecked source ranges from a read-registry view."""
    unchecked = []
    for entry in entries:
        total = int(entry.get("total_length") or 0)
        ranges = _merged_ranges(entry.get("ranges") or [])
        complete = bool(
            len(ranges) == 1
            and ranges[0][0] <= 0
            and ranges[0][1] >= total
        )
        if complete:
            continue
        prefix = _contiguous_prefix_end(ranges)
        unchecked.append({
            "document_id": entry.get("document_id"),
            "version_hash": entry.get("version_hash"),
            "section": entry.get("section"),
            "verified_ranges": ranges,
            "total_length": total,
            "next_cursor": entry.get("next_cursor"),
            "next_offset": prefix,
            "continue_with": _continue_with(
                str(entry.get("document_id") or ""),
                str(entry.get("version_hash") or ""),
                entry.get("section"),
                prefix,
            ),
            "reason": "budget_exhausted" if exhausted or entry.get("budget_limited") else "read_incomplete",
        })
    return unchecked


def get_unchecked_sections() -> list[dict[str, object]]:
    """Return source ranges that remain unread in this worker process."""
    with _CONTEXT_STATE_LOCK:
        entries = [dict(entry) for entry in _CONTEXT_READS.values()]
        exhausted = bool(_CONTEXT_STATE.get("budget_exhausted"))
    return _project_unchecked_sections(entries, exhausted)


def _unchecked_sections_after_read(
    document_id: str,
    version_hash: str,
    section: str,
    start: int,
    end: int,
    total_length: int,
    next_cursor: str | None,
    budget_limited: bool,
) -> list[dict[str, object]]:
    """Unchecked sections as ``get_unchecked_sections`` will report them after
    ``_record_context_read`` for this range, without recording anything."""
    key = (document_id, version_hash, section or "")
    with _CONTEXT_STATE_LOCK:
        entries = [dict(entry) for entry in _CONTEXT_READS.values()]
        exhausted = bool(_CONTEXT_STATE.get("budget_exhausted"))
    found = False
    for entry in entries:
        entry_key = (
            entry.get("document_id"),
            entry.get("version_hash"),
            entry.get("section") or "",
        )
        if entry_key != key:
            continue
        entry["total_length"] = int(total_length)
        entry["ranges"] = list(entry.get("ranges") or []) + [[int(start), int(end)]]
        entry["next_cursor"] = next_cursor
        entry["budget_limited"] = bool(entry.get("budget_limited") or budget_limited)
        found = True
        break
    if not found:
        entries.append({
            "document_id": document_id,
            "version_hash": version_hash,
            "section": section or None,
            "total_length": int(total_length),
            "ranges": [[int(start), int(end)]],
            "next_cursor": next_cursor,
            "budget_limited": bool(budget_limited),
        })
    return _project_unchecked_sections(entries, exhausted)


def _verified_prefix_hint(
    document_id: str,
    section: str,
    version_hash: str | None,
) -> tuple[str, int] | None:
    """Return ``(version_hash, prefix_end)`` from this process's registry.

    Only registered reads of the named document and section are considered.
    With ``version_hash`` set, only that version counts.  Ties go to the most
    recently registered read.  The result is a hint for a refusal; it never
    serves text.
    """
    with _CONTEXT_STATE_LOCK:
        entries = [dict(entry) for entry in _CONTEXT_READS.values()]
    best: tuple[str, int] | None = None
    for entry in entries:
        if entry.get("document_id") != document_id:
            continue
        if str(entry.get("section") or "") != section:
            continue
        if version_hash is not None and entry.get("version_hash") != version_hash:
            continue
        prefix = _contiguous_prefix_end(_merged_ranges(entry.get("ranges") or []))
        if best is None or prefix >= best[1]:
            best = (str(entry.get("version_hash") or ""), prefix)
    return best


def _cursor_invalid_hint(args: dict) -> dict[str, object]:
    """``continue_with`` for an undecodable cursor, from the named document.

    Returns ``{}`` when this process has no registered read to point at.
    """
    document_id = str(args.get("document_id") or args.get("source_id") or "").strip()
    if not document_id:
        return {}
    section_arg = str(args.get("section") or "").strip()
    section = _section_key(section_arg) if section_arg else ""
    hint = _verified_prefix_hint(document_id, section, None)
    if hint is None or not hint[0]:
        return {}
    return {"continue_with": _continue_with(document_id, hint[0], section or None, hint[1])}


def _cursor_version_mismatch_hint(
    document_id: str,
    section: str,
    version_hash: str,
) -> dict[str, object]:
    """``continue_with`` for the current version: its verified prefix, or 0."""
    hint = _verified_prefix_hint(document_id, section, version_hash)
    offset = hint[1] if hint is not None else 0
    return {"continue_with": _continue_with(document_id, version_hash, section or None, offset)}


def _decorate_context_response(tool_name: str, raw_response: str) -> str:
    """Attach budget/unchecked metadata while accounting final UTF-8 bytes."""
    try:
        payload = json.loads(raw_response)
    except (TypeError, json.JSONDecodeError):
        _record_tool_response(tool_name, raw_response)
        return raw_response
    if not isinstance(payload, dict):
        _record_tool_response(tool_name, raw_response)
        return raw_response
    payload["unchecked_sections"] = get_unchecked_sections()
    payload["context_budget"] = _context_budget_snapshot()
    provisional = json.dumps(payload, ensure_ascii=False, default=str)
    _record_tool_response(tool_name, provisional)
    payload["context_budget"] = _context_budget_snapshot()
    final = json.dumps(payload, ensure_ascii=False, default=str)
    _adjust_tool_response_bytes(len(final.encode("utf-8")) - len(provisional.encode("utf-8")))
    return final


def _wrap_context_handler(tool_name: str, handler):
    def wrapped(args: dict, **kw) -> str:
        return _decorate_context_response(tool_name, handler(args, **kw))
    return wrapped


def _configured_wiki_roots() -> list[Path] | None:
    """Return the ordered source roots, or ``None`` for undefined policy.

    ``_WIKI_ROOTS`` is an explicit priority list.  Do not replace it with a
    filesystem glob or an unordered set: two mirrors may contain different
    revisions of the same document and the first configured root owns the
    selected source.
    """
    configured = _WIKI_ROOTS
    if not isinstance(configured, (list, tuple)) or not configured:
        return None

    roots: list[Path] = []
    seen: set[str] = set()
    for value in configured:
        if not isinstance(value, (str, Path)):
            return None
        try:
            root = Path(value).expanduser()
            identity = str(root.resolve())
        except (OSError, TypeError, ValueError):
            return None
        if identity in seen:
            continue
        seen.add(identity)
        roots.append(root)
    return roots or None


def _wiki_source_policy() -> dict[str, object]:
    """Describe the configured canonical-root decision without guessing."""
    roots = _configured_wiki_roots()
    if roots is None:
        return {
            "status": "undefined",
            "error": "canonical_root_priority_undefined",
            "configured_roots": [],
            "available_roots": [],
            "selected_root": None,
        }

    available = [root for root in roots if root.is_dir()]
    selected = available[0] if available else None
    return {
        "status": "configured" if selected is not None else "unavailable",
        "configured_roots": [str(root) for root in roots],
        "available_roots": [str(root) for root in available],
        "selected_root": str(selected) if selected is not None else None,
        "priority": "first_existing_configured_root",
    }


def _wiki_root() -> Path:
    """Return the first existing wiki root."""
    roots = _configured_wiki_roots() or []
    for p in roots:
        if p.is_dir():
            return p
    if roots:
        return roots[0]
    return _CANONICAL_JOBSEEK_ROOT


def _page_document_id(page: dict, root: Path | None = None) -> str | None:
    """Return the stable source ID for a page relative to its wiki root."""
    path_value = page.get("path")
    if not isinstance(path_value, str) or not path_value:
        return None
    root_path = Path(root if root is not None else page.get("source_root", ""))
    try:
        relative = Path(path_value).resolve().relative_to(root_path.resolve())
    except (OSError, TypeError, ValueError):
        return None
    if relative.suffix != ".md" or len(relative.parts) < 2:
        return None
    return PurePosixPath(relative.as_posix()).as_posix()


# ---------------------------------------------------------------------------
# Reusable SQLite/FTS5 wiki index
# ---------------------------------------------------------------------------

def _wiki_index_db_path() -> Path:
    """Return the profile-scoped derived-index path."""
    override = str(os.environ.get(_WIKI_INDEX_DB_ENV) or "").strip()
    if override:
        return Path(override).expanduser()
    configured_home = str(os.environ.get("HERMES_HOME") or "").strip()
    home = Path(configured_home).expanduser() if configured_home else Path.home() / ".hermes"
    return home / "cache" / _WIKI_INDEX_DEFAULT_NAME


def _frontmatter_strings(value: object) -> list[str]:
    """Normalise one frontmatter string/list field for deterministic indexing."""
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, (list, tuple, set)):
        values = list(value)
    else:
        return []
    return [str(item).strip() for item in values if str(item).strip()]


def _page_outline(body: str) -> tuple[list[str], list[str]]:
    """Return heading labels and stable section slugs from one page body."""
    headings: list[str] = []
    sections: list[str] = []
    for line in body.splitlines():
        match = re.match(r"^(#{1,6})\s+(.+?)\s*#?\s*$", line)
        if not match:
            continue
        heading = match.group(2).strip()
        if not heading:
            continue
        headings.append(heading)
        sections.append(jobseek_slugify(heading))
    return headings, sections


def _section_outline_entries(body: str) -> list[dict[str, str]]:
    """Return the existing ATX heading/slug pairs as a compact read outline."""
    headings, sections = _page_outline(body)
    return [
        {"heading": heading, "slug": section}
        for heading, section in zip(headings, sections)
    ]


def _fts_prefix_query(query: str) -> str:
    """Build a safe OR/prefix expression for SQLite FTS5."""
    tokens = re.findall(r"[^\W_]+", str(query or "").casefold(), flags=re.UNICODE)
    unique = list(dict.fromkeys(token for token in tokens if token))
    return " OR ".join('"' + token.replace('"', '""') + '"*' for token in unique)


class _WikiIndex:
    """Reusable incremental wiki index with a canonical page per document ID."""

    _SCAN_DIRS = ("skills", "companies", "sectors", "certs", "concepts", "reference")
    _SKIP_PARTS = frozenset({
        ".compile_working", "raw", "gaps-archive", "concepts-archive", "_compile_working",
    })
    _PAGE_COLUMNS = (
        "document_id", "dirname", "subdir", "filename", "stem", "title", "page_type",
        "entity_type", "domain", "tags_json", "aliases_json", "headings_json",
        "sections_json", "search_text", "path", "source_root", "source_priority",
        "content_hash", "mtime_ns", "size",
    )

    def __init__(self):
        self._lock = threading.RLock()
        self._built = False
        self._pages: dict[str, list[dict]] = {}
        self._all: list[dict] = []
        self._by_document_id: dict[str, dict] = {}
        self._mirrors: dict[str, list[dict]] = {}
        self._db_path = _wiki_index_db_path()
        self._fts_available = False
        self._last_root_signature: str | None = None
        self._file_fingerprints: dict[str, tuple[str, int, int]] = {}
        self._last_refresh_check = 0.0
        self._last_refresh: dict[str, object] = {
            "mode": "unbuilt", "scanned_files": 0, "parsed_files": 0,
            "reused_files": 0, "removed_files": 0,
        }

    def _connect(self) -> sqlite3.Connection:
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(str(self._db_path), timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 30000")
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("PRAGMA synchronous = NORMAL")
        return connection

    @staticmethod
    def _root_signature(roots: list[Path], available: list[tuple[int, Path]]) -> str:
        selected = str(available[0][1].resolve()) if available else None
        return json.dumps({
            "roots": [str(root.resolve()) for root in roots],
            "available": [str(root.resolve()) for _, root in available],
            "selected": selected,
        }, sort_keys=True, separators=(",", ":"))

    def _ensure_schema(self, connection: sqlite3.Connection, signature: str) -> tuple[bool, bool]:
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS wiki_index_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS wiki_index_pages (
                document_id TEXT PRIMARY KEY,
                dirname TEXT NOT NULL,
                subdir TEXT NOT NULL,
                filename TEXT NOT NULL,
                stem TEXT NOT NULL,
                title TEXT NOT NULL,
                page_type TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                domain TEXT NOT NULL,
                tags_json TEXT NOT NULL,
                aliases_json TEXT NOT NULL,
                headings_json TEXT NOT NULL,
                sections_json TEXT NOT NULL,
                search_text TEXT NOT NULL,
                path TEXT NOT NULL,
                source_root TEXT NOT NULL,
                source_priority INTEGER NOT NULL,
                content_hash TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                size INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS wiki_index_files (
                document_id TEXT PRIMARY KEY,
                path TEXT NOT NULL,
                source_root TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                size INTEGER NOT NULL,
                indexed INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS wiki_index_mirrors (
                document_id TEXT NOT NULL,
                dirname TEXT NOT NULL,
                subdir TEXT NOT NULL,
                filename TEXT NOT NULL,
                stem TEXT NOT NULL,
                title TEXT NOT NULL,
                page_type TEXT NOT NULL,
                entity_type TEXT NOT NULL,
                domain TEXT NOT NULL,
                tags_json TEXT NOT NULL,
                aliases_json TEXT NOT NULL,
                headings_json TEXT NOT NULL,
                sections_json TEXT NOT NULL,
                search_text TEXT NOT NULL,
                path TEXT NOT NULL,
                source_root TEXT NOT NULL,
                source_priority INTEGER NOT NULL,
                content_hash TEXT NOT NULL,
                mtime_ns INTEGER NOT NULL,
                size INTEGER NOT NULL,
                PRIMARY KEY (document_id, source_root)
            );
            """
        )
        try:
            connection.execute(
                """CREATE VIRTUAL TABLE IF NOT EXISTS wiki_index_fts USING fts5(
                    document_id UNINDEXED,
                    dirname UNINDEXED,
                    search_text,
                    tokenize = 'unicode61 remove_diacritics 2'
                )"""
            )
            self._fts_available = True
        except sqlite3.OperationalError as exc:
            self._fts_available = False
            logger.warning("SQLite FTS5 unavailable; using indexed metadata scan: %s", exc)

        file_columns = {
            str(row[1]) for row in connection.execute("PRAGMA table_info(wiki_index_files)")
        }
        if "reason" not in file_columns:
            # Older indexes stored only the indexed flag.  The reason is
            # additive, so migrate in place instead of forcing a full rebuild.
            connection.execute(
                "ALTER TABLE wiki_index_files ADD COLUMN reason TEXT NOT NULL DEFAULT ''"
            )
        stored = dict(connection.execute(
            "SELECT key, value FROM wiki_index_meta "
            "WHERE key IN ('schema_version', 'root_signature', 'parser_version')"
        ).fetchall())
        reset = (
            stored.get("schema_version") != _WIKI_INDEX_SCHEMA_VERSION
            or stored.get("root_signature") != signature
        )
        if reset:
            connection.execute("DELETE FROM wiki_index_pages")
            connection.execute("DELETE FROM wiki_index_files")
            connection.execute("DELETE FROM wiki_index_mirrors")
            if self._fts_available:
                connection.execute("DELETE FROM wiki_index_fts")
        # A parser upgrade re-evaluates ignored rows once; the version is
        # persisted only after the refresh that did the work commits.
        parser_upgraded = (
            reset or stored.get("parser_version") != _WIKI_INDEX_PARSER_VERSION
        )
        connection.executemany(
            "INSERT INTO wiki_index_meta(key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [("schema_version", _WIKI_INDEX_SCHEMA_VERSION), ("root_signature", signature)],
        )
        return reset, parser_upgraded

    @classmethod
    def _row_to_page(cls, row: sqlite3.Row | dict) -> dict:
        def decoded(name: str) -> list[str]:
            try:
                value = json.loads(row[name])
            except (TypeError, ValueError, json.JSONDecodeError):
                return []
            return _frontmatter_strings(value)

        return {
            "path": row["path"],
            "dir": row["dirname"],
            "subdir": row["subdir"],
            "filename": row["filename"],
            "stem": row["stem"],
            "title": row["title"],
            "type": row["page_type"],
            "entity_type": row["entity_type"],
            "domain": row["domain"],
            "tags": decoded("tags_json"),
            "aliases": decoded("aliases_json"),
            "headings": decoded("headings_json"),
            "sections": decoded("sections_json"),
            "document_id": row["document_id"],
            "source_root": row["source_root"],
            "source_priority": int(row["source_priority"]),
            "content_hash": row["content_hash"],
            "version_hash": row["content_hash"],
            "mtime_ns": int(row["mtime_ns"]),
            "size": int(row["size"]),
        }

    @classmethod
    def _meta_row(
        cls,
        meta: dict,
        snapshot: dict[str, object],
        stat_result: Any,
        document_id: str,
    ) -> dict[str, object]:
        aliases = _frontmatter_strings(meta.get("aliases"))
        headings, sections = _page_outline(str(snapshot["body"]))
        tags = _frontmatter_strings(meta.get("tags"))
        search_values = [
            document_id, meta.get("path", ""), meta.get("filename", ""), meta.get("stem", ""),
            meta.get("title", ""), meta.get("type", ""), meta.get("entity_type", ""),
            meta.get("domain", ""), *tags, *aliases, *headings, *sections,
        ]
        return {
            "document_id": document_id,
            "dirname": meta.get("dir", ""),
            "subdir": meta.get("subdir", ""),
            "filename": meta.get("filename", ""),
            "stem": meta.get("stem", ""),
            "title": meta.get("title", ""),
            "page_type": meta.get("type", ""),
            "entity_type": meta.get("entity_type", ""),
            "domain": meta.get("domain", ""),
            "tags_json": json.dumps(tags, ensure_ascii=False, separators=(",", ":")),
            "aliases_json": json.dumps(aliases, ensure_ascii=False, separators=(",", ":")),
            "headings_json": json.dumps(headings, ensure_ascii=False, separators=(",", ":")),
            "sections_json": json.dumps(sections, ensure_ascii=False, separators=(",", ":")),
            "search_text": " ".join(str(value) for value in search_values if str(value).strip()),
            "path": meta.get("path", ""),
            "source_root": meta.get("source_root", ""),
            "source_priority": int(meta.get("source_priority", 10**9)),
            "content_hash": str(snapshot["version_hash"]),
            "mtime_ns": int(stat_result.st_mtime_ns),
            "size": int(stat_result.st_size),
        }

    def _upsert_row(
        self,
        connection: sqlite3.Connection,
        table: str,
        row: dict[str, object],
        *,
        update_fts: bool = True,
    ) -> None:
        columns = self._PAGE_COLUMNS
        placeholders = ", ".join("?" for _ in columns)
        assignments = ", ".join(
            f"{column} = excluded.{column}"
            for column in columns
            if column != "document_id"
        )
        conflict = "document_id" if table == "wiki_index_pages" else "document_id, source_root"
        connection.execute(
            f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict}) DO UPDATE SET {assignments}",
            tuple(row[column] for column in columns),
        )
        if table == "wiki_index_pages" and self._fts_available and update_fts:
            connection.execute("DELETE FROM wiki_index_fts WHERE document_id = ?", (row["document_id"],))
            connection.execute(
                "INSERT INTO wiki_index_fts(document_id, dirname, search_text) VALUES (?, ?, ?)",
                (row["document_id"], row["dirname"], row["search_text"]),
            )

    def _upsert_rows(
        self,
        connection: sqlite3.Connection,
        table: str,
        rows: list[dict[str, object]],
    ) -> None:
        """Bulk upsert derived pages without issuing one SQLite call per file."""
        if not rows:
            return
        columns = self._PAGE_COLUMNS
        placeholders = ", ".join("?" for _ in columns)
        assignments = ", ".join(
            f"{column} = excluded.{column}"
            for column in columns
            if column != "document_id"
        )
        conflict = "document_id" if table == "wiki_index_pages" else "document_id, source_root"
        connection.executemany(
            f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({placeholders}) "
            f"ON CONFLICT ({conflict}) DO UPDATE SET {assignments}",
            [tuple(row[column] for column in columns) for row in rows],
        )

    def _delete_document(
        self,
        connection: sqlite3.Connection,
        document_id: str,
        *,
        update_fts: bool = True,
    ) -> None:
        connection.execute("DELETE FROM wiki_index_pages WHERE document_id = ?", (document_id,))
        connection.execute("DELETE FROM wiki_index_mirrors WHERE document_id = ?", (document_id,))
        if self._fts_available and update_fts:
            connection.execute("DELETE FROM wiki_index_fts WHERE document_id = ?", (document_id,))

    @staticmethod
    def _upsert_file_record(
        connection: sqlite3.Connection,
        document_id: str,
        path: str,
        source_root: str,
        mtime_ns: int,
        size: int,
        indexed: bool,
        reason: str = "",
    ) -> None:
        connection.execute(
            "INSERT INTO wiki_index_files(document_id, path, source_root, mtime_ns, size, indexed, reason) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(document_id) DO UPDATE SET path=excluded.path, "
            "source_root=excluded.source_root, mtime_ns=excluded.mtime_ns, "
            "size=excluded.size, indexed=excluded.indexed, reason=excluded.reason",
            (document_id, path, source_root, int(mtime_ns), int(size), int(indexed), reason),
        )

    @staticmethod
    def _upsert_file_records(
        connection: sqlite3.Connection,
        records: list[tuple[str, str, str, int, int, bool, str]],
    ) -> None:
        if not records:
            return
        connection.executemany(
            "INSERT INTO wiki_index_files(document_id, path, source_root, mtime_ns, size, indexed, reason) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(document_id) DO UPDATE SET path=excluded.path, "
            "source_root=excluded.source_root, mtime_ns=excluded.mtime_ns, "
            "size=excluded.size, indexed=excluded.indexed, reason=excluded.reason",
            [
                (document_id, path, source_root, int(mtime_ns), int(size), int(indexed), reason)
                for document_id, path, source_root, mtime_ns, size, indexed, reason in records
            ],
        )

    def _load_memory(self, connection: sqlite3.Connection) -> None:
        rows = connection.execute(
            "SELECT " + ", ".join(self._PAGE_COLUMNS) +
            " FROM wiki_index_pages ORDER BY document_id"
        ).fetchall()
        self._pages = {}
        self._all = []
        self._by_document_id = {}
        self._mirrors = {}
        for row in rows:
            page = self._row_to_page(row)
            self._by_document_id[page["document_id"]] = page
            self._pages.setdefault(page["dir"], []).append(page)
            self._all.append(page)
            self._mirrors[page["document_id"]] = [page]

    def _filesystem_fingerprints(
        self,
        root: Path,
        available: list[tuple[int, Path]] | None = None,
    ) -> dict[str, tuple[str, int, int]]:
        """Collect cheap file identities without reading page bodies/frontmatter.

        Normal wiki directories intentionally keep the historical first-root
        selection.  Reference pages are the compatibility exception: scan all
        configured roots in priority order and retain the first occurrence of a
        document ID, so a reference-only secondary root is still discoverable.
        """
        fingerprints: dict[str, tuple[str, int, int]] = {}
        configured_available = available or [(0, root)]
        for dirname in self._SCAN_DIRS:
            scan_roots = configured_available if dirname == "reference" else [(0, root)]
            seen_reference_ids: set[str] = set()
            for _priority, scan_root in scan_roots:
                dirpath = scan_root / dirname
                if not dirpath.is_dir():
                    continue
                pending = [dirpath]
                while pending:
                    current = pending.pop()
                    try:
                        entries = os.scandir(current)
                    except OSError:
                        continue
                    with entries:
                        for entry in entries:
                            if entry.name.startswith("."):
                                continue
                            try:
                                if entry.is_dir(follow_symlinks=False):
                                    if entry.name not in self._SKIP_PARTS:
                                        pending.append(Path(entry.path))
                                    continue
                                if not entry.name.endswith(".md"):
                                    continue
                                path = Path(entry.path)
                                relative_parts = path.relative_to(dirpath).parts
                                if set(relative_parts[:-1]) & self._SKIP_PARTS:
                                    continue
                                stat_result = entry.stat(follow_symlinks=False)
                            except OSError:
                                continue
                            document_id = PurePosixPath(dirname, *relative_parts).as_posix()
                            if document_id in _PUBLISHED_POLICY_DOCUMENT_IDS:
                                continue
                            if dirname == "reference":
                                if document_id in seen_reference_ids:
                                    continue
                                seen_reference_ids.add(document_id)
                            fingerprints[document_id] = (
                                str(path), int(stat_result.st_mtime_ns), int(stat_result.st_size),
                            )
        return fingerprints

    def _prepare_index_entry(
        self,
        item: tuple[Path, str, str, str, Path, int, Any],
    ) -> tuple[str, dict[str, object] | None, Any, str, str]:
        """Read and derive one changed page outside the SQLite write path."""
        path, dirname, subdir, document_id, selected_root, selected_priority, stat_result = item
        meta, reason = self._parse_frontmatter_lite_result(path, dirname, subdir)
        if not meta:
            return document_id, None, stat_result, str(path), reason
        meta["source_root"] = str(selected_root)
        meta["source_priority"] = selected_priority
        snapshot = _read_page_snapshot(str(path))
        if snapshot is None:
            return document_id, None, stat_result, str(path), "snapshot_unreadable"
        return document_id, self._meta_row(meta, snapshot, stat_result, document_id), stat_result, str(path), ""

    def _prepare_index_chunk(
        self,
        items: list[tuple[Path, str, str, str, Path, int, Any]],
    ) -> list[tuple[str, dict[str, object] | None, Any, str, str]]:
        return [self._prepare_index_entry(item) for item in items]

    def _refresh(self) -> None:
        started = time.perf_counter()
        roots = _configured_wiki_roots()
        if roots is None:
            logger.warning("Wiki root priority is undefined; refusing implicit discovery")
            self._built = True
            self._pages = {}
            self._all = []
            self._by_document_id = {}
            self._mirrors = {}
            self._last_refresh = {"mode": "undefined", "scanned_files": 0, "parsed_files": 0, "reused_files": 0, "removed_files": 0}
            return

        available = [(priority, root) for priority, root in enumerate(roots) if root.is_dir()]
        if not available:
            logger.warning("No configured wiki root is available")
            self._built = True
            self._pages = {}
            self._all = []
            self._by_document_id = {}
            self._mirrors = {}
            self._last_refresh = {"mode": "unavailable", "scanned_files": 0, "parsed_files": 0, "reused_files": 0, "removed_files": 0}
            return

        selected_priority, selected_root = available[0]
        interval_value = str(os.environ.get(_WIKI_INDEX_REFRESH_INTERVAL_ENV) or "").strip()
        try:
            refresh_interval = max(
                0.0,
                float(interval_value) if interval_value else _WIKI_INDEX_REFRESH_INTERVAL_SECONDS,
            )
        except ValueError:
            refresh_interval = _WIKI_INDEX_REFRESH_INTERVAL_SECONDS
        now = time.monotonic()
        if self._built and now - self._last_refresh_check < refresh_interval:
            self._last_refresh = {
                "mode": "cached",
                "scanned_files": len(self._file_fingerprints),
                "parsed_files": 0,
                "reused_files": len(self._file_fingerprints),
                "removed_files": 0,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
                "db_path": str(self._db_path),
                "fts5": self._fts_available,
            }
            return
        self._last_refresh_check = now
        signature = self._root_signature(roots, available)
        fingerprints = self._filesystem_fingerprints(selected_root, available)
        if self._built and signature == self._last_root_signature and fingerprints == self._file_fingerprints:
            self._last_refresh = {
                "mode": "unchanged",
                "scanned_files": len(fingerprints),
                "parsed_files": 0,
                "reused_files": len(fingerprints),
                "removed_files": 0,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
                "db_path": str(self._db_path),
                "fts5": self._fts_available,
            }
            return
        connection = self._connect()
        scanned = parsed = reused = removed = ignored = 0
        try:
            schema_reset, parser_upgraded = self._ensure_schema(connection, signature)
            existing = {
                str(row["document_id"]): row
                for row in connection.execute(
                    "SELECT document_id, path, source_root, mtime_ns, size, indexed "
                    "FROM wiki_index_files"
                )
            }
            seen: set[str] = set()
            changed_ids: set[str] = set()
            pending: list[tuple[Path, str, str, str, Path, int, Any]] = []
            page_rows: list[dict[str, object]] = []
            file_records: list[tuple[str, str, str, int, int, bool, str]] = []
            for dirname in self._SCAN_DIRS:
                scan_roots = (
                    available if dirname == "reference"
                    else [(selected_priority, selected_root)]
                )
                selected_reference_ids: set[str] = set()
                for source_priority, source_root in scan_roots:
                    dirpath = source_root / dirname
                    if not dirpath.is_dir():
                        continue
                    for path in sorted(dirpath.rglob("*.md")):
                        if path.name.startswith("."):
                            continue
                        relative_parts = path.relative_to(dirpath).parts
                        if set(relative_parts[:-1]) & self._SKIP_PARTS:
                            continue
                        scanned += 1
                        subdir = "/".join(relative_parts[:-1])
                        document_candidate = PurePosixPath(dirname, *relative_parts).as_posix()
                        if document_candidate in _PUBLISHED_POLICY_DOCUMENT_IDS:
                            continue
                        if dirname == "reference":
                            if document_candidate in selected_reference_ids:
                                continue
                            selected_reference_ids.add(document_candidate)
                        try:
                            stat_result = path.stat()
                        except OSError:
                            continue
                        old = existing.get(document_candidate)
                        if (
                            old is not None
                            and old["path"] == str(path)
                            and old["source_root"] == str(source_root)
                            and int(old["mtime_ns"]) == int(stat_result.st_mtime_ns)
                            and int(old["size"]) == int(stat_result.st_size)
                            # A parser upgrade re-reads every ignored row once:
                            # same path/mtime/size would otherwise reuse it.
                            and not (parser_upgraded and not int(old["indexed"]))
                        ):
                            seen.add(document_candidate)
                            reused += 1
                            continue
                        # ``path`` came from one of the deterministic scan
                        # roots above. Queue changed reads and derive them
                        # concurrently; SQLite is still written in order below.
                        pending.append((
                            path, dirname, subdir, document_candidate,
                            source_root, source_priority, stat_result,
                        ))

            workers = min(4, max(2, os.cpu_count() or 1))
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="wiki-index") as pool:
                chunk_size = max(1, (len(pending) + workers - 1) // workers)
                chunks = [
                    pending[start:start + chunk_size]
                    for start in range(0, len(pending), chunk_size)
                ]
                prepared_entries = []
                futures = [pool.submit(self._prepare_index_chunk, chunk) for chunk in chunks]
                for future in futures:
                    prepared_entries.extend(future.result())
                for document_id, row, stat_result, path_string, reason in prepared_entries:
                    if row is None:
                        self._delete_document(connection, document_id, update_fts=False)
                        file_records.append(
                            (
                                document_id, path_string, str(selected_root),
                                stat_result.st_mtime_ns, stat_result.st_size, False, reason,
                            )
                        )
                        ignored += 1
                        seen.add(document_id)
                        changed_ids.add(document_id)
                        continue
                    page_rows.append(row)
                    file_records.append(
                        (
                            document_id, str(row["path"]), str(selected_root),
                            stat_result.st_mtime_ns, stat_result.st_size, True, "",
                        )
                    )
                    seen.add(document_id)
                    changed_ids.add(document_id)
                    parsed += 1

            self._upsert_rows(connection, "wiki_index_pages", page_rows)
            self._upsert_file_records(connection, file_records)

            for document_id in set(existing) - seen:
                if int(existing[document_id]["indexed"]):
                    self._delete_document(connection, document_id, update_fts=False)
                connection.execute("DELETE FROM wiki_index_files WHERE document_id = ?", (document_id,))
                changed_ids.add(document_id)
                removed += 1
            if self._fts_available and (schema_reset or not existing):
                connection.execute("DELETE FROM wiki_index_fts")
                connection.execute(
                    "INSERT INTO wiki_index_fts(document_id, dirname, search_text) "
                    "SELECT document_id, dirname, search_text FROM wiki_index_pages"
                )
            elif self._fts_available:
                for document_id in changed_ids:
                    connection.execute("DELETE FROM wiki_index_fts WHERE document_id = ?", (document_id,))
                    connection.execute(
                        "INSERT INTO wiki_index_fts(document_id, dirname, search_text) "
                        "SELECT document_id, dirname, search_text FROM wiki_index_pages "
                        "WHERE document_id = ?",
                        (document_id,),
                    )
            if parser_upgraded:
                connection.execute(
                    "INSERT INTO wiki_index_meta(key, value) VALUES ('parser_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (_WIKI_INDEX_PARSER_VERSION,),
                )
            connection.commit()
            self._pages = {}
            self._all = []
            self._by_document_id = {}
            self._mirrors = {}
        finally:
            connection.close()

        self._built = True
        self._last_root_signature = signature
        self._file_fingerprints = fingerprints
        self._last_refresh = {
            "mode": "incremental",
            "scanned_files": scanned,
            "parsed_files": parsed,
            "reused_files": reused,
            "removed_files": removed,
            "ignored_files": ignored,
            "parser_upgraded": parser_upgraded,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 3),
            "db_path": str(self._db_path),
            "fts5": self._fts_available,
        }
        logger.info(
            "Wiki index refreshed: %s pages across %s directories (%s parsed, %s reused)",
            len(self._all), len(self._pages), parsed, reused,
        )

    def _parse_frontmatter_lite_result(
        self, path: Path, dirname: str, subdir: str = "",
    ) -> tuple[dict | None, str]:
        """Parse just the frontmatter fields needed by the search index.

        The read is bounded by frontmatter *bytes* (``_FRONTMATTER_MAX_BYTES``),
        not by a line count: a page whose ``sources:`` list grows without limit
        must stay searchable.  The second element names why a page was ignored
        so the index can report it instead of silently dropping it.
        """
        try:
            with open(path, encoding="utf-8", errors="replace") as fh:
                first_line = fh.readline()
                if first_line.strip() != "---":
                    return None, "frontmatter_missing"
                lines = []
                consumed = 0
                while True:
                    remaining = _FRONTMATTER_MAX_BYTES - consumed
                    if remaining <= 0:
                        return None, "frontmatter_over_bound"
                    line = fh.readline(remaining + 1)
                    if not line:
                        break
                    encoded = len(line.encode("utf-8", "replace"))
                    if encoded > remaining:
                        return None, "frontmatter_over_bound"
                    lines.append(line)
                    consumed += encoded
                    if line.strip() == "---":
                        break
        except Exception:
            return None, "frontmatter_read_error"
        if not lines:
            return None, "frontmatter_unterminated"
        fm_end = None
        for i in range(len(lines)):
            if lines[i].strip() == "---":
                fm_end = i
                break
        if fm_end is None:
            return None, "frontmatter_unterminated"

        title = ""
        page_type = ""
        tags: list[str] = []
        aliases: list[str] = []
        entity_type = ""
        domain = ""
        slug_from_stem = path.stem
        for line in lines[:fm_end]:
            stripped = line.strip()
            if stripped.startswith("title:"):
                title = stripped[6:].strip().strip('"').strip("'")
            elif stripped.startswith("type:") and not line.startswith("  "):
                page_type = stripped[5:].strip().strip('"').strip("'")
            elif stripped.startswith("entity_type:"):
                entity_type = stripped[12:].strip().strip('"').strip("'")
            elif stripped.startswith("domain:"):
                domain = stripped[7:].strip().strip('"').strip("'")
            elif stripped.startswith("tags:"):
                try:
                    tags = _frontmatter_strings(yaml.safe_load(stripped[5:].strip()))
                except yaml.YAMLError:
                    tags = []
            elif stripped.startswith("aliases:") or stripped.startswith("alias:"):
                try:
                    value = stripped.split(":", 1)[1].strip()
                    aliases = _frontmatter_strings(yaml.safe_load(value))
                except yaml.YAMLError:
                    aliases = []
        return {
            "path": str(path),
            "dir": dirname,
            "subdir": subdir,
            "filename": path.name,
            "stem": slug_from_stem,
            "title": title,
            "type": page_type,
            "entity_type": entity_type,
            "domain": domain,
            "tags": tags,
            "aliases": aliases,
        }, ""

    def _parse_frontmatter_lite(self, path: Path, dirname: str, subdir: str = "") -> dict | None:
        """Compatibility wrapper: the parsed metadata or ``None``."""
        meta, _reason = self._parse_frontmatter_lite_result(path, dirname, subdir)
        return meta

    def get_pages(self, dirname: str) -> list[dict]:
        with self._lock:
            self._refresh()
            connection = self._connect()
            try:
                rows = connection.execute(
                    "SELECT " + ", ".join(self._PAGE_COLUMNS) +
                    " FROM wiki_index_pages WHERE dirname = ? ORDER BY document_id",
                    (dirname,),
                ).fetchall()
            finally:
                connection.close()
            pages = [self._row_to_page(row) for row in rows]
            self._pages[dirname] = pages
            for page in pages:
                self._by_document_id[page["document_id"]] = page
            return list(pages)

    def get_search_candidates(self, dirname: str, query: str, limit: int = 15) -> list[dict]:
        with self._lock:
            self._refresh()
            expression = _fts_prefix_query(query)
            connection = self._connect()
            try:
                page_select = "SELECT p." + ", p.".join(self._PAGE_COLUMNS) + " FROM wiki_index_pages p "
                rows = []
                if expression and self._fts_available:
                    rows = connection.execute(
                        "SELECT p." + ", p.".join(self._PAGE_COLUMNS) +
                        " FROM wiki_index_fts f "
                        "JOIN wiki_index_pages p ON p.document_id = f.document_id "
                        "WHERE wiki_index_fts MATCH ? AND p.dirname = ? "
                        "ORDER BY bm25(wiki_index_fts), p.document_id LIMIT ?",
                        (expression, dirname, max(250, min(1000, int(limit) * 100))),
                    ).fetchall()
                # Preserve the legacy deterministic matcher for exact stems,
                # titles, filenames, tags, and aliases even when FTS ranking
                # would place those high-value rows beyond its bounded pool.
                like = "%" + str(query or "").casefold() + "%"
                metadata_rows = connection.execute(
                    page_select +
                    "WHERE p.dirname = ? AND ("
                    "lower(p.stem) LIKE ? OR lower(p.title) LIKE ? OR lower(p.filename) LIKE ? "
                    "OR lower(p.tags_json) LIKE ? OR lower(p.aliases_json) LIKE ?)",
                    (dirname, like, like, like, like, like),
                ).fetchall()
                by_id = {str(row["document_id"]): row for row in rows}
                by_id.update({str(row["document_id"]): row for row in metadata_rows})
                rows = list(by_id.values())
            except sqlite3.Error:
                rows = []
            finally:
                connection.close()
            if not rows:
                # Keep the old matcher as a correctness fallback for unusual
                # Unicode/punctuation queries that FTS cannot tokenise.
                return self.get_pages(dirname)
            pages = [self._row_to_page(row) for row in rows]
            for page in pages:
                self._by_document_id[page["document_id"]] = page
            return pages

    def get_all(self) -> list[dict]:
        with self._lock:
            self._refresh()
            connection = self._connect()
            try:
                self._load_memory(connection)
            finally:
                connection.close()
            return list(self._all)

    def get_by_document_id(self, document_id: str) -> dict | None:
        if document_id in _PUBLISHED_POLICY_DOCUMENT_IDS:
            try:
                return _published_policy_reference_page(document_id)
            except _PublishedPolicySourceError:
                return None
        with self._lock:
            self._refresh()
            connection = self._connect()
            try:
                row = connection.execute(
                    "SELECT " + ", ".join(self._PAGE_COLUMNS) +
                    " FROM wiki_index_pages WHERE document_id = ?",
                    (document_id,),
                ).fetchone()
            finally:
                connection.close()
            if row is None:
                return None
            page = self._row_to_page(row)
            self._by_document_id[document_id] = page
            self._mirrors[document_id] = [page]
            return page

    def get_mirrors(self, document_id: str) -> list[dict]:
        if document_id in _PUBLISHED_POLICY_DOCUMENT_IDS:
            try:
                page = _published_policy_reference_page(document_id)
            except _PublishedPolicySourceError:
                return []
            return [page] if page is not None else []
        with self._lock:
            if not self._built:
                self._refresh()
            connection = self._connect()
            try:
                exists = connection.execute(
                    "SELECT 1 FROM wiki_index_pages WHERE document_id = ?",
                    (document_id,),
                ).fetchone()
            finally:
                connection.close()
            if exists is None:
                return []
            self._load_exact_path_mirrors(document_id)
            return list(self._mirrors.get(document_id, []))

    def _load_exact_path_mirrors(self, document_id: str) -> None:
        """Refresh metadata for one document across the ordered mirror roots."""
        roots = _configured_wiki_roots() or []
        try:
            relative = PurePosixPath(document_id)
            if (
                relative.is_absolute()
                or relative.suffix != ".md"
                or len(relative.parts) < 2
                or any(part in {"", ".", ".."} for part in relative.parts)
                or relative.parts[0] not in set(self._SCAN_DIRS)
            ):
                return
        except (TypeError, ValueError):
            return

        connection = self._connect()
        mirrors: list[dict] = []
        expected_roots: set[str] = set()
        try:
            existing_rows = connection.execute(
                "SELECT " + ", ".join(self._PAGE_COLUMNS) +
                " FROM wiki_index_mirrors WHERE document_id = ?",
                (document_id,),
            ).fetchall()
            path_specs: list[tuple[int, Path, Path, Any]] = []
            for priority, root in enumerate(roots):
                try:
                    path = root.joinpath(*relative.parts)
                    path.resolve().relative_to(root.resolve())
                except (OSError, TypeError, ValueError):
                    continue
                if not path.is_file():
                    continue
                expected_roots.add(str(root))
                try:
                    stat_result = path.stat()
                except OSError:
                    continue
                path_specs.append((priority, root, path, stat_result))

            existing_by_root = {str(row["source_root"]): row for row in existing_rows}
            if (
                set(existing_by_root) == expected_roots
                and len(existing_rows) == len(path_specs)
                and all(
                    str(existing_by_root[str(root)]["path"]) == str(path)
                    and int(existing_by_root[str(root)]["source_priority"]) == priority
                    and int(existing_by_root[str(root)]["mtime_ns"]) == int(stat_result.st_mtime_ns)
                    and int(existing_by_root[str(root)]["size"]) == int(stat_result.st_size)
                    for priority, root, path, stat_result in path_specs
                    if str(root) in existing_by_root
                )
            ):
                self._mirrors[document_id] = [
                    self._row_to_page(row)
                    for row in sorted(existing_rows, key=lambda row: (int(row["source_priority"]), str(row["source_root"])))
                ]
                return

            for priority, root, path, stat_result in path_specs:
                meta = self._parse_frontmatter_lite(
                    path,
                    relative.parts[0],
                    "/".join(relative.parts[1:-1]),
                )
                snapshot = _read_page_snapshot(str(path)) if meta else None
                if not meta or snapshot is None:
                    continue
                meta["source_root"] = str(root)
                meta["source_priority"] = priority
                mirrors.append(self._meta_row(meta, snapshot, stat_result, document_id))

            if expected_roots:
                placeholders = ", ".join("?" for _ in expected_roots)
                connection.execute(
                    "DELETE FROM wiki_index_mirrors WHERE document_id = ? AND source_root NOT IN (" + placeholders + ")",
                    (document_id, *sorted(expected_roots)),
                )
            else:
                connection.execute("DELETE FROM wiki_index_mirrors WHERE document_id = ?", (document_id,))
            for mirror in mirrors:
                self._upsert_row(connection, "wiki_index_mirrors", mirror)
            connection.commit()
            rows = connection.execute(
                "SELECT " + ", ".join(self._PAGE_COLUMNS) +
                " FROM wiki_index_mirrors WHERE document_id = ? ORDER BY source_priority, source_root",
                (document_id,),
            ).fetchall()
            self._mirrors[document_id] = [self._row_to_page(row) for row in rows]
        finally:
            connection.close()


_index = _WikiIndex()


class _PublishedPolicySourceError(RuntimeError):
    """Fail-closed error for a missing or invalid manifest-published policy page."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _published_policy_reference_source(document_id: str) -> tuple[Path, str] | None:
    """Resolve one protected reference page from the active manifest only."""
    if document_id not in _PUBLISHED_POLICY_DOCUMENT_IDS:
        return None
    filename = PurePosixPath(document_id).name
    manifest_path = Path.home() / ".hermes" / _GRADE_CONTEXT_MANIFEST_NAME
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise _PublishedPolicySourceError(
            "grading_policy_manifest_unavailable",
            f"grading context manifest is unavailable: {exc}",
        ) from exc
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 2:
        raise _PublishedPolicySourceError(
            "grading_policy_manifest_invalid",
            "grading context manifest has an unsupported schema",
        )
    policy = manifest.get("grading_policy") if isinstance(manifest, dict) else None
    revision = policy.get("revision") if isinstance(policy, dict) else None
    sources = policy.get("sources") if isinstance(policy, dict) else None
    attestation = policy.get("attestation") if isinstance(policy, dict) else None
    if (not isinstance(revision, str)
            or not re.fullmatch(r"grading-policy-[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", revision)
            or not isinstance(sources, list)
            or not isinstance(attestation, dict)
            or attestation.get("approved") is not True):
        raise _PublishedPolicySourceError(
            "grading_policy_manifest_invalid",
            "grading context manifest has no valid active grading-policy source list",
        )

    relative = (
        f"{_PUBLISHED_GRADING_POLICY_ROOT}/{revision}/jobseek-wiki-reference/{filename}"
    )
    matches = [
        row for row in sources
        if isinstance(row, dict)
        and row.get("path") == relative
        and row.get("boundary") == "grading_policy"
    ]
    if len(matches) != 1:
        raise _PublishedPolicySourceError(
            "grading_policy_published_source_missing",
            f"active manifest has no unique published source for {filename}",
        )
    expected_hash = matches[0].get("sha256")
    if not isinstance(expected_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", expected_hash):
        raise _PublishedPolicySourceError(
            "grading_policy_manifest_invalid",
            f"active manifest has a malformed published-source hash for {filename}",
        )
    try:
        root = manifest_path.parent.resolve(strict=True)
        source = (root / relative).resolve(strict=True)
        profile = (root / "profiles" / "jobseek").resolve(strict=False)
        raw = source.read_bytes()
    except (OSError, RuntimeError, ValueError) as exc:
        raise _PublishedPolicySourceError(
            "grading_policy_published_source_unavailable",
            f"published policy source {filename} is unavailable: {exc}",
        ) from exc
    if (not source.is_file() or not source.is_relative_to(root)
            or source.is_relative_to(profile)):
        raise _PublishedPolicySourceError(
            "grading_policy_published_source_invalid",
            f"published policy source {filename} resolves outside its protected publication boundary",
        )
    if hashlib.sha256(raw).hexdigest() != expected_hash:
        raise _PublishedPolicySourceError(
            "grading_policy_published_source_mismatch",
            f"published policy source {filename} does not match its manifest hash",
        )
    return source, expected_hash


def _published_policy_reference_page(document_id: str) -> dict | None:
    """Build a fresh index page from the exact manifest-attested source bytes."""
    source_record = _published_policy_reference_source(document_id)
    if source_record is None:
        return None
    source, expected_hash = source_record
    snapshot = _read_page_snapshot(str(source))
    if snapshot is None or snapshot.get("version_hash") != expected_hash:
        raise _PublishedPolicySourceError(
            "grading_policy_published_source_mismatch",
            f"published policy source {source.name} changed while it was being read",
        )
    meta = _index._parse_frontmatter_lite(source, "reference", "")
    if meta is None:
        meta = {
            "path": str(source),
            "dir": "reference",
            "subdir": "",
            "filename": source.name,
            "stem": source.stem,
            "title": source.stem,
            "type": "reference",
            "entity_type": "",
            "domain": "",
            "tags": [],
            "aliases": [],
        }
    meta["path"] = str(source)
    meta["source_root"] = str(source.parent)
    meta["source_priority"] = -1
    try:
        row = _index._meta_row(meta, snapshot, source.stat(), document_id)
    except OSError as exc:
        raise _PublishedPolicySourceError(
            "grading_policy_published_source_unavailable",
            f"published policy source {source.name} is unavailable: {exc}",
        ) from exc
    page = _index._row_to_page(row)
    page["attested_sha256"] = expected_hash
    return page


def _published_policy_error_response(
    exc: _PublishedPolicySourceError,
    *,
    query: str | None = None,
    dirname: str | None = None,
    document_id: str | None = None,
) -> str:
    response: dict[str, object] = {
        "error": exc.code,
        "message": exc.message,
        "system_outcome": "system_error_needs_operator",
        "no_store_write": True,
        "no_task_state_change": True,
    }
    if query is not None:
        response.update({"query": query, "dir": dirname, "found": 0, "results": []})
    if document_id is not None:
        response["document_id"] = document_id
    return json.dumps(response, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
# Fuzzy search engine
# ---------------------------------------------------------------------------

def _normalise_search_query(dirname: str, query: str) -> str:
    """Use a registered page slug without destroying free-text vocabulary.

    Research identity resolution works with path-safe slugs, while wiki search
    also accepts aliases and headings such as ``Canonical Alias``.  Only
    rewrite a query when the resolved slug is actually registered as a page;
    otherwise keep the caller's original text so FTS/metadata matching can see
    spaces, punctuation, aliases, and headings.
    """
    raw_query = str(query or "").strip()
    if not raw_query:
        return ""
    canonical_query = canonical_research_slug(raw_query)
    # Most lookups are already exact slugs or free-text headings/aliases.  Do
    # not build/read the page registry for those common cases: the candidate
    # lookup below will perform the one freshness check for this search.  The
    # registry is needed only for a possible singular/plural spelling variant.
    if canonical_query and re.search(r"(?:ies|ses|ches|shes|xes|zes|s|is|y|ch|sh)$", canonical_query) is None:
        return raw_query
    try:
        pages = _index.get_pages(dirname)
        existing_slugs = {
            str(page.get("stem") or "").casefold()
            for page in pages
            if str(page.get("stem") or "").strip()
        }
        resolved = resolve_research_slug(raw_query, existing_slugs=existing_slugs)
        if resolved.casefold() in existing_slugs:
            return resolved
    except Exception:
        pass
    return raw_query

def _score_match(page: dict, query: str) -> float:
    """Score how well a page matches a query. Higher = better."""
    q = query.lower().strip()
    stem = page["stem"].lower()
    title = page["title"].lower()
    filename = page["filename"].lower()
    tags = [t.lower() for t in page.get("tags", [])]
    aliases = [str(value).lower() for value in page.get("aliases", [])]
    headings = [str(value).lower() for value in page.get("headings", [])]
    sections = [str(value).lower() for value in page.get("sections", [])]

    score = 0.0

    # Exact stem match → highest score
    if q == stem:
        return 100.0

    # Exact title match
    if q == title:
        return 95.0

    # Exact aliases are deterministic but remain below the canonical title.
    if q in aliases:
        return 90.0

    # Stem starts with query or query starts with stem
    if stem.startswith(q) or q.startswith(stem):
        score += 60.0
    elif q in stem:
        score += 40.0

    # Title contains query
    if title and q in title:
        score += 30.0

    # Filename contains query
    if q in filename:
        score += 20.0

    # Tag match
    for tag in tags:
        if q in tag or tag in q:
            score += 15.0
            break

    # Headings/section slugs and aliases expand recall without changing the
    # old ranking of canonical stem/title/tag matches.
    if score == 0.0:
        if any(q in heading or heading in q for heading in headings):
            score += 18.0
        if any(q in section or section in q for section in sections):
            score += 12.0
        if any(q in alias or alias in q for alias in aliases):
            score += 16.0

    # Word-level overlap
    q_words = set(q.replace("-", " ").split())
    name_words = set(stem.replace("-", " ").split())
    overlap = q_words & name_words
    if overlap:
        score += 10.0 * len(overlap) / max(len(q_words), 1)

    return score


def _search(
    dirname: str,
    query: str,
    limit: int = 5,
    extra_filter: Any = None,
) -> list[dict]:
    """Search a wiki directory for pages matching query.

    Args:
        dirname: Wiki subdirectory to search (e.g. 'skills', 'entities')
        query: Search term
        limit: Max results
        extra_filter: Optional callable(page) -> bool for additional filtering

    Returns:
        Compact page descriptors.  The selected source is identified by
        ``document_id`` and its exact content version by ``version_hash``;
        callers use ``read_wiki_document`` for the body.
    """
    query = _normalise_search_query(dirname, query)
    pages = _index.get_search_candidates(dirname, query, limit)
    if dirname == "reference":
        published_pages = []
        for document_id in sorted(_PUBLISHED_POLICY_DOCUMENT_IDS):
            page = _published_policy_reference_page(document_id)
            if page is not None:
                published_pages.append(page)
        pages = [
            page for page in pages
            if page.get("document_id") not in _PUBLISHED_POLICY_DOCUMENT_IDS
        ] + published_pages
    if not pages:
        return []

    # Apply extra filter
    if extra_filter:
        pages = [p for p in pages if extra_filter(p)]

    # Score and sort
    scored = [(page, _score_match(page, query)) for page in pages]
    scored.sort(key=lambda x: (
        -x[1],
        int(x[0].get("source_priority", 10**9)),
        str(x[0].get("document_id", "")),
    ))

    # Return top N with score > 0
    results = []
    for page, score in scored[:limit]:
        if score <= 0:
            break
        document_id = str(page.get("document_id") or "")
        snapshot = _read_page_snapshot(page["path"])
        if snapshot is None:
            continue
        if (document_id in _PUBLISHED_POLICY_DOCUMENT_IDS
                and snapshot.get("version_hash") != page.get("attested_sha256")):
            raise _PublishedPolicySourceError(
                "grading_policy_published_source_mismatch",
                f"published policy source {Path(page['path']).name} changed while it was being searched",
            )
        freshness_fields = _freshness_response_fields(page, snapshot)
        is_stub = bool(snapshot["stub"])
        excerpt = "" if is_stub else _make_relevant_excerpt(
            str(snapshot["body"]), query,
        )
        if document_id in _PUBLISHED_POLICY_DOCUMENT_IDS:
            mirror_versions = [{
                "source_priority": page.get("source_priority"),
                "source_root": page.get("source_root"),
                "version_hash": snapshot["version_hash"],
            }]
        else:
            mirrors = _index.get_mirrors(document_id)
            mirror_versions = []
            for mirror in mirrors:
                mirror_versions.append({
                    "source_priority": mirror.get("source_priority"),
                    "source_root": mirror.get("source_root"),
                    "version_hash": mirror.get("content_hash") or mirror.get("version_hash"),
                })
        result = {
            "document_id": document_id,
            "source_id": document_id,
            "slug": page["stem"],
            "title": page["title"],
            "type": page["type"],
            "dir": page["dir"],
            "subdir": page.get("subdir", ""),
            "language_gate": page.get("language_gate", ""),
            "score": round(score, 1),
            "match_score": round(score, 1),
            "path": page["path"],
            "source_root": page.get("source_root"),
            "source_priority": page.get("source_priority"),
            "version": f"sha256:{snapshot['version_hash']}",
            "source_version": f"sha256:{snapshot['version_hash']}",
            "version_hash": snapshot["version_hash"],
            "content_hash": snapshot["version_hash"],
            "excerpt": excerpt,
            # Keep the old field as a bounded compatibility alias.  It is an
            # excerpt, never the full source body.
            "content": excerpt,
            "read": {
                "tool": "read_wiki_document",
                "document_id": document_id,
                "source_id": document_id,
                "version_hash": snapshot["version_hash"],
            },
            "mirror_count": len(mirror_versions),
            "mirror_versions": mirror_versions,
            "stub": is_stub,
            "awaiting_research": is_stub,
            **freshness_fields,
        }
        readiness = _derive_page_readiness(page)
        if readiness is not None:
            result.update(readiness)
            research_state = readiness["readiness"]["research"]
            result["awaiting_research"] = (
                research_state in {"missing", "queued", "blocked"}
                or (research_state == "unknown" and result["stub"])
            )
        results.append(result)
    return results


_STUB_SOURCES_UNSET = object()


def _is_stub_content(body: str, sources: object = _STUB_SOURCES_UNSET) -> bool:
    """Use the shared research-stub predicate for reader compatibility."""
    text = str(body or "")
    if sources is _STUB_SOURCES_UNSET:
        sources = None
        if text.startswith("---"):
            lines = text.splitlines(keepends=True)
            end = next((index for index in range(1, len(lines)) if lines[index].strip() == "---"), None)
            if end is not None:
                try:
                    frontmatter = yaml.safe_load("".join(lines[1:end]))
                except yaml.YAMLError:
                    frontmatter = None
                if isinstance(frontmatter, dict):
                    sources = frontmatter.get("sources")
                text = "".join(lines[end + 1:])
    return is_research_stub(text, sources)


def _strip_frontmatter(text: str) -> str:
    """Return a page body without YAML frontmatter, preserving body text."""
    if not text.startswith("---"):
        return text.strip()
    end = text.find("\n---", 3)
    if end < 0:
        return text.strip()
    return text[end + 4:].strip()


def _read_page_snapshot(path: str) -> dict[str, object] | None:
    """Read one source once and derive its immutable version metadata."""
    try:
        raw = Path(path).read_bytes()
    except OSError:
        return None
    text = raw.decode("utf-8", errors="replace")
    body = _strip_frontmatter(text)
    frontmatter: dict[str, object] = {}
    lines = text.splitlines(keepends=True)
    if lines and lines[0].strip() == "---":
        end = next((index for index in range(1, len(lines)) if lines[index].strip() == "---"), None)
        if end is not None:
            try:
                parsed = yaml.safe_load("".join(lines[1:end]))
            except yaml.YAMLError:
                parsed = None
            if isinstance(parsed, dict):
                frontmatter = parsed
    sources = frontmatter.get("sources")
    return {
        "raw": raw,
        "body": body,
        "frontmatter": frontmatter,
        "sources": sources,
        "stub": _is_stub_content(body, sources),
        "version_hash": hashlib.sha256(raw).hexdigest(),
    }


def _freshness_policy_type(frontmatter: dict[str, object], page_type: object = None) -> str:
    """Resolve the explicit freshness policy for one page.

    CAO pages are currently stored as ``type: concept`` with
    ``concept_subtype: cao``.  Treating that subtype as a policy name keeps the
    date contract type-based without guessing from a filename or title.
    """
    subtype = str(frontmatter.get("concept_subtype") or "").strip().casefold()
    if subtype in {"cao", "collective-agreement", "collective_labor_agreement"}:
        return "cao"
    value = page_type if page_type not in (None, "") else (
        frontmatter.get("type") or frontmatter.get("entity_type")
    )
    normalized = str(value or "unknown").strip().casefold() or "unknown"
    return _WIKI_FRESHNESS_TYPE_ALIASES.get(normalized, normalized)


def _strict_freshness_date(value: object) -> tuple[_date | None, object, str | None]:
    """Parse exactly one calendar date while preserving its raw provenance."""
    if type(value) is _date:
        return value, value.isoformat(), None
    if not isinstance(value, str) or re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) is None:
        return None, value, "invalid_iso_date"
    try:
        parsed = _date.fromisoformat(value)
    except ValueError:
        return None, value, "invalid_iso_date"
    return parsed, value, None


def page_freshness(
    frontmatter: object,
    *,
    page_type: object = None,
    as_of: _date | None = None,
) -> dict[str, object]:
    """Return the fail-closed freshness/evidence status for one wiki page.

    ``valid_until`` is inclusive; ``review_after`` becomes due on its date.
    There is intentionally no default age/expiry period.  Invalid and missing
    metadata is reported with its original value so callers can route it as
    incomplete evidence rather than treating it as fresh.
    """
    metadata = dict(frontmatter) if isinstance(frontmatter, dict) else {}
    policy_type = _freshness_policy_type(metadata, page_type)
    fields = _WIKI_FRESHNESS_POLICY.get(policy_type)
    raw: dict[str, object] = {
        field: metadata[field]
        for field in _WIKI_FRESHNESS_DATE_FIELDS
        if field in metadata
    }
    result: dict[str, object] = {
        "policy_type": policy_type,
        "policy_fields": list(fields or ()),
        "raw": raw,
        "dates": {},
        "stale_fields": [],
        "invalid_fields": [],
        "missing_fields": [],
        "stale": False,
        "status": "not_applicable",
        "evidence_complete": True,
    }
    if fields is None:
        if raw:
            result["status"] = "unknown_policy"
            result["evidence_complete"] = False
        return result

    today = as_of if type(as_of) is _date else _date.today()
    result["evaluated_on"] = today.isoformat()
    parsed_dates: dict[str, _date] = {}
    for field in fields:
        if field not in metadata:
            continue
        value = metadata[field]
        if value in (None, ""):
            result["missing_fields"].append(field)
            result["evidence_complete"] = False
            continue
        parsed, raw_value, error = _strict_freshness_date(value)
        result["raw"][field] = raw_value
        if error is not None or parsed is None:
            result["invalid_fields"].append(field)
            result["evidence_complete"] = False
            continue
        result["dates"][field] = parsed.isoformat()
        parsed_dates[field] = parsed

    for field, parsed in parsed_dates.items():
        # ``valid_until`` is inclusive; a review becomes due on its date.
        expired = parsed < today if field == "valid_until" else parsed <= today
        if expired:
            result["stale_fields"].append(field)

    if result["invalid_fields"]:
        result["status"] = "invalid"
    elif result["stale_fields"]:
        result["status"] = "stale"
        result["stale"] = True
        result["evidence_complete"] = False
    elif parsed_dates:
        result["status"] = "fresh"
    else:
        # No freshness field is an explicit metadata gap.  It is not treated
        # as stale (there is no date to compare), but it cannot be used as
        # complete evidence for a fact whose type has a freshness policy.
        result["evidence_complete"] = False
        result["status"] = "missing"
    return result


def _freshness_response_fields(page: dict[str, object], snapshot: dict[str, object]) -> dict[str, object]:
    """Project freshness into search/read responses and evidence receipts."""
    freshness = page_freshness(
        snapshot.get("frontmatter"),
        page_type=page.get("type"),
    )
    stale_fields = [str(field) for field in freshness.get("stale_fields", [])]
    invalid_fields = [str(field) for field in freshness.get("invalid_fields", [])]
    missing_fields = [str(field) for field in freshness.get("missing_fields", [])]
    warning = None
    if stale_fields:
        warning = "wiki evidence is stale: " + ", ".join(stale_fields)
    elif invalid_fields:
        warning = "wiki freshness metadata is invalid: " + ", ".join(invalid_fields)
    elif freshness.get("status") == "unknown_policy":
        warning = "wiki freshness policy is unknown"
    elif freshness.get("status") == "missing":
        warning = "wiki freshness metadata is missing"
    return {
        "freshness": freshness,
        "stale": bool(freshness.get("stale")),
        "evidence_complete": bool(freshness.get("evidence_complete")),
        "freshness_warning": warning,
        "stale_fields": stale_fields,
        "invalid_freshness_fields": invalid_fields,
        "missing_freshness_fields": missing_fields,
    }


def _make_relevant_excerpt(body: str, query: str, limit: int = _DEFAULT_SEARCH_EXCERPT_CHARS) -> str:
    """Return a bounded excerpt around the query, without a fake truncation marker."""
    if limit <= 0 or not body:
        return ""
    text = body.strip()
    if len(text) <= limit:
        return text

    query_text = str(query or "").strip()
    lower_body = text.casefold()
    lower_query = query_text.casefold()
    match_at = lower_body.find(lower_query) if lower_query else -1
    if match_at < 0:
        query_words = [word for word in re.split(r"\s+", lower_query) if word]
        match_at = min(
            (lower_body.find(word) for word in query_words if lower_body.find(word) >= 0),
            default=0,
        )

    context_before = min(120, max(0, limit // 4))
    start = max(0, match_at - context_before)
    if start > 0:
        newline = text.find("\n", start, min(len(text), start + 80))
        if newline >= 0:
            start = newline + 1
    end = min(len(text), start + limit)
    if end < len(text):
        newline = text.rfind("\n", start, end)
        if newline > start + max(80, limit // 2):
            end = newline
    return text[start:end].strip()


def _normalise_limit(value: object, default: int, maximum: int) -> int:
    """Parse a bounded positive character limit without allowing huge replies."""
    if isinstance(value, bool):
        return default
    try:
        parsed = int(value) if value is not None else default
    except (TypeError, ValueError):
        return default
    return max(1, min(parsed, maximum))


def _encode_cursor(payload: dict[str, object]) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return _CURSOR_PREFIX + base64.urlsafe_b64encode(encoded).decode().rstrip("=")


def _decode_cursor(value: object) -> dict[str, object] | None:
    if not isinstance(value, str) or not value.startswith(_CURSOR_PREFIX):
        return None
    token = value[len(_CURSOR_PREFIX):]
    if not token:
        return None
    try:
        padding = "=" * (-len(token) % 4)
        decoded = base64.urlsafe_b64decode((token + padding).encode())
        payload = json.loads(decoded.decode("utf-8"))
    except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _section_key(value: object) -> str:
    text = _strip_md_suffix(str(value or "").strip())
    return jobseek_slugify(text)


def _select_section(body: str, requested: object) -> tuple[str, dict[str, object]] | tuple[None, None]:
    """Select an ATX-marked section and its stable heading metadata."""
    if requested in (None, ""):
        return body, {"requested": None, "heading": None, "level": None}

    wanted = _section_key(requested)
    if not wanted:
        return None, None
    lines = body.splitlines(keepends=True)
    headings: list[tuple[int, int, str, str]] = []
    offset = 0
    for line in lines:
        match = re.match(r"^(#{1,6})\s+(.+?)\s*#?\s*$", line.rstrip("\n"))
        if match:
            heading = match.group(2).strip()
            headings.append((offset, len(match.group(1)), heading, _section_key(heading)))
        offset += len(line)
    selected_index = next(
        (index for index, item in enumerate(headings) if item[3] == wanted),
        None,
    )
    if selected_index is None:
        return None, None
    start, level, heading, _ = headings[selected_index]
    end = len(body)
    for candidate_start, candidate_level, _, _ in headings[selected_index + 1:]:
        if candidate_level <= level:
            end = candidate_start
            break
    section_text = body[start:end].strip()
    return section_text, {
        "requested": str(requested),
        "heading": heading,
        "level": level,
    }


def _build_read_receipt(
    document_id: str,
    version_hash: str,
    start: int,
    end: int,
    section: str,
    *,
    truncated: bool,
    total_length: int | None = None,
    budget_limited: bool = False,
    freshness: dict[str, object] | None = None,
) -> dict[str, object]:
    """Deterministic evidence receipt for one exact source range (pure)."""
    identity = json.dumps({
        "document_id": document_id,
        "version_hash": version_hash,
        "range": [start, end],
        "section": section or None,
    }, sort_keys=True, separators=(",", ":")).encode()
    receipt: dict[str, object] = {
        "receipt_id": "read:" + hashlib.sha256(identity).hexdigest(),
        "document_id": document_id,
        "source_id": document_id,
        "version_hash": version_hash,
        "content_hash": version_hash,
        "range": {"start": start, "end": end},
        "section": section or None,
        "truncated": truncated,
        "total_length": total_length,
        "budget_limited": budget_limited,
    }
    if freshness is not None:
        receipt.update({
            "freshness": freshness.get("freshness", {}),
            "stale": bool(freshness.get("stale")),
            "evidence_complete": bool(freshness.get("evidence_complete")),
        })
    return receipt


def _read_receipt(
    document_id: str,
    version_hash: str,
    start: int,
    end: int,
    section: str,
    *,
    truncated: bool,
    total_length: int | None = None,
    budget_limited: bool = False,
    freshness: dict[str, object] | None = None,
) -> dict[str, object]:
    """Return a deterministic evidence receipt for one exact source range."""
    key = (document_id, version_hash, start, end, section)
    with _READ_RECEIPTS_LOCK:
        existing = _READ_RECEIPTS.get(key)
        if existing is not None:
            if freshness is not None:
                existing.update({
                    "freshness": freshness.get("freshness", {}),
                    "stale": bool(freshness.get("stale")),
                    "evidence_complete": bool(freshness.get("evidence_complete")),
                })
            return dict(existing)
        receipt = _build_read_receipt(
            document_id,
            version_hash,
            start,
            end,
            section,
            truncated=truncated,
            total_length=total_length,
            budget_limited=budget_limited,
            freshness=freshness,
        )
        _READ_RECEIPTS[key] = receipt
        return dict(receipt)


def _read_receipt_registered(
    document_id: str,
    version_hash: str,
    start: int,
    end: int,
    section: str,
) -> bool:
    """Whether a receipt for this exact range is already registered."""
    key = (document_id, version_hash, start, end, section)
    with _READ_RECEIPTS_LOCK:
        return key in _READ_RECEIPTS


def _preview_read_receipt(
    document_id: str,
    version_hash: str,
    start: int,
    end: int,
    section: str,
    *,
    truncated: bool,
    total_length: int | None = None,
    budget_limited: bool = False,
    freshness: dict[str, object] | None = None,
) -> dict[str, object]:
    """Receipt the read will carry, without registering anything.

    An existing receipt is returned exactly as ``_read_receipt`` would return
    it (including the freshness merge) but the merge is applied to a copy.
    """
    key = (document_id, version_hash, start, end, section)
    with _READ_RECEIPTS_LOCK:
        registered = _READ_RECEIPTS.get(key)
        registered = dict(registered) if registered is not None else None
    if registered is not None:
        if freshness is not None:
            registered.update({
                "freshness": freshness.get("freshness", {}),
                "stale": bool(freshness.get("stale")),
                "evidence_complete": bool(freshness.get("evidence_complete")),
            })
        return registered
    return _build_read_receipt(
        document_id,
        version_hash,
        start,
        end,
        section,
        truncated=truncated,
        total_length=total_length,
        budget_limited=budget_limited,
        freshness=freshness,
    )


def _find_covering_read_receipt(
    document_id: str,
    version_hash: str,
    start: int,
    end: int,
    section: str,
) -> dict[str, object] | None:
    """Find a receipt that already covers the requested source range.

    The context budget may make a repeated request produce a shorter range
    than the one delivered earlier.  Receipt lookup therefore has to happen
    against the requested range before applying the current output budget;
    otherwise the shorter range is treated as a new read and its body is
    emitted again.
    """
    candidates: list[tuple[int, int, int, str, dict[str, object]]] = []
    with _READ_RECEIPTS_LOCK:
        for key, receipt in _READ_RECEIPTS.items():
            if key[0] != document_id or key[1] != version_hash or key[4] != section:
                continue
            range_value = receipt.get("range")
            if not isinstance(range_value, dict):
                continue
            try:
                receipt_start = int(range_value["start"])
                receipt_end = int(range_value["end"])
            except (KeyError, TypeError, ValueError):
                continue
            if receipt_start > start or receipt_end < end:
                continue
            receipt_id = str(receipt.get("receipt_id") or "")
            candidates.append((
                receipt_end - receipt_start,
                receipt_start,
                receipt_end,
                receipt_id,
                dict(receipt),
            ))
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[:4])
    return candidates[0][4]


def clear_read_receipts() -> None:
    """Clear session receipts for an isolated worker/test session."""
    with _READ_RECEIPTS_LOCK:
        _READ_RECEIPTS.clear()
    with _CONTEXT_STATE_LOCK:
        _CONTEXT_READS.clear()
        _CONTEXT_STATE.clear()


_READINESS_QUEUED_STATUSES = frozenset({
    "ready", "queued", "pending", "todo", "running", "in_progress",
    "in-progress", "working",
})
_READINESS_DONE_STATUSES = frozenset({"done", "completed"})


_MISSING_FRONTMATTER_VALUE = object()
_INVALID_FRONTMATTER_VALUE = object()


def _frontmatter_bool(
    value: object = _MISSING_FRONTMATTER_VALUE,
    default: bool | None = None,
) -> bool | None:
    """Parse one top-level boolean field without treating invalid data as false."""
    if value is _MISSING_FRONTMATTER_VALUE:
        return default
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    if not isinstance(value, str):
        return None
    normalized = value.strip().strip('"').strip("'").lower()
    if normalized in {"true", "yes", "on", "1"}:
        return True
    if normalized in {"false", "no", "off", "0", "null", "none"}:
        return False
    return None


def _artifact_flag(frontmatter: dict, name: str) -> tuple[bool | None, bool, bool]:
    """Return ``(value, present, valid)`` for one top-level boolean flag."""
    if name not in frontmatter:
        return None, False, True
    value = _frontmatter_bool(frontmatter[name])
    return value, True, value is not None


def _invalid_artifact_details(body: str = "", sources: object = None) -> dict[str, object]:
    return {
        "raw_compiled": None,
        "needs_review": None,
        "raw_compiled_present": False,
        "needs_review_present": False,
        "raw_compiled_valid": False,
        "needs_review_valid": False,
        "parse_valid": False,
        "sources": _INVALID_FRONTMATTER_VALUE,
        "stub": _is_stub_content(body, sources),
    }


def _read_page_artifact_details(path: str) -> dict[str, object]:
    """Read the actual artifact without coercing missing/invalid flags.

    Missing lifecycle flags are represented as ``None`` and remain distinct
    from an explicit ``false``.  A present but malformed flag, malformed YAML,
    or non-object frontmatter is invalid evidence and cannot upgrade readiness.
    Source count and confidence are deliberately ignored.
    """
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return _invalid_artifact_details()

    lines = text.splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        return _invalid_artifact_details(text)

    end = next((i for i in range(1, len(lines)) if lines[i].strip() == "---"), None)
    if end is None:
        return _invalid_artifact_details(text)

    try:
        frontmatter = yaml.safe_load("".join(lines[1:end]))
    except yaml.YAMLError:
        return _invalid_artifact_details("".join(lines[end + 1:]))
    if frontmatter is None:
        frontmatter = {}
    if not isinstance(frontmatter, dict):
        return _invalid_artifact_details("".join(lines[end + 1:]))

    body = "".join(lines[end + 1:])
    raw_compiled, raw_present, raw_valid = _artifact_flag(frontmatter, "raw_compiled")
    needs_review, review_present, review_valid = _artifact_flag(frontmatter, "needs_review")
    sources = frontmatter.get("sources", _MISSING_FRONTMATTER_VALUE)
    return {
        "raw_compiled": raw_compiled,
        "needs_review": needs_review,
        "raw_compiled_present": raw_present,
        "needs_review_present": review_present,
        "raw_compiled_valid": raw_valid,
        "needs_review_valid": review_valid,
        "parse_valid": True,
        "sources": sources,
        "stub": _is_stub_content(
            body,
            None if sources is _MISSING_FRONTMATTER_VALUE else sources,
        ),
    }


def _read_page_artifact(path: str) -> tuple[bool | None, bool | None, bool]:
    """Backward-compatible tuple view of :func:`_read_page_artifact_details`."""
    details = _read_page_artifact_details(path)
    return details["raw_compiled"], details["needs_review"], details["stub"]


def _validated_page_relative_path(page: dict, wiki_root: Path) -> PurePosixPath | None:
    """Return the validated relative path for one canonical wiki page."""
    path_value = page.get("path")
    if not isinstance(path_value, str) or not path_value:
        return None
    try:
        root = Path(wiki_root).resolve()
        page_path = Path(path_value).resolve()
        relative = page_path.relative_to(root)
    except (OSError, ValueError, TypeError):
        return None
    if relative.suffix != ".md" or len(relative.parts) < 2:
        return None
    if relative.parts[0] not in _READINESS_PAGE_DIRS:
        return None

    page_slug = relative.stem
    # Validate the page filename using the same slug/path functions used by the
    # producer.  Do not repair a malformed filename or infer another entity.
    if not page_slug or path_safe_slug(make_slug(page_slug)) != page_slug:
        return None
    return PurePosixPath(relative.as_posix())


def _page_research_keys(page: dict, wiki_root: Path) -> tuple[str, ...] | None:
    """Return canonical and exact legacy keys for one validated page identity.

    The producer identity is the root entity directory plus the canonical page
    slug (for example ``companies/akkodis.md``), even when the compiled page is
    stored below a category directory.  The full relative path is retained only
    as an exact legacy candidate for that same page; it is never guessed from a
    title, alias, or another page with the same stem.
    """
    relative = _validated_page_relative_path(page, wiki_root)
    if relative is None:
        return None
    root_directory = relative.parts[0]
    page_slug = relative.stem
    entity_type = _DIR_TO_ENTITY_TYPE.get(root_directory)
    if entity_type is None:
        return None
    try:
        return research_identity_aliases(
            entity_type,
            page_slug,
            legacy_relative_path=relative.as_posix(),
        )
    except ValueError:
        return None


def _page_research_key(page: dict, wiki_root: Path) -> str | None:
    """Return the canonical producer key for one validated page identity."""
    keys = _page_research_keys(page, wiki_root)
    return keys[0] if keys else None


def _map_research_status(status: object) -> str:
    """Map a known Kanban status without turning an unknown into missing."""
    normalized = str(status or "").strip().lower()
    if normalized in _READINESS_DONE_STATUSES:
        return "done"
    if normalized == "blocked":
        return "blocked"
    if normalized in _READINESS_QUEUED_STATUSES:
        return "queued"
    return "unknown"


def _map_compile_status(status: object) -> str:
    """Map compile task status to the readiness vocabulary."""
    normalized = str(status or "").strip().lower()
    if normalized in _READINESS_DONE_STATUSES:
        return "done"
    if normalized == "blocked":
        return "blocked"
    if normalized in _READINESS_QUEUED_STATUSES:
        return "incomplete"
    return "unknown"


def _read_page_queue_state(
    research_keys: str | tuple[str, ...] | list[str],
    hermes_home: Path,
) -> dict[str, object] | None:
    """Read exact research/compile tasks; return None when the board is unavailable.

    More than one matching research task is an identity conflict unless all
    exact key forms point to the same task and state.  This prevents a legacy
    full-path row from silently overriding the canonical producer row.
    """
    db = Path(hermes_home) / "kanban" / "boards" / _READINESS_BOARD / "kanban.db"
    if not db.is_file():
        return None

    if isinstance(research_keys, str):
        keys = (research_keys,)
    else:
        keys = tuple(research_keys)
    keys = tuple(key for key in keys if isinstance(key, str) and key)
    if not keys:
        return None

    try:
        connection = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            research_rows = []
            for key in keys:
                research_rows.extend(
                    (key, row[0], row[1])
                    for row in connection.execute(
                        "SELECT id, status FROM tasks "
                        "WHERE idempotency_key = ? AND status != 'archived'",
                        (key,),
                    ).fetchall()
                )
            if not research_rows:
                return {"research": "missing", "compile": "missing"}

            research_task_ids = {str(row[1]) for row in research_rows}
            research_states = {_map_research_status(row[2]) for row in research_rows}
            if len(research_task_ids) != 1 or len(research_states) != 1:
                return {"research": "unknown", "compile": "unknown"}

            task_id = next(iter(research_task_ids))
            compile_rows = connection.execute(
                "SELECT id, status FROM tasks "
                "WHERE idempotency_key = ? AND status != 'archived'",
                (f"compile-{task_id}",),
            ).fetchall()
            compile_states = {_map_compile_status(row[1]) for row in compile_rows}
            compile_task_ids = {str(row[0]) for row in compile_rows}
            if len(compile_task_ids) > 1 or len(compile_states) > 1:
                compile_state = "unknown"
                compile_task_id = None
            elif compile_rows:
                compile_state = next(iter(compile_states))
                compile_task_id = next(iter(compile_task_ids))
            else:
                compile_state = "missing"
                compile_task_id = None
            return {
                "research": next(iter(research_states)),
                "compile": compile_state,
                "research_task_id": task_id,
                "compile_task_id": compile_task_id,
            }
        finally:
            connection.close()
    except (OSError, sqlite3.Error):
        return None


def _canonical_receipt_path(value: object) -> str | None:
    """Accept only the relative POSIX paths emitted by the writer contract."""
    if not isinstance(value, str) or not value or "\x00" in value or "\\" in value:
        return None
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        return None
    normalized = path.as_posix()
    return normalized if normalized == value else None


def _receipt_source_paths(value: object) -> list[str] | None:
    """Extract one ordered source-path list from an existing receipt field."""
    if not isinstance(value, list):
        return None
    paths: list[str] = []
    seen: set[str] = set()
    for entry in value:
        if isinstance(entry, str):
            source_path = entry
        elif isinstance(entry, dict):
            source_path = entry.get("source_path")
        else:
            return None
        normalized = _canonical_receipt_path(source_path)
        if normalized is None or normalized in seen:
            return None
        seen.add(normalized)
        paths.append(normalized)
    return paths


def _receipt_sources(payload: dict) -> list[str] | None:
    """Resolve the receipt's source manifest without discovering files."""
    metadata = payload.get("metadata")
    if not isinstance(metadata, dict):
        metadata = {}

    if "source_manifest" in payload:
        manifest_value = payload.get("source_manifest")
    elif "source_manifest" in metadata:
        manifest_value = metadata.get("source_manifest")
    else:
        # A done child without the writer's source receipt cannot prove that
        # this artifact is the result of that handoff.
        return None
    manifest_paths = _receipt_source_paths(manifest_value)
    if manifest_paths is None:
        return None

    declared_value = None
    if "declared_sources" in payload:
        declared_value = payload.get("declared_sources")
    elif "declared_sources" in metadata:
        declared_value = metadata.get("declared_sources")
    declared_paths = [] if declared_value is None else _receipt_source_paths(declared_value)
    if declared_paths is None:
        return None

    result = list(manifest_paths)
    for path in declared_paths:
        if path not in result:
            result.append(path)
    return result


def _page_source_paths(artifact: dict[str, object]) -> list[str] | None:
    """Read the exact page source declaration for receipt correspondence."""
    sources = artifact.get("sources", _MISSING_FRONTMATTER_VALUE)
    if sources is _MISSING_FRONTMATTER_VALUE:
        return None
    return _receipt_source_paths(sources)


def _read_done_compile_run(
    compile_task_id: str,
    producer_run_id: str,
    hermes_home: Path,
) -> bool | None:
    """Verify the receipt run is the exact completed run for the child task."""
    db = Path(hermes_home) / "kanban" / "boards" / _READINESS_BOARD / "kanban.db"
    if not db.is_file():
        return None

    connection = None
    try:
        connection = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """SELECT status, outcome
               FROM task_runs
               WHERE id = ? AND task_id = ?
               LIMIT 2""",
            (producer_run_id, compile_task_id),
        ).fetchall()
    except (OSError, sqlite3.Error):
        return None
    finally:
        if connection is not None:
            connection.close()

    if len(rows) != 1:
        return None
    row = rows[0]
    if _map_compile_status(row["status"]) != "done":
        return False
    outcome = str(row["outcome"] or "").strip().lower()
    if outcome and outcome not in (_READINESS_DONE_STATUSES | {"success", "succeeded"}):
        return False
    return True


def _receipt_timestamp(value: object) -> float | None:
    """Return a finite positive queue timestamp, or no usable timestamp."""
    if isinstance(value, bool):
        return None
    try:
        timestamp = float(value)
    except (TypeError, ValueError):
        return None
    return timestamp if math.isfinite(timestamp) and timestamp > 0 else None


def _read_artifact_receipt_status(
    *,
    target_path: str,
    page_path: Path,
    wiki_root: Path,
) -> tuple[bool, str | None]:
    """Validate the writer receipt against the bytes currently on disk.

    The sidecar receipt is the writer-owned publication witness.  File mtime is
    deliberately not part of this contract: an external edit may preserve it,
    while the artifact hash cannot be preserved without reproducing the exact
    persisted bytes.
    """
    receipt_path = wiki_root / f"{target_path}.receipt.json"
    if receipt_path.is_symlink() or not receipt_path.is_file():
        return False, "receipt_missing"
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, TypeError, json.JSONDecodeError):
        return False, "receipt_invalid"
    if not isinstance(receipt, dict):
        return False, "receipt_invalid"
    if receipt.get("artifact_path") != target_path:
        return False, "receipt_invalid"
    if "target_path" in receipt and receipt.get("target_path") != target_path:
        return False, "receipt_invalid"

    try:
        artifact_bytes = page_path.read_bytes()
    except OSError:
        return False, "artifact_missing"
    actual_hash = "sha256:" + hashlib.sha256(artifact_bytes).hexdigest()
    if receipt.get("artifact_hash") != actual_hash:
        return False, "hash_mismatch"
    size = receipt.get("artifact_size_bytes")
    if isinstance(size, bool) or not isinstance(size, int) or size != len(artifact_bytes):
        return False, "hash_mismatch"

    for field in ("compiled", "artifact_validated", "raw_compiled"):
        if receipt.get(field) is not True:
            return False, "receipt_invalid"
    if receipt.get("needs_review") is not False:
        return False, "not_published"

    # The receipt must agree with the lifecycle flags the page itself carries:
    # a receipt may not declare a published state the artifact does not have
    # ("no unconditional needs_review=False").  Flags absent from the
    # frontmatter are a legacy shape with nothing to compare; present and
    # well-formed flags must match the mirrored receipt values exactly.
    details = _read_page_artifact_details(str(page_path))
    if details.get("parse_valid") is True:
        for field, present_key, valid_key in (
            ("raw_compiled", "raw_compiled_present", "raw_compiled_valid"),
            ("needs_review", "needs_review_present", "needs_review_valid"),
        ):
            if details.get(present_key) is True and details.get(valid_key) is True:
                if details.get(field) is not receipt.get(field):
                    return False, "frontmatter_mismatch"
    return True, None


def _read_compile_write_receipt(
    compile_task_id: object,
    *,
    target_path: str,
    page_path: Path,
    wiki_root: Path,
    hermes_home: Path,
    artifact: dict[str, object],
    diagnostic: dict[str, object] | None = None,
) -> bool | None:
    """Prove that a done writer receipt produced the current target artifact.

    The queue is opened read-only and the lookup is bounded to the exact
    compile child.  ``page_content`` is still required as a writer-input
    contract and the receipt's producer identity/root/target/source fields are
    checked, but the input string is *not* treated as the committed artifact.
    The writer's durable ``compile.page`` side effect and sidecar artifact
    receipt provide the output provenance.  The receipt's hash is checked
    against the exact current page bytes; mtime is not evidence of publication.
    The artifact itself is then checked by the caller for parse/lifecycle flags.
    """
    if diagnostic is not None:
        diagnostic["reason"] = "receipt_invalid"
    task_id = str(compile_task_id or "").strip()
    if not task_id:
        return None
    db = Path(hermes_home) / "wiki_queue.db"
    if not db.is_file():
        return None

    connection = None
    try:
        connection = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
        rows = connection.execute(
            """SELECT status, target_path, payload, side_effects,
                      producer_run_id, created_at, processed_at
               FROM write_requests
               WHERE task_id = ? AND board = ? AND action = 'compile_write'
               LIMIT 2""",
            (task_id, _READINESS_BOARD),
        ).fetchall()
    except (OSError, sqlite3.Error):
        return None
    finally:
        if connection is not None:
            connection.close()

    if len(rows) != 1:
        return None
    row = rows[0]
    if str(row["status"] or "").strip().lower() != "done":
        return False
    if row["target_path"] != target_path:
        return False

    try:
        payload = json.loads(row["payload"] or "{}")
        side_effects = json.loads(row["side_effects"] or "{}")
    except (TypeError, json.JSONDecodeError):
        return False
    if not isinstance(payload, dict) or not isinstance(side_effects, dict):
        return False
    if payload.get("target_path") != target_path:
        return False
    try:
        if Path(str(payload.get("wiki_root") or "")).resolve() != wiki_root.resolve():
            return False
    except (OSError, TypeError):
        return False

    # Keep the writer's input contract and its producer identity, without
    # claiming that the serialized request is the bytes now on disk.
    if not isinstance(payload.get("page_content"), str):
        return False
    row_run_id = str(row["producer_run_id"] or "").strip()
    payload_run_id = payload.get("producer_run_id")
    if isinstance(payload_run_id, bool) or payload_run_id in (None, ""):
        return False
    if str(payload_run_id).strip() != row_run_id or not row_run_id:
        return False
    if _read_done_compile_run(task_id, row_run_id, hermes_home) is not True:
        return False

    created_at = _receipt_timestamp(row["created_at"])
    processed_at = _receipt_timestamp(row["processed_at"])
    if created_at is None or processed_at is None or created_at > processed_at:
        return False

    page_effect = side_effects.get("compile.page")
    if not isinstance(page_effect, dict):
        return False
    event = page_effect.get("event")
    written = page_effect.get("written")
    if not isinstance(event, str) or not event or not isinstance(written, bool):
        return False

    receipt_sources = _receipt_sources(payload)
    if receipt_sources is None or _page_source_paths(artifact) != receipt_sources:
        return False
    receipt_ok, receipt_reason = _read_artifact_receipt_status(
        target_path=target_path,
        page_path=page_path,
        wiki_root=wiki_root,
    )
    if diagnostic is not None:
        diagnostic["reason"] = receipt_reason
    if not receipt_ok:
        return False
    return True


def _read_validated_revision_lineage(
    *,
    wiki_root: Path,
    target_path: str,
    page_path: Path,
    hermes_home: Path,
) -> dict[str, object] | None:
    """Read the append-only revision ledger without timestamp guessing.

    ``found=True`` deliberately suppresses the original canonical compile-key
    fallback, even when the revision is invalid or incomplete.
    """
    queue_db = Path(hermes_home) / "wiki_queue.db"
    board_db = Path(hermes_home) / "kanban" / "boards" / _READINESS_BOARD / "kanban.db"
    if not queue_db.is_file() or not board_db.is_file():
        return None
    try:
        revision_dir = Path(__file__).resolve().parent.parent / "wiki-jobseek-compile-tools"
        if revision_dir.is_dir() and str(revision_dir) not in sys.path:
            sys.path.insert(0, str(revision_dir))
        from compile_artifact_revision import read_validated_revision_lineage
    except ImportError:
        return None
    try:
        return read_validated_revision_lineage(
            wiki_root=str(wiki_root),
            target_path=target_path,
            page_path=page_path,
            queue_db_path=queue_db,
            board_db_path=board_db,
        )
    except Exception as exc:
        logger.warning("revision lineage projection failed closed: %s", exc)
        return {"found": True, "valid": False, "reason": "revision_projection_error"}


def _derive_page_readiness(
    page: dict,
    *,
    wiki_root: Path | None = None,
    hermes_home: Path | None = None,
) -> dict[str, object] | None:
    """Derive read-only readiness for pages on the canonical Jobseek wiki only."""
    root = Path(_wiki_root() if wiki_root is None else wiki_root)
    if root.resolve() != Path(_CANONICAL_JOBSEEK_ROOT).resolve():
        return None

    relative = _validated_page_relative_path(page, root)
    if relative is None:
        return None
    page_path = root / relative
    artifact = _read_page_artifact_details(str(page_path))
    raw_compiled = artifact["raw_compiled"]
    needs_review = artifact["needs_review"]
    is_stub = artifact["stub"]
    research_keys = _page_research_keys(page, root)
    if research_keys is None:
        return None
    readiness_home = Path(_DEFAULT_HERMES_HOME if hermes_home is None else hermes_home)
    revision_lineage = _read_validated_revision_lineage(
        wiki_root=root,
        target_path=relative.as_posix(),
        page_path=page_path,
        hermes_home=readiness_home,
    )
    receipt_reason = None
    if revision_lineage is not None and revision_lineage.get("found"):
        # Any persisted revision record owns this target's readiness. Never
        # fall back to a newer-looking child or the original canonical key.
        revision_valid = revision_lineage.get("valid") is True
        queue = {
            "research": "done" if revision_valid else "unknown",
            "compile": "done" if revision_valid else "unknown",
        }
        if revision_valid:
            write_receipt, receipt_reason = _read_artifact_receipt_status(
                target_path=relative.as_posix(),
                page_path=page_path,
                wiki_root=root,
            )
        else:
            write_receipt = False
            receipt_reason = str(revision_lineage.get("reason") or "revision_invalid")
    else:
        queue = _read_page_queue_state(
            research_keys,
            readiness_home,
        )
        if queue is None:
            return None

        # A real, non-stub artifact may be curated or historical and have no
        # workflow receipt. Preserve that legacy fact rather than inventing a
        # missing research run. A stub without a task remains genuinely missing.
        if (
            not is_stub
            and queue["research"] == "missing"
            and queue["compile"] == "missing"
        ):
            queue = {"research": "unknown", "compile": "unknown"}

        write_receipt = None
        if queue["research"] == "done" and queue["compile"] == "done":
            receipt_diagnostic = {}
            write_receipt = _read_compile_write_receipt(
                queue.get("compile_task_id"),
                target_path=relative.as_posix(),
                page_path=page_path,
                wiki_root=root,
                hermes_home=readiness_home,
                artifact=artifact,
                diagnostic=receipt_diagnostic,
            )
            receipt_reason = receipt_diagnostic.get("reason")

    raw_flag_allows = (
        raw_compiled is True
        or (raw_compiled is None
            and not artifact["raw_compiled_present"]
            and write_receipt is True)
    )
    ready_for_use = (
        queue["research"] == "done"
        and queue["compile"] == "done"
        and write_receipt is True
        and artifact["parse_valid"]
        and artifact["raw_compiled_valid"]
        and artifact["needs_review_valid"]
        and raw_flag_allows
        and not is_stub
        # The writer receipt is the publication witness.  Compile pages in the
        # established flow retain the historical frontmatter marker
        # ``needs_review: true`` while the writer records the verified,
        # published artifact in its receipt.
        and (needs_review is not True or write_receipt is True)
    )
    readiness = {
        "research": queue["research"],
        "compile": queue["compile"],
        "ready_for_use": ready_for_use,
    }
    if not ready_for_use:
        readiness["reason"] = receipt_reason or (
            "not_published" if needs_review is True else "artifact_invalid"
        )
    return {
        "raw_compiled": raw_compiled,
        "readiness": readiness,
    }


# ---------------------------------------------------------------------------
# Automatic gap accumulator
# ---------------------------------------------------------------------------
# Tracks wiki gaps as read_wiki_* tools are called.  Stubs and zero-result
# queries are accumulated here so finalize_role_grade can pick them up
# without the worker needing to pass wiki_gaps explicitly.
#
# Since each worker session is a separate CLI process, module-level state
# is naturally scoped to one session.

_accumulated_gaps: list[str] = []


def _strip_md_suffix(value: str) -> str:
    """Drop stray ".md" suffixes from a wiki query (callers copy filenames).

    Slugging a value that still carries ".md" minted "<slug>.md.md" /
    "<slug>-md.md" pages (verified 2026-09-20: 193 broken files). Strip it
    centrally so lookups, gap tokens, and research cards stay clean.
    """
    text = str(value or "").strip()
    while text.lower().endswith(".md"):
        text = text[:-3].strip()
    return text


def _record_gap(dirname: str, query: str, results: list[dict]) -> str | None:
    """Record a wiki gap and return its canonical operator-visible token.

    Entity gaps still enter the research pipeline.  Reference gaps deliberately
    stop at the human-review boundary; rule content is not autonomously
    published by the generic entity researcher.  When a later lookup returns a
    real page, remove the matching in-session gap so a manually published
    reference converges instead of being re-recorded forever.
    """
    gap_type = _dir_to_gap_type(dirname)
    registered_gap_slugs = []
    for accumulated in _accumulated_gaps:
        if not isinstance(accumulated, str) or not accumulated.startswith(f"{gap_type}:"):
            continue
        registered_gap_slugs.append(accumulated[len(gap_type) + 1:])
    query = _strip_md_suffix(query)
    query = resolve_research_slug(
        query,
        existing_slugs=[
            *registered_gap_slugs,
            *(str(result.get("slug") or "") for result in results),
        ],
    )

    gap_string = f"{gap_type}:{query}"

    is_gap = False
    if not results:
        is_gap = True
    elif all(r.get("stub") for r in results):
        is_gap = True

    if not is_gap:
        # A page can be published after the first lookup in the same worker
        # session.  Clear both the resolved query token and any result-slug
        # spelling that may have been used to identify that page.  Keep this
        # local to the accumulator: durable worker/task state is not mutated by
        # the read boundary.
        resolved_gap_strings = {gap_string}
        for result in results:
            if not isinstance(result, dict):
                continue
            result_slug = _strip_md_suffix(str(result.get("slug") or "").strip())
            if result_slug:
                resolved_gap_strings.add(f"{gap_type}:{result_slug}")
        _accumulated_gaps[:] = [
            accumulated
            for accumulated in _accumulated_gaps
            if accumulated not in resolved_gap_strings
        ]
        return None

    # 1. Accumulate gap for finalize_role_grade backwards compat
    if gap_string in _accumulated_gaps:
        # Alias variants resolve to the same canonical token.  Do not invoke
        # the producer twice merely because the reader saw the same gap in a
        # different spelling during one worker session.
        return gap_string
    _accumulated_gaps.append(gap_string)

    # Research-card creation is deliberately deferred to finalize_role_grade.
    # That boundary has the grading session's explicit OPS-003 binding and is
    # the only path allowed to reserve a research attempt before creating a
    # card.  The reader still records the canonical gap so the finalizer can
    # consume it even when the worker did not pass wiki_gaps explicitly.
    return gap_string


_DIR_TO_GAP_TYPE = {
    "companies": "entity",
    "sectors": "sector",
    "concepts": "concept",
    "skills": "skill",
    "certs": "cert",
    "reference": "reference",
}

# Maps wiki directory name to ENTITY_SCHEMAS key (for research task creation).
_DIR_TO_ENTITY_TYPE = {
    "companies": "company",
    "sectors": "sector",
    "concepts": "concept",
    "skills": "skill",
    "certs": "certification",
}

_HERMES_BIN = os.environ.get("HERMES_BIN") or "hermes"
_WIKI_BOARD = "wiki-jobseek"
_WIKI_RESEARCH_ASSIGNEE = "jobseek-wiki-research"
_WIKI_RESEARCH_SKILL = "jobseek-wiki-entity-research"


def _dir_to_gap_type(dirname: str) -> str:
    """Map wiki directory name to gap type string.

    Supports pipe-delimited subtypes: 'concepts|labor-law' → 'concept:labor-law'.
    This lets the read_wiki_concept tool pass a concept_subtype through
    _record_gap without changing its signature.
    """
    if "|" in dirname:
        base, subtype = dirname.split("|", 1)
        gap_type = _DIR_TO_GAP_TYPE.get(base, base)
        if subtype:
            return f"{gap_type}:{subtype}"
        return gap_type
    return _DIR_TO_GAP_TYPE.get(dirname, dirname)




def _wiki_board_db_path() -> str:
    """Absolute path of the ``wiki-jobseek`` board DB for cross-board spawns.

    ``HERMES_KANBAN_DB`` outranks ``HERMES_KANBAN_BOARD`` in kanban_db's board
    resolution, and the dispatcher injects it (pointing at the worker's OWN
    board) into every worker. A spawn that overrides only the board slug
    therefore still writes to the worker's own board — that is how read-gap
    research cards were stranded on ``jobseek-grading``. The injected pin is
    masked while resolving so ``kanban_db_path(board=...)`` is not
    short-circuited by it; falls back to the canonical path construction when
    ``hermes_cli`` is not importable.
    """
    hermes_home = (os.environ.get("HERMES_HOME") or "").strip()
    fallback = (
        (Path(hermes_home) if hermes_home else _DEFAULT_HERMES_HOME)
        / "kanban" / "boards" / _WIKI_BOARD / "kanban.db"
    )
    try:
        from hermes_cli.kanban_db import kanban_db_path  # noqa: PLC0415
    except Exception:
        return str(fallback)

    saved = os.environ.pop("HERMES_KANBAN_DB", None)
    try:
        return str(kanban_db_path(board=_WIKI_BOARD))
    except Exception:
        return str(fallback)
    finally:
        if saved is not None:
            os.environ["HERMES_KANBAN_DB"] = saved


def _spawn_research_task(entity_type: str, name: str) -> None:
    """Create a research kanban card through the atomic Kanban adapter.

    Called when a wiki gap is detected (missing page or all-stubs). Creates
    a task on the wiki-jobseek board so the research+compile pipeline picks
    it up immediately. Idempotency key prevents duplicates.

    Both ``HERMES_KANBAN_DB`` and ``HERMES_KANBAN_BOARD`` are pinned for
    wiki-jobseek: the dispatcher-injected DB pin (the worker's own board)
    outranks the board slug, so a slug-only override would not move the card.
    """
    if not entity_type:
        return  # no research tasks for reference pages or unknown types

    slug = canonical_research_slug(jobseek_slugify(name))
    try:
        idekey = research_identity(entity_type, slug)
    except ValueError as exc:
        logger.warning("invalid research identity for %s:%s: %s", entity_type, name, exc)
        return
    body_lines = [entity_type, f"name:{name}", "Wiki path: ~/Documents/jobseekwiki"]
    body = "\n".join(body_lines) + "\n"
    title = f"Research: {name}"

    try:
        result = create_research_task_transactional(
            entity_type=entity_type,
            slug=slug,
            name=name,
            body=body,
            board=_WIKI_BOARD,
            assignee=_WIKI_RESEARCH_ASSIGNEE,
            skill=_WIKI_RESEARCH_SKILL,
        )
        if result.get("deduplicated"):
            logger.debug("research task already exists for %s:%s (key=%s)", entity_type, slug, idekey)
        else:
            logger.info("created research task: %s (%s:%s)", title, entity_type, slug)
    except Exception as e:
        logger.warning("research task creation error for %s:%s: %s", entity_type, slug, e)


def get_accumulated_gaps() -> list[str]:
    """Return deduplicated list of gaps recorded during this session.

    Called by finalize_role_grade to auto-inject wiki gaps.
    """
    return sorted(set(_accumulated_gaps))


def clear_accumulated_gaps() -> None:
    """Reset the gap accumulator. Called after finalize_role_grade consumes them."""
    _accumulated_gaps.clear()


def _read_page_content(path: str, max_chars: int = 8000) -> str:
    """Read a bounded body for the sector-list compatibility path.

    Tool responses use :func:`_read_wiki_document_handler`, which returns
    structured range metadata instead of appending a textual marker.
    """
    snapshot = _read_page_snapshot(path)
    if snapshot is None:
        return ""
    return str(snapshot["body"])[:max_chars]


def _mirror_version_metadata(document_id: str) -> list[dict[str, object]]:
    """Return metadata for all exact-path mirrors without merging their bodies."""
    versions: list[dict[str, object]] = []
    for mirror in _index.get_mirrors(document_id):
        versions.append({
            "source_priority": mirror.get("source_priority"),
            "source_root": mirror.get("source_root"),
            "version_hash": mirror.get("content_hash") or mirror.get("version_hash"),
        })
    return versions


def _read_response_payload(
    *,
    base: dict[str, object],
    freshness_fields: dict[str, object],
    page: dict[str, object],
    document_id: str,
    version_hash: str,
    section: dict[str, object],
    section_token: str,
    body: str,
    offset: int,
    end: int,
    total_length: int,
    budget_limited: bool,
    mirror_versions: list[dict[str, object]],
    outline: list[dict[str, str]] | None,
    receipt: dict[str, object],
    replayed: bool,
) -> dict[str, object]:
    """Build one read reply exactly as the handler serializes it.

    The completion decision previews this same payload, so the size it
    measures is the size the worker will actually receive.
    """
    truncated = end < total_length
    response: dict[str, object] = {
        **base,
        **freshness_fields,
        "document_id": document_id,
        "source_id": document_id,
        "title": page.get("title", ""),
        "path": page.get("path"),
        "source_root": page.get("source_root"),
        "source_priority": page.get("source_priority"),
        "version": f"sha256:{version_hash}",
        "source_version": f"sha256:{version_hash}",
        "version_hash": version_hash,
        "content_hash": version_hash,
        "section": section,
        "range": {"start": offset, "end": end},
        "offset": offset,
        "total_length": total_length,
        "truncated": truncated,
        "complete": not truncated,
        "completeness": "complete" if not truncated else "partial",
        "budget_limited": budget_limited,
        "next_cursor": (
            _encode_cursor({
                "document_id": document_id,
                "source_id": document_id,
                "version_hash": version_hash,
                "section": section_token,
                "offset": end,
                "total_length": total_length,
            })
            if truncated else None
        ),
        "read_receipt": receipt,
        "replayed": replayed,
        "mirror_count": len(mirror_versions),
        "mirror_versions": mirror_versions,
        **_partial_continuation(document_id, version_hash, section_token, end, truncated),
        **({"outline": outline} if outline is not None and truncated else {}),
    }
    if not replayed:
        response["content"] = body[offset:end]
    else:
        response["content_available"] = False
    return response


def _read_wiki_document_handler(args: dict, **kw) -> str:
    """Read a selected wiki document/section in a version-bound range.

    Search handlers intentionally return only compact descriptors.  This
    handler is the sole path for source bodies and binds every cursor and
    receipt to the selected document's current content hash.
    """
    policy = _wiki_source_policy()
    base = {"source_policy": policy}
    if policy.get("status") == "undefined":
        return json.dumps({
            **base,
            "error": "canonical_root_priority_undefined",
            "message": "Configure _WIKI_ROOTS in priority order before reading wiki sources.",
        })
    if policy.get("status") == "unavailable":
        return json.dumps({
            **base,
            "error": "wiki_source_unavailable",
        })

    cursor_value = args.get("cursor")
    cursor = None
    if cursor_value not in (None, ""):
        cursor = _decode_cursor(cursor_value)
        if cursor is None:
            return json.dumps({**base, "error": "cursor_invalid", **_cursor_invalid_hint(args)})

    cursor_document_id = cursor.get("document_id") if cursor else None
    requested_document_id = (
        args.get("document_id")
        or args.get("source_id")
        or cursor_document_id
    )
    document_id = str(requested_document_id or "").strip()
    if not document_id:
        return json.dumps({**base, "error": "document_id_required"})
    if cursor and cursor_document_id != document_id:
        return json.dumps({
            **base,
            "error": "cursor_document_mismatch",
            "document_id": document_id,
            "cursor_document_id": cursor_document_id,
        })

    try:
        page = _published_policy_reference_page(document_id)
    except _PublishedPolicySourceError as exc:
        return _published_policy_error_response(exc, document_id=document_id)
    published_policy_page = page is not None
    if page is None:
        page = _index.get_by_document_id(document_id)
    if page is None:
        return json.dumps({
            **base,
            "error": "document_not_found",
            "document_id": document_id,
        })
    snapshot = _read_page_snapshot(page["path"])
    if snapshot is None:
        return json.dumps({
            **base,
            "error": "document_unreadable",
            "document_id": document_id,
        })
    if (published_policy_page
            and snapshot.get("version_hash") != page.get("attested_sha256")):
        exc = _PublishedPolicySourceError(
            "grading_policy_published_source_mismatch",
            f"published policy source {Path(page['path']).name} changed while it was being read",
        )
        return _published_policy_error_response(exc, document_id=document_id)
    freshness_fields = _freshness_response_fields(page, snapshot)
    version_hash = str(snapshot["version_hash"])
    if published_policy_page:
        mirror_versions = [{
            "source_priority": page.get("source_priority"),
            "source_root": page.get("source_root"),
            "version_hash": version_hash,
        }]
    else:
        mirror_versions = _mirror_version_metadata(document_id)

    requested_version = args.get("version_hash") or args.get("content_hash")
    if requested_version not in (None, "") and str(requested_version) != version_hash:
        return json.dumps({
            **base,
            "error": "version_mismatch",
            "document_id": document_id,
            "version_hash": version_hash,
            "requested_version_hash": str(requested_version),
        })
    if cursor and str(cursor.get("version_hash") or "") != version_hash:
        return json.dumps({
            **base,
            "error": "cursor_version_mismatch",
            "document_id": document_id,
            "version_hash": version_hash,
            "cursor_version_hash": cursor.get("version_hash"),
            **_cursor_version_mismatch_hint(
                document_id,
                str(cursor.get("section") or ""),
                version_hash,
            ),
        })

    requested_section = args.get("section")
    cursor_section = cursor.get("section") if cursor else None
    if cursor and requested_section not in (None, "") and _section_key(requested_section) != str(cursor_section or ""):
        return json.dumps({
            **base,
            "error": "cursor_section_mismatch",
            "document_id": document_id,
            "cursor_section": cursor_section,
        })
    if requested_section in (None, ""):
        requested_section = cursor_section

    body = "" if snapshot["stub"] else str(snapshot["body"])
    selected_body, section = _select_section(body, requested_section)
    if selected_body is None or section is None:
        return json.dumps({
            **base,
            "error": "section_not_found",
            "document_id": document_id,
            "section": requested_section,
        })

    section_token = _section_key(section.get("heading")) if section.get("heading") else ""
    total_length = len(selected_body)
    if cursor:
        raw_offset = cursor.get("offset")
    else:
        raw_offset = args.get("offset", 0)
    try:
        offset = int(raw_offset or 0)
    except (TypeError, ValueError):
        return json.dumps({**base, "error": "offset_invalid", "document_id": document_id})
    if offset < 0 or offset > total_length:
        return json.dumps({
            **base,
            "error": "offset_out_of_range",
            "document_id": document_id,
            "offset": offset,
            "total_length": total_length,
        })
    outline = (
        _section_outline_entries(body)
        if cursor is None
        and not requested_section
        and offset == 0
        and total_length > _OUTLINE_THRESHOLD_CHARS
        else None
    )
    outline_bytes = (
        len(json.dumps(outline, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        if outline is not None
        else 0
    )
    requested_limit = args.get("max_chars", args.get("limit"))
    explicit_limit = requested_limit not in (None, "") and not isinstance(requested_limit, bool)
    if requested_section not in (None, ""):
        default_limit = _MAX_READ_CHARS
    elif cursor is None and not explicit_limit:
        # Whole-document default: a document up to _WHOLE_DOC_MAX_CHARS is
        # served from the requested offset to its end in one call; a longer
        # document is served in _PAGE_CHARS_LARGE pages.
        default_limit = (
            max(0, total_length - offset)
            if total_length <= _WHOLE_DOC_MAX_CHARS
            else _PAGE_CHARS_LARGE
        )
    else:
        default_limit = _DEFAULT_READ_CHARS
    max_chars = _normalise_limit(
        requested_limit,
        default_limit,
        _MAX_EXPLICIT_READ_CHARS,
    )
    requested_end = min(total_length, offset + max_chars)
    if 0 < total_length - requested_end <= _TAIL_ABSORB_CHARS:
        requested_end = total_length
    covering_receipt = _find_covering_read_receipt(
        document_id,
        version_hash,
        offset,
        requested_end,
        section_token,
    )
    if covering_receipt is not None:
        receipt_range = covering_receipt.get("range")
        if isinstance(receipt_range, dict):
            replay_start = int(receipt_range["start"])
            replay_end = int(receipt_range["end"])
            replay_truncated = replay_end < total_length
            replay_next_cursor = (
                _encode_cursor({
                    "document_id": document_id,
                    "source_id": document_id,
                    "version_hash": version_hash,
                    "section": section_token,
                    "offset": replay_end,
                    "total_length": total_length,
                })
                if replay_truncated else None
            )
            response: dict[str, object] = {
                **base,
                **freshness_fields,
                "document_id": document_id,
                "source_id": document_id,
                "title": page.get("title", ""),
                "path": page.get("path"),
                "source_root": page.get("source_root"),
                "source_priority": page.get("source_priority"),
                "version": f"sha256:{version_hash}",
                "source_version": f"sha256:{version_hash}",
                "version_hash": version_hash,
                "content_hash": version_hash,
                "section": section,
                "range": {"start": replay_start, "end": replay_end},
                "offset": replay_start,
                "total_length": total_length,
                "truncated": replay_truncated,
                "complete": not replay_truncated,
                "completeness": "complete" if not replay_truncated else "partial",
                "budget_limited": bool(covering_receipt.get("budget_limited")),
                "next_cursor": replay_next_cursor,
                "read_receipt": covering_receipt,
                "replayed": True,
                "content_available": False,
                "mirror_count": len(mirror_versions),
                "mirror_versions": mirror_versions,
                **_partial_continuation(
                    document_id,
                    version_hash,
                    section_token,
                    replay_end,
                    replay_truncated,
                ),
                **({"outline": outline} if outline is not None and replay_truncated else {}),
            }
            _record_context_read(
                document_id,
                version_hash,
                section_token,
                replay_start,
                replay_end,
                total_length,
                replay_next_cursor,
                bool(covering_receipt.get("budget_limited")),
            )
            return json.dumps(response, ensure_ascii=False, default=str)
    # Leave room for the structured receipt, cursor, unchecked-section list,
    # and the worker's response/future-call reserve.  The same reader still
    # owns the exact range and version contract; this only bounds its output.
    content_budget = max(
        0,
        _context_response_budget_remaining() - 4096 - outline_bytes,
    )
    requested_content = selected_body[offset:requested_end]
    bounded_content = _fit_prefix_to_bytes(requested_content, content_budget)
    end = offset + len(bounded_content)
    budget_limited = end < requested_end
    if end < total_length and _grading_first_page_eligible(
        explicit_limit=explicit_limit,
        cursor=cursor,
        section_token=section_token,
        offset=offset,
        total_length=total_length,
    ):
        # Decide on the actual serialized reply, not a size estimate: preview
        # the decorated complete response (escaped text, receipt, unchecked
        # list, budget receipt) without registering a receipt or charging the
        # budget, and commit the whole page only when it truly fits.
        preview_replayed = _read_receipt_registered(
            document_id, version_hash, offset, total_length, section_token
        )
        preview_payload = _read_response_payload(
            base=base,
            freshness_fields=freshness_fields,
            page=page,
            document_id=document_id,
            version_hash=version_hash,
            section=section,
            section_token=section_token,
            body=selected_body,
            offset=offset,
            end=total_length,
            total_length=total_length,
            budget_limited=False,
            mirror_versions=mirror_versions,
            outline=outline,
            receipt=_preview_read_receipt(
                document_id,
                version_hash,
                offset,
                total_length,
                section_token,
                truncated=False,
                total_length=total_length,
                budget_limited=False,
                freshness=freshness_fields,
            ),
            replayed=preview_replayed,
        )
        preview_bytes = _decorated_reply_bytes(
            preview_payload,
            document_id=document_id,
            version_hash=version_hash,
            section_token=section_token,
            start=offset,
            end=total_length,
            total_length=total_length,
            next_cursor=None,
            budget_limited=False,
        )
        if preview_bytes <= (
            _context_response_budget_remaining() - _GRADE_COMPLETE_HEADROOM_BYTES
        ):
            end = total_length
            budget_limited = False
    if end == offset and requested_end > offset:
        # The response envelope itself still has to cross the tool boundary,
        # but no source characters were delivered.  Return a version-bound
        # cursor at the unchanged offset instead of a dead-end error: a fresh
        # worker context can resume the unread range.  Do not mint a receipt
        # for an empty range; receipts attest only content actually delivered.
        resume_cursor = _encode_cursor({
            "document_id": document_id,
            "source_id": document_id,
            "version_hash": version_hash,
            "section": section_token,
            "offset": offset,
            "total_length": total_length,
        })
        _record_context_read(
            document_id,
            version_hash,
            section_token,
            offset,
            end,
            total_length,
            resume_cursor,
            True,
        )
        return json.dumps({
            **base,
            **freshness_fields,
            "error": "context_budget_exhausted",
            "document_id": document_id,
            "source_id": document_id,
            "version_hash": version_hash,
            "section": section,
            "range": {"start": offset, "end": end},
            "total_length": total_length,
            "truncated": True,
            "complete": False,
            "completeness": "budget_exhausted",
            "budget_limited": True,
            "next_cursor": resume_cursor,
            **_partial_continuation(document_id, version_hash, section_token, end, True),
            "content_available": False,
            "resume": {
                "required": True,
                "new_context_session": True,
                "reason": "context_budget_exhausted",
            },
        }, ensure_ascii=False, default=str)
    truncated = end < total_length
    receipt_key = (document_id, version_hash, offset, end, section_token)
    with _READ_RECEIPTS_LOCK:
        replayed = receipt_key in _READ_RECEIPTS
    receipt = _read_receipt(
        document_id,
        version_hash,
        offset,
        end,
        section_token,
        truncated=truncated,
        total_length=total_length,
        budget_limited=budget_limited,
        freshness=freshness_fields,
    )
    response = _read_response_payload(
        base=base,
        freshness_fields=freshness_fields,
        page=page,
        document_id=document_id,
        version_hash=version_hash,
        section=section,
        section_token=section_token,
        body=selected_body,
        offset=offset,
        end=end,
        total_length=total_length,
        budget_limited=budget_limited,
        mirror_versions=mirror_versions,
        outline=outline,
        receipt=receipt,
        replayed=replayed,
    )
    next_cursor = response["next_cursor"]
    _record_context_read(
        document_id,
        version_hash,
        section_token,
        offset,
        end,
        total_length,
        next_cursor if isinstance(next_cursor, str) else None,
        budget_limited,
    )
    return json.dumps(response, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
# Common tool properties
# ---------------------------------------------------------------------------

_QUERY_PROP = {
    "type": "string",
    "description": (
        "Search term — a skill name, company name, sector, concept, etc. "
        "Fuzzy-matched against wiki page filenames and titles. Search returns "
        "metadata and a short excerpt; use read_wiki_document for the source body. "
        "Examples: 'docker', 'acme-corp', 'logistics', 'vca', 'ploegendienst'"
    ),
}

_LIMIT_PROP = {
    "type": "integer",
    "description": "Max results to return (default 5, max 15).",
}


# ---------------------------------------------------------------------------
# Shared handler
# ---------------------------------------------------------------------------

def _make_handler(dirname: str, extra_filter=None):
    """Create a search-only handler for one wiki directory."""
    def handler(args: dict, **kw) -> str:
        query = str(args.get("query") or "").strip()
        if not query:
            return json.dumps({"error": "query is required"})
        # Queries copied from paths (e.g. "belastingdienst.md") must resolve
        # like their bare names; this also keeps ".md" out of gap tokens.
        query = _strip_md_suffix(query)
        limit = _normalise_limit(args.get("limit"), 5, 15)
        policy = _wiki_source_policy()
        if policy.get("status") == "undefined":
            return json.dumps({
                "query": query,
                "dir": dirname,
                "found": 0,
                "results": [],
                "source_policy": policy,
                "error": "canonical_root_priority_undefined",
            })
        if policy.get("status") == "unavailable":
            return json.dumps({
                "query": query,
                "dir": dirname,
                "found": 0,
                "results": [],
                "source_policy": policy,
                "error": "wiki_source_unavailable",
            })

        # Smuggle concept_subtype through dirname so _record_gap can
        # produce a 3-part gap string (e.g. 'concept:labor-law:ploegendienst')
        # without changing _record_gap's signature.
        subtype = str(args.get("concept_subtype") or "").strip()
        record_dir = f"{dirname}|{subtype}" if subtype else dirname

        try:
            results = _search(dirname, query, limit, extra_filter)
        except _PublishedPolicySourceError as exc:
            return _published_policy_error_response(exc, query=query, dirname=dirname)

        # Auto-record gaps: zero results or all-stubs → gap.  A missing source
        # is handled above and must not create a false research gap.
        recorded_gap = _record_gap(record_dir, query, results)


        if not results:
            response = {
                "query": query,
                "dir": dirname,
                "found": 0,
                "results": [],
                "source_policy": policy,
                "hint": (
                    f"Reference gap '{recorded_gap}' is queued for human review; "
                    "no rule publication is automatic."
                    if dirname == "reference" and recorded_gap
                    else (
                        f"No pages found in wiki/{dirname}/ matching '{query}'. "
                        f"Gap recorded automatically."
                    )
                ),
            }
            if recorded_gap and dirname == "reference":
                response.update({
                    "gap": recorded_gap,
                    "status": "needs_human_review",
                    "operator_action": "review_reference_gap",
                })
            return json.dumps(response, ensure_ascii=False, default=str)

        stub_count = sum(1 for r in results if r.get("stub"))
        real_count = len(results) - stub_count

        response = {
            "query": query,
            "dir": dirname,
            "found": len(results),
            "real_count": real_count,
            "stub_count": stub_count,
            "source_policy": policy,
            "results": results,
        }

        if stub_count > 0 and real_count == 0:
            response["hint"] = (
                f"Reference gap '{recorded_gap}' is queued for human review; "
                "no rule publication is automatic."
                if dirname == "reference" and recorded_gap
                else (
                    f"All {stub_count} results are research stubs awaiting enrichment. "
                    f"No real wiki content exists for '{query}' yet. "
                    f"Gap recorded automatically."
                )
            )
            if recorded_gap and dirname == "reference":
                response.update({
                    "gap": recorded_gap,
                    "status": "needs_human_review",
                    "operator_action": "review_reference_gap",
                })

        return json.dumps(response, ensure_ascii=False, default=str)
    return handler


# ---------------------------------------------------------------------------
# list_sectors tool — dynamic sector discovery from wiki filesystem
# ---------------------------------------------------------------------------

def _list_sectors_handler(args: dict, **kw) -> str:
    """List all sectors in the wiki, grouped by canonical (Tier 1) vs sub-sector (Tier 2)."""
    policy = _wiki_source_policy()
    if policy.get("status") != "configured":
        return json.dumps({
            "source_policy": policy,
            "error": (
                "canonical_root_priority_undefined"
                if policy.get("status") == "undefined"
                else "wiki_source_unavailable"
            ),
        })
    include_stubs = bool(args.get("include_stubs", False))

    sectors = _index.get_pages("sectors")
    companies = _index.get_pages("companies")

    # Build company count per sector directory
    company_counts: dict[str, int] = {}
    for page in companies:
        subdir = page.get("subdir", "")
        if subdir:
            company_counts[subdir] = company_counts.get(subdir, 0) + 1

    canonical = []
    sub_sectors = []

    for page in sectors:
        stem = page["stem"]
        path = page["path"]
        title = page["title"] or stem

        # Read frontmatter to check parent_sector
        parent = ""
        try:
            with open(path, encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()
            # Frontmatter is between first --- and second ---
            if lines and lines[0].strip() == "---":
                for line in lines[1:50]:  # scan first 50 lines
                    line_s = line.strip()
                    if line_s == "---":
                        break  # end of frontmatter
                    if line_s.startswith("parent_sector:"):
                        parent = line_s.split(":", 1)[1].strip().strip('"').strip("'")
                        break
        except Exception:
            pass

        snapshot = _read_page_snapshot(path)
        is_stub = bool(snapshot and snapshot.get("stub"))

        entry = {
            "slug": stem,
            "title": title,
            "parent_sector": parent,
            "stub": is_stub,
            "company_count": company_counts.get(stem, 0),
        }

        if not include_stubs and is_stub:
            continue

        if parent:
            sub_sectors.append(entry)
        else:
            canonical.append(entry)

    # Build hierarchy: canonical -> [sub_sectors]
    hierarchy = {}
    for c in canonical:
        hierarchy[c["slug"]] = {"title": c["title"], "stub": c["stub"], "company_count": c["company_count"], "sub_sectors": []}

    for s in sub_sectors:
        parent = s["parent_sector"]
        if parent in hierarchy:
            hierarchy[parent]["sub_sectors"].append({
                "slug": s["slug"], "title": s["title"], "stub": s["stub"],
            })
        else:
            if "_orphans" not in hierarchy:
                hierarchy["_orphans"] = {"title": "Orphan sub-sectors", "sub_sectors": []}
            hierarchy["_orphans"]["sub_sectors"].append({
                "slug": s["slug"], "title": s["title"], "stub": s["stub"],
            })

    return json.dumps({
        "source_policy": policy,
        "total_sectors": len(sectors),
        "canonical_count": len(canonical),
        "sub_sector_count": len(sub_sectors),
        "hierarchy": hierarchy,
    }, ensure_ascii=False, default=str)


_LIST_SECTORS_TOOL = {
    "name": "list_sectors",
    "toolset": "wiki",
    "description": (
        "List all available sectors in the wiki, organized as a two-tier hierarchy: "
        "canonical (Tier 1) sectors and their sub-sectors (Tier 2). "
        "Returns sector slugs, titles, stub status, and company counts per sector. "
        "Use this to discover what sectors exist before assigning a company to one.\n\n"
        "The sector directory structure on disk is the source of truth for the taxonomy."
    ),
    "schema": {
        "name": "list_sectors",
        "description": "List all wiki sectors as a two-tier hierarchy. Returns canonical sectors with their sub-sectors, stub status, and company counts.",
        "parameters": {
            "type": "object",
            "properties": {
                "include_stubs": {
                    "type": "boolean",
                    "description": "Include stub sectors (not yet researched). Default false — only returns sectors with real content.",
                },
            },
        },
    },
    "handler": _list_sectors_handler,
}


_READ_WIKI_DOCUMENT_TOOL = {
    "name": "read_wiki_document",
    "toolset": "wiki",
    "description": (
        "Read the selected wiki document returned by a read_wiki_* search. "
        "Use document_id and the version_hash from search results. A document "
        "of up to 24,000 body characters is returned whole in one call when no "
        "section, cursor or max_chars is given (complete=true). In verified "
        "jobseek-worker grading an explicit max_chars on the first page of an "
        "unsectioned document is a preferred page size, so an affordable "
        "document of up to 24,000 characters is still completed in one call. "
        "Longer documents "
        "come in 12,000-character pages: a response with complete=false carries "
        "next_offset and continue_with; send continue_with's fields as the next "
        "read's arguments. With section= and no explicit max_chars, the read covers "
        "up to 12,000 characters of that section; the outline attached to partial "
        "first pages lists the section slugs. The mandatory reference/role-grade-v2.md "
        "contract must be read to complete=true. Repeated reads of the same version "
        "and range return the read receipt without the body."
    ),
    "schema": {
        "name": "read_wiki_document",
        "description": (
            "Read one selected wiki document or section in a bounded, "
            "content-hash-bound range. A document of up to 24,000 body characters "
            "is returned whole when no section, cursor or max_chars is given; longer "
            "documents return 12,000-character pages. A partial response "
            "(complete=false) carries next_offset and continue_with "
            "({document_id, version_hash, offset, and section for section reads}); "
            "pass those values as the next read's arguments. An outline of ATX "
            "heading slugs is attached to partial first pages; use one of those "
            "slugs as section=. Explicit max_chars is honoured up to 24,000; in "
            "verified jobseek-worker grading an explicit count on an unsectioned "
            "first page is a preferred page size and an affordable document is "
            "completed in one call. Search "
            "tools return document_id and version_hash; cursors cannot cross a "
            "changed version."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "document_id": {
                    "type": "string",
                    "description": "Stable document_id from a read_wiki_* search result.",
                },
                "source_id": {
                    "type": "string",
                    "description": "Alias for document_id in the shared source-reading contract.",
                },
                "section": {
                    "type": "string",
                    "description": "Optional existing ATX heading/section slug; large-page reads return available slugs in outline.",
                },
                "cursor": {
                    "type": "string",
                    "description": "Opaque next_cursor returned by an earlier read; bound to its version.",
                },
                "version_hash": {
                    "type": "string",
                    "description": "Expected immutable content hash from search; mismatches fail closed.",
                },
                "max_chars": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": _MAX_EXPLICIT_READ_CHARS,
                    "description": (
                        "Maximum body characters for this range. Default: a whole "
                        f"document of up to {_WHOLE_DOC_MAX_CHARS} characters is returned "
                        f"whole, a longer one in {_PAGE_CHARS_LARGE}-character pages; "
                        f"{_MAX_READ_CHARS} for section reads. Ceiling {_MAX_EXPLICIT_READ_CHARS}. "
                        "In verified jobseek-worker grading an explicit count on the "
                        "first page of an unsectioned document is a preferred page "
                        "size: the document is completed when its whole reply fits "
                        f"the remaining context with {_GRADE_COMPLETE_HEADROOM_BYTES} bytes "
                        "of headroom."
                    ),
                },
                "offset": {
                    "type": "integer",
                    "minimum": 0,
                    "description": (
                        "Character offset for the first range. To continue a partial "
                        "response, pass its next_offset (or its continue_with fields) "
                        "as the arguments of the next read."
                    ),
                },
            },
            "anyOf": [
                {"required": ["document_id"]},
                {"required": ["source_id"]},
                {"required": ["cursor"]},
            ],
        },
    },
    "handler": _read_wiki_document_handler,
}


# ---------------------------------------------------------------------------
# Tool definitions
# ---------------------------------------------------------------------------

_WIKI_TOOLS = [
    _READ_WIKI_DOCUMENT_TOOL,
    {
        "name": "read_wiki_skill",
        "toolset": "wiki",
        "description": (
            "Look up a technology, tool, platform, or framework in the wiki skills database. "
            "Returns matching skill pages with ramp-up timelines, career relevance, "
            "and skill connections. Use when evaluating a JD's tech stack requirements.\n\n"
            "Examples: 'docker', 'kubernetes', 'react', 'python', 'terraform', 'sql'"
        ),
        "schema": {
            "name": "read_wiki_skill",
            "description": "Look up a technology/tool/platform in the wiki skills database. Returns matching skill pages with ramp-up timelines and career relevance.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("skills"),
    },
    {
        "name": "read_wiki_company",
        "toolset": "wiki",
        "description": (
            "Look up a company, organization, or employer in the wiki. "
            "Returns company pages with NL presence, sector, CAO info, "
            "employee count, and career details.\n\n"
            "Examples: 'acme-corp', 'example-org', 'example-retailer', 'example.com', 'example-bank', 'example-municipality'"
        ),
        "schema": {
            "name": "read_wiki_company",
            "description": "Look up a company/organization/employer in the wiki. Returns company pages with NL presence, sector, CAO info, and career details.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("companies"),
    },
    {
        "name": "read_wiki_sector",
        "toolset": "wiki",
        "description": (
            "Look up an industry sector in the wiki. Returns sector pages with "
            "labor market data, salary trends, English-viability, and top employers.\n\n"
            "Examples: 'logistics', 'it', 'healthcare', 'construction', 'retail', 'manufacturing'"
        ),
        "schema": {
            "name": "read_wiki_sector",
            "description": "Look up an industry sector in the wiki. Returns sector pages with labor market data, salary trends, and English-viability.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("sectors"),
    },
    {
        "name": "read_wiki_cert",
        "toolset": "wiki",
        "description": (
            "Look up a certification, license, or credential in the wiki. "
            "Returns cert pages with requirements, exam details, cost, "
            "and career relevance.\n\n"
            "Examples: 'vca', 'skj', 'aws', 'cisco', 'rijbewijs-ce', 'capm'"
        ),
        "schema": {
            "name": "read_wiki_cert",
            "description": "Look up a certification/license/credential in the wiki. Returns cert pages with requirements, exam details, and career relevance.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("certs"),
    },
    {
        "name": "read_wiki_concept",
        "toolset": "wiki",
        "description": (
            "Look up a methodology, framework, labor law, or general concept in the wiki. "
            "Returns concept pages with explanations, legal context, "
            "and career relevance.\n\n"
            "Examples: 'ploegendienst', 'arbeidstijdenwet', 'zzp', '30%-ruling'"
        ),
        "schema": {
            "name": "read_wiki_concept",
            "description": "Look up a methodology/framework/law/concept in the wiki. If you know the concept type, pass concept_subtype to help the research worker pick the right sources.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                    "concept_subtype": {
                        "type": "string",
                        "enum": [
                            "labor-law", "cao", "government-reg", "labor-market",
                            "methodology", "standard", "social-security",
                            "benefit", "skill-meta", "unknown",
                        ],
                        "description": (
                            "What kind of concept is this? Helps the research worker "
                            "pick the right sources. Examples: labor-law for arbeidstijdenwet, "
                            "methodology for scrum, standard for iso-9001, "
                            "social-security for pensioen. "
                            "Pass this whenever you can determine the type from context."
                        ),
                    },
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("concepts"),
    },
    {
        "name": "read_wiki_cao",
        "toolset": "wiki",
        "description": (
            "Look up a collective labor agreement (CAO) in the wiki. "
            "Returns CAO pages with salary scales, leave, pension, "
            "and sector-specific employment terms.\n\n"
            "Examples: 'cao-metaal', 'cao-horeca', 'cao-itz', 'cao-vggz', 'cao-schilders'"
        ),
        "schema": {
            "name": "read_wiki_cao",
            "description": "Look up a collective labor agreement (CAO) in the wiki. Returns CAO pages with salary scales, leave, and pension info.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("concepts"),
    },
    {
        "name": "read_wiki_reference",
        "toolset": "wiki",
        "description": (
            "Search grading rules, language gates, or other reference material in the wiki. "
            "Returns a compact result; use read_wiki_document for the full source.\n\n"
            "Examples: 'horeca-cao', 'tp-status', 'south-holland'"
        ),
        "schema": {
            "name": "read_wiki_reference",
            "description": "Search grading rules or reference material from the wiki. Use read_wiki_document for the selected page body.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": _QUERY_PROP,
                    "limit": _LIMIT_PROP,
                },
                "required": ["query"],
            },
        },
        "handler": _make_handler("reference"),
    },
    _LIST_SECTORS_TOOL,
]


# ---------------------------------------------------------------------------
# Registration entry point
# ---------------------------------------------------------------------------

def register_wiki_tools(ctx) -> None:
    """Register all read_wiki_* tools with the plugin context.

    Called from the main plugin's register(ctx) function.
    """
    _STUB_NOTE = (
        "\n\nStub pages (research tasks in flight) are flagged with "
        "\"stub\": true and \"awaiting_research\": true with empty content. "
        "Do not cite stubs as evidence — record them as wiki gaps instead."
    )
    _SEARCH_NOTE = (
        "\n\nThis is a search operation: results contain document_id, a short excerpt, "
        "version_hash, match_score, and a read handle. Use read_wiki_document "
        "with that handle to retrieve bounded source ranges."
    )
    for tool in _WIKI_TOOLS:
        schema = dict(tool["schema"])
        schema["description"] = schema.get("description", "") + _STUB_NOTE
        if tool["name"] != "read_wiki_document" and tool["name"] != "list_sectors":
            schema["description"] += _SEARCH_NOTE
        ctx.register_tool(
            name=tool["name"],
            toolset=tool["toolset"],
            schema=schema,
            handler=_wrap_context_handler(tool["name"], tool["handler"]),
        )
    logger.info(f"Registered {len(_WIKI_TOOLS)} wiki tools")

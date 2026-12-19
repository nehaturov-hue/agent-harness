"""Standalone fallbacks for the private pipeline-tools research helpers.

The public copy of wiki-tools must run without the private pipeline-tools
package.  These implementations keep the same signatures and the same
external contract for slug lookup; research-task creation has no board
adapter here, so it is a no-op that reports
``research_task_creation_disabled`` instead of touching a Kanban board.
"""

from __future__ import annotations

import re
from typing import Sequence

_RESEARCH_DIRECTORIES = {
    "company": "companies",
    "sector": "sectors",
    "concept": "concepts",
    "skill": "skills",
    "certification": "certs",
    "reference": "reference",
}
_RESEARCH_TYPE_ALIASES = {
    "company": "company",
    "entity": "company",
    "sector": "sector",
    "concept": "concept",
    "skill": "skill",
    "certification": "certification",
    "cert": "certification",
    "reference": "reference",
}
_RESEARCH_SLUG = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_RESEARCH_STUB_MARKER = "Stub created by"


def canonical_research_slug(value: str) -> str:
    """Normalise a producer/query name: case, underscores, spaces, ``.md``."""
    text = str(value or "").strip().casefold()
    while text.endswith(".md"):
        text = text[:-3].strip()
    text = re.sub(r"[_\s]+", "-", text)
    return re.sub(r"-+", "-", text).strip("-")


def resolve_research_slug(value: str, *, existing_slugs: Sequence[str] = ()) -> str:
    """Resolve a singular/plural spelling only when the twin is registered."""
    canonical = canonical_research_slug(value)
    if not canonical:
        return ""
    registered = {
        canonical_research_slug(slug) for slug in existing_slugs
        if canonical_research_slug(slug)
    }
    if canonical in registered:
        return canonical
    if canonical.endswith("s") and canonical[:-1] in registered:
        return canonical[:-1]
    if canonical + "s" in registered:
        return canonical + "s"
    return canonical


def is_research_stub(body: object, sources: object = None) -> bool:
    """A page that still carries the research-in-flight marker is a stub."""
    del sources
    return _RESEARCH_STUB_MARKER in str(body or "")


def research_identity(entity_type: str, slug: str) -> str:
    """Stable research-card idempotency key for one validated entity."""
    normalized_type = str(entity_type or "").strip().lower()
    canonical_type = _RESEARCH_TYPE_ALIASES.get(normalized_type)
    if canonical_type is None:
        raise ValueError(f"unsupported research entity_type: {entity_type!r}")
    canonical_slug = str(slug or "").strip()
    if not _RESEARCH_SLUG.fullmatch(canonical_slug):
        raise ValueError(f"invalid research slug: {slug!r}")
    return f"research:jobseekwiki:{_RESEARCH_DIRECTORIES[canonical_type]}/{canonical_slug}.md"


def research_identity_aliases(
    entity_type: str,
    slug: str,
    *,
    legacy_relative_path: str | None = None,
) -> tuple[str, ...]:
    """Stable identity first, then the registered legacy spellings."""
    canonical = research_identity(entity_type, slug)
    canonical_type = _RESEARCH_TYPE_ALIASES[str(entity_type or "").strip().lower()]
    aliases = [canonical, f"research-{canonical_type}-{str(slug).strip()}"]
    if legacy_relative_path is not None:
        relative = str(legacy_relative_path).strip().replace("\\", "/")
        directory = _RESEARCH_DIRECTORIES[canonical_type]
        if (
            relative.startswith(f"{directory}/")
            and relative.endswith(".md")
            and relative.rsplit("/", 1)[-1][:-3] == str(slug).strip()
            and all(part not in {"", ".", ".."} for part in relative.split("/"))
        ):
            aliases.append(f"research:jobseekwiki:{relative}")
    return tuple(dict.fromkeys(aliases))


def create_research_task_transactional(**kwargs) -> dict:
    """No-op board seam: research-task creation is disabled in this copy."""
    return {
        "ok": False,
        "code": "research_task_creation_disabled",
        "message": (
            "Research-task creation needs the private board adapter and is "
            "disabled in this standalone copy."
        ),
        "entity_type": kwargs.get("entity_type"),
        "slug": kwargs.get("slug"),
        "created": False,
        "deduplicated": False,
    }

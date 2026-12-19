"""wiki_slug.py — canonical slug module for the new jobseek wiki.

ONE module, TWO functions:
    make_slug(name)              — name → filesystem-safe slug (write side)
    resolve_sources(slug, root)  — slug → list of source files on disk (read side)

This is the SINGLE SOURCE OF TRUTH for slug creation and resolution.
All wiki tools (research, compile, get-entity) import from here.

Rules:
    - Dots become hyphens: "acme.com" → "acme-com" (not "acmecom")
    - Spaces become hyphens: "Acme Group" → "acme-group"
    - Apostrophes are stripped: "O'Brien's" → "obriens"
    - Ampersands become "and": "A&B" → "a-and-b"
    - Parentheticals are stripped: "Foo (Bar)" → "foo"
    - Accents are KEPT: "Acme" stays "acme" (no accent, but Café → café)
    - Slashes are KEPT in slug keys but replaced with "-" in filesystem paths
    - Special chars [&+!@#$%^*=<>{[]}"\\|;:,~`] are stripped
    - Consecutive hyphens are collapsed; leading/trailing hyphens stripped
"""

from __future__ import annotations

import os
import re
import unicodedata

# ---------------------------------------------------------------------------
# Create side: make_slug
# ---------------------------------------------------------------------------

# Matches parenthetical content including surrounding whitespace.
_PAREN_RE = re.compile(r"\s*\([^)]*\)\s*")

# Characters to strip entirely (after dot/ampersand handling).
_SPECIAL_RE = re.compile(r'[&+!@#$%^*=<>{\[\]}"\\|;:,~`]')


def make_slug(name: str) -> str:
    """Convert an entity name to a canonical filesystem-safe slug.

    This is the ONLY function that should be called to create slugs.
    All wiki tools must use this — no local slugify implementations.

    Examples:
        "acme.com"          → "acme-com"
        "Acme Group"        → "acme-group"
        "AZ-104"            → "az-104"
        "ITIL 4 Foundation" → "itil-4-foundation"
        "Example.com"       → "example-com"
        "CIPP/E"            → "cipp/e"  (slash kept for DB keys)
        "O'Brien's"       → "obriens"
        "Example Holdings"  → "example-holdings"
        "(Healthcare)"      → ""
    """
    # 1. Strip parenthetical content
    s = _PAREN_RE.sub("", name)

    # 2. Lowercase
    s = s.lower()

    # 3. Dot handling: manual scan (Python re doesn't support variable-length lookbehinds).
    #    Dots preceded by 2+ word chars become hyphens (domain-like: acme.com → acme-com).
    #    Dots preceded by 1 word char are stripped (abbreviations: n.v. → nv).
    #    This matches the legacy convention: "Acme Holding N.V." → "acme-holding-nv",
    #    "acme.com" → "acme-com".
    chars = list(s)
    for i, ch in enumerate(chars):
        if ch == ".":
            j = i - 1
            pre_len = 0
            while j >= 0 and chars[j].isalnum():
                pre_len += 1
                j -= 1
            has_after = (i + 1 < len(chars) and chars[i + 1].isalnum())
            if pre_len >= 2 and has_after:
                chars[i] = "-"  # domain-like: word.word → word-word
            else:
                chars[i] = ""   # abbreviation: strip
    s = "".join(chars)

    # 4. Common separators → hyphens
    s = s.replace(" ", "-")
    s = s.replace("'", "")
    s = s.replace("+", "-")  # C++ → c--

    # 5. Ampersand → "and" (before special-char strip removes &)
    s = s.replace("&", "and")

    # 6. Strip remaining special characters
    s = _SPECIAL_RE.sub("", s)

    # 7. Collapse consecutive hyphens
    while "--" in s:
        s = s.replace("--", "-")

    # 8. Strip leading/trailing hyphens
    return s.strip("-")


# Backward-compatible alias — all existing code calls jobseek_slugify()
jobseek_slugify = make_slug


def path_safe_slug(slug: str) -> str:
    """Sanitize a slug for filesystem use: replace '/' with '-' and enforce ASCII.

    make_slug keeps slashes (e.g. "CIPP/E" → "cipp/e") because slugs are
    used as database keys. But when a slug becomes part of a file path,
    '/' is a directory separator. Call this on any slug used in os.path.join()
    or f-string path construction.

    Non-ASCII characters (Chinese, accented, emoji, ®) are stripped via
    NFKD decomposition + ASCII encode. This prevents filenames like
    'café-示例.md' or 'acme®-example-🦜.md'.
    """
    slug = slug.replace("/", "-")
    # NFKD decomposition: é → e + combining accent
    slug = unicodedata.normalize("NFKD", slug)
    # Encode to ASCII, dropping undecodable bytes (accent combining marks, CJK, emoji)
    slug = slug.encode("ascii", "ignore").decode("ascii")
    # Strip leftover special chars that aren't alphanumeric or hyphen
    slug = re.sub(r'[^a-z0-9\-]', '', slug)
    # Collapse consecutive hyphens and strip edges
    slug = re.sub(r'-{2,}', '-', slug).strip('-')
    return slug


# ---------------------------------------------------------------------------
# Read side: resolve_sources
# ---------------------------------------------------------------------------


def _resolve_declared_paths(wiki_root: str, declared_paths: list[str] | None) -> list[str]:
    """Resolve only the exact paths supplied by a page receipt.

    A slug is not an identity boundary: ``abu`` must never acquire
    ``abu-cao-example.md`` merely because a filename shares a prefix.  The
    optional list keeps this helper useful to callers while making an omitted
    declaration fail closed instead of scanning the raw store.
    """
    if not isinstance(declared_paths, list):
        return []
    root = os.path.realpath(os.path.abspath(os.path.expanduser(wiki_root)))
    raw_dir = os.path.realpath(os.path.join(root, "raw", "articles"))
    found: list[str] = []
    seen: set[str] = set()
    for value in declared_paths:
        if not isinstance(value, str) or not value or "\\" in value or "\x00" in value:
            continue
        candidate = value if os.path.isabs(value) else os.path.join(root, value)
        absolute = os.path.abspath(os.path.normpath(candidate))
        real = os.path.realpath(absolute)
        try:
            if os.path.commonpath((raw_dir, real)) != raw_dir:
                continue
        except ValueError:
            continue
        if not os.path.isfile(absolute):
            continue
        relative = os.path.relpath(absolute, root).replace(os.sep, "/")
        if relative in seen or not relative.startswith("raw/articles/"):
            continue
        seen.add(relative)
        found.append(relative)
    return sorted(found)


def resolve_sources(
    wiki_root: str,
    slug: str,
    declared_paths: list[str] | None = None,
) -> list[str]:
    """Resolve a page's exact source paths; never infer provenance by slug.

    ``slug`` remains in the signature for compatibility with older callers,
    but it is deliberately not used as a filesystem prefix.  Callers must pass
    the page's declared receipt paths.
    """
    del slug
    return _resolve_declared_paths(wiki_root, declared_paths)


def resolve_sources_detailed(
    wiki_root: str,
    slug: str,
    declared_paths: list[str] | None = None,
) -> dict:
    """Return metadata for exact declared paths, without slug-prefix scans."""
    del slug
    found = []
    for path in _resolve_declared_paths(wiki_root, declared_paths):
        absolute = os.path.join(wiki_root, path)
        found.append({"path": path, "size": os.path.getsize(absolute), "source": "declared"})
    return {"found": found, "total": len(found)}

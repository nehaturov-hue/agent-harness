"""wiki-tools plugin — wiki lookup tools for jobseek grading workers.

Provides 9 wiki tools that let workers look up wiki pages by topic or read a
selected document
instead of navigating indexes manually. Extracted from pipeline-tools to
keep pipeline-tools focused on DB operations.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)


def register(ctx) -> None:
    """Register all wiki tools with the plugin context."""
    import sys as _sys, os as _os
    _plugin_dir = _os.path.dirname(_os.path.abspath(__file__))
    if _plugin_dir not in _sys.path:
        _sys.path.insert(0, _plugin_dir)
    from wiki_tools import register_wiki_tools
    register_wiki_tools(ctx)
    logger.info("wiki-tools plugin: registered wiki search and versioned document tools")

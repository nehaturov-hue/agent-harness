"""Accessibility and content checks for diagrams/agent-loop.svg.

The diagram is hand-written SVG: real text (no image, no foreignObject), one
style block for the palette, labelled through title/desc, and every text/background
pair at WCAG AA contrast (4.5:1) or better.
"""

from __future__ import annotations

import re
from pathlib import Path

import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
SVG_PATH = ROOT / "diagrams" / "agent-loop.svg"
README_PATH = ROOT / "README.md"
SVG_NS = "{http://www.w3.org/2000/svg}"


def _parse(path: Path) -> ET.Element:
    return ET.fromstring(path.read_text(encoding="utf-8"))


def _style_classes(root: ET.Element) -> dict[str, dict[str, str]]:
    styles = [element for element in root.iter(f"{SVG_NS}style")]
    assert len(styles) == 1, "the palette must live in exactly one <style> block"
    classes: dict[str, dict[str, str]] = {}
    for rule in re.finditer(r"\.([\w-]+)\s*\{([^}]*)\}", styles[0].text or ""):
        declarations = {}
        for declaration in rule.group(2).split(";"):
            if ":" in declaration:
                key, value = declaration.split(":", 1)
                declarations[key.strip()] = value.strip()
        classes[rule.group(1)] = declarations
    return classes


def _fill(element: ET.Element, classes: dict[str, dict[str, str]]) -> str | None:
    class_fill = classes.get(element.get("class", ""), {}).get("fill")
    return element.get("fill") or class_fill


def _luminance(color: str) -> float:
    assert re.fullmatch(r"#[0-9A-Fa-f]{6}", color), f"expected a 6-digit hex colour, got {color!r}"
    channels = []
    for offset in (1, 3, 5):
        value = int(color[offset:offset + 2], 16) / 255
        channels.append(value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055) ** 2.4)
    red, green, blue = channels
    return 0.2126 * red + 0.7152 * green + 0.0722 * blue


def _contrast(first: str, second: str) -> float:
    high, low = sorted((_luminance(first), _luminance(second)), reverse=True)
    return (high + 0.05) / (low + 0.05)


def _number(element: ET.Element, attribute: str) -> float:
    return float(element.get(attribute, "0"))


def _containing_rect(root: ET.Element, x: float, y: float) -> ET.Element | None:
    rects = [
        rect for rect in root.iter(f"{SVG_NS}rect")
        if _number(rect, "x") <= x <= _number(rect, "x") + _number(rect, "width")
        and _number(rect, "y") <= y <= _number(rect, "y") + _number(rect, "height")
    ]
    if not rects:
        return None
    return min(rects, key=lambda rect: _number(rect, "width") * _number(rect, "height"))


def test_svg_is_a_labelled_image_with_real_text():
    root = _parse(SVG_PATH)
    assert root.get("role") == "img"
    labelled_by = (root.get("aria-labelledby") or "").split()
    assert labelled_by, "aria-labelledby must point at <title> and <desc>"
    ids = {element.get("id") for element in root.iter()}
    assert all(label in ids for label in labelled_by), labelled_by
    titles = [element for element in root.iter(f"{SVG_NS}title")]
    descs = [element for element in root.iter(f"{SVG_NS}desc")]
    assert len(titles) == 1 and titles[0].text.strip()
    assert len(descs) == 1 and len(descs[0].text.strip()) >= 80
    assert not list(root.iter(f"{SVG_NS}image")), "no raster <image> allowed"
    assert not list(root.iter(f"{SVG_NS}foreignObject")), "no <foreignObject> allowed"
    texts = [element for element in root.iter(f"{SVG_NS}text")]
    assert len(texts) >= 20, "every label must be real <text>"
    assert all((element.text or "").strip() for element in texts), "empty <text> label"


def test_palette_is_declared_only_in_the_style_block():
    root = _parse(SVG_PATH)
    for element in root.iter():
        if element.tag == f"{SVG_NS}style":
            continue
        for attribute in ("fill", "stroke"):
            value = element.get(attribute)
            assert value is None, f"colour {attribute}={value!r} outside <style> on {element.tag}"


def test_text_contrast_is_at_least_aa():
    root = _parse(SVG_PATH)
    classes = _style_classes(root)
    canvas = next(
        rect for rect in root.iter(f"{SVG_NS}rect") if rect.get("class") == "canvas"
    )
    canvas_fill = _fill(canvas, classes)
    assert canvas_fill
    checked = 0
    for text in root.iter(f"{SVG_NS}text"):
        colour = _fill(text, classes)
        assert colour, f"text without a declared colour: {text.text!r}"
        rect = _containing_rect(root, _number(text, "x"), _number(text, "y"))
        background = _fill(rect, classes) if rect is not None else canvas_fill
        assert background, f"no background for {text.text!r}"
        ratio = _contrast(colour, background)
        assert ratio >= 4.5, (
            f"contrast {ratio:.2f} for {text.text!r} ({colour} on {background})"
        )
        checked += 1
    assert checked >= 20


def test_diagram_shows_the_named_content():
    root = _parse(SVG_PATH)
    text = " ".join((element.text or "") for element in root.iter(f"{SVG_NS}text")).lower()
    for label in (
        "design lead", "developer", "worktree", "review gate", "merge",
        "deploy", "queue", "canary", "rollback", "readback",
        "watchdog", "cost", "pipeline",
        "n8n", "grading", "wiki", "packages",
    ):
        assert label in text, f"missing label {label!r}"


def test_readme_embeds_the_diagram_with_long_alt_text():
    readme = README_PATH.read_text(encoding="utf-8")
    match = re.search(r"!\[([^\]]+)\]\((diagrams/agent-loop\.svg)\)", readme)
    assert match, "README does not embed diagrams/agent-loop.svg"
    assert len(match.group(1)) >= 80, "alt text must describe the flow in at least 80 characters"

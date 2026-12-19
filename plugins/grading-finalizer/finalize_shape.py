"""finalize_shape — normalize ``finalize_role_grade`` arguments the tool owns.

GRADING-SKILL-DEBLOAT s1 (card t_8c4bc901).

The finalizer already owns the slug (it knows the assigned role), the rule
trace (it derives one when the model omits it), the contract version, and the
nesting of model-authored fields inside ``role_grade_v2.grade``.  The old tool
schema advertised flat top-level grade fields, so 48.8% of recorded finalize
calls failed on shape instead of on a policy rule.  This module canonicalises
that shape before ``_impl`` runs:

1. ``slug`` is optional for an assigned canonical task and is filled from the
   assigned role; a slug that disagrees with the assigned role is refused
   ``slug_entity_mismatch``.
2. A model-authored key present at top level and absent in the grade is moved
   into the grade.  For the keys the finalizer reads from the top level in v2
   mode (``language_gate``, ``role_family``, ``evidence``, ``wiki_gaps``) a
   value that disagrees with the grade is refused ``top_level_conflict``; for
   the other model-authored keys the grade is authoritative and the top-level
   duplicate is dropped (the finalizer ignores it).  DESIGN.md 5.3 clause 2
   words the conflict set as "each model-authored key"; the literal reading was
   measured to refuse 17 of the 135 accepted recorded calls (32 conflicting
   key instances: strategy_note 10, gaps 8, strengths 5, wiki_citations 4,
   requirements 4, opportunity_value 1), which contradicts the same section's
   acceptance check ("no call that was accepted becomes refused") and
   readiness (b).  The refusal is therefore scoped to the keys a top-level
   value can actually change; see the receipt's design-decision note.
3. ``rule_trace`` is tool-owned: a model-supplied trace is removed so the
   finalizer derives it, except when the grade overrides the classifier's
   language gate (classifier gate ``block`` and a model gate that is not
   ``block``), which keeps its present trace requirement.
4. ``contract_version`` defaults to 2 when omitted.
5. The declared schema advertises ``role_grade_v2.grade.properties`` with the
   model-authored keys of ``contracts/role-grade-v2.schema.json``.
6. An optional sibling module ``candidate_evidence`` (s2) is called through
   ``resolve_grade_evidence(grade, ctx)``; it is a no-op when absent.  A
   ``Refusal`` the sibling raises is adopted here as this module's own
   ``Refusal`` with the sibling's payload copied, so the hook's single
   ``except _finalize_shape.Refusal`` sees one class regardless of which
   module object the sibling was loaded as.

The module imports nothing from the plugin package and writes nothing, so the
s5 replay driver can load it standalone.
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
from typing import Any, Mapping

# Grade keys the finalizer owns.  They are not declared in the transport
# schema and the model's values are ignored or overwritten.
TOOL_OWNED_GRADE_KEYS = frozenset({
    "rule_trace",
    "contract_version",
    "baseline_revision",
    "jd_revision",
    "policy_revision",
    "commute",
    "commute_check",
    "ruleset_version",
    "disposition",
})

# Keys the finalizer reads from the top level in v2 mode (``args.get(...) or
# grade.get(...)``).  A top-level value that disagrees with the grade changes
# the outcome, so it is a real conflict rather than decoration.
CONFLICT_KEYS = frozenset({"language_gate", "role_family", "evidence", "wiki_gaps"})

DEFAULT_CONTRACT_VERSION = 2

# Flat top-level grade fields the old schema advertised.  They are removed
# from the declared schema when revision enforcement is on.  ``opportunity_value``
# is model-authored (it is a ``role_grade_v2.grade`` property) even though the
# old flat schema also advertised it, so it is dropped from the top level too.
FLAT_GRADE_FIELDS = frozenset({
    "slug",
    "viability",
    "disposition",
    "blocker",
    "strategy_note",
    "salary_min",
    "salary_max",
    "salary_period",
    "activity_type",
    "gaps",
    "requirements",
    "strengths",
    "wiki_citations",
    "wiki_gaps",
    "opportunity_value",
})

CORRECTION_SENTENCE = (
    " Send every model-authored grade field inside role_grade_v2.grade; flat "
    "top-level grade fields are not declared."
)

OLD_REQUIREMENTS_EVIDENCE_DESCRIPTION = (
    "Candidate source locators; positive and partial entries require "
    "candidate source-span evidence."
)
NEW_REQUIREMENTS_EVIDENCE_DESCRIPTION = (
    "Candidate facts you rely on, each quoted in plain words from the "
    "candidate profile (a distinctive phrase of the line is enough). At least "
    "one when met is yes or partial."
)

_SCHEMA_SIZE_BUDGET = 8 * 1024

_resolve_assigned_context: Any = None


class Refusal(Exception):
    """A no-write ``invalid_content`` refusal raised before the finalizer.

    The payload must NOT carry ``system_outcome``: Hermes' finalizer
    guardrail (``agent.tool_guardrails.extract_finalizer_system_error``) treats
    that field as a terminal parking marker, while this is a bounded
    correction the model can fix.  The wrapper's own strip for
    ``invalid_content`` + ``bounded_correction`` is therefore a no-op here.
    """

    def __init__(self, code: str, error: str, **extra: Any) -> None:
        self.code = code
        self.error = error
        self.payload: dict[str, Any] = {
            "code": code,
            "error": error,
            "no_store_write": True,
            "no_task_state_change": True,
            "rejection_class": "invalid_content",
            "retry_policy": "bounded_correction",
            "note": "No store write was performed and no task state was changed.",
        }
        self.payload.update(extra)
        super().__init__(error)


def configure(*, resolve_assigned_context: Any = None) -> None:
    """Inject the assigned-context resolver (the plugin hook does this)."""
    global _resolve_assigned_context
    if resolve_assigned_context is not None:
        _resolve_assigned_context = resolve_assigned_context


def _contract_path() -> Path:
    override = str(os.environ.get("JOBSEEK_ROLE_GRADE_CONTRACT") or "").strip()
    if override:
        return Path(override)
    return Path(__file__).resolve().parent / "contracts" / "role-grade-v2.schema.json"


def load_contract_schema() -> dict[str, Any]:
    """Read the released role-grade@2 contract schema."""
    path = _contract_path()
    if not path.is_file():
        raise FileNotFoundError(f"role-grade contract schema is unavailable at {path}")
    schema = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(schema, dict):
        raise ValueError("role-grade contract schema is not an object")
    return schema


def model_authored_keys(contract: Mapping[str, Any] | None = None) -> list[str]:
    """Return the contract's model-authored grade keys, in contract order."""
    contract = contract or load_contract_schema()
    return [
        key
        for key in contract.get("properties", {})
        if key not in TOOL_OWNED_GRADE_KEYS
    ]


def _resolve_ref(contract: Mapping[str, Any], node: Any) -> Any:
    if isinstance(node, dict) and isinstance(node.get("$ref"), str):
        ref = node["$ref"]
        if ref.startswith("#/$defs/"):
            target = contract.get("$defs", {}).get(ref.rsplit("/", 1)[-1], {})
            merged = {**target, **{k: v for k, v in node.items() if k != "$ref"}}
            return _resolve_ref(contract, merged)
    return node


def _project_property(contract: Mapping[str, Any], node: Any) -> Any:
    """Project one property to the declaration facets (types/enums/required).

    Descriptions and numeric constraints are omitted to stay inside the size
    budget; the nested structure is kept so the model can author the objects.
    """
    node = _resolve_ref(contract, node)
    if not isinstance(node, dict):
        return node
    out: dict[str, Any] = {}
    for key in ("type", "enum", "const", "required", "additionalProperties"):
        if key in node:
            out[key] = copy.deepcopy(node[key])
    properties = node.get("properties")
    if isinstance(properties, dict):
        out["properties"] = {
            name: _project_property(contract, value)
            for name, value in properties.items()
        }
    items = node.get("items")
    if items is not None:
        out["items"] = _project_property(contract, items)
    return out


def _candidate_evidence_available() -> bool:
    return (Path(__file__).resolve().parent / "candidate_evidence.py").is_file()


def _enum_text(node: Any) -> str:
    if isinstance(node, Mapping) and isinstance(node.get("enum"), list):
        return "|".join(str(value) for value in node["enum"])
    return "str"


def _shape_text(contract: Mapping[str, Any]) -> str:
    """A <= 2 KB plain-text shape for the nested model-authored objects.

    Shared sub-structures (the evidence reference and the opportunity-value
    dimension) are named once so the text stays inside the budget.
    """
    properties = contract["properties"]
    evidence_ref = contract.get("$defs", {}).get("evidence_ref", {})
    evidence_properties = evidence_ref.get("properties", {})
    dim_properties = properties["opportunity_value"]["properties"]["physical_load"]["properties"]
    pay_properties = properties["opportunity_value"]["properties"]["pay"]["properties"]
    basis_properties = pay_properties["comparison_basis"]["properties"]
    premium_items = properties["baseline_pay"]["properties"]["variable_premiums"]["items"]
    premium_properties = premium_items.get("properties", {})
    requirement_items = _resolve_ref(contract, properties["requirements"]["items"])
    requirement_properties = requirement_items.get("properties", {})

    def enum_of(node: Mapping[str, Any]) -> str:
        return _enum_text(node)

    parts = [
        "EVID={source_kind:"
        + enum_of(evidence_properties.get("source_kind", {}))
        + ",revision_scope:"
        + enum_of(evidence_properties.get("revision_scope", {}))
        + ",revision:str,locator:str}",
        "DIM={comparison:"
        + enum_of(dim_properties.get("comparison", {}))
        + ",evidence:[EVID],uncertainty:"
        + enum_of(dim_properties.get("uncertainty", {}))
        + ",rationale:str}",
        "baseline_pay={amount_status:"
        + enum_of(properties["baseline_pay"]["properties"]["amount_status"])
        + ",gross_monthly_run_rate:{amount:num|null,currency:ISO3|null,calendar_month:YYYY-MM|null}"
        + ",hours:{status:"
        + enum_of(properties["baseline_pay"]["properties"]["hours"]["properties"]["status"])
        + ",hours_per_week:num|null}"
        + ",variable_premiums:[{name:str,status:"
        + enum_of(premium_properties.get("status", {}))
        + ",amount:num|null,currency:ISO3|null,period:"
        + enum_of(premium_properties.get("period", {}))
        + ",evidence:[EVID]}]"
        + ",guarantee_status:observed_run_rate_not_guaranteed_floor,evidence:[EVID]}",
        "salary_target={status:"
        + enum_of(properties["salary_target"]["properties"]["status"])
        + ",amount:num|null,currency:ISO3|null,period:"
        + enum_of(properties["salary_target"]["properties"]["period"])
        + ",is_baseline_evidence:false,evidence:[EVID]}",
        "opportunity_value={verdict:"
        + enum_of(properties["opportunity_value"]["properties"]["verdict"])
        + ",pay:{comparison:"
        + enum_of(pay_properties["comparison"])
        + ",comparison_basis:{baseline_period:calendar_month,offer_period:"
        + enum_of(basis_properties["offer_period"])
        + ",baseline_hours_per_week:num|null,offer_hours_per_week:num|null"
        + ",hours_comparable:bool,variable_premiums_compared:bool}"
        + ",evidence:[EVID],uncertainty:"
        + enum_of(pay_properties["uncertainty"])
        + ",rationale:str},physical_load:DIM,growth:DIM,uncertainty:"
        + enum_of(properties["opportunity_value"]["properties"]["uncertainty"])
        + ",rationale:str}",
        "requirements=[{quote:str,kind:"
        + enum_of(requirement_properties.get("kind", {}))
        + ",met:"
        + enum_of(requirement_properties.get("met", {}))
        + ",evidence:[str]}]",
        "evidence=free-form object (the finalizer merges its own fields)",
    ]
    return "; ".join(parts)


def _declared_grade_nested(contract: Mapping[str, Any]) -> dict[str, Any]:
    properties = {
        key: _project_property(contract, contract["properties"][key])
        for key in model_authored_keys(contract)
    }
    required = [
        key for key in contract.get("required", []) if key not in TOOL_OWNED_GRADE_KEYS
    ]
    _apply_requirements_evidence_description(contract, properties)
    return {
        "type": "object",
        "properties": properties,
        "required": required,
    }


def _declared_grade_toplevel(contract: Mapping[str, Any]) -> dict[str, Any]:
    properties: dict[str, Any] = {}
    for key in model_authored_keys(contract):
        node = _resolve_ref(contract, contract["properties"][key])
        projected: dict[str, Any] = {}
        for facet in ("type", "enum", "const"):
            if isinstance(node, dict) and facet in node:
                projected[facet] = copy.deepcopy(node[facet])
        if not projected:
            projected["type"] = "object"
        items = node.get("items") if isinstance(node, dict) else None
        if items is not None:
            projected["items"] = _project_property(contract, items)
        properties[key] = projected
    required = [
        key for key in contract.get("required", []) if key not in TOOL_OWNED_GRADE_KEYS
    ]
    _apply_requirements_evidence_description(contract, properties)
    return {
        "type": "object",
        "properties": properties,
        "required": required,
    }


def _apply_requirements_evidence_description(
    contract: Mapping[str, Any], properties: dict[str, Any]
) -> None:
    requirements = properties.get("requirements")
    if not isinstance(requirements, dict):
        return
    items = requirements.get("items")
    if not isinstance(items, dict):
        return
    item_properties = items.get("properties")
    if not isinstance(item_properties, dict) or "evidence" not in item_properties:
        return
    item_properties["evidence"] = dict(item_properties["evidence"])
    item_properties["evidence"]["description"] = (
        NEW_REQUIREMENTS_EVIDENCE_DESCRIPTION
        if _candidate_evidence_available()
        else OLD_REQUIREMENTS_EVIDENCE_DESCRIPTION
    )


def declared_schema(base: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Build the enforcement-on ``finalize_role_grade`` schema.

    ``base`` is the current schema constant; the declared schema keeps its
    description (plus one correction sentence) and its tool-owned top-level
    fields, drops the flat grade fields, and declares the grade properties.
    The nested declaration is used when it fits the 8 KB budget; otherwise the
    fallback declares the top-level keys and carries the nested object shape in
    a <= 2 KB text in the tool description.
    """
    contract = load_contract_schema()
    if base is None:
        base = {
            "name": "finalize_role_grade",
            "description": (
                "When to use: last call on the assigned grading card, after "
                "parse_grade_card, the required read_wiki_document receipts, "
                "and any needed classify_role_context check. This is the "
                "terminal handler-owned grade transition."
            ),
            "parameters": {"type": "object", "properties": {}, "required": ["slug"]},
        }
    schema = copy.deepcopy(dict(base))
    description = str(schema.get("description") or "") + CORRECTION_SENTENCE
    parameters = schema.setdefault("parameters", {})
    properties = parameters.get("properties")
    if not isinstance(properties, dict):
        properties = {}
        parameters["properties"] = properties
    for key in FLAT_GRADE_FIELDS:
        properties.pop(key, None)
    transport = properties.get("role_grade_v2")
    if not isinstance(transport, dict):
        transport = {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "dispatch": {"const": "role-grade@2"},
                "grade": {"type": "object"},
            },
            "required": ["dispatch", "grade"],
        }
        properties["role_grade_v2"] = transport
    transport_properties = transport.setdefault("properties", {})
    transport_properties["dispatch"] = {
        "const": "role-grade@2",
        "description": (
            "Explicit contract dispatch. Never infer role-grade@2 from payload fields."
        ),
    }
    nested = _declared_grade_nested(contract)
    if len(json.dumps(nested, ensure_ascii=False).encode("utf-8")) <= _SCHEMA_SIZE_BUDGET:
        transport_properties["grade"] = nested
    else:
        transport_properties["grade"] = _declared_grade_toplevel(contract)
        shape = _shape_text(contract)
        if len(shape.encode("utf-8")) > 2 * 1024:
            raise ValueError("nested grade shape text exceeds the 2 KB budget")
        description = description + " Nested grade shape: " + shape
    transport["required"] = ["dispatch", "grade"]
    parameters["required"] = []
    schema["description"] = description
    return schema


_CONTEXT_KEYS = frozenset({"slug", "entity_id", "language_gate"})


def _is_assigned_context(value: Any) -> bool:
    """True when ``value`` is a mapping shaped like an assigned context.

    A direct registry call passes ``task_id``/``session_id``/``user_task`` as
    handler kwargs.  Those are not an assigned context and must not suppress the
    injected resolver, which owns the assigned slug and the classifier gate.
    """
    return isinstance(value, Mapping) and any(key in value for key in _CONTEXT_KEYS)


def _assigned_context(args: Mapping[str, Any], ctx: Any = None) -> dict[str, Any]:
    """Resolve the assigned context from ctx or the injected resolver.

    A context-shaped mapping is used as-is; anything else (``None``, an empty
    mapping, or a non-context ``**kw`` mapping) falls back to the injected
    resolver.
    """
    if _is_assigned_context(ctx):
        return dict(ctx)
    if callable(ctx):
        ctx = ctx(args)
    elif _resolve_assigned_context is not None:
        ctx = _resolve_assigned_context(args)
    if _is_assigned_context(ctx):
        return dict(ctx)
    return {}


def assigned_context(args: Mapping[str, Any], ctx: Any = None) -> dict[str, Any]:
    """Public seam: resolve the assigned context for a finalize call."""
    return _assigned_context(args, ctx)


def _refuse_slug_mismatch(slug: str, assigned_slug: str) -> None:
    raise Refusal(
        "slug_entity_mismatch",
        (
            f"slug {slug!r} does not match the assigned role {assigned_slug!r}; "
            "the finalizer owns the assigned slug"
        ),
        slug=slug,
        field_path="/slug",
    )


def _hoist(args: dict[str, Any], grade: dict[str, Any]) -> None:
    for key in list(args.keys()):
        if key == "slug" or key not in MODEL_KEYS:
            continue
        if key in CONFLICT_KEYS and key in grade and grade[key] != args[key]:
            raise Refusal(
                "top_level_conflict",
                (
                    f"top-level {key} conflicts with role_grade_v2.grade.{key}; "
                    "send one value inside the grade"
                ),
                slug=str(args.get("slug") or ""),
                field=key,
                field_paths=[f"/{key}", f"/role_grade_v2/grade/{key}"],
            )
        if key not in grade:
            grade[key] = args.pop(key)
        else:
            args.pop(key)


def _strip_trace(args: dict[str, Any], grade: dict[str, Any] | None, gate: str) -> None:
    model_gate = str(
        (grade or {}).get("language_gate") or args.get("language_gate") or ""
    ).strip().lower()
    override = gate == "block" and bool(model_gate) and model_gate != "block"
    if override:
        return
    if grade is not None:
        grade.pop("rule_trace", None)
    args.pop("rule_trace", None)


def normalize(args: Mapping[str, Any], ctx: Any = None) -> dict[str, Any]:
    """Canonicalise one ``finalize_role_grade`` argument set.

    Returns a new argument dict; raises :class:`Refusal` for a shape the tool
    owns and will not guess about.
    """
    if not isinstance(args, Mapping):
        raise Refusal("finalize_args_invalid", "finalize_role_grade arguments must be an object")
    normalized = copy.deepcopy(dict(args))
    context = _assigned_context(normalized, ctx)
    assigned_slug = str(context.get("slug") or "").strip()
    slug = str(normalized.get("slug") or "").strip()
    if not slug and assigned_slug:
        normalized["slug"] = assigned_slug
    elif slug and assigned_slug and slug != assigned_slug:
        _refuse_slug_mismatch(slug, assigned_slug)

    transport = normalized.get("role_grade_v2")
    grade = transport.get("grade") if isinstance(transport, dict) else None
    if isinstance(grade, dict):
        _hoist(normalized, grade)
        gate = str(context.get("language_gate") or "").strip().lower()
        _strip_trace(normalized, grade, gate)
        if grade.get("contract_version") is None:
            grade["contract_version"] = DEFAULT_CONTRACT_VERSION
    else:
        gate = str(context.get("language_gate") or "").strip().lower()
        _strip_trace(normalized, None, gate)

    evidence_resolver = _load_evidence_resolver()
    if evidence_resolver is not None:
        try:
            resolved = evidence_resolver(
                copy.deepcopy(grade) if isinstance(grade, dict) else {}, context
            )
        except Exception as exc:  # noqa: BLE001 - adopt only the sibling's own Refusal
            sibling_refusal = getattr(
                globals().get("_CANDIDATE_EVIDENCE_MODULE"), "Refusal", None
            )
            if isinstance(sibling_refusal, type) and isinstance(exc, sibling_refusal):
                adopted = Refusal(str(exc.code), str(exc.error))
                adopted.payload = dict(exc.payload)
                raise adopted from exc
            raise
        if isinstance(resolved, dict) and isinstance(grade, dict):
            grade.clear()
            grade.update(resolved)
    return normalized


def _load_evidence_resolver() -> Any:
    """Load the optional sibling ``candidate_evidence`` module (s2)."""
    module_name = "candidate_evidence"
    existing = globals().get("_CANDIDATE_EVIDENCE_MODULE")
    if existing is not None:
        return getattr(existing, "resolve_grade_evidence", None)
    path = Path(__file__).resolve().parent / f"{module_name}.py"
    if not path.is_file():
        return None
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        f"_finalize_shape_{module_name}", path
    )
    if spec is None or spec.loader is None:
        return None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    globals()["_CANDIDATE_EVIDENCE_MODULE"] = module
    return getattr(module, "resolve_grade_evidence", None)


MODEL_KEYS = frozenset()
_contract_cache: dict[str, Any] = {}


def _model_keys() -> frozenset[str]:
    global MODEL_KEYS
    if not MODEL_KEYS:
        try:
            MODEL_KEYS = frozenset(model_authored_keys())
        except (OSError, ValueError, json.JSONDecodeError):
            MODEL_KEYS = frozenset({
                "entity_id", "slug", "viability", "blocker", "strategy_note",
                "salary_min", "salary_max", "salary_period", "activity_type",
                "evidence", "gaps", "strengths", "wiki_citations", "wiki_gaps",
                "role_family", "language_gate", "requirements", "baseline_pay",
                "salary_target", "opportunity_value",
            })
    return MODEL_KEYS


# ``_hoist`` reads the resolved set; keep the public name for tests.
MODEL_KEYS = _model_keys()


def schema_size(schema: Mapping[str, Any]) -> int:
    """Serialized size of the declared schema in bytes."""
    return len(json.dumps(schema, ensure_ascii=False).encode("utf-8"))


__all__ = [
    "CONFLICT_KEYS",
    "DEFAULT_CONTRACT_VERSION",
    "FLAT_GRADE_FIELDS",
    "TOOL_OWNED_GRADE_KEYS",
    "Refusal",
    "assigned_context",
    "configure",
    "declared_schema",
    "load_contract_schema",
    "model_authored_keys",
    "normalize",
    "schema_size",
]

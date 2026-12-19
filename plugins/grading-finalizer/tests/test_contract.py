"""The role-grade v2 contract accepts one valid grade and rejects bad shapes."""
from __future__ import annotations

import jsonschema
import pytest

import finalizer_gate
from conftest import grade


def test_a_schema_shaped_grade_passes():
    finalizer_gate.validate_grade(grade())


def test_a_missing_required_key_is_rejected():
    payload = grade()
    del payload["entity_id"]
    with pytest.raises(jsonschema.ValidationError):
        finalizer_gate.validate_grade(payload)


def test_an_additional_property_is_rejected():
    payload = grade()
    payload["unexpected_key"] = "synthetic"
    with pytest.raises(jsonschema.ValidationError):
        finalizer_gate.validate_grade(payload)

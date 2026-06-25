from __future__ import annotations

from lib.field_validators import apply_field_rules, check_not_empty, check_not_null


def test_not_empty_rejects_blank_string():
    errors = check_not_empty("office", {"office": ""})
    assert len(errors) == 1
    assert errors[0]["rule"] == "notEmpty"


def test_not_empty_rejects_whitespace():
    errors = check_not_empty("office", {"office": "   "})
    assert len(errors) == 1


def test_not_empty_accepts_value():
    assert check_not_empty("office", {"office": "RIO"}) == []


def test_not_null_rejects_missing_field():
    errors = check_not_null("age", {"name": "Miguel"})
    assert len(errors) == 1
    assert errors[0]["rule"] == "notNull"


def test_not_null_rejects_null_value():
    errors = check_not_null("age", {"age": None})
    assert len(errors) == 1


def test_not_null_accepts_value():
    assert check_not_null("age", {"age": 31}) == []


def test_apply_field_rules_multiple():
    validations = [
        {"field": "office", "validations": ["notEmpty"]},
        {"field": "age", "validations": ["notNull"]},
    ]
    errors = apply_field_rules({"office": "", "age": 39}, validations)
    assert len(errors) == 1
    assert errors[0]["field"] == "office"

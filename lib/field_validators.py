"""Field-level validation rules."""

from __future__ import annotations

from typing import Any, Callable


ValidationErrorDict = dict[str, str]


def _is_empty_string(value: Any) -> bool:
    return isinstance(value, str) and value.strip() == ""


def check_not_empty(field: str, record: dict[str, Any]) -> list[ValidationErrorDict]:
    value = record.get(field)
    if value is None or _is_empty_string(value):
        return [
            {
                "field": field,
                "rule": "notEmpty",
                "code": "FIELD_EMPTY",
                "message": f"Field '{field}' must not be empty",
            }
        ]
    return []


def check_not_null(field: str, record: dict[str, Any]) -> list[ValidationErrorDict]:
    if field not in record or record.get(field) is None:
        return [
            {
                "field": field,
                "rule": "notNull",
                "code": "FIELD_NULL",
                "message": f"Field '{field}' must not be null or missing",
            }
        ]
    return []


RULE_HANDLERS: dict[str, Callable[[str, dict[str, Any]], list[ValidationErrorDict]]] = {
    "notEmpty": check_not_empty,
    "notNull": check_not_null,
}


def apply_field_rules(
    record: dict[str, Any],
    validations: list[dict[str, Any]],
) -> list[ValidationErrorDict]:
    errors: list[ValidationErrorDict] = []
    for field_rule in validations:
        field = field_rule["field"]
        for rule_name in field_rule["validations"]:
            handler = RULE_HANDLERS.get(rule_name)
            if handler is None:
                errors.append(
                    {
                        "field": field,
                        "rule": rule_name,
                        "code": "UNKNOWN_RULE",
                        "message": f"Unknown validation rule: {rule_name}",
                    }
                )
                continue
            errors.extend(handler(field, record))
    return errors

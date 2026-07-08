"""Reglas de validacion a nivel de campo.

Cada regla recibe el nombre de un campo y el registro completo (un dict) y
devuelve una lista de errores. Un error es un dict simple {field, code} donde
el "code" es un codigo autoexplicativo, tal y como pide el enunciado.

Manterlo asi de sencillo (funciones puras sobre dicts) hace que las
validaciones sean muy faciles de leer, testear y ampliar: para añadir una
regla nueva solo hay que escribir una funcion y registrarla en RULES.
"""

from __future__ import annotations

from typing import Any, Callable


# Un error de validacion es simplemente {"field": <campo>, "code": <codigo>}.
ValidationError = dict[str, str]


def not_empty(field: str, record: dict[str, Any]) -> list[ValidationError]:
    """El campo no puede ser None ni una cadena vacia / solo espacios."""
    value = record.get(field)
    is_empty_string = isinstance(value, str) and value.strip() == ""
    if value is None or is_empty_string:
        return [{"field": field, "code": "FIELD_EMPTY"}]
    return []


def not_null(field: str, record: dict[str, Any]) -> list[ValidationError]:
    """El campo debe existir y no ser None (en JSON, ausente == null)."""
    if field not in record or record.get(field) is None:
        return [{"field": field, "code": "FIELD_NULL"}]
    return []


# Registro de reglas disponibles. La clave es el nombre que se usa en
# dataflows.json ("rule": "notEmpty"), de modo que el metadata decide que
# validaciones se aplican sin tocar el codigo.
RULES: dict[str, Callable[[str, dict[str, Any]], list[ValidationError]]] = {
    "notEmpty": not_empty,
    "notNull": not_null,
}


def validate_record(
    record: dict[str, Any],
    validations: list[dict[str, str]],
) -> list[ValidationError]:
    """Aplica todas las validaciones declaradas en el metadata a un registro.

    `validations` es la lista que viene de dataflows.json, por ejemplo:
        [{"field": "office", "rule": "notEmpty"},
         {"field": "age", "rule": "notNull"}]

    Devuelve la lista (posiblemente vacia) de todos los errores encontrados.
    """
    errors: list[ValidationError] = []
    for item in validations:
        field = item["field"]
        rule_name = item["rule"]
        rule = RULES.get(rule_name)
        if rule is None:
            # Regla desconocida en el metadata: lo marcamos como error explicito
            # en lugar de fallar en silencio.
            errors.append({"field": field, "code": f"UNKNOWN_RULE:{rule_name}"})
            continue
        errors.extend(rule(field, record))
    return errors

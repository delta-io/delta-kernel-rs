"""Check the closed object schemas used by the classifier's model calls and saved answers."""


_TYPES = {"object": dict, "array": list, "boolean": bool, "integer": int, "string": str}


class EvidenceError(ValueError):
    """The caller supplied incomplete or unusable evidence."""


class InvalidJudgment(ValueError):
    """The model reply fails a structural or semantic check."""


def check_types(value, schema, path="$"):
    """Check the classifier's JSON Schema subset without exposing model output in errors."""
    if "enum" in schema:
        if not any(type(value) is type(item) and value == item for item in schema["enum"]):
            raise InvalidJudgment(f"Invalid field at {path}: expected one of {schema['enum']}")
        return

    kind = schema["type"]
    if isinstance(kind, list):
        if value is None and "null" in kind:
            return
        kind, = (name for name in kind if name != "null")
    if type(value) is not _TYPES[kind]:
        raise InvalidJudgment(f"Invalid field at {path}: expected {schema['type']}")
    if kind == "object":
        fields = schema["properties"]
        if value.keys() != fields.keys():
            raise InvalidJudgment(f"Invalid field at {path}: expected keys {list(fields)}")
        for key, child in fields.items():
            check_types(value[key], child, f"{path}.{key}")
    elif kind == "array":
        for index, item in enumerate(value):
            check_types(item, schema["items"], f"{path}[{index}]")

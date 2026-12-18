"""Check the closed object schemas used by the classifier's model calls and saved answers."""


def check_types(value, schema):
    """Validate the subset of JSON Schema used by the classifier, keeping bool distinct from int."""
    if "enum" in schema:
        valid = any(type(value) is type(item) and value == item for item in schema["enum"])
    else:
        kind = schema["type"]
        if isinstance(kind, list):
            if value is None and "null" in kind:
                return
            kind, = (name for name in kind if name != "null")
        if kind == "object":
            valid = isinstance(value, dict) and value.keys() == schema["properties"].keys()
            if valid:
                for key, child in schema["properties"].items():
                    check_types(value[key], child)
        elif kind == "array":
            valid = isinstance(value, list)
            if valid:
                for item in value:
                    check_types(item, schema["items"])
        else:
            valid = type(value) is {"boolean": bool, "integer": int, "string": str}[kind]
    if not valid:
        raise ValueError("Invalid assessment field")

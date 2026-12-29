#!/usr/bin/env python3
"""
FFI binding generator for delta-kernel-rs's C ABI.

Reads `delta_kernel_ffi.h` (cbindgen output from the kernel team's FFI crate)
and emits FFI Java glue:
  - One `DeltaKernelLib` interface declaring every extern "C" function
  - One Java class per defined struct (extends `Struct`, with typed fields)
  - One Java interface per function-pointer typedef (extends `Callback` with @Delegate)
  - One Java class per enum (constants on a final class)
  - Public Java enums that mirror selected C enums

Usage:
  python3 kernel_codegen.py <header.h> <output-dir>

Requires: python3-clang (apt: python3-clang)
"""

import os
import re
import sys
from pathlib import Path

import clang.cindex
clang.cindex.Config.set_library_file('/usr/lib/x86_64-linux-gnu/libclang-20.so.1')

CK = clang.cindex.CursorKind
TK = clang.cindex.TypeKind


def strip_prefix(s, prefix):
    """Python 3.6-compatible str.removeprefix replacement."""
    return s[len(prefix):] if s.startswith(prefix) else s

PACKAGE = "delta.io.unified.internal.ffi.bindings"
PACKAGE_DIR = "delta/io/unified/internal/ffi/bindings"

# C enums used only as ABI tags stay in the internal bindings package. Add semantic enums here
# when the public API needs a typed mirror of their discriminants.
PUBLIC_ENUMS = {
    "FfiPlanExecutorCapabilities": {
        "package": "delta.io.unified.engine",
        "name": "PlanExecutorCapabilities",
        "constant_prefix": "FfiPlanExecutorCapabilities",
        "uppercase_constants": False,
        "javadoc": [
            "Execution capabilities declared by a {@link PlanExecutor}.",
            "",
            "<p>{@code Full} supports I/O and general relational plans, including protocol and",
            "metadata replay. {@code IoOnly} supports I/O, JSON and Parquet leaf scans, and empty",
            "Values plans; Kernel performs protocol and metadata replay through engine handlers.",
        ],
    },
    "FfiCheckpointKind": {
        "package": "delta.io.unified.snapshot",
        "name": "CheckpointKind",
        "constant_prefix": "FfiCheckpointKind",
        "javadoc": ["Where the selected checkpoint stores Add and Remove actions."],
    },
    "CheckpointWriteMode": {
        "package": "delta.io.unified.metrics",
        "name": "CheckpointWriteMode",
        "constant_prefix": "CheckpointWriteMode",
        "snake_case": True,
        "javadoc": ["Checkpoint format and sidecar-writing path selected during a call."],
    },
    "ChecksumWriteResolutionMode": {
        "package": "delta.io.unified.metrics",
        "name": "ChecksumWriteResolutionMode",
        "constant_prefix": "ChecksumWriteResolutionMode",
        "snake_case": True,
        "javadoc": ["CRC construction path selected during a checksum write."],
    },
    "ScanPlanOutcome": {
        "package": "delta.io.unified.metrics",
        "name": "ScanPlanOutcome",
        "constant_prefix": "ScanPlanOutcome",
        "snake_case": True,
        "javadoc": [
            "Whether declarative metadata planning produced a plan, an empty result, or failed."
        ],
    },
    "LastCheckpointReadOutcome": {
        "package": "delta.io.unified.metrics",
        "name": "LastCheckpointReadOutcome",
        "constant_prefix": "LastCheckpointReadOutcome",
        "snake_case": True,
        "javadoc": ["Result of reading and validating a last-checkpoint hint."],
    },
    "FfiSelectedCheckpointType": {
        "package": "delta.io.unified",
        "name": "SelectedCheckpointType",
        "constant_prefix": "FfiSelectedCheckpointType",
        "javadoc": [
            "The V1 or V2 specification followed by the selected checkpoint.",
        ],
    },
    "FfiSnapshotHintFreshness": {
        "package": "delta.io.unified",
        "name": "SnapshotHintFreshness",
        "constant_prefix": "FfiSnapshotHintFreshness",
        "javadoc": [
            "Whether the hinted version was established as latest at capture time.",
            "This claim does not guarantee that no later commits exist.",
        ],
    },
    "Level": {
        "package": "delta.io.unified.logging",
        "name": "Level",
        "javadoc": ["Native tracing severity, ordered from most to least severe."],
    },
    "FFIKernelError": {
        "package": "delta.io.unified.exceptions",
        "name": "KernelError",
        "javadoc": [
            "Error variants exposed by the pinned kernel-rs {@code FFIKernelError} ABI.",
            "",
            "<p>The FFI may collapse Rust variants or omit structured fields. Callers can use",
            "the raw discriminant retained by {@link RustKernelException} when a value is",
            "unrecognized.",
        ],
    },
}

# Map C builtin types to FFI Java types. Returns the Java type name as a
# string suitable for a `Struct` field declaration (e.g. "Unsigned64" for u64
# fields), function arg type, or return type. The is_field=True flag picks
# FFI's struct-field types (e.g. Struct.Unsigned64); is_field=False picks
# function-signature types (e.g. long).
def map_builtin(spelling, is_field=False):
    s = spelling.replace("const ", "").strip()
    if is_field:
        return {
            "void": "Void",  # not really used for fields
            "_Bool": "Unsigned8",
            "bool": "Unsigned8",
            "char": "Signed8",
            "signed char": "Signed8",
            "unsigned char": "Unsigned8",
            "uint8_t": "Unsigned8",
            "int8_t": "Signed8",
            "short": "Signed16",
            "unsigned short": "Unsigned16",
            "uint16_t": "Unsigned16",
            "int16_t": "Signed16",
            "int": "Signed32",
            "unsigned int": "Unsigned32",
            "uint32_t": "Unsigned32",
            "int32_t": "Signed32",
            "long": "SignedLong",
            "unsigned long": "UnsignedLong",
            "long long": "Signed64",
            "unsigned long long": "Unsigned64",
            "uint64_t": "Unsigned64",
            "int64_t": "Signed64",
            "size_t": "size_t",
            "ssize_t": "ssize_t",
            "uintptr_t": "Unsigned64",
            "intptr_t": "Signed64",
            "float": "Float",
            "double": "Double",
        }.get(s)
    else:
        return {
            "void": "void",
            "_Bool": "boolean",
            "bool": "boolean",
            "char": "byte",
            "signed char": "byte",
            "unsigned char": "byte",
            "uint8_t": "byte",
            "int8_t": "byte",
            "short": "short",
            "unsigned short": "short",
            "uint16_t": "short",
            "int16_t": "short",
            "int": "int",
            "unsigned int": "int",
            "uint32_t": "int",
            "int32_t": "int",
            "long": "long",
            "unsigned long": "long",
            "long long": "long",
            "unsigned long long": "long",
            "uint64_t": "long",
            "int64_t": "long",
            "size_t": "long",
            "ssize_t": "long",
            "uintptr_t": "long",
            "intptr_t": "long",
            "float": "float",
            "double": "double",
        }.get(s)


def is_in_target_header(cursor, target_path):
    """True iff cursor is declared in our target header (not pulled-in system headers)."""
    if cursor.location.file is None:
        return False
    return os.path.realpath(str(cursor.location.file.name)) == os.path.realpath(target_path)


def is_function_pointer_typedef(cursor):
    """A typedef whose underlying type is `pointer-to-function`."""
    if cursor.kind != CK.TYPEDEF_DECL:
        return False
    underlying = cursor.underlying_typedef_type
    if underlying.kind != TK.POINTER:
        return False
    return underlying.get_pointee().kind == TK.FUNCTIONPROTO


def is_opaque_handle_typedef(cursor, defined_struct_names):
    """A typedef like `typedef struct X { /* opaque */ } X;` -- present but with no
    fields visible at this TU. cbindgen emits these as `typedef struct OpaqueX *HandleX;`."""
    if cursor.kind != CK.TYPEDEF_DECL:
        return False
    underlying = cursor.underlying_typedef_type
    # cbindgen pattern: handles are typedef'd to a pointer-to-opaque-struct.
    if underlying.kind == TK.POINTER:
        pointee = underlying.get_pointee()
        if pointee.kind == TK.RECORD:
            # Pointer to a struct that has no full definition in our TU = opaque
            decl = pointee.get_declaration()
            if not decl.is_definition() or decl.spelling not in defined_struct_names:
                return True
    return False


def java_type_for(typ, is_field=False):
    """Map a clang Type -> FFI Java type string. Returns None if unknown."""
    # ELABORATED types wrap a tagged type written with `struct X` / `enum X`.
    # Unwrap before pattern-matching on the inner kind.
    if typ.kind == TK.ELABORATED:
        return java_type_for(typ.get_named_type(), is_field=is_field)

    spelling = typ.spelling
    cleaned = spelling.replace("const ", "").replace("volatile ", "").strip()

    # Builtins (primitives, fixed-width ints, size_t, etc.)
    builtin = map_builtin(cleaned, is_field=is_field)
    if builtin is not None:
        return builtin

    # Pointers -> FFI's untyped Pointer.
    if typ.kind == TK.POINTER:
        return "Pointer"

    # Struct-by-value: use the class name we generated.
    if typ.kind == TK.RECORD:
        return strip_prefix(cleaned, "struct ").strip()

    # Enums: flatten to int (FFI has no first-class enum support).
    if typ.kind == TK.ENUM:
        return "Signed32" if is_field else "int"

    # Typedefs: resolve through the canonical chain.
    if typ.kind == TK.TYPEDEF:
        # Function-pointer typedef -> use the typedef name (callback class)
        # rather than degrading to Pointer. This preserves type safety in
        # generated Java signatures (e.g. AllocateErrorFn instead of Pointer).
        canonical = typ.get_canonical()
        if (canonical.kind == TK.POINTER
                and canonical.get_pointee().kind == TK.FUNCTIONPROTO):
            # is_field=True: FFI doesn't allow callback types as struct fields,
            # so fall back to Pointer there.
            return "Pointer" if is_field else cleaned
        if canonical.kind != TK.TYPEDEF:
            resolved = java_type_for(canonical, is_field=is_field)
            if resolved is not None:
                return resolved
        # Fallback: opaque handle typedef -> Pointer.
        return "Pointer"

    # CONSTANTARRAY / INCOMPLETEARRAY: not used in this header but defaulting to Pointer
    # is the safe choice for the few cases that might appear.
    if typ.kind in (TK.CONSTANTARRAY, TK.INCOMPLETEARRAY):
        return "Pointer"

    return None


def collect_anonymous_union_fields(union_cursor):
    """
    Walk an anonymous UNION_DECL and collect all leaf FIELD_DECLs.

    cbindgen's tagged-union shape is:
        union { struct { T ok; }; struct { T2 err; }; }
    where the inner anonymous structs each have one field. We flatten to
    [(name, type)] pairs, since in FFI a single Union with multiple typed
    fields gives the same overlap semantics.
    """
    leaves = []
    for ch in union_cursor.get_children():
        if ch.kind == CK.FIELD_DECL:
            leaves.append(ch)
        elif ch.kind == CK.STRUCT_DECL and ch.is_definition():
            # Nested anonymous struct inside the union -- recurse for its fields.
            for nested in ch.get_children():
                if nested.kind == CK.FIELD_DECL:
                    leaves.append(nested)
    return leaves


def requires_kernel_union(fields):
    """Whether anonymous union members need a union wrapper."""
    if len(fields) == 1:
        return False
    return not fields or not all(
        field.type.get_canonical().kind == TK.POINTER
        for field in fields
    )


def emit_field_line(field, lines, indent="    "):
    """Append the FFI Java line for a struct/union FIELD_DECL."""
    ftype = field.type
    java_field_type = java_type_for(ftype, is_field=True)
    if java_field_type is None:
        lines.append(f"{indent}/* TODO: unsupported field type for {field.spelling}: "
                     f"{ftype.spelling} ({ftype.kind}). Defaulting to Pointer. */")
        lines.append(f"{indent}public final Pointer {field.spelling} = new Pointer();")
        return

    canonical = ftype.get_canonical()

    if canonical.kind == TK.POINTER:
        lines.append(f"{indent}public final Pointer {field.spelling} = new Pointer();")
    elif canonical.kind == TK.RECORD:
        inner_class = strip_prefix(canonical.spelling, "struct ").strip()
        declaration = f"{indent}public final {inner_class} {field.spelling} ="
        initialization = f"{indent}    inner(new {inner_class}(getRuntime()));"
        if len(declaration) + 1 + len(initialization.lstrip()) <= 100:
            lines.append(f"{declaration} {initialization.lstrip()}")
        else:
            lines.extend([declaration, initialization])
    elif canonical.kind == TK.ENUM:
        lines.append(f"{indent}public final Signed32 {field.spelling} = new Signed32();")
    else:
        lines.append(f"{indent}public final {java_field_type} {field.spelling} = "
                     f"new {java_field_type}();")


def emit_struct(cursor, output_dir):
    """Emit a Java class for a defined C struct."""
    name = cursor.spelling
    if not name:
        return None  # anonymous struct, skip

    # Collect FIELD_DECL children and any anonymous nested UNION_DECLs (the
    # cbindgen ExternResult tagged-union shape).
    children = list(cursor.get_children())
    fields = [c for c in children if c.kind == CK.FIELD_DECL]
    anon_unions = [
        c for c in children
        if c.kind == CK.UNION_DECL
        and c.is_definition()
        and (
            c.is_anonymous()
            if hasattr(c, "is_anonymous")
            else not c.spelling.startswith("union ") or "(anonymous" in c.spelling
        )
    ]

    if not fields and not anon_unions:
        # Forward declaration / opaque struct -- handled via opaque handle typedef
        return None

    lines = []
    lines.append("/* Auto-generated by kernel_codegen.py -- DO NOT EDIT BY HAND. */")
    lines.append(f"package {PACKAGE};")
    lines.append("")
    lines.append("import jnr.ffi.Pointer;")
    lines.append("import jnr.ffi.Runtime;")
    lines.append("import jnr.ffi.Struct;")
    union_fields = [collect_anonymous_union_fields(union) for union in anon_unions]
    if any(requires_kernel_union(members) for members in union_fields):
        lines.append("import jnr.ffi.Union;")
    lines.append("")
    lines.append(f"public final class {name} extends Struct {{")

    previous_end = 0
    for f in fields:
        # Nested Struct alignment can be reported before all of its fields are laid out.
        # Make C's inter-field padding explicit rather than relying on that alignment.
        offset = f.get_field_offsetof() // 8
        if offset > previous_end:
            lines.append(
                f"    private final Unsigned8[] _paddingBefore_{f.spelling} = "
                f"array(new Unsigned8[{offset - previous_end}]);")
        emit_field_line(f, lines)
        previous_end = offset + f.type.get_size()

    # cbindgen's tagged-union shape: emit a nested Body union class with
    # all leaf members hoisted (ok / err / etc).
    for i, u in enumerate(anon_unions):
        members = union_fields[i]
        # OptionalValue<T> unions have exactly one `some` member. Flattening it into
        # the parent preserves the C layout while letting FFI apply T's alignment;
        # the union wrapper itself incorrectly reports alignment 1.
        if len(members) == 1:
            lines.append("")
            emit_field_line(members[0], lines)
            continue
        # cbindgen's data-carrying enums often use one pointer for every variant.
        # Their union is representable as one pointer-sized payload, again avoiding
        # the union wrapper's incorrect alignment without losing ABI information.
        if members and all(
                field.type.get_canonical().kind == TK.POINTER
                for field in members):
            lines.append("")
            lines.append("    public final Pointer payload = new Pointer();")
            continue

        body_class = "Body" if i == 0 else f"Body{i + 1}"
        body_field = "body" if i == 0 else f"body{i + 1}"
        lines.append("")
        lines.append(f"    public final {body_class} {body_field} = "
                     f"inner(new {body_class}(getRuntime()));")
        lines.append("")
        lines.append(f"    public static final class {body_class} extends Union {{")
        for uf in members:
            emit_field_line(uf, lines, indent="        ")
        lines.append(f"        public {body_class}(Runtime runtime) {{ super(runtime); }}")
        lines.append(f"    }}")

    # FFI does not round a struct's final size up to its C alignment. Emit any
    # cbindgen/clang-reported tail padding so typed arrays use the authoritative
    # C stride (for example FfiDomainMetadata's trailing bool).
    if fields and not anon_unions:
        c_size = cursor.type.get_size()
        field_ends = [
            field.get_field_offsetof() // 8 + field.type.get_size()
            for field in fields
            if field.get_field_offsetof() >= 0 and field.type.get_size() >= 0
        ]
        tail_padding = c_size - max(field_ends) if field_ends else 0
        if tail_padding > 0:
            lines.append("")
            lines.append(
                f"    private final Unsigned8[] _padding = "
                f"array(new Unsigned8[{tail_padding}]);")

    # Struct.inner does not propagate the child's alignment to the parent in JNR.
    # Overlay an unused primitive at zero to retain C alignment without changing offsets.
    alignment_type = {1: "Unsigned8", 2: "Unsigned16", 4: "Unsigned32", 8: "Unsigned64"}
    c_alignment = cursor.type.get_align()
    has_direct_alignment = any(
        field.type.get_canonical().kind != TK.RECORD
        and field.type.get_align() == c_alignment
        for field in fields)
    if c_alignment in alignment_type and not has_direct_alignment:
        primitive = alignment_type[c_alignment]
        lines.append("")
        lines.append(f"    private final {primitive} _alignment = "
                     f"new {primitive}(new Offset(0));")

    lines.append("")
    lines.append(f"    public {name}(Runtime runtime) {{ super(runtime); }}")
    lines.append("}")

    out_path = output_dir / f"{name}.java"
    out_path.write_text("\n".join(lines) + "\n")
    return name


def emit_callback(cursor, output_dir):
    """Emit a FFI `Callback` interface for a function-pointer typedef."""
    name = cursor.spelling
    underlying = cursor.underlying_typedef_type
    fn_proto = underlying.get_pointee()  # FUNCTIONPROTO
    ret = fn_proto.get_result()
    args = list(fn_proto.argument_types())

    java_ret = java_type_for(ret, is_field=False) or "Pointer"
    java_args = []
    for i, a in enumerate(args):
        java_arg = java_type_for(a, is_field=False) or "Pointer"
        java_args.append(f"{java_arg} arg{i}")

    lines = []
    lines.append("/* Auto-generated by kernel_codegen.py -- DO NOT EDIT BY HAND. */")
    lines.append(f"package {PACKAGE};")
    lines.append("")
    lines.append("import jnr.ffi.Pointer;")
    lines.append("import jnr.ffi.annotations.Delegate;")
    lines.append("")
    lines.append(f"@FunctionalInterface")
    lines.append(f"public interface {name} {{")
    lines.append(f"    @Delegate {java_ret} call({', '.join(java_args)});")
    lines.append("}")

    out_path = output_dir / f"{name}.java"
    out_path.write_text("\n".join(lines) + "\n")
    return name


def emit_enum(cursor, output_dir):
    """Emit a constants class for a defined C enum."""
    name = cursor.spelling
    if not name:
        return None
    constants = [child for child in cursor.get_children()
                 if child.kind == CK.ENUM_CONSTANT_DECL]
    if not constants:
        return None

    lines = [
        "/* Auto-generated by kernel_codegen.py -- DO NOT EDIT BY HAND. */",
        f"package {PACKAGE};",
        "",
        f"public final class {name} {{",
    ]
    for constant in constants:
        lines.append(
            f"    public static final int {constant.spelling} = {constant.enum_value};")
    lines.extend([
        "",
        f"    private {name}() {{}}",
        "}",
    ])
    (output_dir / f"{name}.java").write_text("\n".join(lines) + "\n")
    return name


def emit_public_enum(cursor, output_root, spec):
    """Emit a public typed mirror for a selected C enum."""
    constants = [child for child in cursor.get_children()
                 if child.kind == CK.ENUM_CONSTANT_DECL]
    if not constants:
        return None

    package = spec["package"]
    name = spec["name"]
    lines = [
        "/* Auto-generated by kernel_codegen.py -- DO NOT EDIT BY HAND. */",
        f"package {package};",
        "",
        "/**",
    ]
    lines.extend(f" * {line}" if line else " *" for line in spec["javadoc"])
    lines.extend([
        " */",
        f"public enum {name} {{",
    ])
    for constant in constants:
        variant = constant.spelling
        if "constant_prefix" in spec:
            variant = strip_prefix(variant, spec["constant_prefix"])
            if spec.get("snake_case", False):
                variant = re.sub(r"(?<!^)(?=[A-Z])", "_", variant)
            if spec.get("uppercase_constants", True):
                variant = variant.upper()
        lines.append(f"    {variant}({constant.enum_value}),")
    lines.extend([
        "    UNRECOGNIZED(-1);",
        "",
        "    private final int discriminant;",
        "",
        f"    {name}(int discriminant) {{",
        "        this.discriminant = discriminant;",
        "    }",
        "",
        "    /** Returns the C enum discriminant. */",
        "    public int discriminant() {",
        "        return discriminant;",
        "    }",
        "",
        "    /** Returns the variant for {@code value}, or {@link #UNRECOGNIZED}. */",
        f"    public static {name} fromDiscriminant(int value) {{",
        f"        for ({name} variant : values()) {{",
        "            if (variant.discriminant == value) {",
        "                return variant;",
        "            }",
        "        }",
        "        return UNRECOGNIZED;",
        "    }",
        "}",
    ])

    output_dir = output_root / package.replace(".", "/")
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / f"{name}.java").write_text("\n".join(lines) + "\n")
    return name


def emit_function_signature(cursor):
    """Emit one Java interface method declaration for a C extern "C" function."""
    name = cursor.spelling
    ret = cursor.result_type
    args = list(cursor.get_arguments())

    java_ret = java_type_for(ret, is_field=False)
    if java_ret is None:
        return f"    /* TODO: unsupported return type for {name}: {ret.spelling} */"

    java_args = []
    for a in args:
        java_arg = java_type_for(a.type, is_field=False)
        arg_name = a.spelling or f"arg{len(java_args)}"
        if java_arg is None:
            java_args.append(f"/* unknown {a.type.spelling} */ Pointer {arg_name}")
        else:
            java_args.append(f"{java_arg} {arg_name}")

    return f"    {java_ret} {name}({', '.join(java_args)});"


def main():
    if len(sys.argv) != 3:
        print(f"Usage: {sys.argv[0]} <header.h> <output-dir>", file=sys.stderr)
        sys.exit(1)

    header = sys.argv[1]
    output_root = Path(sys.argv[2])
    out_dir = output_root / PACKAGE_DIR
    out_dir.mkdir(parents=True, exist_ok=True)

    idx = clang.cindex.Index.create()
    tu = idx.parse(
        header,
        args=[
            # Match kernel_helpers.c's build flags: ArrowFFIData is otherwise incomplete.
            '-DDEFINE_DEFAULT_ENGINE_BASE',
            '-I/usr/lib/gcc/x86_64-linux-gnu/10/include',
            '-I/usr/include/x86_64-linux-gnu',
            '-I/usr/include',
        ],
    )

    errors = [d for d in tu.diagnostics if d.severity >= 3]
    if errors:
        print(f"WARN: {len(errors)} parse errors", file=sys.stderr)
        for e in errors[:5]:
            print(f"  {e.spelling}", file=sys.stderr)

    # Pass 1: collect everything declared in our target header
    cursors = [c for c in tu.cursor.get_children() if is_in_target_header(c, header)]
    print(f"# cursors in target header: {len(cursors)}")

    # Pass 2: collect names of fully-defined structs (so we know what's opaque)
    defined_struct_names = set()
    for c in cursors:
        if c.kind == CK.STRUCT_DECL and c.is_definition():
            defined_struct_names.add(c.spelling)

    # Pass 3: emit
    structs_emitted = []
    callbacks_emitted = []
    enums_emitted = []
    public_enums_emitted = []
    fn_signatures = []
    opaque_handles = []
    skipped = []

    for c in cursors:
        try:
            if c.kind == CK.STRUCT_DECL and c.is_definition():
                emitted = emit_struct(c, out_dir)
                if emitted:
                    structs_emitted.append(emitted)
            elif c.kind == CK.STRUCT_DECL:
                # Forward declaration of an opaque handle's underlying struct
                # (cbindgen pattern). Handled via the typedef -> Pointer mapping;
                # nothing to emit here.
                pass
            elif is_function_pointer_typedef(c):
                emitted = emit_callback(c, out_dir)
                if emitted:
                    callbacks_emitted.append(emitted)
            elif is_opaque_handle_typedef(c, defined_struct_names):
                opaque_handles.append(c.spelling)
                # Don't emit a class; opaque handles map to plain Pointer in signatures.
            elif c.kind == CK.FUNCTION_DECL:
                fn_signatures.append(emit_function_signature(c))
            elif c.kind == CK.ENUM_DECL:
                emitted = emit_enum(c, out_dir)
                if emitted:
                    enums_emitted.append(emitted)
                public_spec = PUBLIC_ENUMS.get(c.spelling)
                if public_spec:
                    emitted = emit_public_enum(c, output_root, public_spec)
                    if emitted:
                        public_enums_emitted.append(emitted)
            elif c.kind == CK.TYPEDEF_DECL:
                # Other typedefs (struct aliases, primitive aliases) handled
                # implicitly via the type-mapper.
                pass
            else:
                skipped.append((c.kind.name, c.spelling))
        except Exception as e:
            print(f"  ERROR emitting {c.kind.name} {c.spelling}: {e}", file=sys.stderr)

    # Emit DeltaKernelLib aggregating all function signatures
    lib_lines = [
        "/* Auto-generated by kernel_codegen.py -- DO NOT EDIT BY HAND. */",
        f"package {PACKAGE};",
        "",
        "import jnr.ffi.Pointer;",
        "import jnr.ffi.types.size_t;",
        "import jnr.ffi.types.ssize_t;",
        "",
        "public interface DeltaKernelLib {",
    ]
    lib_lines.extend(fn_signatures)
    lib_lines.append("}")
    (out_dir / "DeltaKernelLib.java").write_text("\n".join(lib_lines) + "\n")

    # Summary
    print()
    print("=== Generation summary ===")
    print(f"Structs emitted:        {len(structs_emitted)}")
    print(f"Callbacks emitted:      {len(callbacks_emitted)}")
    print(f"Enums emitted:          {len(enums_emitted)}")
    print(f"Public enums emitted:   {len(public_enums_emitted)}")
    print(f"Function signatures:    {len(fn_signatures)}")
    print(f"Opaque handles:         {len(opaque_handles)} (mapped to Pointer)")
    print(f"Skipped cursor kinds:   {len(skipped)}")
    print(f"Output: {out_dir}")
    print()
    if skipped:
        from collections import Counter
        kinds = Counter(k for k, _ in skipped)
        print("Skipped kind breakdown:")
        for k, n in sorted(kinds.items(), key=lambda x: -x[1])[:5]:
            print(f"  {k}: {n}")


if __name__ == "__main__":
    main()

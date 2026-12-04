# Native FFI helpers

The cbindgen header is authoritative. This directory may adapt ABI representation only where the
Java/native invocation boundary cannot express the header directly.

- Add a C helper only for a concrete marshalling limitation such as a struct returned by value, a
  by-value callback argument, or an out-parameter representation.
- Prefix exported helper symbols with `kernel_`. Use implementation-neutral names and comments.
- Preserve kernel-rs ownership exactly. Comments on consuming helpers must state whether each input
  is borrowed or consumed on success and error.
- Keep `kernel_helpers.c`, `DeltaKernelLib`, and the Java caller synchronized in one change.
- Add layout, offset, enum, or signature assumptions to `kernel_abi_checks.c`; add executable
  coverage to `kernel_abi_checks_test.c` when a compile-time assertion is insufficient.
- Generate public Java mirrors of native enums from the cbindgen header in
  `codegen/kernel_codegen.py`. Do not maintain a second handwritten variant list.
- Run `./build-native.sh` from `unified-kernel/` to regenerate `delta_kernel_ffi.h` for the
  selected Rust revision.

The binding generator is `codegen/kernel_codegen.py`. Follow the scoped instructions in
`../src/main/java/delta/io/unified/internal/ffi/bindings/AGENTS.md`; generate into a temporary
directory and review the result rather than overwriting curated bindings.

Run the [standalone build and tests](../README.md#build-and-test) after changing a native helper.

# Unified Kernel

This tree owns core Kernel features and their Java binding to kernel-rs. Preserve kernel-rs
behavior, ownership, nullability, and error semantics. Use the commit in
[rust-kernel-revision](rust-kernel-revision) as the default ABI baseline.
Follow the existing Java implementation structure.

For changes to the Rust pin, ABI signatures or generated enums, consult
`native-ffi/AGENTS.md` and `src/main/java/delta/io/unified/internal/ffi/bindings/AGENTS.md`.
Use `PUBLIC_ENUMS` in `native-ffi/codegen/kernel_codegen.py` to identify affected public mirrors
outside the bindings package, including `delta.io.unified.exceptions.KernelError`.

## Follow existing code

Before choosing an implementation, inspect the closest existing implementation and its tests.
Reuse its conventions and helpers. Introduce a new abstraction or naming convention only when the
current change requires it, and explain the concrete reason. Keep changes local to the requested
behavior; preserve file layout, imports, and naming in code you are extending.

## API boundary

- Use kernel-rs concepts for public APIs and preserve their contracts. This does not require
  copying Rust's internal module or object structure into Java.
- Preserve native error discriminants and messages in kernel-rs-equivalent Java error types.
- Import Java standard-library types by their fully qualified name and use the short name in code.
- Document every public type and method. Keep Javadocs focused on caller-visible behavior,
  ownership, and lifetime; do not restate the declaration or describe FFI plumbing.
- Follow the existing `Impl` suffix where an interface and implementation already exist. Add an
  interface only for a concrete API need. Name FFI plumbing after its responsibility, such as
  `OwnedHandle` or `FfiScope`; avoid a new blanket type prefix or renaming existing helpers.
- Implement core operations, value models, and reusable engine support here. Keep native ownership,
  ABI normalization, and callback safety in the existing FFI helpers.

## Kernel handles

See [`OwnedHandle`](src/main/java/delta/io/unified/internal/ffi/OwnedHandle.java) for the
ownership contract on failure and close during a borrow.

- Wrap every owned kernel pointer in `OwnedHandle` immediately after a successful downcall. The
  wrapper must carry the exact destructor for that kernel handle type.
- Keep raw pointers local to bindings, callbacks, and the lexical body of a borrow. Never store an
  owned raw pointer directly in a long-lived object.
- Match the Rust signature explicitly: use `borrow`/`withHandle` for borrowed inputs, `consume` for
  consumed inputs, `replace` for consumed-and-replaced inputs, and `OwnedHandle.acquire` for newly
  returned handles.
- A null pointer is never a valid owned handle. Reject it at the downcall boundary.
- `close()` is the deterministic ownership boundary. Cleaner support is only a safety net.

## Downcalls and upcalls

- Allocate call-scoped native values with `FfiScope` and keep callback objects strongly
  reachable until the downcall returns.
- Decode `ExternResult` through `KernelErrors`. Failure operation names should identify the kernel
  operation being invoked.
- Arrange ownership before a consuming downcall so there is no interval in which neither Java nor
  kernel-rs owns the input.
- Never unwind Java exceptions through native frames. Use the callback's ABI failure signal.
  Use `UpcallGuard`/`UpcallTrap` for deferred rethrows. Contain log and metric consumer failures.
- Copy borrowed data that outlives a callback. Release resources the ABI transfers to Java.
  For example, `OpaqueEvalContext` receives a temporary pointer but owns the Arrow handles.
- Keep engine-scoped callbacks alive for the lifetime of the engine handle. Consume thread-local
  callback errors immediately on the downcall thread.

## Change checklist

1. Find the nearest existing operation and tests. For native changes, start from the cbindgen header
   for the pinned kernel-rs revision.
2. Update bindings and compile-time ABI checks together.
3. Add only the smallest native shim needed for a signature the invocation boundary cannot express.
4. Implement ownership and error decoding at the binding boundary, not in callers.
5. Use direct JUnit 5 tests for changed core behavior. For mixed-language operations, cover normal
   return, Rust failure, Java callback failure, and cleanup for the ownership transfers involved.
6. Run the [build and tests](README.md#build-and-test).
7. Update the [parity inventory](README.md#known-kernel-rs-parity-gaps) when capabilities change.

See [README.md](README.md) for cross-language calls and ABI gaps.

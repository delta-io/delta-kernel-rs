### rule_18: scoped unsafe operations establish their safety obligations

**Applies when:** Reviewing changed unsafe operations or changes to the ownership, lifetime,
aliasing, or thread guarantees on which an unsafe operation relies, including FFI callers.

**Question:** Does each unsafe operation appear in a narrowly scoped, documented `unsafe` block,
even inside an `unsafe fn`? Are its safety preconditions justified by the implementation and the
caller's documented obligations? Trace the relevant ownership, borrows, lifetimes, and thread use
through callers rather than prescribing one type pattern.

**A finding must show:** The unsafe operation and concrete safety obligation, plus either the
missing scoped justification or a permitted caller/state that violates its preconditions. For a
safety defect, explain the invalid access or other unsafe consequence; a documentation convention
alone follows the shared non-blocking convention policy. This check verifies each unsafe operation
and the facts needed to justify its safety. General adequacy of public safety documentation is
outside this rule's scope.

**Do not flag:** Bounded unsafe blocks whose documented preconditions are upheld, justified
reborrows, or shared ownership that retains the referenced allocation for its required lifetime.
`Send`, `Sync`, `Clone`, and typestate choices must fit actual use; no single combination is
mandatory for every mutable or immutable phase.

**Example input (illustrative):** An FFI wrapper consumes the only owning `Box<T>` for an object
and returns a raw pointer that the caller is allowed to use after the wrapper returns.

**Incorrect:** Take a pointer into the box, drop the box on return, and let the caller dereference
the dangling pointer.

**Correct:** Transfer the allocation with `Box::into_raw` under an explicit ownership/release
contract, and keep it alive until the caller's matching release operation reclaims it once.
Use narrowly scoped, documented unsafe operations when dereferencing or reclaiming that pointer.

**Basis:** Rust's
[unsafe operations](https://doc.rust-lang.org/reference/unsafe-keyword.html),
[`Box::into_raw`](https://doc.rust-lang.org/std/boxed/struct.Box.html#method.into_raw),
and Kernel's ownership/lifetime guidance in
[`ffi/AGENTS.md`](https://github.com/delta-io/delta-kernel-rs/blob/main/ffi/AGENTS.md#handle-rules).

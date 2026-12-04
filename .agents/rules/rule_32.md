### rule_32: public APIs have docs and usable caller contracts

**Applies when:** Reviewing new or changed public APIs, or changes to public API documentation,
especially unsafe APIs with caller obligations.

**Question:** Do public modules, types, traits, macros, functions, and methods have required doc
comments, and do those docs explain the information callers need to use the API correctly?
For unsafe APIs, keep safety obligations explicit in `# Safety` sections, including relevant
ownership and lifetime requirements.

**A finding must show:** The public item and the missing required documentation or caller
information. If callers need missing information to use the API correctly, identify that
information and explain what could go wrong without it. For unsafe APIs, identify the missing
safety requirement. A missing `# Safety` heading alone does not establish a safety defect.
Ordinary documentation omissions are nonblocking. The safety of the operation itself belongs to
correctness review. Do not create a second finding merely to restate a code defect as a docs issue.

**Do not flag:** Missing exhaustive parameter, return, or error inventories already clear from
the signature, types, or surrounding contract. `# Arguments`, `# Returns`, and `# Errors`
headings are optional. Document errors when they change caller behavior or recovery and are part
of the intended public contract, rather than listing propagated implementation errors.
Examples are not mandatory for every API. Require them where they clarify important usage or
invariants, with size and number appropriate to the API; a missing example alone does not
establish a safety defect. A runnable doctest can cover an invariant without a duplicate unit test.
Required public-item doc comments and usable safety obligations still apply.

**Example input (illustrative):** An unsafe public function `free_value(ptr: *mut Value)`
destroys a value with `drop(Box::from_raw(ptr))`, using the global allocator.

**Incorrect:** Document only "Frees the value." Callers cannot tell whether a borrowed pointer,
a null pointer, or a pointer already freed is accepted.

**Correct:** Include a `# Safety` section requiring a valid, initialized allocation of `Value`
obtained from `Box::into_raw` with the global allocator. State that the call takes ownership,
the allocation must not have been freed, and no aliases may access it during or after the call.
This excludes borrowed, null, and already-freed pointers and explains the ownership transfer.

**Basis:** Kernel's
[doc comments](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#doc-comments),
the shared project-guidance policy for convention-only findings, and Rust's
[`Box::from_raw` safety contract](https://doc.rust-lang.org/std/boxed/struct.Box.html#method.from_raw).

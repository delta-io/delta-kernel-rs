### rule_24: generality serves a present capability or extension contract

**Applies when:** Reviewing added type parameters, traits, dispatch alternatives, or configuration.

**Question:** Do the added type parameters, traits, implementation choices, or configuration options
support an existing operation or a documented way for consumers to extend the library? Could a
simpler design support the same uses with less complexity for callers or implementations?

**A finding must show:** The unnecessary alternatives or obligations, their concrete design cost,
and a simpler design that preserves the supported capability and extension contract. Inspect real
uses and contracts rather than imposing a minimum caller or implementation count.

**Do not flag:** A public extension point solely because it has one initial caller or
implementation, or a type parameter that enforces a useful constraint. Type parameters, trait
objects, and configuration options are not defects by themselves. Do not invent future callers
to justify or reject them.

**Example input (illustrative):** A private commit encoder supports only JSON output. Its callers
and supported contract need no other encoding.

**Incorrect:** Add a private encoding trait requiring JSON and binary methods, then make every
implementation supply an unsupported binary stub. The trait adds an obligation with no supported
operation behind it.

**Correct:** Use a private JSON encoding operation for that contract, without the binary method
or its stubs. Retain extension points where the supported contract actually requires them.

**Basis:** [Former speculative-generality criteria](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/.github/omnigent/reviewer/agents/architecture-reviewer/REVIEW.md#your-mission) (superseded by this rule),
and the connector extension contract and optional capabilities in
[`Engine`](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/kernel/src/lib.rs#L1178-L1207).

### rule_17: engine-independent code respects EngineData opacity

**Applies when:** Reviewing engine-independent Kernel code that reads engine data or consumes an
engine's batch iterator.

**Question:** Does engine-independent Kernel code access data through `EngineData` APIs without
downcasting to a concrete representation? Use visitors to extract row values, while allowing
supported trait operations such as `is_null` with `declarative-plans` to inspect nullness directly.
Does it consume the batches required by the operation rather than assuming one batch per file?

**A finding must show:** The engine-independent production operation, the representation or batch
assumption, and a permitted engine implementation or batch layout that causes a failed read or
incorrect result. Demonstrated production violations of this engine-abstraction contract remain
blockers under the existing severity policy.

**Do not flag:** Engine-owned conversions of that engine's own representation, including the
Arrow adapter in `kernel/src/engine/arrow_data.rs`, or downcasts in tests. Passing opaque data
through without reading rows need not invoke a visitor. An operation may stop early when its
contract permits it; the requirement is to consume all batches needed for its result.

**Example input (illustrative):** One file's read iterator returns two `EngineData` batches with
two and three relevant rows. An engine-independent operation must process all five rows.

**Incorrect:** Read only the first batch and return two rows, assuming the file fits in one batch.

**Correct:** Iterate through both batches and use the visitor APIs to process the required columns
from all five rows, without depending on either batch's concrete representation.

**Basis:** `EngineData` and `RowVisitor` in
[`kernel/src/engine_data.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/src/engine_data.rs),
the engine-owned Arrow conversion in
[`kernel/src/engine/arrow_data.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/src/engine/arrow_data.rs),
and the EngineData guidance in
[`AGENTS.md`](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#common-gotchas).

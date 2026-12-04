### rule_20: retained fields describe the redirected object

**Applies when:** Reviewing changed code that redirects returned or cached state to a different
object while retaining associated fields.

**Question:** After redirection, do the retained fields remain valid under the new object's
contract? Establish which properties transfer with the content and which describe the old object.

**A finding must show:** The old and new objects, the retained field, the violated field contract,
and the incorrect action or result a caller derives from it. A different object identity alone
does not prove a field is stale.

**Do not flag:** Retaining fields whose values remain valid for the new object, such as a content
size for a byte-identical copy. This check concerns changed redirection, not a general cache
invalidation or publication-acknowledgment audit. Checkpoint-specific hint applicability is outside
this rule's scope.

**Example input (illustrative):** Returned `FileMeta` describes object A, which has 100 bytes.
Changed code redirects `FileMeta.location` to object B, which has 240 bytes. A caller uses
`FileMeta.size` to choose its read range.

**Incorrect:** Retain A's size of 100, causing the caller to read only part of B.

**Correct:** Return B's location with B's size of 240 and a `last_modified` value valid for B.
Retaining 100 would be valid for a byte-identical 100-byte copy, provided other retained fields
also satisfy their contracts.

**Basis:** The location, size, and modification-time contracts of `FileMeta` in
[`kernel/src/lib.rs`](https://github.com/delta-io/delta-kernel-rs/blob/main/kernel/src/lib.rs).

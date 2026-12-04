# Protocol-derived column-writer campaign

This pass extends the abstract legal-commit relation with generated, default, and identity-column
obligations from the pinned [PROTOCOL.md](../protocol/PROTOCOL.md#generated-columns). The model,
adapter, and independent oracle were derived from that source. No Kernel implementation was
consulted to define these rules, and this campaign makes no Rust write-conformance claim.

## Formal scope

`Identity.lean` checks unordered generated batches with explicit nonnegative sequence indices.
Induction proves accepted values are unique, fit signed long, lie on the configured sequence,
exceed a present old threshold, and are bounded by the final directional watermark. The watermark
never moves backwards and is the old mark or an actual generated value. These bounds and origin
laws characterize the directional extremum. Freshness against old values follows when the old
watermark bounds them; the connected commit relation additionally checks live-column membership
without assuming that bound.

`ColumnLegalCommit` augments `ProtocolLegalCommit`. It checks generated expressions against every
semantically written row, including rewritten rows with `dataChange=false`. Metadata-only Add
refreshes do not inherently write rows. Defaults distinguish omitted/DEFAULT from explicit NULL;
column-addition commands cannot assign defaults to their newly added columns. Variant-default
metadata and identity configuration/watermark changes are checked in the same candidate version.
The executable additional checks are proved equivalent to this relation given base legality.
A nonempty Lean example establishes that the augmented relation admits an actual write.

SQL results, schema/column identity, write intent, affected cells and live column projections are
explicit semantic inputs. The adapter uses nullable scalar integers and a finite expression
vocabulary. Explicit-enabled identity writes check stable attributes and long bounds; detailed
generation semantics in that mode remain partial. Neither physical SQL/schema/row refinement nor
concrete transaction publication is established here.

## Measured finite coverage

Run after building Lean:

```sh
python3 formal/column_space.py --depth 3 \
  --report formal/diagnostics/column-writes-results.json
python3 -m unittest discover -s formal -p 'test_*.py'
```

The [machine-readable result](column-writes-results.json) records these dimensions:

| Dimension | Bounds |
| --- | --- |
| Identity start | -1, 0, 1 |
| Step | -2, -1, 0, 1, 2 |
| Previously generated seed index | absent, 0, 2 |
| Candidate index alphabet | 0, 1, 2, 3 |
| Batch length | every word of length 0–3, including permutations and repetitions |
| Proposed final watermark | directional extremum, absent, incorrect |
| Generated expressions | identity, NULL, zero, negate × NULL/-1/0/1 stored cells |
| Default cells | omitted/DEFAULT/explicit × NULL/value evaluations and results |

Results: **11,527 histories**, **740 accepted**, **10,787 rejected**, no Lean/Python disagreement.
Rejection counts per obligation can overlap. The Python identity oracle uses arithmetic, sets,
and `min`/`max`; it does not reuse Lean's recursive generator or watermark fold. Failed commits
retain the prior version, rows, and accepted observations. These invalid semantic histories are
negative tests, not Kernel defects.

The full Python suite has **96 passing tests**. Targeted column tests also cover signed long
endpoints/overflow in both directions, immutable identity attributes, explicit insertion,
NULL-safe generated cells, actual rewrites versus refreshes, new-column defaults, variant defaults,
legacy/feature support, malformed/incomplete meanings, and deliberately corrupted responses.
The Lean build includes all examples and the transitive axiom audit. A compatibility rerun of
the existing Rust read matrix passed **300 layout/batch comparisons across 28 histories**, with
zero differences in full/incremental/latest loading, reconciliation and typed-error observations.
Those are existing read tests, separate from the column campaign's zero Rust write comparisons.

## Findings and limits

Protocol review caught an overrestriction in the unfinished identity checker: it required values
within a batch to arrive in generation order. The protocol permits arbitrary order, so the checker
now compares every proposal with the committed threshold and computes the directional extremum.
Permutation regressions guard this distinction. A direct live-value freshness check also prevents
acceptance from depending on an unstated assumption about the old watermark.

**No new Kernel bug was found by this campaign.** It performs zero Rust write comparisons. Existing
read-path campaigns remain separate evidence, including their revision-specific findings and
bounds. [CONFORMANCE.md](../CONFORMANCE.md) and the
[source inventory](../PROTOCOL_INVENTORY.md) retain unmodeled requirements explicitly; complete
source indexing is not a complete semantic audit or a proof of Rust refinement.

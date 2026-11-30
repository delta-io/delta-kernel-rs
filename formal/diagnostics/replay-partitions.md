# Whole-range replay partitions

`ReplayPlans.lean` enumerates every exact replay partition from an eligible logical root to a
target, using individual authoritative commits or complete compacted intervals. Consuming a
compaction is optional. A range cannot be split at a checkpoint boundary or target, overlap a
previous segment, or fill a gap without covering every requested version exactly once.

`replayPlans_iff` proves enumeration sound and complete. The segment count is bounded by the
number of represented versions, which justifies finite enumeration. `PlanWitness.preserves_reconcile`
then proves content equivalence from every prior map, reusing the inductive reconstruction law.
It checks source actions, rather than trusting interval labels. These are protocol-level laws;
they encode no client discovery preference, cache, or executor.

The independent `replay_space.py` oracle walks an interval graph with an explicit stack. Its
seven-version history includes a partition directory that disagrees with actual partition values,
Add refresh, DV replacement/removal, domain deletion and a decreasing transaction identifier.
It varies all 128 raw-commit presence masks, all 16 combinations of four overlapping ranges,
checkpoint absent/present at version two, and all seven targets.

The [recorded result](replay-partitions-results.json) is 4,096 inventories, 28,672 queries and
12,714 exact plans, of which 5,184 use a compaction. There were no disagreements. Invalid range
contents and omitted suppressing file/domain tombstones have separate rejection tests.

```sh
python3 formal/replay_space.py --report /tmp/replay-partitions.json
```

Missing required raw commits still violate the producer's storage contract. An optional compacted
path can demonstrate reconstruction without validating that producer storage. Nonempty paths
also retain the target JSON for its provenance. This enumerates decoded representations; it does
not prove physical discovery or Rust consumption. Supported Kernel disables compactions, so the
separate [experimental campaign](log-compaction.md) remains necessary for dormant client paths.

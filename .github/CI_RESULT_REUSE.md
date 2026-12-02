# Reusing PR build results in the merge queue

`build.yml` can reuse a successful PR job when the merge queue candidate has the same tested
inputs. GitHub still owns queue ordering and requires the existing check names. Every matrix
job starts on its normal runner; a verified match skips compilation, tests, and cache operations
inside that job.

The supported jobs are Rust build/Clippy, native tests, rustdoc, and Miri. Format, FFI builds,
MSRV checks, coverage, semver, and PR metadata checks run normally. Semver has a different
comparison baseline on PR and queue events. FFI and MSRV also have moving package or tool inputs
that this verifier does not authenticate.

## What a match proves

A queue-only preflight executes `.github/scripts/ci_reuse.py` from the immutable queue base,
with read-only GitHub permissions. It requires:

- The queue targets `main`, and live `main` still equals the candidate's base revision.
- The candidate is a single squash commit directly on that base, for the current open PR head.
- The latest PR run of this repository's build workflow completed successfully on its first
  attempt. It belongs to the expected fork and branch.
- GitHub reports real executed source jobs and successful input-record steps. Check-only records,
  duplicate names, malformed records, missing pages, and ambiguous results are rejected.
- The recorded PR merge commit has exactly the expected base and PR-head parents. Its Git tree
  equals the queue candidate's Git tree.
- The `.github` Git subtree matches the trusted base in the PR head, tested merge commit, and
  queue candidate. Changes to workflows, helper code, or other CI policy require fresh work.

A source job records its identity in a GitHub-evaluated step name before cache restoration or
PR commands execute. This includes the actual checkout, base, PR head, and a runtime fingerprint.
The source workflow and helper must match the trusted policy before the record is accepted.
A PR-uploaded archive, label, or file cannot authorize reuse.

Each queue job independently compares its actual hosted image, OS, architecture, Rust compiler,
Cargo, and rustdoc with that source job. Build jobs also compare Clippy; Miri jobs compare Miri
and nextest; native tests compare nextest and the resolved `FFI_CHANGED` flag. That flag matters
because the pinned path filter uses different mechanisms on PR and queue events. The explicit
`RUSTUP_TOOLCHAIN` keeps checkout contents and nested directories from changing the selected
compiler after its identity is recorded.

Each queue job rechecks that the source run remains successful on its first attempt. A source
rerun or queue rerun uses fresh validation. A new queue candidate gets a new proof tied to its
own immutable commit and base. Advancing `main` never transfers an old proof to that candidate.

## Misses and failures

Normal validation is the default. No matching run, changed source/base/policy, another image or
compiler, missing component metadata, unsupported events, expired run data, and GitHub API
failures all request fresh work. The API client uses bounded read-only requests and rejects
redirects rather than forwarding the token.

The guard is best-effort. A separate GitHub-controlled step authorizes reuse only on a queue
event with a successful, nonempty trusted preflight and an actual successful guard outcome with
`reuse=true`. A PR-modified helper cannot authorize skipping work when preflight rejected its
policy. Every expensive step checks this authorization step's outcome. A crash, timeout, missing
output, or partial output runs the original steps. The identity
marker also requires a successful producer. Failed or skipped preflight jobs do not implicitly
skip their dependent build jobs. Cancelling the workflow still cancels validation and leaves
required checks blocking.

This is a result-reuse decision, not a Cargo artifact-cache hit. On a miss, the existing cache
restore/build/test path runs unchanged. On a hit, those cache operations are unnecessary.
All push-to-`main` cache writers and the separate benchmark cache warmer still run after merging.

## Activation and verification

The preflight reads the verifier from the queue base. If that base has no verifier, it returns
no proof and runs normal CI. This makes the introduction PR a cold start. Its own CI-policy
changes also prevent reuse. Later PRs can match once their CI policy equals `main`.

No branch-protection migration, new secret, write token, archive cache, or repository setting is
required. To disable reuse, skip the `ci-reuse` preflight job; absent proof runs fresh validation.

Run the verifier and workflow-contract tests with:

```bash
python -m pip install --no-deps PyYAML==6.0.3
python -m unittest discover --start-directory .github/scripts/tests --pattern 'test_*.py'
```

The workflow tests check the actual fresh-work expressions, matrix check names, producer ordering,
read-only permissions, and post-merge cache policy. Unit tests exercise API pagination, source
identity, altered inputs, reruns, malformed evidence, genuine-job checks, and failure fallback.
Hosted PR CI must also confirm that Actions records the dynamic identity step names and that the
fingerprint commands work on each supported runner. A successful queue reuse hit is observable
in the guard's log as `reusing matching successful PR job`.

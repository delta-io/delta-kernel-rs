# Merge queue CI result reuse

[build.yml](workflows/build.yml) reuses matching successful PR results for build/Clippy, native
tests, rustdoc, and Miri.

## How the merge queue reuses a PR job result

1. **Each participating PR job records what it tested.** Before running its workload, the job
   records the base SHA, PR-head SHA, checked-out commit, and a fingerprint of its platform,
   architecture, tool versions, and test selection in an Actions step name. The platform includes
   `ImageOS`, `RUNNER_OS`, and `RUNNER_ARCH`. The diagnostic log also records `ImageVersion`,
   which is excluded from fingerprint equality.
2. **One queue job verifies the PR build.** For a single PR queued on current `main`,
   **Find reusable PR build** runs the [verifier](scripts/ci_reuse.py) from the base commit.
   It retrieves the PR build's recorded step names through GitHub's Jobs API.
   The latest build for that PR must have passed on its first attempt and tested the exact base
   and PR head. The tested files must match the queue candidate, and the `.github` directory must
   match the base across all revisions. Every path named `build.rs` must also match the base in
   path, mode, object type, and SHA. If those checks pass, the verifier gives the queue jobs
   the PR run ID and the fingerprints indexed by job name. If verification fails or the queue
   run is a rerun, all jobs run normally.
3. **Each queue job compares its own inputs.** The job looks up its name in the verified PR build
   and compares the two fingerprints. If they match, the verifier checks once more that the PR run
   is still successful on its first attempt, then logs `would_reuse`. The workflow skips the
   matching workload. A job with missing evidence or different required inputs runs normally.

The `build.rs` check covers additions, changes, removals, renames, and mode/type changes.
Custom Cargo build-script paths, imported code, and other event-dependent workload code remain
outside this check. An unchanged symlink named `build.rs` also does not detect changes to its
target file. Incomplete or unavailable Git-tree evidence causes fresh validation.

Here, `X` is the PR build's base, `H` its PR head, `M` its tested merge commit, and `F` a job's
runtime fingerprint. GitHub retains the identity step name and the build/job conclusions:

```text
PR CI                    GitHub                         Queue preflight
  |                         |                                  |
  |-- record X, H, M, F --->|                                  |
  |-- build completes ----->|                                  |
  |                         |-- queue base + candidate ------->|
  |                         |<-- query main + PR state --------|
  |                         |-- main SHA + PR head ----------->|
  |                         |<-- fetch PR build + job records -|
  |                         |-- X, H, M, F + conclusions ----->|
  |                         |<-- query Git commit data --------|
  |                         |-- parents + file trees --------->|
```

Preflight requires `recorded X == queue base == current main`, along with the commit, file-tree,
and policy checks above. If the queue base or current `main` is `Y` instead of recorded `X`,
preflight rejects reuse and the queue runs fresh validation.

The identical-file-tree check includes `Cargo.lock`, manifests, and checked-in configuration.
Those files do not lock system libraries, linkers, or SDKs supplied by the hosted image. Reuse
across image revisions accepts that an image-specific compatibility failure may first surface
after merge. Pushes to `main` run fresh validation on the images assigned to those jobs.

For example, an image revision with the same platform and Rust tools can reuse a passing result.
A different `ImageOS`, architecture, or Rust compiler requires fresh validation for that worker.
GitHub reports the jobs under their usual check names.

## Enforcement and rollback

Reuse is enabled in the workflow. A verified match marks **Would reuse verified PR job** and
**Reuse verified PR job** successful, then skips the job's compilation, tests, and cache steps.
PR builds run fresh and publish their fingerprints. Pushes to `main` run fresh and populate
caches. A PR that changes the workflow or verifier runs fresh because the policy check rejects
its `.github` changes.

To pause reuse, set the shared **Reuse verified PR job** step's condition to `${{ false }}` and
update its authorization assertion in
[test_ci_reuse_workflow.py](scripts/tests/test_ci_reuse_workflow.py). Matching workers then run
fresh and the reporter counts zero reused jobs. The `CI_REUSE_MODE` variable does not control
the workflow.

## Check rollout results

After merge, the PR gets a comment if the queue verified a source PR build and at least one job
checked for a match. The comment links to the queue run and counts reused results out of the
jobs that checked. A rocket marks comments with actual reuse; a verified build with no reused
jobs reports zero. Historical observe-mode comments count predicted matches and say that the
queue ran the jobs again.

In **Find reusable PR build**, the preflight logs its decision once. In each supported job,
**Check for a matching job result** logs a `CI result reuse: ` JSON record with the decision,
reason, job name, source-run URL when known, and changed fingerprint dimensions on a mismatch.

Choose a window with fewer than 1,000 queue runs (GitHub's filtered search limit). Each attempt
header is followed by TSV rows for run ID, attempt, job, verifier, prediction, enforcement, and
final job outcome.

```bash
window=2026-12-01..2026-12-07  # replace with the rollout dates
api=repos/delta-io/delta-kernel-rs/actions
gh api --paginate "$api/workflows/build.yml/runs?event=merge_group&created=$window&per_page=100" \
  --jq '.workflow_runs[] | .id as $id | range(1; .run_attempt + 1) | [$id, .] | @tsv' |
while read -r run attempt; do
  printf '# run %s attempt %s\n' "$run" "$attempt"
  gh api --paginate "$api/runs/$run/attempts/$attempt/jobs?per_page=100" --jq '
    def step($n): [.steps[]? | select(.name == $n) | .conclusion][0] // "missing";
    .jobs[] | select(.name | test("^(docs$|build \\(|test \\(|Miri \\()")) |
    [.run_id, .run_attempt, .name, step("Check for a matching job result"),
     step("Would reuse verified PR job"), step("Reuse verified PR job"), (.conclusion // .status)]
    | @tsv'
done
```

For each job, divide successful reuse steps by first-attempt jobs that reached the verifier.
Count queue candidates with any or all jobs matching. A successful enforcement step counts an
actual hit. Keep cancellations, missing workers and reruns separate. Sample misses by reason
and runner. For historical observe runs, investigate every match whose fresh validation failed.
Compare total runner-minutes and elapsed time from queue arrival to the last required check,
including preflight and checks that always run.

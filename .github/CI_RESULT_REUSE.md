# Merge queue CI result reuse

`build.yml` can reuse successful PR results for build/Clippy, native tests, rustdoc, and Miri.
Every queue job still starts on its usual runner and reports its existing check name.

## Rollout

- **Observe (default).** Leave the repository Actions variable `CI_REUSE_MODE` unset. A verified
  match marks **Would reuse verified PR job** successful, then CI runs the full job.
- **Enforce.** Set `CI_REUSE_MODE=enforce`. A verified match also marks **Reuse verified PR job**
  successful and skips the job's compilation, tests, and cache steps. Unset it to resume observing.
- **Remove the rollout switch.** Once enforcement is permanent, remove
  `&& vars.CI_REUSE_MODE == 'enforce'` from the shared **Reuse verified PR job** step.

The verifier runs in both modes. Pushes to `main` still execute the full build and populate caches.

## What qualifies

The queue preflight runs the verifier from the immutable queue base with read-only permissions.
It checks the live `main` revision, the open PR, and the latest build run for the PR head in its
fork and branch. Both queue and source runs must be on their first attempt and the source run
must have succeeded. The tested PR merge commit must have the exact base and head as parents.
The single-parent queue commit must have the same base and file tree. The `.github` subtree must
match the base in the PR head, tested merge commit, and queue commit.

A source job records its checkout and runtime identity in an Actions step before running project
commands. Each queue job needs its own successful source record, compares its hosted image,
OS, architecture and installed Rust tools, and rechecks the source run. Native all-features
tests also compare the FFI path-filter result because it selects an additional test. An absent
source marker sends that job through fresh CI. Missing preflight evidence sends all jobs through
fresh CI, including on the PR that introduces the verifier.

The candidate's workflow YAML controls checkout, conditions, and commands. Changes to that YAML
still need workflow review. The base verifier authenticates the evidence consumed by those
conditions. Reuse assumes the validated workload depends on the tested files and recorded inputs.
Keep workloads that depend on the event, Git history, or mutable external state fresh unless the
verifier accounts for those inputs.

## Check rollout results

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

For each job, divide successful would-reuse steps by first-attempt jobs that reached the verifier.
Across queue candidates, count those with any or all supported jobs matching. A successful enforced-reuse
step counts an actual hit. Keep cancellations, missing workers and reruns separate. In observe mode,
investigate every match whose fresh validation failed and sample misses by reason and runner.
Compare total runner-minutes and elapsed time from queue arrival to the last required check,
including preflight and checks that always run.

The required `format` job runs the verifier and workflow-contract tests. To run them locally:

```bash
python -m pip install --no-deps PyYAML==6.0.3
python -m unittest discover --start-directory .github/scripts/tests --pattern 'test_*.py'
```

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

Observation starts once the [verifier](scripts/ci_reuse.py) is on `main` and a PR build has
recorded matching inputs. The introduction PR runs fresh. Pushes to `main` continue to populate
caches in either mode.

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
Count queue candidates with any or all jobs matching. A successful enforcement step counts an
actual hit. Keep cancellations, missing workers and reruns separate. In observe mode, investigate
every match whose fresh validation failed and sample misses by reason and runner.
Compare total runner-minutes and elapsed time from queue arrival to the last required check,
including preflight and checks that always run.

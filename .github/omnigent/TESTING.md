# Testing Omnigent before merge

Use the [reviewer authoring guide](AGENTS.md) to identify which behavior to test.
Test reviewer changes with a manual `workflow_dispatch` run. Normal PR and `/review` events use
the default branch's reviewer, so they do not exercise unmerged changes. See the
[reviewer README](reviewer/README.md) for architecture, input limits and output destinations.

## Choose a test

Record the candidate PR's exact head SHA, the fixture PR's expected head and review base (or
expected failure), and the expected result. For a stacked candidate, use that
PR's own head, including required ancestors; a later stack tip tests a different candidate.

Choose a fixture that exercises the change:

- Setup or dependencies: a nonempty diff, with actual model execution and a validated report.
- Publication: a designated test PR with a finding for the changed destination. No findings
  means finding publication remains untested. Check expected fallback or duplicate suppression.
- Stack boundaries: a child PR with a known immediate parent; inherited changes must be excluded.
  For ambiguous ancestry, expect resolution to stop before model execution and the Check Run to
  explain the boundary error. The scope unit tests also cover this failure.
- Patch routing. Start with a large [full patch](reviewer/README.md#input-limits) with a
  distinctive Unicode tail and a testable contradiction in the description. Check one full
  code copy per prepared or attempted task and no extra patch. After two eligible small
  commits, verify the update range and the extra full patch only for Docs. Compare the
  measured sizes with the fixture and verify the tail and its absence from other tasks in
  the local routing tests. Rerun unchanged for `metadata_only`, then force `full` at the same
  head. Compare a real fallback such as a changed base with the forced run. See the
  [recipient table](reviewer/README.md#how-a-subagent-task-message-is-assembled).

Keep the fixture unchanged if possible: dispatch accepts a PR number and reads its current head
during input collection. Another review of the same PR can cancel yours across workflow branches.

## Compare classifier rubrics

For changes to [complexity or risk scoring](classifier/rubric.py), use a read-only assessment.
Select real changes of similar size with different failure modes. Before running either rubric,
record each PR number, head, scoped base, expected scores and the behavior behind those scores.
Keep the expected scores out of model inputs. Separate examples used to tune the prompt from
cases reserved for evaluation. Distinguish provisional estimates from maintainer ratings.

Run each trusted revision in GitHub Actions from `.github/omnigent`. Use the `verify` job in the
[verdict workflow](../workflows/ai-verdict.yml) for the CLI setup, network allowlist and model
gateway environment. Grant only `contents: read`, `pull-requests: read` and `actions: read`. Supply
the job token as `GH_TOKEN`.

Keep `PR_NUMBER`, `BASE_SHA`, `HEAD_SHA`, `DEFAULT_BRANCH` and `MODEL` fixed across the pair. Set
`ASSESSMENT_ATTEMPT` to `GITHUB_RUN_ATTEMPT` and use a distinct `ASSESSMENT_PATH` for each output.
Actions supplies the repository and run metadata, `GITHUB_OUTPUT` and `GITHUB_STEP_SUMMARY`.
Run only `python3 -m classifier.assess`.

For each pair of `assessment.json` files, check the revisions and evidence digests, complete
coverage, positive model call counts and `reuse == "none"`. A successful job can still save an
unavailable assessment. Report those separately. Compare scores on cases where both returned a
judgment, especially disagreements that cross a reviewer threshold. Inspect the cited reasons
before treating a score difference as a regression.

## Check locally and publish the candidate

From the candidate checkout, run the `ai-review-config` checks with Python 3.12 and
`PyYAML==6.0.3` installed:

```bash
python3 -m unittest discover \
  --start-directory .github/omnigent/tests --pattern 'test_*.py'
```

These tests do not call models. Commit the candidate before live testing; dispatch cannot see
uncommitted files. The remaining commands use Bash and an authenticated GitHub CLI.

Use a maintainer account with write-or-higher permission on `delta-io/delta-kernel-rs`;
`AI_REVIEW_ALLOWLIST` does not authorize dispatches. Inspect the candidate before running it with
repository credentials. Push it to the canonical repository: fork-only branches cannot be
selected there, and forks do not inherit the [workflow configuration](../workflows/ai-review.yml).
Verify that configuration is present and that the remote's SSH identity can push workflow changes;
SSH and CLI authentication are separate.

Copy the candidate PR's full head SHA below. Choose a remote that pushes to the canonical repo.

```bash
AI_REVIEW_ACCOUNT=your-maintainer-login
AI_REVIEW_REPO=delta-io/delta-kernel-rs
AI_REVIEW_REMOTE=upstream
AI_REVIEW_SHA=replace-with-full-candidate-pr-head-sha
AI_REVIEW_PR=1234  # Fixture PR to review.
AI_REVIEW_REF="ci/ai-review-preview-${AI_REVIEW_SHA:0:12}-$$"

ai_review_gh() {
  local ai_review_token
  ai_review_token="$(gh auth token --user "$AI_REVIEW_ACCOUNT")" || return 1
  [ -n "$ai_review_token" ] || return 1
  GH_TOKEN="$ai_review_token" gh "$@"
}

ai_review_gh api user --jq .login
git remote get-url --push "$AI_REVIEW_REMOTE"
git status --short
test "$(git rev-parse HEAD)" = "$AI_REVIEW_SHA"
```

Resolve any mismatch, then push to a new preview ref. The empty lease prevents overwriting an
existing ref. Keep this ref unchanged until the run finishes.

```bash
git push --force-with-lease="refs/heads/$AI_REVIEW_REF:" \
  "$AI_REVIEW_REMOTE" "$AI_REVIEW_SHA:refs/heads/$AI_REVIEW_REF"
```

## Dispatch and verify

Use a designated fixture PR: live runs spend model quota and can publish PR comments and a
neutral `AI Review Summary` Check Run.

```bash
ai_review_gh workflow run ai-review.yml --repo "$AI_REVIEW_REPO" \
  --ref "$AI_REVIEW_REF" -f pr="$AI_REVIEW_PR" -f full_review=true
ai_review_gh run list --repo "$AI_REVIEW_REPO" --workflow ai-review.yml \
  --branch "$AI_REVIEW_REF" --event workflow_dispatch --limit 5 \
  --json databaseId,headSha,url,status,conclusion
```

This requests a full review. Omit `full_review` when testing
[incremental reviews](reviewer/README.md#repeat-reviews).

When the new run appears, select the one whose `headSha` matches the candidate. Use its ID for
all remaining commands:

```bash
AI_REVIEW_RUN=123456789  # Matching databaseId.
ai_review_gh run watch "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" --exit-status
ai_review_gh run view "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" --log
ai_review_gh run view "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" --web
```

Inspect the logs even if the run fails:

- Confirm `workflow_dispatch` and the candidate SHA in the run metadata and checkout log.
- Confirm the fixture head (`HEAD_SHA` in `Materialize PR source reference`) and selected base
  (scope-resolution log), and the selected mode in the `Review scope:` log. If the
  fixture moved, assess whether it still exercises the test.
- For live model tests, confirm `Install Omnigent`, `Validate AI reviewer runtime`, `Run AI review`
  and `Validate review output` all executed successfully. Green runs that skip models, including
  offline replays, do not establish live execution.
- For expected ancestry failures, confirm resolution stopped before model execution.
- On the actual reviewed commit, find the `AI Review Summary` check whose summary links to this
  run. Verify its report or expected diagnostic; a neutral conclusion alone proves neither.

Inspect the main Conversation comment and each finding's inline thread or Conversation fallback.
Match run URLs, timestamps, commit and comment IDs to this run. Compare the findings with the
expected result, including fallback behavior and duplicate suppression. The main comment must
link to confirmed finding comments; check logs for publication errors. See
[finding publication](reviewer/README.md#finding-comments-and-confirmed-comment-urls).

Output validation alone does not prove full input coverage or completion of every reviewer.
Open the Actions run summary. Compare the mode, deciding reason, revisions, task sizes and
dispatch attempts with the fixture. Check the published assessment for missed coverage.
A retry adds a send. An absent result remains unknown.

Record the candidate SHA, actual reviewed head/base and scope, run and comment links, results and
untested paths in the PR description. Distinguish live execution from replay. If the candidate
changes afterward, state which revision ran live and how later edits were checked.

## Clean up

Save the run/comment links and logs. After the run finishes, delete only your preview ref.
The exact-SHA lease rejects deletion if someone moved it. Keep PR branches and the workflow run.

```bash
git push --force-with-lease="refs/heads/$AI_REVIEW_REF:$AI_REVIEW_SHA" \
  "$AI_REVIEW_REMOTE" ":refs/heads/$AI_REVIEW_REF"
git ls-remote --exit-code --heads "$AI_REVIEW_REMOTE" "refs/heads/$AI_REVIEW_REF"
```

The final command should print no matching ref and exit with status 2.

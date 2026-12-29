# .github/CLAUDE.md

Workflow-authoring rules for GitHub Actions.

## Test AI reviewer changes before merge

For changes to `ai-review.yml`, reviewer helpers, instructions or dependencies, follow the
[pre-merge testing guide](omnigent/TESTING.md). Automatic reviews use the default branch's reviewer.

The `verify` and `approve` jobs in `ai-verdict.yml` run without installing Python packages.
Keep review-only dependencies out of the paths these commands use. A top-level import in a
shared helper runs before `verdict.py` selects a command. The
[verdict import test](omnigent/tests/test_verdict.py) checks startup with installed packages
disabled because `ai-review-config` installs PyYAML before running the suite.

## Triggers: restrict `push` to long-lived branches

The CI trigger events:

- `pull_request`: a commit is pushed to a branch with an open PR. Runs CI on the
  PR.
- `merge_group`: the merge queue builds a temporary `gh-readonly-queue/*` branch
  and tests the change as it would land on `main`.
- `push`: a branch ref is updated. We only want this for the long-lived branches
  (`main` and `release/**`), i.e. the post-merge run once a PR lands.

We want CI on `pull_request`, on `merge_group`, and on `push` to a long-lived
branch: one run per stage. A bare `push` trigger instead duplicates two of these:

- `push` + `pull_request`: a branch pushed directly to this repo (a maintainer
  branch, not a fork) fires both. Fork PRs avoid this because the `push` lands on
  the fork, not on this repo.
- `push` + `merge_group`: the merge queue's push to the `gh-readonly-queue/*`
  branch fires both.

Restricting `push` to long-lived branches drops the redundant `push` in each
case:

```yaml
on:
  push:
    branches: [main, "release/**"]
  pull_request:
  merge_group:
```

## Merge queue result reuse

[ci_reuse.py](scripts/ci_reuse.py) defines which PR job results the queue can reuse.
[CI_RESULT_REUSE.md](CI_RESULT_REUSE.md) covers rollout and monitoring. Preserve existing matrix
check names. The required `format` job runs the verifier and workflow tests. To run them locally:

```bash
python3 -m pip install --no-deps PyYAML==6.0.3
python3 -m unittest discover -s .github/scripts/tests
```

## Never `paths`/`paths-ignore` a workflow whose jobs are required checks

Do NOT add `paths` or `paths-ignore` filters to a workflow whose jobs are required
status checks (most of `build.yml`). When a path filter skips the whole workflow,
the required checks never report, and the PR stays blocked on "Expected, waiting
for status" indefinitely. A skipped workflow is not the same as a passing one.

## Supply chain security: `--locked`

Every `cargo` command in CI that resolves dependencies MUST use `--locked` to
enforce the committed `Cargo.lock`. This prevents CI from silently picking up a
newer (potentially compromised) transitive dependency. If `Cargo.lock` is out of
sync with `Cargo.toml`, the build fails immediately, forcing dependency changes to
be explicit and reviewable. See the top-level comment in `build.yml` for full
rationale. Commands exempt from `--locked`: `cargo +nightly fmt` (no dep
resolution), `cargo msrv verify/show` (wrapper tool), `cargo miri setup` (tooling
setup).

## Rust API checks

Result alias and public signature changes need doctests and user-guide example compilation in
addition to workspace checks. Root workspace commands exclude `integration-tests`.
Validate that workspace separately with its supported Arrow features.

## Action safety

When writing any github action, consider safety including mitigating common attack
vectors such as expression injection and pull request target attacks.

```yaml
# The code below is vulnerable to expression injection
run: |
    echo "Comment: ${{ github.event.comment.body }}"

# To mitigate instead use environment variables
env:
    COMMENT_BODY: ${{ github.event.comment.body }}
run: |
    echo "Comment: $COMMENT_BODY"
```

## Release tooling checks

The `release-tooling` job in `build.yml` fetches full history and tags because release branches
verify the pending changelog against every PR since the previous Kernel release. Keep
`fetch-depth: 0` on that checkout. The regression tests run on every pull request, while live
verification is restricted to branches whose names start with `release/`; otherwise the window
between merging a release PR and pushing its tag could block unrelated pull requests.

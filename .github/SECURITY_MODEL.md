# Benchmark workflow security model

Scope: [`benchmark.yml`](workflows/benchmark.yml) executes the PR merge commit;
[`benchmark-post-comment.yml`](workflows/benchmark-post-comment.yml) updates its result comment.

## Authorizing requests

Automatic non-draft PR runs select Rust only. Manual `/bench` requests, including requests for
fork PRs, require the comment event sender to currently have repository `write`, `maintain`, or
`admin` permission. The authorization job checks the GitHub API before the execution job can join
its cancellation group. An unauthorized comment therefore cannot start measurements or cancel an
existing run. Comment author associations are not permission checks.

The request job validates the PR number, head SHA, merge SHA, and base ref before emitting outputs.
Execution checks out that immutable merge SHA and verifies its second parent is the authorized
head before running PR code. A head update between authorization and checkout fails closed.

## Running untrusted PR code

PR build scripts, Cargo configuration, Maven plugins, native code, and benchmark formatters are
untrusted. Benchmarking necessarily executes them on disposable GitHub-hosted runners.

- Workflow permissions default to `{}`; execution grants only `contents: read` and receives no
  repository secrets. Do not grant write permissions or pass other secrets to this job.
- Checkout uses `persist-credentials: false`. Comparison tooling and JDK installation happen
  before PR checkout.
- Execution has a bounded job timeout. Comment arguments are data, not shell source; regex filters
  also follow an end-of-options delimiter when passed to Criterion.
- The execution job uses `cache-mode: read`. This is a server-enforced restriction on scoped cache
  tokens, including for `issue_comment` runs in default-branch context. A cache action's `save-if`
  setting alone is not an authorization boundary. Only the trusted `push: main` warming job uses
  `cache-mode: write`. Authorization and posting jobs use `cache-mode: none`.

See GitHub's [cache access contract](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching#controlling-cache-access-with-cache-mode).
Do not remove these token restrictions or assume read-only `GITHUB_TOKEN` also restricts the
separate runtime artifact/cache credentials. PR code can modify its own files, outputs, results,
and artifacts; the performance gate is a regression signal, not a security attestation.

## Selecting the comment target

The posting workflow runs trusted default-branch YAML. Its read-only resolver verifies the
originating run's repository, workflow path, and attempt using the GitHub API before selecting a
PR. A workflow name or artifact is insufficient proof of origin.

- For `pull_request` runs, use GitHub's run/PR association, with a head-branch lookup fallback for
  fork events that omit it. Verify the current PR's head SHA, repository, and branch match the
  run, and its base repository is this repository. Ignore PR-authored run names and artifacts.
- For `issue_comment` runs, the default-branch authorization job records the validated PR number
  and head SHA in its step name. Read that GitHub-owned job record from the exact run attempt and
  match its number to the trusted run name. PR execution runs in a different job and cannot edit
  these records. Never use artifacts uploaded by the PR execution job to select a target,
  regardless of when that job uploads them.

Only an open PR with the expected current head proceeds. Posting rechecks that head after acquiring
its per-PR concurrency group. Both success and failure paths share that group and create or replace
one marker-identified comment. Canceled runs do not update it. There remains an unavoidable race if
the head changes after the final API check and before the comment API call.

## Handling result artifacts

The write-capable posting jobs never check out or execute PR code. They download the report from
only the validated originating run into a separate temporary directory, validate its size and
stable marker, and pass a regular report file as comment data to pinned actions. Artifact contents,
Markdown, workload names, and claimed benchmark results are
untrusted; they never select the target PR or become shell commands. GitHub renders and sanitizes
the Markdown, but PR authors can still forge their own report text or links. Treat it accordingly.

Changes to the `issue_comment` controller or the posting workflow take effect from the default
branch. Local regression tests cover their authorization and resolution decisions before merge;
PR-event runs can additionally validate the execution workflow on GitHub.

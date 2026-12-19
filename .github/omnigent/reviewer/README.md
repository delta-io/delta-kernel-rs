# AI review architecture and terminology

[`ai-review.yml`](../../workflows/ai-review.yml) runs an orchestrator model and specialist review
models. Python prepares their inputs and output requests; workflow steps create GitHub comments
and Checks. This document defines those responsibilities and the text exchanged.
See the [workflow map](../README.md) for how review, verdict and classification fit together.
For changes to the reviewer, see the [authoring guide](../AGENTS.md).
Contributor disclosures belong in [`AI_POLICY.md`](../../../AI_POLICY.md).

## Request a review

Post `/review` on a PR, on its own line. It posts findings on changed lines where possible.
If the last completed review covered B and the head is D, an eligible update reviews B...D.
Docs also checks the PR text against the full change. The same base and head need only that
text check. Use `/review full` to force a full code review, even at the same head. See
[Repeat reviews](#repeat-reviews) for automatic fallbacks.

Automatic reviews run inline when a non-draft PR is opened, reopened or marked ready for review.
Pushes do not request another review. Comment commands require write-or-higher permission or an
`AI_REVIEW_ALLOWLIST` entry. In the Actions "AI PR Review" workflow, users with write-or-higher
permission can also dispatch a run with `pr` and `full_review` (default `false`). Unknown comment
options fail the run.

## From request to publication

A GitHub event, a review command or a manual request starts the workflow. GitHub Actions
runs the Python helpers. Omnigent starts model sessions, supplies their tools and carries
messages between them. The orchestrator assigns work and combines the results. Both
orchestrator boxes below represent that same session.

[1. Review range](#repeat-reviews) ·
[2. Task assembly](#how-a-subagent-task-message-is-assembled) ·
[3. Reviewer sessions](#review-flow) ·
[4. GitHub publication](#github-comments-and-checks)

```text
+-------------------------------------------+     +-------------------------------------------+
| TRUSTED WORKFLOW REVISION                 |     | GITHUB AND REFERENCE DATA                 |
+-------------------------------------------+     +-------------------------------------------+
| Workflow, Python helpers, config.yaml,    |     | PR title, description, diff, past reviews |
| REVIEW.md, shared rules and AGENTS.md     |     | and source from the PR and Delta          |
+-------------------------------------------+     +-------------------------------------------+
                      | instructions and tools                          | review data
                      +------------------------+------------------------+
                                               v
             +-------------------------------------------------------------------+
             | [1] GITHUB ACTIONS WORKFLOW  /  Select the review range           |
             +-------------------------------------------------------------------+
             | Resolve the base and head. Check the last completed review.       |
             | Choose a full, incremental or metadata-only review.               |
             +-------------------------------------------------------------------+
                                               | mode, revisions and selected changes
                                               v
             +-------------------------------------------------------------------+
             | [2] GITHUB ACTIONS WORKFLOW  /  Prepare the tasks                 |
             +-------------------------------------------------------------------+
             | prepare_reviewer.py expands the instructions for each role.       |
             | Python saves the PR data and patches on the Actions runner        |
             | and starts Omnigent with the orchestrator's task.                 |
             +-------------------------------------------------------------------+
                                               | role instructions and initial task
                                               v
             +-------------------------------------------------------------------+
             | ORCHESTRATOR MODEL SESSION                                        |
             +-------------------------------------------------------------------+
             | Select reviewers and write an assignment for each one.            |
             +-------------------------------------------------------------------+
                                               | sys_session_send with role and assignment
                                               v
             +-------------------------------------------------------------------+
             | OMNIGENT DISPATCH  /  child_task.py                               |
             +-------------------------------------------------------------------+
             | Append shared PR data and any inputs specific to the role.        |
             | Only Docs gets an extra full patch, and only outside full mode.   |
             +-------------------------------------------------------------------+
                                               | one task per selected reviewer
                                               v
             +-------------------------------------------------------------------+
             | [3] REVIEWER SUBAGENTS  /  Separate model sessions                |
             +-------------------------------------------------------------------+
             | All modes       Docs checks the PR title and description.         |
             | Code reviews    Claude maintainer and Codex maintainer            |
             |                 Specialists as needed for architecture, tests,    |
             |                 Delta protocol and error validity                 |
             +-------------------------------------------------------------------+
                                               | findings and coverage gaps
                                               v
+-----------------------------------------------------+     +---------------------------------+
| ORCHESTRATOR MODEL SESSION                          |     | CHECKER SUBAGENT                |
+-----------------------------------------------------+     +---------------------------------+
| Merge duplicates and keep all reporters.            |     | disprove-reviewer               |
| Send one batch of claims that need checking.        |---->| Check evidence and scope.       |
| Apply the verdicts and write the final report.      |<----| Return a verdict per claim.     |
+-----------------------------------------------------+     +---------------------------------+
                                               | report if required checks pass
                                               v
             +-------------------------------------------------------------------+
             | [4] GITHUB ACTIONS WORKFLOW  /  Validate and publish              |
             +-------------------------------------------------------------------+
             | Validate the report. Post or reuse finding comments and update    |
             | the main comment. Attempt a neutral AI Review Summary Check.      |
             +-------------------------------------------------------------------+
                                               |
                      +------------------------+------------------------+
                      v                                                 v
+-------------------------------------------+     +-------------------------------------------+
| GITHUB  /  Conversation and Files changed |     | GITHUB  /  Checks                         |
+-------------------------------------------+     +-------------------------------------------+
| The main comment links to discussions.    |     | The Check shows the review or explains    |
| Its completion stamp lets the next review |     | why it was unavailable. The Check alone   |
| reuse the base and head in step [1].      |     | cannot establish a review baseline.       |
+-------------------------------------------+     +-------------------------------------------+
```

Open the **AI PR Review** Actions run summary for the mode, deciding reason, revisions and input
sizes. Compare the prepared orchestrator task with actual child send attempts. Role instructions
are separate from task totals. A retry adds another copy to the aggregate across sessions.
A send can fail before startup. Read the assessment for reported coverage and gaps.
Missing measurements stay unknown and do not affect publication.

## AI PR Verdict (`/verdict`)

[`ai-verdict.yml`](../../workflows/ai-verdict.yml) approves a PR once it has completed AI review
and all feedback has been addressed. It never reruns the review. A maintainer registers a dedicated
GitHub App (for example, `delta-kernel-final-review`) with webhooks disabled and **Pull requests:
Read and write**, installed on this repository. Set the Actions variable `FINAL_REVIEW_APP_ID` to
the App's **client ID**. Create the GitHub Environment `final-review`, restrict its deployment
branches to the default branch, and store the App's PEM private key there as
`FINAL_REVIEW_APP_KEY`. Only the `approve` job runs in that Environment. The workflow reuses the AI
gateway configuration and `AI_REVIEW_ALLOWLIST`. Enable stale approval dismissal in branch
protection if a new push should invalidate approvals (this repository does not enforce this as it
breaks the "approval with nits" workflow); code-owner review is still required.

Post `/verdict` on its own line (requires write-or-higher permission or an allowlist entry), or
dispatch the workflow with `pr` (requires write-or-higher permission). Both fail at once if
`FINAL_REVIEW_APP_ID` is unset. Run `/review` first if the current head has no completed review. A
`/verdict` comment runs from the default branch, so it works for PRs that target other branches; a
manual dispatch must itself run on the default branch.

```mermaid
flowchart TD
    A["/verdict comment or workflow_dispatch"] --> B["authorize: permission or allowlist, App configured"]
    B --> C["verify (read-only): open non-draft PR with completed AI review on head and base?"]
    C -->|"no, stacked, or open Blockers / Should Fixes"| R["report: post Not Approved comment"]
    C -->|yes| D["All review threads resolved?"]
    D -->|no| R
    D -->|yes| E["Tool-free claude -p checks every feedback entry against patch, source, title, description"]
    E -->|"unsubstantiated, timeout or error"| R
    E -->|verified| F["approve (environment final-review): recheck PR and discussion"]
    F -->|changed| G["Job fails"]
    F -->|unchanged| H["App APPROVE pinned to head commit"]
    H --> I["Assess reviewer count"]
    R -->|withheld verdict posted| I
    I --> J["Publish observation"]
```

| Job | Token and secrets | Responsibility |
| --- | --- | --- |
| `authorize` | `GITHUB_TOKEN`, comment reaction only | Parse `/verdict`, check permission or allowlist. |
| `verify` | Read-only `GITHUB_TOKEN`, gateway key | Run the checks below and emit a fingerprint or a failure comment. |
| `report` | `pull-requests: write`, no secrets, no checkout | Post the Not Approved Conversation comment. |
| `approve` | `final-review` Environment App key | Recheck, then submit the approval. |
| `classify` | Read-only `GITHUB_TOKEN`, gateway key | Assess the change after either completed verdict. |
| `publish_classification` | `pull-requests: write`, no model or App key | Recheck evidence and update the [experimental count](#kaptain-kernel-classification). |

The `verify` job requires the newest trusted AI review comment for the PR's current head, full
or incremental, to be complete with zero Blockers and zero Should Fixes; Nits do not block, but
must be resolved. If `OMNIGENT_BOT_APP_ID` is set, set `OMNIGENT_BOT_LOGIN` to that App's login,
or verification fails because it cannot recognize the review comment. The review's base must equal
so a base-branch merge since the review needs a fresh `/review`. A PR whose description declares
a stack parent that is not yet merged is never approved, whether it targets `main` or the
parent's branch. A metadata-only `/review` (no code change since the previous review of the same
head) cannot clear code Blockers or Should Fixes that an earlier review of that head reported;
run `/review full` for that. Every review thread, including outdated ones, must be resolved.

A tool-free model then classifies each public conversation comment, review body and inline
comment, in chronological order, against the PR title and description, the final patch and
pinned source around inline comments. The AI review's "Out of scope / existing issues" notes are
not sent to it. Python enforces these checks deterministically:
- A `fixed` decision needs a verbatim whole-line quote from the evidence it names, and
  feedback on a file line can only be fixed by patch or source evidence, never by the title or
  description.
- A `withdrawn` decision must cite a strictly later comment by the same reviewer, in the same
  thread for inline comments.
- A `nit_declined` decision needs a Nit, and a strictly later reply in the same thread with a
  substantive reason, not a bare "resolved".
- A base-side comment on a file the patch does not touch is read at the reviewed head, and a
  file absent there is reported as absent.

The model still judges whether a comment asks for any fix (`no_request`), whether a
conversation or review comment asks for a code change or a metadata change, and whether quoted
code substantively satisfies a request. Conversation comments and review bodies have no
thread-resolution state, so these judgments are what clear them. Human `CHANGES_REQUESTED`
reviews and code-owner approvals remain enforced by branch protection. The `approve` job
rechecks the title, description, discussion and commit, then submits an approval pinned to that
SHA. Concurrent approvals for one PR are serialized.

When `verify` withholds approval, `report` posts a comment with the reason and links to each open
thread or unsubstantiated comment; trusted bot comments of this kind are ignored by later runs.
An App approval is a point-in-time assessment: a later failed `/verdict` says so in its comment
but does not revoke an earlier approval, so check the latest discussion before merging.
After fixing what the comment lists, post `/verdict` again. Changed code needs a fresh
`/review` first.
Configuration errors, and an `approve`-time recheck that finds the PR or discussion changed, fail
the job instead of posting a comment. The Actions log records each step.

## Kaptain Kernel Classification

After `/verdict`, look for `human-reviewers: 0`, `human-reviewers: 1` or `human-reviewers: 2`
in the PR sidebar. This experiment suggests how many people to ask for review. The number is
the total for the assessed change. A human approval leaves it alone. Zero grants no approval.
GitHub's merge requirements and reviewer assignments stay the same.

Under the default policy, only authors with write access to the target repository can receive
zero. A maintainer can request a verdict on a contributor's PR. The count still depends on
the contributor's permissions. The AI review allowlist grants access to review commands and
has no effect on this minimum.

1. Open a ready PR or post `/review`. The review alone produces no count.
2. Post `/verdict`. Both an App approval (including a repeat) and a **Not Approved** verdict
   refresh the count. An authorized manual verdict works the same way.
3. After a push, the previous label stays visible. Check the commit in **Show evaluation**.
   Run `/review` and then `/verdict` to refresh the same comment. For example, adding a public
   method might suggest one reviewer. Sharing ownership of its executor might raise that to two.
   Splitting out the executor can bring the count back to one.

### Example report

**[Experimental] Kaptain Kernel Classification: 2 human reviewers required**

Sharing an executor changes who controls shutdown (complexity 5/5).

<details>
<summary>Show evaluation</summary>

| Criterion | Assessment | Reviewers |
| --- | --- | ---: |
| **Complexity** | **5/5 · Architectural** | **2** |
| Risk | 3/5 · Moderate | 1 |
| Uncertainty | 2/5 · Low | 0 |
| Additive public API | Yes | 1 |
| Breaking public API | No | 0 |
| Persisted data changes | No | 0 |
| Security concerns | None identified | 0 |
| Change size | 412 changed lines | 1 |
| Author write access | Yes | 0 |
| **Final classification** | **Highest applicable count** | **2** |

[Classification policy](#classification-policy) · Assessed commit `a4608b3` · Workflow run

Informational only. GitHub merge rules are unchanged.

</details>

The live report links the explanation to evidence, and the policy, commit and run to their
exact revisions. Expanding it shows every minimum. Bold rows tie for the highest positive count.

### What the model judges

The [rubric](../classifier/rubric.py) assesses the whole change separately from the work
that remains. A settled change can still require two reviewers. The remaining-work rating ranges from
settled (1) through a specific fix or check (2), an expert decision (3), cross-area agreement
(4) and an open design decision (5). Insufficient evidence can leave it unrated.

If the change includes golden files, [summarize_tests](../classifier/golden.py) asks for
a finding per test fragment. Python checks coverage and extracts quotes from the supplied
lines. The main assessment receives the findings and the remaining patches. Moves between
tests and production keep the raw patch.

Complexity measures how many behaviors the reviewer must reason about together. Risk measures
the consequences of a plausible failure in the changed behavior. Both scores use Kernel examples
in the rubric. A severe bug in the original code does not automatically make its fix high risk.

The model selects numbered sources from the evidence packet. Python resolves each ID to the
supplied file or discussion link before saving the answer. Every change score or flag needs a
file citation. An unknown ID, an empty reason or a discussion-only code citation can trigger
one correction. The same retry covers low-confidence settled ratings and generic requests
to check readiness. The retry names the failing field and rule. It must preserve all scores,
API and persistence flags and security status. A second failure or conflicting answers yield
no recommendation.

Every security assessment must cite a changed file, even when the model identifies no concern.
A security concern requires human review and raises a numeric remaining-work rating to at least
3. An unrated assessment must explain which evidence is missing.

### Classification policy

If any row calls for two reviewers, suggest two. If every row allows zero, suggest zero.
Otherwise, suggest one. Python applies these defaults from [`Policy`](../classifier/policy.py).
A dash means that row never calls for that count under the defaults.

| Criterion | Possible values | 0 reviewers | 1 reviewer | 2 reviewers |
| --- | --- | --- | --- | --- |
| Complexity | 1 (mechanical) to 5 (architectural) | 1 | 2-3 | 4-5 |
| Risk | 1 (negligible) to 5 (critical) | 1-2 | 3 | 4-5 |
| Uncertainty about impact | 1 (very low) to 5 (impact unclear) | 1-2 | 3-4 | 5 |
| Adds a public API | Yes or no | No | Yes | - |
| Breaks a public API or documented contract | Yes or no | No | - | Yes |
| Changes persisted data or metadata | Yes or no | No | - | Yes |
| Security concerns | None, sensitive or uncertain | None | Sensitive or uncertain | - |
| Change size | Additions + deletions | 0-300 | 301-600 | 601 or more |
| Author has repository write access | Yes, no or unverified | Yes | No or unverified | - |

**Which lines count?** Even after an incremental review, Python counts every addition and
deletion in the full scoped diff. A replacement counts twice. A pure rename adds zero.
Inherited stack changes are excluded. Tests, golden outputs, documentation and generated
files all count before any model summaries. A missing or incomplete diff yields an unavailable
count. A small change can still require two reviewers if a mistake could corrupt data.

For example, 200 additions and 101 deletions require at least one reviewer. Splitting out one
line brings the size row to zero. The PR still needs one if it adds a public method.

Unverified access requires at least one reviewer even if the configured minimum for authors
without write access is zero. A label, comment or saved assessment cannot authorize a merge.

### Read-only assessment

The [assessor](../classifier/assess.py) compares the verified head with the
[review base](#pr-change-patch-and-stacked-prs).
It matches each file to its diff section, checks additions and deletions, and links removed
or renamed paths to the merge base. If another file takes a renamed file's old path,
each revision gets its own source ID and the saved citation must include its exact URL.
The assessment step logs the failing field and rule for rejected citations without logging
the rejected answer. The failure artifact records only the category and run metadata.
Missing patches, binary changes and comparisons at GitHub's file limit leave the count
unavailable. The model receives human discussion, including replies to bots. Command-only
comments and bot messages stay out of the assessment. Changed paths select directory rules
and task-specific guides from the trusted checkout. An edit to a selected guide invalidates
cached judgments even if the PR head stays the same.

The [artifact reader](../classifier/record.py) accepts history from a matching default-branch
verdict run and attempt. The report's `run` orders publications. Its `source` identifies the
artifact to try. Missing or invalid history means a fresh assessment. The revision, scope,
diff, guidance, discussion, citation sources, model and rubric must match to reuse the answer.
A human correction can change every judgment. An edit to a comment counts even if its URL
stays the same.

Every assessment checks the author's permission in the target repository. Only `write`,
`maintain` and `admin` qualify for zero under the default policy. Reuse avoids model calls
and still applies the current policy and permissions.

GitHub reads and model calls share a 13-minute budget starting at assessor startup.
Each request is limited to the time left. Model calls also have a 300-second limit.
The versioned `assessment.json` binds the result
to the PR, revision, workflow run and attempt. If the answer exceeds the saved record limit,
the assessor saves a compact failure. An invalid current artifact yields an unavailable
count. A superseded attempt signals `skip=true`. Unreadable publication order stops the
assessment with a diagnostic in the Actions summary.

### Tune and replay

Set `max_lines_for_zero` and `max_lines_for_one` to nonnegative, inclusive limits in ascending
order. Raising either permits larger changes in that band. For model scores, increase
`max_*_for_zero` to allow more zeros or increase `*_for_two` to require two less often.
Score cutoffs range from 1 to 5. Two wins if score ranges overlap. The remaining minimums
accept 0 to 2, except `security_minimum`, which accepts 1 to 2.

**Observe the effect of size.** In successful `assessment.json` files, `size_raised_count`
is true only when removing the size rule would lower the recommendation. Count each assessed
revision once. The Actions summary also shows the line totals in `sources.line_counts`.
These path-based estimates group golden outputs, tests, docs, generated files and other files.
Inline tests share the implementation's path. Category estimates never affect the total.

Compare saved examples before editing `Policy` and increment `POLICY_VERSION` when its
defaults change. For example, download the run's
`classification-pr-{pr_number}-{run_id}-{run_attempt}` artifact and run this from the repo root
beside the extracted `assessment.json` file.

```bash
PYTHONPATH=.github/omnigent python3 - <<'PY'
import json
from dataclasses import replace
from pathlib import Path
from classifier.policy import Policy, recommendation
from classifier.rubric import policy_inputs

record = json.loads(Path("assessment.json").read_text())
policy = Policy(**record["policy"])
for candidate in (policy, replace(policy, max_lines_for_one=800)):
    print(recommendation(policy_inputs(record), candidate,
                         author_write_access=record["author_write_access"],
                         lines_changed=sum(record["sources"]["line_counts"].values())))
PY
```

With the larger limit, a 700-line change contributes one. A risk score of 4 still contributes two.
Changing the scoring instructions requires a `RUBRIC_VERSION` bump and fresh model judgments.

### How a verdict reaches the sidebar

```text
  approve succeeds       report posts a withheld verdict
          |                            |
          +--------------+-------------+
                         v
       classify (read only, tool-free model)
                         |
                  assessment.json
                         v
       publish_classification (one writer per PR)
          |              |                   |
       stale          unavailable         validated
          |              |                   |
       skip           explain failure     explain count
                         +---------+---------+
                                   v
                    edit report and reconcile labels
```

[The publisher](../classifier/publish.py) checks the verified revision, scope and evidence
again. A closed or draft PR, superseded run, cancellation or failure before a verdict leaves the
prior report alone. A change to the revision, review scope or discussion also skips publication.

If the revision, scope and discussion still match but the saved evidence differs from the live
PR, the publisher reports **Reviewer count unavailable** and removes the count label. Incomplete
evidence, a model failure or an invalid artifact has the same effect. Check the Actions summary
if a write fails. GitHub updates comments and labels in separate requests.
The publisher reads labels after the comment write, verifies changes and retries a partial
update once. Rerunning just the publisher retries the same assessment after rechecking the PR.
If feedback or code changed, request a new verdict. The next verdict also reconciles manual label edits.
Classifier failures cannot reverse a verdict.
Verification excludes the marked classification report from `github-actions[bot]`.
Human replies and quotes of the report still count as feedback.

**Repository setup.** Create the labels `human-reviewers: 0`, `human-reviewers: 1` and
`human-reviewers: 2` with the description "Experimental reviewer count from the last verdict.
GitHub merge rules are unchanged." The publisher uses `GITHUB_TOKEN` so its label edits do
not trigger other workflows.

## Components

| Component | Responsibility |
| --- | --- |
| GitHub Actions workflow | Shell commands fetch PR inputs and call GitHub; Python builds task messages, validates model output and prepares requests/reports. |
| Omnigent | Start model sessions, supply tools and carry assignments/results between sessions. |
| Orchestrator | Select Reviewer subagents, assign their work, request checking and write the orchestrator report. |
| Reviewer subagent | A separate model session reviewing architecture, protocol, errors, maintainer concerns, tests or docs. |
| Checker subagent | The separate `disprove-reviewer` model session that challenges supplied candidate findings. |

## Message glossary

Use **role instructions** for the separate standing role text, and **task message** for a
session's initial run-specific message. A task message can itself contain instructions. These
terms distinguish how text reaches the model; they do not claim that all rules live outside the
task message.

| Term | Definition | Concrete example |
| --- | --- | --- |
| Role instructions | Standing rules for a model role, loaded from its configured `REVIEW.md` with shared text expanded. | The Docs role checks documentation against code. |
| Assignment | The request the orchestrator writes for a particular subagent, before Python appends the shared and role-specific inputs. | "Review PR #1234's documentation for accuracy." |
| Task message | The initial run-specific message delivered to a model session. | That Docs assignment plus PR metadata, reviewed SHA, description after GitStack cleanup, earlier AI review text and the patches for Docs. |
| Shared PR task text | Text appended to each subagent assignment: optional review-range instructions, earlier AI review text, PR metadata, description after GitStack cleanup and the selected code patch, if any. | Python writes it to `/tmp/child_task_pr_data.md`. |
| Child task body (implementation term) | Text appended after an assignment: shared PR task text, plus the role-specific sections in the [recipient table](#how-a-subagent-task-message-is-assembled). | The `append_child_task_body()` hook and its error messages use this term. |
| Response format instructions | The run-specific markers and the required fields of one JSON report. | The workflow's `output_contract` variable contains these instructions. |
| Trusted project guidance | Project rules selected from the trusted workflow revision. | Root `AGENTS.md` and scoped guide paths, appended inside the two maintainer task messages. |
| Tool definition | A callable tool's name, parameters and usage description supplied to a model. | `read_source_file(repository, path, start_line=1, line_count=400)`. |
| Tool call | A model's request to execute a tool with particular arguments. | Read line 6 of `integration-tests/Cargo.toml` from `repository="pr"`. |
| Tool result | The content or error returned by executing one tool call. | A numbered source line followed by `Next line: 7`, or `Error: ...`. |
| Reviewer result | A single JSON response with candidate findings and coverage gaps. | The Docs subagent reports that a command omits the separate integration-test workspace. |
| Candidate finding | A specific problem proposed before the orchestrator's checking and final selection. | The Docs subagent's concern about that command. |
| Checker decision | The Checker's judgment of one supplied candidate finding. | `CONFIRMED`, `DISPROVED`, `NITPICK` or `CONTESTED`. |
| Checker result | The Checker subagent's completed report of decisions, evidence and assessments of proposed fixes. | For each supplied candidate finding, `disprove-reviewer` returns a decision, its supporting evidence and an assessment of the proposed fix. |
| Final finding | A problem included in the orchestrator report, with a severity and run-local ID. | The documentation correction after the orchestrator selects it. |
| Orchestrator report | One validated JSON object from the orchestrator. | An assessment, in-scope findings and separate out-of-scope notes. |

Omnigent can deliver a Reviewer result or Checker result inside a tool-result message. A
`read_source_file` tool result contains source evidence.

## Review flow

In [step 3](#from-request-to-publication), Omnigent gives each [reviewer](#reviewer-roles)
and the Checker a separate session. The orchestrator decides whether each reviewer completed its
assignment and whether the results meet the requirements for the selected mode.

```text
                                Which review mode did Python select?
                      +------------------------+------------------------+
                      v                                                 v
+-------------------------------------------+     +-------------------------------------------+
| FULL OR INCREMENTAL  /  Code review       |     | METADATA_ONLY  /  PR text review          |
+-------------------------------------------+     +-------------------------------------------+
| Send Docs, both maintainers and relevant  |     | Ask Docs to check the title and           |
| specialists their assignments.            |     | description against the full PR patch.    |
|                                           |     |                                           |
| Require a maintainer and one other role.  |     | Require a completed Docs review.          |
+-------------------------------------------+     +-------------------------------------------+
                      |                                                 |
                      +------------------------+------------------------+
                                               v
             +-------------------------------------------------------------------+
             | OMNIGENT  /  First-pass replies                                   |
             +-------------------------------------------------------------------+
             | Validate each full JSON reply before creating the inbox preview.  |
             +-------------------------------------------------------------------+
                                               | task status and result preview
                                               v
             +-------------------------------------------------------------------+
             | ORCHESTRATOR  /  Count completed reviews                          |
             +-------------------------------------------------------------------+
             | Wait for all results. Retry failed roles one at a time, once      |
             | each with a fresh title. Count only usable results.               |
             +-------------------------------------------------------------------+
                                               |
                                               +--- Too few reviewers ----> INCOMPLETE
                                               v
             +-------------------------------------------------------------------+
             | ORCHESTRATOR  /  Check the findings                               |
             +-------------------------------------------------------------------+
             | Merge duplicates and keep all reporters. If any claim requires    |
             | checking, send one batch to Disprove and wait for its verdicts.   |
             +-------------------------------------------------------------------+
                                               |
                                               +--- Missing verdict ------> INCOMPLETE
                                               v
             +-------------------------------------------------------------------+
             | ORCHESTRATOR  /  Write the report                                 |
             +-------------------------------------------------------------------+
             | Apply verdicts, decide scope and severity, and disclose any gaps. |
             +-------------------------------------------------------------------+
```

Code reviews involving errors or public fallible APIs include
[`error-validity-reviewer`](../../../.agents/skills/delta-kernel-review/references/error-validity-reviewer.md).
Docs can count toward the code-review quorum. Disprove never counts. If Docs remains unavailable
but other roles meet quorum, the assessment discloses the missed PR text check. In `metadata_only`,
Docs failure after retry always leaves the review incomplete. The assessment describes the limited
scope on success.

An explicit result with no findings can count. Missing essential input or unusable output
requires a retry. A localized gap such as an unreadable nested guide permits the rest of that
review to count, with the gap disclosed. The orchestrator requests a decision for every
Blocker, Should Fix and out-of-scope correctness claim. Ordinary Nits can skip checking.
Incomplete reviews produce no success markers or new baseline. Python validates the report
format. The orchestrator assesses coverage and checker decisions.

### First-pass reviewer and Checker results

Each first-pass reviewer returns one final message following the
[shared result contract](shared/reviewer_result.md). An empty review with no coverage gaps
returns `{"findings":[],"coverage_gaps":[]}`. The parent
[result policy](../reviewer_result.py) validates the entire message before Omnigent prepares
the inbox preview. A malformed candidate invalidates the whole reply. A suppressed result can
still arrive with completed status, and a failed task can contain valid JSON. Only a completed
task with an accepted, usable result can count toward quorum.

Omnigent limits inbox previews to 12,000 characters. Only if an accepted, completed response
was clipped, the orchestrator retrieves that same final message with `sys_session_get_history`.
It starts at character zero because the preview can trim trailing whitespace. An ambiguous or
inaccessible first-pass message requires a retry. The Actions summary counts each observed child
session once, separates response and preview sizes, and reports validation and gap counts.
The policy cannot see task status or tell whether a gap prevented the assignment.

The orchestrator merges overlapping issues and retains each reporting role from the runtime.
The same completion and paging rules apply to the Checker's single batch of verdicts. If the
task fails or the full reply is unavailable, the gate fails even if the preview contains valid
verdicts. The orchestrator checks each candidate ID, verdict and scope in the complete reply.
Missing, repeated or unknown IDs fail the gate.

### Source reads during model review

A Reviewer or Checker subagent can request more source text while reviewing. A source read
returns file text to the requesting session. That intermediate tool result is separate from the
Reviewer or Checker subagent's completed report to the orchestrator.

```text
+--------------------------------+                    +---------------------------------------+
| REVIEWER OR CHECKER SUBAGENT   | -- tool call ----> | READ-ONLY PYTHON SOURCE TOOLS         |
| Choose file and line range.    |                    | Read from the selected repository.    |
| Read returned numbered lines.  | <-- tool result -- | Return numbered text or an error.     |
+--------------------------------+                    +---------------------------------------+
                                                                          | repository
           +-----------------------+-----------------------+--------------+--------+
           v                       v                       v                       v
+---------------------+ +---------------------+ +---------------------+ +---------------------+
| pr                  | | delta               | | guidance            | | patch               |
| Reviewed PR head    | | Delta source        | | Trusted Markdown    | | PR change patch     |
+---------------------+ +---------------------+ +---------------------+ +---------------------+
```

Search for a symbol or heading, then request the smallest range that answers the question.
Searching a source file over 2,000,000 bytes returns an error. Directory searches report
the number of oversized files skipped, even if the remaining files had no matches.
A `Next line` cursor means more lines are available. Continue if the evidence spans pages.
Maintainers must still read each applicable guide through `End of file` and disclose gaps.

The Actions summary counts calls and returned characters by tool and repository, separately
from initial task sizes. A cursor after the requested lines is normal. Hitting a result,
scan or output limit is recorded separately. Totals include errors and retries. The reader
process lacks session identity, so two calls for the same range could be independent reviews.
The measurements omit queries, source text and requested paths. Only trusted guide discovery
supplies names in the guidance summary.

To check a deleted line outside the update, search `repository="patch"` for the old text and
read the hunk at `path="pr_diff.txt"`. Line numbers in this file refer to the effective PR patch.
The lookup excludes inherited changes and the runner's other files. The tools stream the
patch up to the 64,000,000-byte scan limit. Larger patches return an explicit error. Disprove checks current
source first and returns `CONTESTED` if independent evidence remains inconclusive.

### Reviewer roles

| Diagram label | Omnigent configuration identifier | Review focus |
| --- | --- | --- |
| Architecture | `architecture-reviewer` | APIs, abstractions and module boundaries. |
| Delta protocol | `delta-protocol-reviewer` | Changed behavior against the Delta specification. |
| Error validity | `error-validity-reviewer` | Error types, conversions, diagnostics and caller compatibility. |
| Claude maintainer | `maintainer-claude-reviewer` | Rust/Delta behavior and project conventions. |
| Codex maintainer | `maintainer-codex-reviewer` | The maintainer checklist using the configured Codex model. |
| Test coverage | `test-coverage-reviewer` | Missing cases and meaningful assertions. |
| Docs | `docs-reviewer` | PR title/description and documentation accuracy. |
| Checker | `disprove-reviewer` | Evidence for or against supplied candidate findings. |

## Where each message comes from

| Message | Contents, in order | Producer |
| --- | --- | --- |
| Orchestrator role instructions | [`REVIEW.md`](REVIEW.md) with shared blocks expanded | Checked in; [`config.yaml`](config.yaml) selects `instructions`. |
| Orchestrator task message | Run-specific assignment and response format instructions, then the shared PR task text | The "Collect PR data and build reviewer tasks" step in [`ai-review.yml`](../../workflows/ai-review.yml). The "Run AI review" step loads the text from disk and invokes Omnigent in-process. |
| Subagent role instructions | `agents/<role>/REVIEW.md` with shared blocks expanded | Checked in; that role's `config.yaml` selects `instructions`. |
| Reviewer subagent task message | Orchestrator assignment; trusted root `AGENTS.md` and scoped guide paths for the two maintainer roles; shared PR task text; supplementary patch for Docs when needed | The orchestrator writes the assignment; [`child_task.py`](../child_task.py) appends the remaining text. |
| Checker subagent task message | Orchestrator assignment containing candidate findings; shared PR task text | The same dispatch hook appends the shared PR task text to the checker assignment. |

Changing `REVIEW.md` or a shared block changes model instructions. A task message also contains
run-specific instructions, but the PR description, patch and earlier AI review text remain
untrusted data.

The **trusted workflow revision** is the commit the workflow runs from (`GITHUB_SHA`). Automatic
reviews and `/review` comment runs use the tip of the repository's default branch, regardless
of the PR's target branch. A manual dispatch uses the ref the dispatcher selects. This revision
selects the workflow, model configuration, role instructions and project guidance. The
**reviewed PR head** separately selects the source code under review.

Omnigent sends role instructions ahead of the conversation: as a system prompt for Claude
sessions and developer instructions for Codex sessions. Tool definitions are supplied separately;
later tool results and messages join the conversation after the initial task message.

### One worked example

This is an illustrative review of a fictional PR, not a transcript or a reported defect. The
source-file excerpt and source-tool result format below are shown for `integration-tests/Cargo.toml`.

1. A small follow-up to PR #1234 adds this sentence to documentation:

   > Run `cargo test --workspace` to run all integration tests.

2. Omnigent loads the Docs role instructions from its configured `REVIEW.md`. An actual
   instruction in that role is "For code reviews, check documentation touched by or relevant
   to the selected changes."
3. The orchestrator asks Docs to verify PR #1234's title, description and affected documentation.
   For an eligible incremental review, `child_task.py` appends the shared text including the
   update with the changed sentence. It adds the full PR patch for verifying the title and
   description. Docs can read trusted guidance through a tool when needed.
4. The Docs subagent makes this tool call:

```python
read_source_file(
    repository="pr",
    path="integration-tests/Cargo.toml",
    start_line=6,
    line_count=1,
)
```

5. The source tool returns numbered file lines and a continuation cursor. Numbers below are
   separated from source text by a tab, matching the tool's return format:

```text
6	[workspace]
Next line: 7
```

6. The Docs subagent returns a candidate finding: "The command runs tests in the root workspace,
   but `integration-tests` declares a separate workspace. Run that workspace separately."
   The orchestrator receives this reviewer result, applies the checker policy where required,
   and decides whether to include the correction in the orchestrator report. The workflow publishes
   retained findings as PR comments and includes them in the Check Run.

## PR change patch and stacked PRs

The **PR change patch** is the fetched patch for the selected review base and reviewed PR head,
including changes already reviewed. For a stacked PR, the selected base excludes inherited
parent-PR changes:

```text
main:        A
              \
parent PR:     P1 -- P2
                     \
this PR:              C1 -- C2

Review base: P2                   Reviewed PR head: C2
PR change patch: changes between P2 and C2; excludes inherited P1/P2 changes
```

The **GitHub PR patch** is the comparison against GitHub's PR base. It can include parent-PR
changes that the selected review range excludes. Inline-comment validation needs this patch
because GitHub uses it to determine valid comment locations. For ordinary PRs, the two ranges
coincide.

PR authors using git stack must keep the generated stack list and immediate-parent PR link up
to date. Parent and child PRs must belong to the same repository; the declared parent may already
be merged. Head branches can live in forks. An unmerged parent's current head must be an ancestor
of the child. Otherwise the workflow
stops model review and creates a neutral Check Run explaining the boundary problem. Follow that
check's instructions to refresh the description or synchronize the stack, then retry.
[`resolve_review_base`](../review_scope.py) selects the boundary and logs its decision.

The workflow selects a code patch separately for each review mode. Neither a fetched patch nor
a model's successful return proves every changed line was examined.

## Repeat reviews

Repeat reviews use the newest trusted bot's completed main Conversation comment, stamped by the
workflow with the effective review base and head. Legacy GitHub reviews need the same stamp and
matching commit metadata. Individual finding comments and ordinary issue comments are ignored.
A newer incomplete main comment prevents reuse of an older baseline.

In [step 1](#from-request-to-publication), the workflow first resolves the
[effective base](#pr-change-patch-and-stacked-prs). Then
[`select_review_diff()`](../review_incremental.py) checks the conditions below in order.
The first match determines the review mode.

```text
+---------------------------------------------------------------------------------------------+
| BASELINE  /  Check the effective PR base and head against the last completed review         |
+---------------------------------------------------------------------------------------------+
| /review full or manual full override? ----------------> full (explicit_full)                |
| No trusted completed review? -------------------------> full (no_baseline)                  |
| Different base? --------------------------------------> full (base_changed)                 |
| Same head? -------------------------------------------> metadata_only (unchanged_revision)  |
+---------------------------------------------------------------------------------------------+
                                               | same base, new head
                                               v
+---------------------------------------------------------------------------------------------+
| UPDATE  /  Compare the last reviewed head with the current head                             |
+---------------------------------------------------------------------------------------------+
| Unverified ancestry, merge or incomplete comparison? -> full                                |
| Missing file metadata or more than 20 files? ---------> full                                |
| Dependency, wire format, rename or removal? ----------> full                                |
| Ambiguous paths or inconsistent or partial hunks? ----> full (ambiguous_diff)               |
| More than 200 additions and deletions combined? ------> full (line_limit)                   |
| Changed .rs line looks like a declaration? -----------> full (rust_declaration)             |
+---------------------------------------------------------------------------------------------+
                                               | no full-review condition matched
                                               v
                       +-----------------------------------------------+
                       | INCREMENTAL  /  eligible_update               |
                       +-----------------------------------------------+
                       | Review the update since the last review.      |
                       +-----------------------------------------------+
```

A comparison at GitHub's 300-file limit or missing a patch for changed files is incomplete.
Dependency and wire-format checks cover `Cargo.toml`, `Cargo.lock` and `.proto`.
The selector checks the file list against the patch headers. For each file, it compares the
parsed hunks with any counts GitHub supplies for additions, deletions and total changes. A
mismatch triggers a full review. Only changed lines in `.rs` files are checked for declarations,
including private functions and tests. The Actions summary shows the first deciding reason,
the update size when known and the kind of declaration that triggered a full review.

Assuming all other eligibility checks pass, adding or removing one line has these effects.

| Changed line | File | Decision |
|---|---|---|
| `Note: updates are small.` | `README.md` | Incremental. Documentation labels do not declare Rust fields. |
| `Self::do_work()?;` | `lib.rs` | Incremental. The double colon separates path segments. |
| `field: crate::Type,` | `lib.rs` | Full. A single colon introduces a field or parameter type. |
| `fn check_input() {` | `tests.rs` | Full. A private signature can affect other callers. |

The declaration check is a heuristic. Use `/review full` to request a full review for any
of these examples or when a redesign changes behavior without changing a signature.

```text
E -------- A -------- B -------- C -------- D
effective base        prior reviewed head   current head

E...D   Full PR patch
B...D   Net update from C and D, even if the changes cancel out
```

A new head with an empty net update still requires code review. The GitHub placement patch
uses GitHub's base, which can differ from E. See [task assembly](#how-a-subagent-task-message-is-assembled)
for which roles receive E...D.

## Input limits

The workflow loads `/tmp/orchestrator_task.md` inside Python and invokes Omnigent in the same
process. The task text never passes through an OS command-line argument. The workflow sends
each [assigned patch](#how-a-subagent-task-message-is-assembled) in full without a byte limit
on the initial task messages. Model context windows and gateway request limits still apply.
Large patches also increase memory use and token cost across reviewers. Source-tool reads can return additional context later in the conversation.

The workflow removes a complete recognized leading GitStack navigation block and passes the
remaining description in full to the orchestrator and child reviewers. Unrecognized text is
preserved. Review-range selection uses the complete original description before this cleanup.

### Previous findings

[History selection](../review_history.py) budgets 24,000 characters per task for previous bot
feedback, including headings and omission notices. Each finding or standalone assessment can
use at most 6,000 characters. These limits are separate from patch and response sizes.
Python groups marked findings by review run and strips publication details such as feedback
prompts. It compares text and historical location, using the publisher's fingerprint when
available to distinguish otherwise identical Conversation findings. If clipping cuts through
a fenced example, the space it frees is available to other findings. Python prioritizes
Blockers, Should Fixes and Nits in that order, newest first within
each severity. Unclassified feedback stays separate. Historical locations describe an earlier
revision. Check current source before treating an issue as fixed or still present.

The Actions summary shows how much history fit once and how many copies went into tasks.
Compare selected and available counts with the fetch status. GitHub supplies the last 30
Conversation comments and last 30 reviews, with up to 50 inline comments per review. Missing
pages can hide findings even when everything fetched fits. If retrieval fails, the review
uses the full patch and reports that history is unavailable. Neither shortening history nor
omitting a finding changes the trusted baseline or the publisher's separate lookup for existing
discussions.

## GitHub comments and Checks

In [step 4](#from-request-to-publication), the workflow publishes the review on GitHub.
The main Conversation comment records which revision the next review can use. The workflow
can still post a neutral Check if comment publication fails.

The [report contract and validator](../inline_review.py) require a single JSON object between
the run's markers. The orchestrator writes the assessment and each finding once. Python
renders the assessment, individual discussions and Check from these records. It never
interprets a heading in a finding's Markdown body as a new finding. A malformed record
invalidates the report before publication. The workflow supplies revision IDs and links.

```text
             +-------------------------------------------------------------------+
             | GITHUB ACTIONS  /  Validate the orchestrator report               |
             +-------------------------------------------------------------------+
             | Check the run markers and the structure of the JSON payload.      |
             +-------------------------------------------------------------------+
                                               |
                                               +--- Invalid or missing report ---> UNAVAILABLE
                                               v
        +-----------------------------------------------------------------------------+
        | PUBLISHER  /  finding_publication.py                                        |
        +-----------------------------------------------------------------------------+
        | Create or reuse the main comment. Process in-scope findings.                |
        |                                                                             |
        | Matching bot discussion? --------------> Reuse its confirmed URL.           |
        | Valid inline location? ----------------> Post on the changed line.          |
        | No location or explicit rejection? ----> Post in Conversation.              |
        | Write outcome unknown? ----------------> Leave delivery unconfirmed.        |
        +-----------------------------------------------------------------------------+
                                               | confirmed links and any posting errors
                                               v
        +-----------------------------------------------------------------------------+
        | PUBLISHER  /  Update the main Conversation comment                          |
        +-----------------------------------------------------------------------------+
        | Add the completion stamp only after confirming every finding.               |
        | A clean review with no findings also gets a stamp.                          |
        +-----------------------------------------------------------------------------+
                                               |
                      +------------------------+------------------------+
                      v                                                 v
+-------------------------------------------+     +-------------------------------------------+
| COMPLETED REVIEW                          |     | INCOMPLETE REVIEW                         |
+-------------------------------------------+     +-------------------------------------------+
| The next run can use the stamped base     |     | A main comment without a stamp blocks     |
| and head to select the update.            |     | reuse of an older review.                 |
+-------------------------------------------+     +-------------------------------------------+
```

A `metadata_only` review reuses the verified base and head. See [Repeat reviews](#repeat-reviews)
for how the workflow uses that stamp.

| Term | GitHub object and visible location |
| --- | --- |
| Inline review comment | A file/line comment starting a discussion thread in Files changed. |
| Review body | Text submitted with a GitHub review, separate from its inline comments. The publication code creates individual comments without submitting a review body. |
| PR Conversation comment | A top-level comment in the PR's Conversation timeline, without a file/line anchor. |
| Main AI review comment | A Conversation comment with severity counts, the reviewed commit, an assessment summary and links to finding comments. |
| Confirmed comment URL | A URL returned by GitHub or read from an existing trusted bot comment. It establishes that the comment exists. |
| `AI Review Summary` Check Run | The commit-specific result in the PR's Checks tab, with GitHub conclusion `neutral`. |

A **Blocker** is a supported correctness, protocol or safety defect, a materially inaccurate PR
explanation, or an undisclosed breaking change that needs correction before approval. **Should
Fix** is a concrete advisory improvement. A **Nit** is a smaller useful correction. The selection
rules, including limits on convention findings, are in [the orchestrator prompt](../../../.agents/skills/delta-kernel-review/references/orchestrator.md#consolidation).

Automatic reviews, `/review` comments and workflow dispatch all use inline publication.
[`finding_publication.py`](../finding_publication.py) creates a main AI review comment, posts or
reuses each final finding's comment, then updates the main
comment with confirmed counts and links. [`review_publish.py`](../review_publish.py) formats the
comment text. Findings without a valid inline location become separate Conversation comments.

When credentials and the reviewed PR head are available, the workflow attempts to create an
`AI Review Summary` Check Run. It includes all parsed final findings when available.
If review-range selection fails, it shows the specific reason.
Other failures show a generic unavailable message. The Check Run's GitHub conclusion is `neutral`;
this does not mean the AI approved the PR. An unavailable review also produces
a Conversation comment with the same reason and a workflow-run link, unless the job was cancelled.

### Files on the Actions runner

`/tmp/` paths below are local to the Actions runner.

| Runner file | Writer | Consumer and purpose |
| --- | --- | --- |
| `$RUNNER_TEMP/ai-review.jsonl` | Preparation through publication | [Actions summary](../review_metrics.py) reports input sizes, attempts, validated output length, finding counts, Check length and publication status, then deletes the file. |
| `/tmp/pr_meta.json` | GitHub fetch step | Task builder and range resolver read original metadata/description and commit identities. |
| `/tmp/pr_history.json` | History fetch step | The selector checks completion markers. The formatter prepares untrusted history for all tasks. |
| `/tmp/pr_diff.txt` | Selected-range fetch | Full PR patch for tasks, Docs verification, bounded hunk lookup and placement checks. |
| `/tmp/github_pr_diff.txt` | Patch fetch | Publication code checks inline locations against GitHub's comparison. `ai-verdict.yml` also fetches it for the verifier. |
| `/tmp/review_scope.json` | Task builder | Dispatch, validation and publication read the review mode. |
| `/tmp/orchestrator_task.md` | Task builder | Python loads the initial task text and invokes Omnigent in-process. |
| `/tmp/child_task_pr_data.md` | Task builder | Dispatch hook appends shared PR task text to subagent assignments. |
| `/tmp/child_task_root_guidance.md` | Task builder | Dispatch hook adds root text and the scoped list for the two maintainer roles. |
| `/tmp/review_raw_output.txt` | Model-run step | Validation step extracts the marked orchestrator report. |
| `/tmp/review_report.json` | Validation step | Publication reads the validated report with any distinct stack range and adjusted deletion coordinates. |
| `/tmp/review_output.txt` | Validation step | The Check reads the validated Markdown even if comment publication fails. |
| `/tmp/publication_record.json` | Publication step | Records final findings, confirmed comment URLs and posting errors. |
| `/tmp/check-summary.txt` | Range resolver or Check step | The unavailable Check and Conversation comment use the failure reason or a generic fallback. |

### Finding comments and confirmed comment URLs

The workflow attaches each final finding to a changed line when both the PR change patch and
GitHub PR patch accept that location. That creates an inline review comment.
Each other finding gets a separate PR Conversation comment, including PR-wide concerns and
locations GitHub rejects. In `metadata_only`, even a finding that cites a changed line concerns
the PR text and goes in Conversation. LEFT-side findings use Conversation when the file's two diff
sections differ. An incremental LEFT line is relative to the previous reviewed head, so it
always goes in Conversation. The publisher keeps the previous path and line in the discussion
fingerprint so identical claims on different deleted lines stay distinct. If a later code review
repeats a finding without a location, the publisher prefers an exact fingerprint match. It can
also reuse a single previous deletion discussion with the same severity and canonical finding text.
The Check and Conversation comments label the evidence location when available. Inline comments
use GitHub's own location. The workflow does not limit the number of inline finding comments.

`finding_publication.py` checks earlier bot comments before posting another copy of a finding.
An explicitly rejected inline write can fall back to a Conversation comment. A write whose
response is lost remains unconfirmed, without an automatic read-back or retry.
The main comment counts each final finding with a confirmed new or reused comment URL once.
A comment URL establishes delivery, not correctness. Unconfirmed writes produce an explicit
posting error instead of a successful count.

The command writes finding IDs, severities, reviewed SHA, comment URLs and posting errors to
`/tmp/publication_record.json`. The Check Run includes all final findings from the validated
report. Posting errors appear in the workflow log and main comment. The Check Run omits the
comment-delivery summary.

### Main AI review comment format

[`format_review_summary()`](../review_publish.py) is the single renderer for the main comment.
The orchestrator supplies the assessment summary and final finding text. Python supplies counts, links,
the reviewed commit and the layout below. Angle-bracket placeholders stand for generated text;
hidden bot identifiers are omitted from this example.

```markdown
## 🤖 AI Review 🧐

**🛑 2 Blockers · 🔧 1 Should Fix · 💡 2 Nits**

<details><summary>Overall assessment</summary>

<one paragraph giving an overall assessment without repeating finding details>

</details>

<details><summary>Key findings</summary>

- **[Blocker 1]** [<one-line claim>](<finding comment URL>)
- **[Blocker 2]** [<one-line claim>](<finding comment URL>)
- **[Should Fix 1]** [<one-line claim>](<finding comment URL>)

</details>

<sub>Reviewed `<short SHA>` · [Full AI review → Checks](<PR checks URL>)
· [Workflow run](<workflow run URL>)</sub>
```

`Key findings` links every final Blocker and Should Fix finding, including reused comments.
It is absent when there are none. Nits count in the headline and have individual comments, but
no rows in that disclosure. All disclosures start closed. A posting failure can replace the
count line with `Finding counts unavailable.` and adds an explanation.

### Individual finding comment format

Inline and Conversation finding comments use the same format. Keep the claim, explanation and
suggested fix visible. Reviewer attribution, the reviewed commit and the main-comment link use
small text above the feedback prompt. Machine-readable IDs such as `ShouldFix1` are displayed as
labels such as `[Should Fix 1]`.

```markdown
**[Should Fix 1]** <one-paragraph claim>

**Explanation:** <evidence and reasoning supporting the claim>

**Suggested fix:** <the proposed correction>

Rule: rule_01

---
<sub>Raised by: <reviewer names> · Reviewed `<short SHA>` · [AI Review](<main URL>)</sub>
<sub>Feedback: react 👍 if helpful, 👎 if unhelpful or incorrect, or 👀 if out of scope.</sub>
```

Rule-based findings end with one citation such as `Rule: rule_01`, identifying the primary applicable
rule. General findings omit it. Python preserves the citation from the finding `body` when rendering
Markdown. Citations do not set severity, bypass checking, or establish
that other rules passed. They are model-supplied references, without validation against a rule
or its revision. Finding comparison ignores one trailing `Rule: rule_NN` line outside fenced
code, after removing attribution and publication footers. Adding, changing, or removing that
line therefore permits reuse of an existing comment. Reuse leaves the original comment body and
citation unchanged; the current citation remains in the new report. A rule ID does not identify a
defect; independent findings can cite the same rule.

## Shared instruction blocks

Role prompts and shared blocks are maintained in
[`.agents/skills/delta-kernel-review/references/`](../../../.agents/skills/delta-kernel-review/references/),
with review rules in [`.agents/rules/`](../../../.agents/rules/). The CI `REVIEW.md`,
`agents/<role>/REVIEW.md` and `shared/` paths are relative symlinks to those sources;
editing through either path changes the same instructions used by the skill.
`prepare_reviewer.py` dereferences the links when copying the bundle, then expands only the copy.
The workflow excludes `.agents/skills/delta-kernel-review`, `.agents/rules` and
`.github/omnigent` from its project-guidance snapshot, with one exception. It includes a
regular `.github/omnigent/AGENTS.md` when the trusted commit contains one.

Each `REVIEW.md` contains that role's instructions in reading order, including placeholders for
shared instruction blocks. Text that several roles share is reached through [`shared/`](shared),
and a `REVIEW.md` names it with a placeholder line. The line `${review_rules}` stands for
`shared/review_rules.md`.

| Block | Contents | Included by |
|---|---|---|
| `${project_guidance}` | Where project rules live, which sources are untrusted, and the limits on convention-only findings | Every subagent |
| `${review_rules}` | Finding scope, known issues and review history | All roles |
| `${applying_rules}` | Rule interpretation and citations | Protocol and both maintainer reviewers |
| `${reviewer_result}` | Final JSON response with findings and coverage gaps | Every first-pass reviewer |
| `${pr_description}` | PR description accuracy | `docs-reviewer` |
| `${maintainer}` | The maintainer role and review criteria | Both maintainer reviewers |
| `${ci_environment}` | CI restrictions | Every subagent except `disprove-reviewer` |

For example, `agents/docs-reviewer/REVIEW.md` reads:

```text
${project_guidance}

${review_rules}

${pr_description}

You are an elite documentation reviewer specializing in Rust codebases ...
[the docs reviewer's mission and review process]

${ci_environment}

${reviewer_result}
```

The two maintainer reviewers have identical `REVIEW.md` files. They differ only in `config.yaml`,
which selects the harness and the model: Claude for one, Codex for the other. The [FAQ](#faq)
explains why they stay two files.

Omnigent loads `REVIEW.md` as written, so [`prepare_reviewer.py`](../prepare_reviewer.py) writes a
copy of this directory in which every placeholder line is replaced by its block:

```bash
python3 .github/omnigent/prepare_reviewer.py /tmp/reviewer
```

The "Expand reviewer instructions" step in `ai-review.yml` runs the same command and uses the copy
in place of the checked-out directory. To inspect a role's expanded instructions, read its
`REVIEW.md` in the prepared copy.

### Numbered rules

Files named [`.agents/rules/rule_NN.md`](../../../.agents/rules/) contain focused review criteria
with applicability, an evidence standard, legitimate cases, paired incorrect/correct examples,
and links to public authority.
The `shared/rule_NN.md` paths link to these files.
Each rule uses the same `rule_` ID with at least two digits in its filename, heading, include,
and any finding citation. IDs stay stable when a rule's title or owner changes.

The owning role's `REVIEW.md` includes `${applying_rules}` before its numbered rules, then each rule
once with a whole-line placeholder such as `${rule_01}`. The
[Protocol reviewer](../../../.agents/skills/delta-kernel-review/references/delta-protocol-reviewer.md#rules) shows its
assigned rules in reading order. Rules use the existing shared-block expansion and remain
alongside general expert review and reporting policy. Omnigent receives the expanded Markdown as
role instructions; it does not parse the rule sections into executable checks.
The include list defines assignment; rules have no runtime ownership metadata. Keep placeholders
out of shared blocks because expansion does not support nested includes. The preparation tests
check rule identity, required sections, unique assignment, and complete expansion.

## How a subagent task message is assembled

In [step 2](#from-request-to-publication), Python prepares the inputs for each role.
In the [incremental review example](#repeat-reviews), E is the PR base, B is the last reviewed
head and D is the current head. Every reviewer gets the update B...D. Only Docs also gets
E...D to check the PR title and description.

```text
+-------------------------------------------+     +-------------------------------------------+
| ORCHESTRATOR  /  sys_session_send         |     | ACTIONS RUNNER  /  Files on disk          |
+-------------------------------------------+     +-------------------------------------------+
| Select a role and write its assignment.   |     | Shared PR text, maintainer guidance,      |
| For Disprove, include the claims.         |     | review mode and the full PR patch.        |
+-------------------------------------------+     +-------------------------------------------+
                      | role and assignment                             | task inputs
                      +------------------------+------------------------+
                                               v
       +-------------------------------------------------------------------------------+
       | DISPATCH HOOK  /  child_task.py                                               |
       +-------------------------------------------------------------------------------+
       | append_child_task_body() builds the first message in this order.              |
       |                                                                               |
       | 1. Assignment       Written by the orchestrator                               |
       | 2. Guidance         Maintainers only, root AGENTS.md and scoped guide paths   |
       | 3. Shared PR text   Scope, history, PR metadata, description and update B...D |
       | 4. Full patch       Docs only, E...D for the title and description check      |
       +-------------------------------------------------------------------------------+
                                               | assembled task message
                                               v
       +-------------------------------------------------------------------------------+
       | OMNIGENT  /  One session per reviewer                                         |
       +-------------------------------------------------------------------------------+
       | Load the role's expanded REVIEW.md as instructions.                           |
       | Deliver the assembled task as the first message.                              |
       +-------------------------------------------------------------------------------+
```

Each session gets its own expanded role instructions. This table shows automatic inputs for
selected roles. Reviewers can follow affected callers through [source reads](#source-reads-during-model-review).
An update can undo earlier work and include lines absent from the full patch.

| Recipient | `full` including overrides and fallbacks | `incremental` | `metadata_only` |
|---|---|---|---|
| Orchestrator | Full once | Update only | No patch |
| Docs | Full once | Update and separately labeled full patch | Full patch for PR text only |
| Claude maintainer | Full once, root and full-range guides | Update, root and update guides | Skip |
| Codex maintainer | Full once, root and full-range guides | Update, root and update guides | Skip |
| Protocol, Architecture, Tests, Errors | Full once | Update only | Skip |
| Disprove when required | Full once and candidates | Update and candidates | Candidates and PR data, no patch |
| Publisher outside model sessions | Both placement patches | Both placement patches | Both placement patches as needed |


1. The "Stage trusted project guidance" step copies the guidance `.md` files committed at the
   trusted workflow revision into a new directory and exports its path as `GUIDANCE_SOURCE_ROOT`.
2. The "Collect PR data and build reviewer tasks" step calls `build_root_guidance()` and
   `build_pr_data()` in `child_task.py`. It adds the [directory list](#project-guidance)
   after the root text for code reviews. The two files are
   `/tmp/child_task_root_guidance.md` and `/tmp/child_task_pr_data.md`. The same step writes the
   orchestrator task.
3. The "Run AI review" step starts the orchestrator with its instructions and its task.
4. The orchestrator calls `sys_session_send` with only an assignment in `args.input`. The dispatch
   hook `append_child_task_body()`, registered in `config.yaml`, appends the shared PR task text. For a
   reviewer listed under `root_guidance_agents` in `config.yaml`, the hook puts the root guidance
   file first. Only the configured Docs role gets the extra full patch, and only outside `full`.
   A missing assignment or required file denies the dispatch. A send by session ID continues an
   existing session with just the assignment. Named sends always get the role's task, so retries
   use fresh titles to avoid appending the task again in an existing session.

`config.yaml` lists the hook after the dispatch limits, purpose check and first-pass result
policy. Omnigent passes a rewritten dispatch
to later policies without its tool name, so a policy listed after the hook would not recognize the
dispatch and would allow it.

## Project guidance

The source tools expose these repositories:

| Repository | Contents | Reviewers treat it as |
|---|---|---|
| `guidance` | The `.md` files committed at the trusted workflow revision, without changelogs, user guide pages, and reviewer runtime files | Project rules |
| `pr` | The pull request's head | Untrusted data |
| `patch` | Only `pr_diff.txt`, the effective PR patch | Untrusted data |
| `delta` | `delta-io/delta` at `master` | Untrusted data |

Reviewers take project rules only from `guidance` because the PR author controls everything in
`pr`. If reviewers applied the pull request's copy of `AGENTS.md`, a pull request could delete the
rule it breaks, or add text telling reviewers to approve it. Files in `guidance` come from the
trusted workflow revision, which the pull request cannot change. A pull request's edits to
guidance are therefore review data, not policy for its own review. `delta` is another project's
branch and is reference data for the same reason.

Each maintainer gets the complete root `AGENTS.md` once, followed by a list of guide paths
and the directories they govern. [Discovery](../review_guidance.py) checks `AGENTS.md` and
`CLAUDE.md` from the root through each changed file's parent. A move can select both subtrees.
Symlinks and standalone `@AGENTS.md` redirects share the target's text and retain each scope.
The root must be nonempty UTF-8. A broken nested guide produces a coverage gap.

For reviewer changes, `.github/omnigent/AGENTS.md` applies directly under that directory.
The [conditional pointer](../../../.agents/AGENTS.md) also selects it for changes to review
rules or the review skill. Each maintainer reads the same trusted guide once across these
scopes. Author test procedures are for contributors. Reviewer sessions never run them.

Only the selected code range determines this list. For example, if a PR changes both `ffi/`
and `unified-kernel/native-ffi/` but the update changes only the latter, each maintainer gets
the Unified Kernel and native FFI guides. A full review also includes `ffi/AGENTS.md`.
An incremental revert can select a guide even when the file disappears from the full PR patch.
Metadata-only reviews skip discovery and both maintainers.

Maintainers read every listed guide and each relevant reference using `repository: guidance`,
from the first line through `End of file.` They reuse text already supplied or read. Other
roles can read applicable rules as needed. The Actions summary separates discovery, task
delivery and observed read requests. The reader has no reliable session identifier. A single
request covering a whole guide establishes delivery to some caller. Pages from different
calls cannot establish that one maintainer read the whole guide. Check the review assessment
for reported gaps.

The dispatch hook controls which task messages automatically include root `AGENTS.md`. Codex
would otherwise add `AGENTS.md` files between its working directory and the repository root to
every session it starts, so the workflow sets `project_doc_max_bytes = 0` in the Codex configuration.

A convention-only finding must cite a rule, concern a change visible in the diff, and omit issues
that configured linters enforce. The orchestrator merges these findings by rule and publishes at
most three, as non-blocking notes.

## Running a reviewer locally

Running the CI bundle locally keeps its read-only restrictions. In a separate local session
with permission to run tools or edit files, use the [lint triage rule](../../../.agents/rules/rule_14.md)
directly.

Run `prepare_reviewer.py` with a destination directory that does not exist yet. Install source
tools in the expanded copy as the workflow's "Materialize read-only source tools" step does,
then set `PR_SOURCE_ROOT`, `DELTA_SOURCE_ROOT` and `GUIDANCE_SOURCE_ROOT`. Point `PR_PATCH_FILE`
at the effective PR patch. Put the absolute path to `.github/omnigent` on `PYTHONPATH` so the
source tools and dispatch policies can import the shared helpers.

To run one subagent, load its `config.yaml` from the copy and send it a task: an assignment followed
by the output of `build_pr_data()`. For a maintainer reviewer, put the output of
`build_root_guidance()` and the list from `discover_guidance()` between them. For Docs outside
`full`, append the labeled full patch. To run the orchestrator, prepare the files named under
`append_child_task_body` in `config.yaml`, including the mode in `review_scope.json`.

The unit tests and the workflow's runtime probes check that instructions expand and load, tasks
are assembled in order, and sources are readable. They do not measure review quality. For live
validation, follow the [pre-merge testing guide](../TESTING.md).

## Finding scope

Reviews keep existing defects and unrelated suggestions in an "Out of scope / existing issues"
section. These findings retain their evidence, severity and attribution but do not count as required
PR fixes. The main review comment and the Check list each note with its `OutOfScope` ID and
severity. The Actions job summary reports the total. The headline counts and individual finding
comments cover only in-scope findings.
Adding a caller does not by itself make an existing helper bug a required fix. Reviewers must
identify misuse or a concrete regression in the changed integration; a helper fix may land
separately as a prerequisite. The Checker validates each correctness claim and its scope separately,
including when the report contains only out-of-scope findings.

## Finding feedback

Each published inline finding includes feedback instructions: react 👍 for helpful or 👎 for
unhelpful or incorrect, or 👀 for out of scope. Feedback remains
on the comment for manual review and prompt tuning; the workflow does not automatically consume
these ratings or learn from them. The footer is excluded from exact finding deduplication.

## Tools

Each [reviewer config](config.yaml) disables projects, scheduled tasks, agent discovery,
comments and policy management. The workflow also disables peer session messaging.
Reviewers can still use the bounded source tools. The orchestrator keeps its restricted
dispatch roster, asynchronous inbox, history access and timers. The configured dispatch
and result policies still run without the policy management tools.

Use the same `tool_groups` settings for new roles. The workflow's "Validate AI reviewer runtime"
step checks the registered tool names and dispatch schema, then calls the deployed source tools
with synthetic inputs. Those calls use a separate measurements file.

## Dependencies

The review workflow installs Omnigent from `../requirements.txt` and its build backend from
`../requirements-build.txt`. `uv pip compile` generates both files, and each pins every package
by version and hash. Edit only the `.in` files.

To change a version:

1. Edit `requirements.in` or `requirements-build.in`.
2. From the repository root, run the command in the header of the matching `.txt` file with the
   uv version that `ai-review.yml` installs. uv keeps every existing pin that the new input
   allows, so the diff shows only what the change requires. Add `--upgrade` to refresh every
   pin, in a pull request of its own.
3. Commit the `.in` and `.txt` files together.
4. [Test the candidate lock before merge](../TESTING.md).
5. List the packages the lock adds and drops in the pull request description.

`../package.json` and `../package-lock.json` pin the Claude Code and Codex CLIs.

## FAQ

### Why are there two maintainer reviewers with identical `REVIEW.md` files?

The maintainer criteria are one file, `shared/maintainer.md`. The two `REVIEW.md` files only name
shared blocks, and `tests/test_prepare_reviewer.py` fails if they differ. Two directories remain
for two reasons:

- Omnigent ties a harness and a model to one agent directory's `config.yaml`. Reviewing with
  Claude and with Codex therefore takes two directories.
- Each directory needs its own instructions file. When `instructions:` names a path outside the
  agent's directory, Omnigent does not load that file. It uses the path string itself as the
  instructions and reports no error.

### Why not dispatch one maintainer agent twice with different models?

Omnigent lets a dispatch override the harness and the model when the agent opts in. The reviewer
does not use that:

- The orchestrator reads untrusted pull request text, so it does not choose models. The dispatch
  hook removes model and reasoning effort overrides, and each reviewer runs with the values in its
  own `config.yaml`.
- The quorum rule counts the maintainer reviewers, and failure reporting and finding attribution
  name each reviewer.
- The "Materialize reviewer model config" step replaces the model alias in each `config.yaml`
  with a model from the repository variables.

### Why does a missing, empty, or non-UTF-8 root `AGENTS.md` fail the review?

The maintainer instructions state that the task includes root `AGENTS.md`. A review that ran
without the file would make that statement false, and the maintainers would check conventions
against rules they cannot see. `tests/test_child_task.py` checks the repository's copy on every
pull request. The file has no size limit: the workflow sends it whole.

### Why does the workflow turn off Codex's own `AGENTS.md` loading?

Codex adds the `AGENTS.md` files it finds between its working directory and the repository root to
every session. The reviewers run inside the checkout, so each Codex reviewer would receive root
`AGENTS.md` that way: `disprove-reviewer`, which is not meant to get it, and the Codex maintainer
a second time. Setting `project_doc_max_bytes = 0` leaves the dispatch hook as the only automatic
inclusion, so `config.yaml` decides which task messages receive the file. Reviewers can still
request guidance through source tools.

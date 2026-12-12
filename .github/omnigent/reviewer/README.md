# AI review architecture and terminology

[`ai-review.yml`](../../workflows/ai-review.yml) runs an orchestrator model and specialist review
models. Python prepares their inputs and output requests; workflow steps create GitHub comments
and Checks. This document defines those responsibilities and the text exchanged.
Contributor disclosures belong in [`AI_POLICY.md`](../../../AI_POLICY.md).

## Request a review

Post `/review` on a PR, on its own line. It posts findings on changed lines where possible.
Eligible small follow-up updates use incremental review. Use `/review full` to force a full
code review after a redesign. When the final review App is configured, every run is a full review.

Automatic reviews run inline when a non-draft PR is opened, reopened or marked ready for review.
With the optional final review App enabled, pushes also request a full review. Comment commands
require write-or-higher permission or an `AI_REVIEW_ALLOWLIST` entry. In the Actions
"AI PR Review" workflow, users with write-or-higher permission can also dispatch a run with `pr`
and `full_review` (default `false`). Unknown comment options fail the run.

## Final review App

A maintainer can register a dedicated GitHub App (for example, `delta-kernel-final-review`).
Disable webhooks, grant **Pull requests: Read and write**, and install the App on this repository.
Set the Actions repository variable `FINAL_REVIEW_APP_ID` to the App's **client ID**. Create a
GitHub Environment named `final-review`, restrict its deployment branches to the default branch,
and store the App's generated PEM private key there as the secret `FINAL_REVIEW_APP_KEY`. Only the
`approve` job runs in that Environment, so no other job or ref can read the key. The workflow uses
the existing AI gateway configuration. Enable stale approval dismissal in branch protection if a
new push should invalidate approvals for merge purposes. The project still requires code-owner
review.

If `OMNIGENT_BOT_APP_ID` is also set, set `OMNIGENT_BOT_LOGIN` to that App's login. Besides
history deduplication, it identifies the trusted waiting checks that the retry workflow follows.
Verification and the retry workflow fail when it is missing instead of ignoring those checks.

With the App configured, each eligible push or review request runs a full AI review. The App can
approve an open, non-draft PR after the run publishes a complete review, as defined by the
orchestrator's quorum rule, with zero remaining findings. It reads all public conversation
comments, review bodies and inline comments, including outdated threads. Every thread must be
resolved. A separate tool-free model checks requested fixes against the reviewed patch and pinned
source around inline comments, including reverted files. Only a requested title or description
change can be satisfied by the PR title or description. The workflow sends this evidence to the
configured gateway, validates quoted fixes line by line against the evidence each decision names,
and rechecks the title, description, discussion and commit before the
`approve` job submits an approval pinned to that SHA.

The App never approves a stacked child PR whose review boundary is an unmerged parent, because
that review did not cover the full diff against the PR base. It also approves only from runs on
the default branch ref. Automatic runs for a PR that targets another branch execute from that
branch's ref, so they do not approve; a `/review full` comment runs from the default branch and
can.

A scheduled workflow checks twice an hour for clean AI reviews waiting on unresolved threads.
Once the last thread closes, it reruns the original authorized workflow. To retry immediately,
or after GitHub's 30-day rerun window, post `/review full`. The Actions log records why the
stamp was withheld. An unavailable review, missing evidence or changed discussion requires a fresh
successful verification.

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
| Assignment | The request the orchestrator writes for a particular subagent, before Python appends the shared PR task text and any maintainer guidance. | "Review PR #1234's documentation for accuracy." |
| Task message | The initial run-specific message delivered to a model session. | That Docs assignment plus PR metadata, reviewed SHA, description after GitStack cleanup, earlier AI review text and the complete selected patch. |
| Shared PR task text | Text appended to each subagent assignment: optional review-range instructions, earlier AI review text, PR metadata, description after GitStack cleanup and the complete selected patch. | Python writes it to `/tmp/child_task_pr_data.md`. |
| Child task body (implementation term) | Text appended after an assignment: shared PR task text, preceded by trusted root `AGENTS.md` for the two maintainer roles. | The `append_child_task_body()` hook and its error messages use this term. |
| Response format instructions | Requirements for the response's run-specific start/end markers and final-finding JSON with optional locations. | The workflow's `output_contract` variable contains these instructions. |
| Trusted project guidance | Project rules selected from the trusted workflow revision. | Root `AGENTS.md`, appended inside the two maintainer task messages. |
| Tool definition | A callable tool's name, parameters and usage description supplied to a model. | `read_source_file(repository, path, start_line=1, line_count=400)`. |
| Tool call | A model's request to execute a tool with particular arguments. | Read line 6 of `integration-tests/Cargo.toml` from `repository="pr"`. |
| Tool result | The content or error returned by executing one tool call. | A numbered source line followed by `Next line: 7`, or `Error: ...`. |
| Reviewer result | A Reviewer subagent's completed report of candidate findings or no findings. | The Docs subagent reports that a command omits the separate integration-test workspace. |
| Candidate finding | A specific problem proposed before the orchestrator's checking and final selection. | The Docs subagent's concern about that command. |
| Checker decision | The Checker's judgment of one supplied candidate finding. | `CONFIRMED`, `DISPROVED`, `NITPICK` or `CONTESTED`. |
| Checker result | The Checker subagent's completed report of decisions, evidence and assessments of proposed fixes. | For each supplied candidate finding, `disprove-reviewer` returns a decision, its supporting evidence and an assessment of the proposed fix. |
| Final finding | A problem included in the orchestrator report, with a severity and run-local ID. | The documentation correction after the orchestrator selects it. |
| Orchestrator report | The Markdown findings and summary returned by the orchestrator, before the workflow formats GitHub comments. | The final findings selected from the reviewer results and checker result, followed by a summary. |

Omnigent can deliver a Reviewer result or Checker result inside a tool-result message. A
`read_source_file` tool result contains source evidence.

## Review flow

Boxes identify components or external data providers. Text between boxes names the information
passed between them. Numbers identify operations in this explanation; they are not runtime IDs.
Omnigent is the runtime that starts model sessions, supplies their tools and carries messages
between them. Every ORCHESTRATOR box below represents the same model session at a later step.

```text
+-------------------------------------------+     +-------------------------------------------+
| TRUSTED WORKFLOW REVISION                 |     | GITHUB AND REFERENCE DATA                 |
| Workflow/Python, config.yaml, REVIEW.md,  |     | PR metadata, original description, patch, |
| shared rules/policy and AGENTS.md         |     | earlier AI reviews, PR/Delta source       |
+-------------------------------------------+     +-------------------------------------------+
                      | selected code/instructions                      | review data
                      +------------------------+------------------------+
                                               v
             +-------------------------------------------------------------------+
             | (1) GITHUB ACTIONS WORKFLOW: shell and Python helpers             |
             | Select review base/head; fetch PR data; prepare message text.     |
             | prepare_reviewer.py expands shared blocks into role REVIEW.md.    |
             | Save the PR patch and task text as files on the Actions runner.   |
             | Start Omnigent with the orchestrator configuration and task.      |
             +-------------------------------------------------------------------+
                                               | role instructions + initial task message
                                               v
             +-------------------------------------------------------------------+
             | (2) ORCHESTRATOR MODEL SESSION                                    |
             | Select relevant Reviewer subagents; docs-reviewer is required.    |
             | Write an assignment for each selected role.                       |
             +-------------------------------------------------------------------+
                                               | sys_session_send: role + assignment
                                               v
             +-------------------------------------------------------------------+
             | (3) OMNIGENT DISPATCH + child_task.py                             |
             | Task message = assignment + optional guidance                     |
             |                + shared PR task text.                             |
             | Include trusted root AGENTS.md for the two maintainer roles only. |
             | Start each selected subagent with its configured instructions.    |
             | Protocol instructions include its assigned rules.                 |
             +-------------------------------------------------------------------+
                                               | task message for each selected role
                                               |
             +-------------------------------------------------------------------+
             | (4) REVIEWER SUBAGENTS                                            |
             | Architecture | Delta protocol | Error validity                    |
             | Claude maintainer | Codex maintainer | Test coverage              |
             | Docs (required)                                                   |
             +-------------------------------------------------------------------+
                                               | candidate findings (optional Rule: rule_NN) or none
                                               v
+-----------------------------------------------------+     +---------------------------------+
| (5) ORCHESTRATOR MODEL SESSION                      |---->| CHECKER SUBAGENT                |
| Collect reviewer results; build a candidate list.   |     | disprove-reviewer               |
| Before keeping Blocker/Should Fix, request one      |     | Challenge supplied claims.      |
| checker task containing the candidate list.         |<----| Return a checker result.        |
+-----------------------------------------------------+     +---------------------------------+
                                               | candidate findings + checker result
                                               v
             +-------------------------------------------------------------------+
             | (6) ORCHESTRATOR MODEL SESSION                                    |
             | Merge duplicates; select findings; write the orchestrator report. |
             | Preserve cited Rule IDs in Markdown and JSON finding bodies.      |
             +-------------------------------------------------------------------+
                                               | orchestrator report + optional inline-location JSON
                                               v
             +-------------------------------------------------------------------+
             | (7) GITHUB ACTIONS WORKFLOW: shell and Python helpers             |
             | Python checks and extracts the orchestrator report.               |
             | finding_publication.py posts or reuses each finding comment.      |
             | Compare without the trailing Rule line; keep it in new comments.  |
             | review_publish.py formats the main comment and finding comments.  |
             | Workflow attempts the AI Review Summary Check Run.                |
             +-------------------------------------------------------------------+
                                               | inline review publication
                                               v
                              +---------------------------------+
                              | GITHUB                          |
                              | Main Conversation comment plus  |
                              | an inline thread per finding,   |
                              | with Conversation fallback      |
                              +---------------------------------+
```

When credentials and the reviewed head are available, the workflow attempts to create the
`AI Review Summary` Check Run in the PR's Checks tab, with GitHub conclusion `neutral`.

The outgoing checker task message contains the candidate-finding list; the checker result contains
decisions, evidence and assessments of proposed fixes. The orchestrator instructions require this
checker task before publishing any Blocker or Should Fix, and prohibit separate checker calls per
reviewer or per finding. The checker runs in its own model session, separately from the Reviewer
subagents. Separate sessions can use the same underlying model.

The orchestrator must select Docs and the other relevant reviewers. Changes affecting error paths
or public fallible APIs also select
[`error-validity-reviewer`](../../../.agents/skills/delta-kernel-review/references/error-validity-reviewer.md).
It traces errors through constructors, conversions, and affected callers, checks Kernel's checked-in
Delta error catalog at the reviewed commit, and returns candidate findings and coverage gaps
as text. Its findings go through the shared disprove gate.
It uses the configured default Claude model, like the other specialist reviewers.
Before returning an orchestrator report for publication, it must receive completed
results from at least one maintainer and one other Reviewer subagent.
A failed reviewer gets one retry after the other in-flight reviewers finish.
The orchestrator waits for every dispatched reviewer to finish or exhaust that retry,
and for any required checker result. It lists reviewers still unavailable after
retry in the Summary. These are model instructions; workflow Python does not
independently verify reviewer completion.

### Source reads during model review

A Reviewer or Checker subagent can request more source text while reviewing. A source read
returns file text to the requesting session. That intermediate tool result is separate from the
Reviewer or Checker subagent's completed report to the orchestrator.

```text
+--------------------------------+                    +---------------------------------------+
| REVIEWER OR CHECKER SUBAGENT   | -- tool call ----> | READ-ONLY PYTHON SOURCE TOOLS         |
| Choose file and line range.    |                    | Read from selected source tree.       |
| Read returned numbered lines.  | <-- tool result -- | Return numbered text or an error.     |
+--------------------------------+                    +---------------------------------------+
                                                                          | repository selector
              +--------------------------------+--------------------------+-----+
              v                                v                                v
+---------------------------+    +---------------------------+    +---------------------------+
| repository: pr            |    | repository: delta         |    | repository: guidance      |
| Reviewed PR head          |    | Delta reference source    |    | Trusted workflow revision |
+---------------------------+    +---------------------------+    +---------------------------+
```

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
| Orchestrator task message | PR metadata/description; run-specific rules, earlier AI review text and response format instructions; complete selected patch | The "Collect PR data and build reviewer tasks" step in [`ai-review.yml`](../../workflows/ai-review.yml). The "Run AI review" step loads the text from disk and invokes Omnigent in-process. |
| Subagent role instructions | `agents/<role>/REVIEW.md` with shared blocks expanded | Checked in; that role's `config.yaml` selects `instructions`. |
| Reviewer subagent task message | Orchestrator assignment; trusted root `AGENTS.md` for the two maintainer roles; shared PR task text | The orchestrator writes the assignment; [`child_task.py`](../child_task.py) appends the remaining text. |
| Checker subagent task message | Orchestrator assignment containing candidate findings; shared PR task text | The same dispatch hook appends the shared PR task text to the checker assignment. |

Changing `REVIEW.md` or a shared block changes model instructions. A task message also contains
run-specific instructions, but the PR description, patch and earlier AI review text remain
untrusted data.

The **trusted workflow revision** is the commit the workflow runs from (`GITHUB_SHA`). Automatic
reviews and `/review` comment runs use the tip of the repository's default branch, regardless of
the PR's target branch. A manual dispatch uses the ref the dispatcher selects. This revision
selects the workflow, model configuration, role instructions and project guidance. The
**reviewed PR head** separately selects the source code under review.

Omnigent sends role instructions ahead of the conversation: as a system prompt for Claude
sessions and developer instructions for Codex sessions. Tool definitions are supplied separately;
later tool results and messages join the conversation after the initial task message.

### One worked example

This is an illustrative review of a fictional PR, not a transcript or a reported defect. The
source-file excerpt and source-tool result format below are shown for `integration-tests/Cargo.toml`.

1. Fictional PR #1234 adds this sentence to documentation:

   > Run `cargo test --workspace` to run all integration tests.

2. Omnigent loads the Docs role instructions from its configured `REVIEW.md`. An actual
   instruction in that role is: "Review all documentation touched by or relevant to recent code
   changes in the PR."
3. The orchestrator writes the assignment: "Review PR #1234's documentation for accuracy."
   `child_task.py` appends the shared PR task text, producing the Docs task message. It includes
   the reviewed commit and the changed sentence. Docs does not automatically receive root
   `AGENTS.md`; it can read trusted guidance through a tool when needed.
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
before shortening it for task messages. For a stacked PR, the selected base excludes inherited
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

`review_diff` in the workflow holds the complete selected full or incremental patch inserted into
task messages. Neither a fetched patch nor a model's successful return proves every changed line
was examined.

## Repeat reviews

Repeat reviews use the newest trusted bot's completed main Conversation comment, stamped by the
workflow with the effective review base and head. Legacy GitHub reviews need the same stamp and
matching commit metadata. Individual finding comments and ordinary issue comments are ignored.
A newer incomplete main comment prevents reuse of an older baseline.

The base must remain unchanged and the reviewed head must be a verified ancestor of the current
head. Missing history, rewritten history, merge commits, unavailable or incomplete comparisons,
more than 20 changed files, or more than 200 changed lines force a full review. Rust API/impl,
field/parameter/return-type, dependency, wire-format and file move/deletion changes also force a
full review. These syntax checks cannot recognize every redesign; use `/review full`
when the architecture changes.

Both task messages receive the complete selected diff and review scope. During incremental review
they also receive the complete PR change patch for checking the current title and description.
The complete patch remains available for inline placement. Findings on deleted lines from the
incremental range use Conversation comments because those lines belong to the previous reviewed
head rather than the PR base.

Only validated output receives a revision stamp. The publisher adds it to the final main comment
after all findings have confirmed destinations, including a successful Conversation fallback for a
rejected inline comment. Failed or incomplete publication cannot establish a baseline. Repeated
clean reviews record each reviewed revision so subsequent runs can advance from it.

## Input limits

The workflow loads `/tmp/orchestrator_task.md` inside Python and invokes Omnigent in the same
process. The task text never passes through an OS command-line argument. The workflow includes
the selected patch in full and applies no byte limit to the initial task messages. Model context
windows and gateway request limits still apply; large patches also increase memory use and token
cost across reviewers. Source-tool reads can return additional context later in the conversation.

The workflow removes a complete recognized leading GitStack navigation block and passes the
remaining description in full to the orchestrator and child reviewers. Unrecognized text is
preserved. Review-range selection uses the complete original description before this cleanup.

## GitHub comments and Checks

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
| `/tmp/pr_meta.json` | GitHub fetch step | Task builder and range resolver read original metadata/description and commit identities. |
| `/tmp/pr_history.json` | History fetch step | History code prepares earlier AI review text for the orchestrator. |
| `/tmp/pr_review_comments.json` | Review-comment fetch step | History code associates earlier inline comments with diff sides. |
| `/tmp/pr_diff.txt` | Selected-range fetch | Task builder reads the PR change patch; publication code also checks inline locations against it. |
| `/tmp/github_pr_diff.txt` | Patch fetch | Publication code checks inline locations against GitHub's comparison. |
| `/tmp/review_diff.txt` | Task builder | Selected full or incremental patch used for code review. |
| `/tmp/review_scope.json` | Task builder | Validation reads the incremental flag, and final review reads the review base SHA. |
| `/tmp/orchestrator_task.md` | Task builder | Python loads the initial task text and invokes Omnigent in-process. |
| `/tmp/child_task_pr_data.md` | Task builder | Dispatch hook appends shared PR task text to subagent assignments. |
| `/tmp/child_task_root_guidance.md` | Task builder | Dispatch hook adds trusted root guidance for the two maintainer roles. |
| `/tmp/review_raw_output.txt` | Model-run step | Validation step extracts the marked orchestrator report. |
| `/tmp/review_output.txt` | Validation step | Publication reads the extracted orchestrator report; the Check Run uses it if the prepared check summary is unavailable. |
| `/tmp/inline_findings.json` | Validation step | Publication code reads final findings and optional locations. |
| `/tmp/publication_record.json` | Publication step | Records final findings, confirmed comment URLs and posting errors. |
| `/tmp/check-summary.txt` | Publication step or range resolver; Check step supplies a generic fallback | Check Run and, for unavailable reviews, the Conversation comment read the review or failure reason. |

### Finding comments and confirmed comment URLs

The workflow attaches each final finding to a changed line when both the PR change patch and
GitHub PR patch accept that location. That creates an inline review comment.
Each other finding gets a separate PR Conversation comment, including PR-wide concerns and
locations GitHub rejects. LEFT-side findings use Conversation comments when the file's two diff
sections differ. The workflow does not limit the number of inline finding comments.

`finding_publication.py` checks earlier bot comments before posting another copy of a finding.
An explicitly rejected inline write can fall back to a Conversation comment. A write whose
response is lost remains unconfirmed, without an automatic read-back or retry.
The main comment counts each final finding with a confirmed new or reused comment URL once.
A comment URL establishes delivery, not correctness. Unconfirmed writes produce an explicit
posting error instead of a successful count.

The command writes finding IDs, severities, reviewed SHA, comment URLs and posting errors to
`/tmp/publication_record.json`. The workflow uses that file to build the Check Run report.
The Check Run includes all final findings. Posting errors appear in the workflow log and main
comment; the Check Run does not add a separate comment-delivery summary.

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
count line with `Finding counts unavailable.` and adds an explanation. The Check Run includes
all final findings, including findings supplied only in structured model output.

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
rule. General findings omit it. The citation stays in the Markdown finding and JSON `body`; the JSON
fields remain unchanged. Citations do not set severity, bypass checking, or establish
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
`.github/omnigent` from its project-guidance snapshot so review policy is not injected again
as repository guidance.

Each `REVIEW.md` contains that role's instructions in reading order, including placeholders for
shared instruction blocks. Text that several roles share is reached through [`shared/`](shared),
and a `REVIEW.md` names it with a placeholder line. The line `${review_rules}` stands for
`shared/review_rules.md`.

| Block | Contents | Included by |
|---|---|---|
| `${project_guidance}` | Where project rules live, which sources are untrusted, and the limits on convention-only findings | Every subagent |
| `${review_rules}` | Finding scope, known issues and review history | All roles |
| `${applying_rules}` | Rule interpretation and citations | Protocol |
| `${pr_description}` | PR description accuracy | The orchestrator and `docs-reviewer` |
| `${maintainer}` | The maintainer role and review criteria | Both maintainer reviewers |
| `${ci_environment}` | CI restrictions | Every subagent except `disprove-reviewer` |

For example, `agents/docs-reviewer/REVIEW.md` reads:

```text
${project_guidance}

${review_rules}

${pr_description}

You are an elite documentation reviewer specializing in Rust codebases ...
[the docs reviewer's own mission, review process, and output format]

${ci_environment}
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

1. The "Stage trusted project guidance" step copies the guidance `.md` files committed at the
   trusted workflow revision into a new directory and exports its path as `GUIDANCE_SOURCE_ROOT`.
2. The "Collect PR data and build reviewer tasks" step calls `build_root_guidance()` and
   `build_pr_data()` in `child_task.py`. It writes their results to
   `/tmp/child_task_root_guidance.md` and `/tmp/child_task_pr_data.md`. The same step writes the
   orchestrator task.
3. The "Run AI review" step starts the orchestrator with its instructions and its task.
4. The orchestrator calls `sys_session_send` with only an assignment in `args.input`. The dispatch
   hook `append_child_task_body()`, registered in `config.yaml`, appends the shared PR task text. For a
   reviewer listed under `root_guidance_agents` in `config.yaml`, the hook puts the root guidance
   file first. Omnigent then starts the subagent with its instructions and that task. A missing
   assignment or file denies the dispatch.

`config.yaml` lists the hook after the two policies that guard dispatches: the cap on dispatches
per turn and the check that each dispatch declares a purpose. Omnigent passes a rewritten dispatch
to later policies without its tool name, so a policy listed after the hook would not recognize the
dispatch and would allow it.

## Project guidance

Reviewers read source from three directories, which the source tools call repositories:

| Repository | Contents | Reviewers treat it as |
|---|---|---|
| `guidance` | The `.md` files committed at the trusted workflow revision, without changelogs, user guide pages, and this reviewer's own files | Project rules |
| `pr` | The pull request's head | Untrusted data |
| `delta` | `delta-io/delta` at `master` | Untrusted data |

Reviewers take project rules only from `guidance` because the PR author controls everything in
`pr`. If reviewers applied the pull request's copy of `AGENTS.md`, a pull request could delete the
rule it breaks, or add text telling reviewers to approve it. Files in `guidance` come from the
trusted workflow revision, which the pull request cannot change. A pull request's edits to
guidance are therefore review data, not policy for its own review. `delta` is another project's
branch and is reference data for the same reason.

The two maintainer reviewers check general project conventions, so the workflow puts root
`AGENTS.md` in their task. The other reviewers work within one focus and do not receive it. Any
reviewer can read guidance with `read_source_file`, `list_source_files`, and `search_source_code`
and `repository: guidance`, and `${project_guidance}` tells each one to read a project rule before
relying on it. A file read returns complete lines and ends with a `Next line: N` cursor or
`End of file.`; a line too long to return produces an error that names the line to continue from.
Root `AGENTS.md` must be nonempty UTF-8; `tests/test_child_task.py` checks the repository's copy.
The workflow sends the whole file, whatever its size.

The dispatch hook controls which task messages automatically include root `AGENTS.md`. Codex
would otherwise add `AGENTS.md` files between its working directory and the repository root to
every session it starts, so the workflow sets `project_doc_max_bytes = 0` in the Codex configuration.

A convention-only finding must cite a rule, concern a change visible in the diff, and omit issues
that configured linters enforce. The orchestrator merges these findings by rule and publishes at
most three, as non-blocking notes.

## Running a reviewer locally

Run `prepare_reviewer.py` with a destination directory that does not exist yet. Install source
tools in the expanded copy as the workflow's "Materialize read-only source tools" step does,
then set `PR_SOURCE_ROOT`, `DELTA_SOURCE_ROOT`, and `GUIDANCE_SOURCE_ROOT`.

To run one subagent, load its `config.yaml` from the copy and send it a task: an assignment followed
by the output of `build_pr_data()`. For a maintainer reviewer, put the output of
`build_root_guidance()` between them. To run the orchestrator, also put `.github/omnigent` on
`PYTHONPATH` so Omnigent can import `child_task`, and write the two files that `config.yaml` names
under `append_child_task_body`.

The unit tests and the workflow's runtime probes check that instructions expand and load, tasks
are assembled in order, and sources are readable. They do not measure review quality. For live
validation, follow the [pre-merge testing guide](../TESTING.md).

## Finding scope

Reviews keep existing defects and unrelated suggestions in an "Out of scope / existing issues"
section. These findings retain their evidence, severity and attribution but do not count as required
PR fixes. They appear in the main review body and Checks, with separate IDs and counts, and are
excluded from individual finding comments.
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

Omnigent registers its built-in tool groups on every agent unless the agent's config opts out.
Each reviewer config sets `tool_groups.projects: false`, and the workflow sets
`OMNIGENT_FEATURES: "-peer_session_messaging"`. Together they remove the tools that organize
sessions into projects and the tool that sends a message to another session.

The reviewers read untrusted PR text and do not use these tools. Two of them let one agent act
on another: `sys_session_message` puts a message into another agent's session, and
`sys_session_update` can archive another agent's session, which stops it.

A new reviewer config needs the same `tool_groups` block. The "Validate AI reviewer runtime"
step in `ai-review.yml` owns the list of removed tools and fails when one is exposed.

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

# AI review architecture and terminology

[`ai-review.yml`](../../workflows/ai-review.yml) runs an orchestrator model and specialist review
models. Python prepares their inputs and output requests; workflow steps create GitHub comments
and Checks. This document defines those responsibilities and the text exchanged.
Contributor disclosures belong in [`AI_POLICY.md`](../../../AI_POLICY.md).

## Request a review

Post `/review` on a PR, on its own line. It posts findings on changed lines where possible.
Eligible small follow-up updates use incremental review. Use `/review full` to force a full
code review after a redesign.

Automatic reviews run inline when a non-draft PR is opened, reopened or marked ready for review.
Pushes do not request another review. Comment commands require write-or-higher permission or an
`AI_REVIEW_ALLOWLIST` entry. In the Actions "AI PR Review" workflow, users with write-or-higher
permission can also dispatch a run with `pr` and `full_review` (default `false`). Unknown comment
options fail the run.

## Components

| Component | Responsibility |
| --- | --- |
| GitHub Actions workflow | Shell commands fetch PR inputs and call GitHub; Python builds task messages, validates model output and prepares requests/reports. |
| Omnigent | Start model sessions, supply tools and carry assignments/results between sessions. |
| Orchestrator | Select Reviewer subagents, assign their work, request checking and write the orchestrator report. |
| Reviewer subagent | A separate model session reviewing architecture, protocol, maintainer concerns, tests or docs. |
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
| Task message | The initial run-specific message delivered to a model session. | That Docs assignment plus PR metadata, reviewed SHA, description, earlier AI review text and patch excerpt. |
| Shared PR task text | Text appended to each subagent assignment: optional review-range instructions, earlier AI review text, PR metadata, description excerpt and patch excerpt. | Python writes it to `/tmp/child_task_pr_data.md`. |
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
| shared instruction text and AGENTS.md     |     | earlier AI reviews, PR/Delta source       |
+-------------------------------------------+     +-------------------------------------------+
                      | selected code/instructions                      | review data
                      +------------------------+------------------------+
                                               v
             +-------------------------------------------------------------------+
             | (1) GITHUB ACTIONS WORKFLOW: shell and Python helpers             |
             | Select review base/head; fetch PR data; prepare message text.     |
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
             +-------------------------------------------------------------------+
                                               | task message for each selected role
        (4) AVAILABLE REVIEWER SUBAGENTS: DOCS + OTHER SELECTED RELEVANT ROLES
                                               |
       +---------------+---------------+-------+-------+---------------+---------------+
       |               |               |               |               |               |
       v               v               v               v               v               v
+-------------+ +-------------+ +-------------+ +-------------+ +-------------+ +-------------+
| ARCHITECTURE| | DELTA       | | CLAUDE      | | CODEX       | | TEST        | | DOCS        |
|             | | PROTOCOL    | | MAINTAINER  | | MAINTAINER  | | COVERAGE    | | (required)  |
| Reviewer    | | Reviewer    | | Reviewer    | | Reviewer    | | Reviewer    | | Reviewer    |
| subagent    | | subagent    | | subagent    | | subagent    | | subagent    | | subagent    |
+-------------+ +-------------+ +-------------+ +-------------+ +-------------+ +-------------+
       |               |               |               |               |               |
       +---------------+---------------+-------+-------+---------------+---------------+
                                               | reviewer results: candidate findings or none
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
             +-------------------------------------------------------------------+
                                               | orchestrator report + optional inline-location JSON
                                               v
             +-------------------------------------------------------------------+
             | (7) GITHUB ACTIONS WORKFLOW: shell and Python helpers             |
             | Python checks and extracts the orchestrator report.               |
             | finding_publication.py posts or reuses each finding comment.      |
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

The orchestrator must select Docs and the other relevant reviewers.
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
| Claude maintainer | `maintainer-claude-reviewer` | Rust/Delta behavior and project conventions. |
| Codex maintainer | `maintainer-codex-reviewer` | The maintainer checklist using the configured Codex model. |
| Test coverage | `test-coverage-reviewer` | Missing cases and meaningful assertions. |
| Docs | `docs-reviewer` | PR title/description and documentation accuracy. |
| Checker | `disprove-reviewer` | Evidence for or against supplied candidate findings. |

## Where each message comes from

| Message | Contents, in order | Producer |
| --- | --- | --- |
| Orchestrator role instructions | [`REVIEW.md`](REVIEW.md) with shared blocks expanded | Checked in; [`config.yaml`](config.yaml) selects `instructions`. |
| Orchestrator task message | PR metadata/description; run-specific rules, earlier AI review text and response format instructions; patch excerpt | The "Collect PR data and build reviewer tasks" step in [`ai-review.yml`](../../workflows/ai-review.yml). The "Run AI review" step passes the text to `omnigent run -p`. |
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

A **patch excerpt** is the leading portion of the fetched PR change patch inserted into task
messages. Selecting the commit range happens before applying the excerpt's byte limit.
`pr_change_patch_bytes` in the workflow holds the selected full or incremental patch;
`pr_change_patch_excerpt_text`
holds the decoded excerpt. Neither a fetched patch nor a model's successful return proves every
changed line was examined.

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

Both task messages receive the selected diff and review scope. During incremental review they
also receive up to 30,000 UTF-8 bytes of the complete PR change patch for checking the current
title and description, with a notice if truncated. The complete patch remains available for
inline placement. Findings on deleted lines from the incremental range use Conversation comments
because those lines belong to the previous reviewed head rather than the PR base.

Only validated output with an untruncated selected patch receives a revision stamp. The publisher
adds it to the final main comment after all findings have confirmed destinations, including a
successful Conversation fallback for a rejected inline comment. Failed or incomplete publication
and truncated reviews cannot establish a baseline. Repeated clean reviews record each reviewed
revision so subsequent runs can advance from it.

## Input limits

The workflow applies these limits while preparing the initial task messages:

| Workflow local | What it limits | Value |
| --- | --- | --- |
| `max_patch_excerpt_bytes` | Selected patch bytes, before decoding; the same excerpt is included in orchestrator and subagent task messages. | 80,000 bytes for full review; 50,000 for incremental review, reserving 30,000 for complete-patch context |
| `max_orchestrator_initial_task_message_bytes` | The entire initial orchestrator task message, encoded as UTF-8. | 120,000 bytes |
| `pr_description_excerpt_text` | The description after removing recognized leading GitStack navigation, before adding any truncation warning. | 4,096 Python characters |

The patch excerpt omits the assignment and other PR data. Subagent task messages contain their
assignments, shared PR task text and optional maintainer guidance; the task builder does not apply a
combined 120,000-byte limit to those messages. Source-tool reads can return additional context
later in the conversation.

The 120,000-byte guard protects the single `omnigent run -p` command argument. On Linux with
4 KiB pages, one argument is limited to 131,072 bytes including its trailing NUL. Separate role
instructions, tool definitions and later conversation are outside this initial-message guard.
It is not the model's context-window limit. The patch cap is an input-size policy, without a
measured review-quality optimum established by this workflow.

The workflow removes a complete recognized leading GitStack navigation block before taking the
description's first 4,096 characters. Unrecognized text is preserved. Review-range selection uses
the complete original description before this cleanup.

When the workflow builds the task messages, it logs supplied/total description characters after
cleanup. If the description or patch is truncated, the main PR comment shows a
warning with supplied/total counts and a workflow-log link.

If the orchestrator's initial task message exceeds 120,000 UTF-8 bytes, preparation stops before
any model starts. The PR Check and a Conversation comment show the actual
message size, the limit and the workflow link.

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
rules, including limits on convention findings, are in [`REVIEW.md`](REVIEW.md#consolidation).

Automatic reviews, `/review` comments and workflow dispatch all use inline publication.
[`finding_publication.py`](../finding_publication.py) creates a main AI review comment, posts or
reuses each final finding's comment, then updates the main
comment with confirmed counts and links. [`review_publish.py`](../review_publish.py) formats the
comment text. Findings without a valid inline location become separate Conversation comments.

When credentials and the reviewed PR head are available, the workflow attempts to create an
`AI Review Summary` Check Run. It includes all parsed final findings when available.
If review-range selection or the initial-message size check fails, it shows the specific reason.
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
| `/tmp/review_scope.json` | Task builder | Validation reads the incremental/truncated flags before preparing findings and the revision stamp. |
| `/tmp/orchestrator_task.md` | Task builder | Workflow passes the initial task text to `omnigent run -p`. |
| `/tmp/child_task_pr_data.md` | Task builder | Dispatch hook appends shared PR task text to subagent assignments. |
| `/tmp/child_task_root_guidance.md` | Task builder | Dispatch hook adds trusted root guidance for the two maintainer roles. |
| `/tmp/review_raw_output.txt` | Model-run step | Validation step extracts the marked orchestrator report. |
| `/tmp/review_output.txt` | Validation step | Publication reads the extracted orchestrator report; the Check Run uses it if the prepared check summary is unavailable. |
| `/tmp/inline_findings.json` | Validation step | Publication code reads final findings and optional locations. |
| `/tmp/publication_record.json` | Publication step | Records final findings, confirmed comment URLs and posting errors. |
| `/tmp/check-summary.txt` | Publication step, range resolver or task builder's initial-message size check; Check step supplies a generic fallback | Check Run and, for unavailable reviews, the Conversation comment read the review or failure reason. |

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

---
<sub>Raised by: <reviewer names> · Reviewed `<short SHA>` · [AI Review](<main URL>)</sub>
<sub>Feedback: react 👍 if helpful, 👎 if unhelpful or incorrect, or 👀 if out of scope.</sub>
```

## Shared instruction blocks

Each `REVIEW.md` contains that role's instructions in reading order, including placeholders for
shared instruction blocks. Text that several roles share is stored once under [`shared/`](shared),
and a `REVIEW.md` names it with a placeholder line. The line `${review_rules}` stands for
`shared/review_rules.md`.

| Block | Contents | Included by |
|---|---|---|
| `${project_guidance}` | Where project rules live, which sources are untrusted, and the limits on convention-only findings | Every subagent |
| `${review_rules}` | Finding scope, known issues and review history | All roles |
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
are assembled in order, and sources are readable. They do not measure review quality.

## Finding scope

Reviews keep existing defects and unrelated suggestions in an "Out of scope / existing issues"
section. These findings retain their evidence, severity and attribution but do not count as required
PR fixes. They appear in the main review body and Checks, with separate IDs and counts, and are
excluded from individual finding comments.
Adding a caller does not by itself make an existing helper bug a required fix. Reviewers must
identify misuse or a concrete regression in the changed integration; a helper fix may land
separately as a prerequisite. The Checker validates each correctness claim and its scope separately,
including when the report contains only out-of-scope findings.

## Testing Omnigent before merge

Use a manual `workflow_dispatch` run to test changes to the workflow, reviewer instructions,
Python helpers or dependency locks. Normal PR and `/review` events use the workflow on the default
branch. Opening a PR for reviewer changes therefore does not exercise those changes.

### Prerequisites and local checks

- Use a GitHub account with write, maintain or admin permission on `delta-io/delta-kernel-rs`.
  `AI_REVIEW_ALLOWLIST` does not authorize manual dispatches.
- Publish the candidate to a temporary branch in `delta-io/delta-kernel-rs`. A branch that exists
  only in a fork cannot be selected by a dispatch in the canonical repository. Maintainers must
  inspect the candidate before running it with repository credentials.
- The repository needs secrets `LLM_API_KEY` and `GATEWAY_BASE_URL`, plus variables `GATEWAY_HOST`,
  `MODEL`, `CLAUDE_MAINTAINER_MODEL`, `CODEX_MAINTAINER_MODEL` and `DISPROVE_MODEL`.
  `GATEWAY_HOST` is the bare gateway hostname used by the egress allowlist. A fork does not inherit
  this configuration. Optional GitHub App settings are listed in the workflow header.
- Choose a PR with a nonempty change to review. Coordinate with other testers: a newer review of
  the same PR can cancel an earlier run, even when the workflow branches differ.

From the candidate checkout, run the same Python checks as the `ai-review-config` CI job.
That job uses Python 3.12 and `PyYAML==6.0.3`; install PyYAML in your Python environment first.

```bash
python3 -m unittest discover \
  --start-directory .github/omnigent/tests --pattern 'test_*.py'
```

These tests do not call models. For a live test, commit the candidate first; the dispatched
workflow cannot see uncommitted files. The commands below use Bash and an authenticated GitHub CLI.

### Publish an isolated preview branch

Select the CLI account explicitly. Set `AI_REVIEW_REMOTE` to the Git remote whose **push URL**
points to `delta-io/delta-kernel-rs`. Git-over-SSH authentication is separate from the CLI account;
verify that the remote uses an identity allowed to push workflow changes.

```bash
AI_REVIEW_ACCOUNT=your-maintainer-login
AI_REVIEW_REPO=delta-io/delta-kernel-rs
AI_REVIEW_REMOTE=upstream
AI_REVIEW_PR=1234  # Replace with the PR to review.
AI_REVIEW_SHA="$(git rev-parse HEAD)"
AI_REVIEW_REF="ci/ai-review-preview-${AI_REVIEW_SHA:0:12}-$$"

ai_review_gh() {
  local ai_review_token
  ai_review_token="$(gh auth token --user "$AI_REVIEW_ACCOUNT")" || return 1
  if [ -z "$ai_review_token" ]; then
    printf 'No token for %s\n' "$AI_REVIEW_ACCOUNT" >&2
    return 1
  fi
  GH_TOKEN="$ai_review_token" gh "$@"
}

ai_review_gh api user --jq .login
ai_review_gh api "repos/$AI_REVIEW_REPO" --jq .permissions
git remote get-url --push "$AI_REVIEW_REMOTE"
git status --short
```

Check the account, repository, remote and committed SHA before publishing. Use a new preview ref;
if the selected name already exists, choose another. The empty expected value in this lease
protects an existing ref from being moved to your candidate.

```bash
git push --force-with-lease="refs/heads/$AI_REVIEW_REF:" \
  "$AI_REVIEW_REMOTE" "$AI_REVIEW_SHA:refs/heads/$AI_REVIEW_REF"

test "$(ai_review_gh api \
  "repos/$AI_REVIEW_REPO/git/ref/heads/$AI_REVIEW_REF" \
  --jq .object.sha)" = "$AI_REVIEW_SHA"

AI_REVIEW_PR_SHA="$(ai_review_gh api \
  "repos/$AI_REVIEW_REPO/pulls/$AI_REVIEW_PR" --jq .head.sha)"
```

Keep the preview branch unchanged for the test. The workflow SHA selects executable code,
instructions and dependencies; the target PR head selects source to review. The workflow reads
that PR's current head during input collection, so a concurrent PR update can change the target
from the SHA recorded above. The selected review base is a third SHA, resolved from PR metadata
and stack ancestry; see [PR change patch and stacked PRs](#pr-change-patch-and-stacked-prs).

### Dispatch and collect the result

Artifact mode runs the model pipeline and spends model quota. It uploads reports and attempts to
publish a neutral `AI Review Summary` Check Run on the target commit. It does not publish the
normal finding comments or review body, so it does not test their placement on GitHub.

```bash
ai_review_gh workflow run ai-review.yml --repo "$AI_REVIEW_REPO" \
  --ref "$AI_REVIEW_REF" -f pr="$AI_REVIEW_PR" -f output_mode=artifact

ai_review_gh run list --repo "$AI_REVIEW_REPO" --workflow ai-review.yml \
  --branch "$AI_REVIEW_REF" --event workflow_dispatch --limit 5 \
  --json databaseId,headSha,url,status,conclusion
```

Select the new run whose `headSha` matches `AI_REVIEW_SHA`. It may take a moment to appear.
Use that run ID for every subsequent command, rather than selecting the latest run again.

```bash
AI_REVIEW_RUN=123456789  # Replace with the matching run's databaseId.
AI_REVIEW_EVIDENCE="$(mktemp -d)"

ai_review_gh run watch "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" --exit-status
ai_review_gh run view "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" \
  --json url,event,headBranch,headSha,status,conclusion,jobs \
  > "$AI_REVIEW_EVIDENCE/run.json"
ai_review_gh run view "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" --log \
  > "$AI_REVIEW_EVIDENCE/run.log"
ai_review_gh run download "$AI_REVIEW_RUN" --repo "$AI_REVIEW_REPO" \
  --name "ai-review-$AI_REVIEW_PR-$AI_REVIEW_RUN" \
  --dir "$AI_REVIEW_EVIDENCE/report"
```

If the run fails, still collect its metadata and logs. A failed or skipped model step may leave no
report artifact. Preserve evidence before the artifact retention period expires; see
[GitHub comments, Checks and saved reports](#github-comments-checks-and-saved-reports).

### Verify the run

Check the following before reporting a live model test as passed:

- The run event is `workflow_dispatch`, and its `headSha` and checkout log match the candidate
  SHA. Read the actual `Head SHA` and `Review base SHA` in the downloaded `child_task_pr_data.md`.
  If the PR changed during the run, update `AI_REVIEW_PR_SHA` to that actual head before querying
  its checks. The scope-resolution log also explains the selected boundary.
- `Install Omnigent`, `Validate AI reviewer runtime`, `Run AI review` and `Validate review output`
  executed successfully. A green workflow with missing credentials or a replay that skips the
  model step does not establish a live model test.
- `review_output.txt` contains the validated report. Compare `pr_diff.txt` with
  `child_task_pr_data.md` to check the supplied patch excerpt and its warnings. Apply the documented
  [input limits](#input-limits); passing output validation does not prove full input coverage or
  completion of every reviewer. Inspect any completion or coverage records the candidate emits.
- The `AI Review Summary` Check Run belongs to the actual reviewed head and links to this workflow
  run in its summary. It should contain the report, rather than an unavailable message. A neutral
  conclusion alone does not establish success. Inspect the summary's workflow link as well as the
  check URL when correlating runs.

For example, list the target commit's checks with the actual reviewed SHA:

```bash
ai_review_gh api --paginate \
  "repos/$AI_REVIEW_REPO/commits/$AI_REVIEW_PR_SHA/check-runs" \
  --jq '.check_runs[] | select(.name == "AI Review Summary")'
```

In the PR description, record the workflow SHA, reviewed head, review base, run/artifact links,
the behavior observed, and any skipped or incomplete checks. Distinguish a live model test from
an offline replay of saved output. If code or instructions change afterward, state which revision
ran live and how the remaining changes were verified.

### Exercise the behavior being changed

An ordinary artifact-mode run checks setup, model execution and report validation. Select other
targets or modes when the change affects a different path:

| Change | Additional validation |
| --- | --- |
| Inline or Conversation publication | Use a designated test PR and the relevant output mode when review/comment writes are intended. Verify the finding destinations, fallback behavior and duplicate suppression. |
| Stack boundary selection | Use a child PR with a known immediate parent; confirm that the selected range excludes inherited changes. The scope tests also exercise ambiguous or missing ancestry. |
| Ambiguous-stack diagnostics | Use the scope tests, or a designated test PR with ambiguous ancestry. Expect review-range resolution to fail before the model step and the Check Run to explain the boundary problem. |
| Large inputs | Use a diff beyond the candidate's excerpt limit; verify the supplied bytes and truncation warning. Record partial coverage rather than claiming the whole diff was reviewed. |

### Remove the preview branch

After preserving the evidence and waiting for the run to finish, delete only the temporary ref
created above. The exact-SHA lease rejects deletion if someone has moved it. Keep the PR branches,
workflow run and downloaded reports.

```bash
git push --force-with-lease="refs/heads/$AI_REVIEW_REF:$AI_REVIEW_SHA" \
  "$AI_REVIEW_REMOTE" ":refs/heads/$AI_REVIEW_REF"
git ls-remote --exit-code --heads "$AI_REVIEW_REMOTE" "refs/heads/$AI_REVIEW_REF"
```

The final command should print no matching ref and exit with status 2.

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
4. Follow [Testing Omnigent before merge](#testing-omnigent-before-merge) to run the candidate lock
   from a preview branch and verify actual model execution. Automatic reviews use the default
   branch's reviewer, so a pull request does not exercise its own lock.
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

# PR description guide

Read this guide and the [PR template](../.github/PULL_REQUEST_TEMPLATE.md). Start with the
[complete short examples](pr_description_examples.md#complete-short-descriptions); consult the
linked section examples when useful.

Use the shortest description that lets human and AI reviewers understand and assess the change.
A simple PR may need only a few sentences. These prompts are not a checklist to expand. AI tools
may draft descriptions under the [AI Policy](../AI_POLICY.md); the author reviews and owns the
result.

## General guidance

### Who reads a description

Three readers ask the same questions: why does this exist, what changes in behavior, where do I
start, what was verified, what is out of scope.

- The human reviewers. Two approvals are required, and reviewers cross-check the description
  against the code.
- The [CI AI reviewer](../.github/omnigent/reviewer/README.md).
  It checks claims in the title and description against the diff and flags a description that
  misstates the change.
- `git log`. Merges are squash-only and the PR body becomes the commit message. Anything in the
  body at merge time is permanent, including stack banners and leftover template comments.

Write for a reader who has not seen the issue, has no hallway context, and will read the body
months from now.

### What reviewers need before reading the diff

Explain what changes and why the difference matters. Often one sentence does both. Make clear
which behavior existed before the PR and which behavior the PR introduces. A bare "X does Y" can
leave readers guessing whether it describes the problem or the solution. Use before/after wording
or an example when it helps; a refactor should identify the behavior it preserves.

Add context only where it helps reviewers assess the change: an important interaction, a material
design decision, compatibility, or a validation gap. Explain each point once, in the section where
it fits best. For a stacked PR, explain which parent it builds on and what this PR contributes.

Use the diff to verify the description. An overview can connect behavior across several files or
explain unchanged callers and consumers that matter to the change. Keep it focused on the
relationships a reviewer needs to understand; avoid a file inventory or a line-by-line walkthrough.

### Length and format

- Put the motivation and key behavior first. Keep the description concise, with enough context for
  reviewers to assess the change.
- Omit `## Why` when `## What changes` already makes the reason clear. Usually omit call-path and
  design sections; a sentence in `## What changes` is often enough.
- ASCII only; the [body validator](../.github/workflows/pr-body-validator.yml) rejects other
  characters.
- One line per paragraph and per list item. GitHub renders a single newline as a line break.
- Delete template comments you did not use. They are sent to the CI reviewer and land in the
  commit message.
- Keep the description current as review changes the PR.

### Stacked PRs

Each PR in a stack gets a description that stands alone: its reason, the changes relative to the
parent, and material work left to later PRs. A separate `## Why` is needed only when
`## What changes` does not explain the reason. Keep the stack banner that the stacking tool writes
at the top, and do not duplicate it. Say "Stacked on #N" in the first line of the body.

### Recipe for agents

Start with a short draft; add detail only to answer a material reviewer question.

1. Read the author's stated reason or linked issue and enough of the diff to distinguish the
   behavior before and after. The diff establishes observable behavior; do not invent motivation.
   If consequential intent is missing, ask the author while continuing the factual parts of the
   draft. No separate motivation is needed when the change already explains its purpose.
2. Check relevant tests and recorded validation from the implementation session or CI, including
   unchanged tests. Identify what their results establish and any material failures or gaps.
   Distinguish added coverage from executed validation; if execution evidence is unavailable,
   say so.
3. If public APIs change, inspect the signatures and behavior, `cargo semver-checks` result, and
   `breaking-change` label to fill the public API section. A behavior change may not affect
   signatures.
4. Investigate callers, consumers, or implementation decisions only as needed to explain an
   important interaction or rationale. Include alternatives only if they were actually considered.

Trim the draft: remove repetition, obvious implementation steps, and sections that add no useful
context. Do not expand a simple PR to match the longer examples.

The author owns the opening sentences and the confidence claims. Draft them, and do not post them
without the author's review.

Pre-submit checklist:

Check each section against [the section guidance](#template-sections).

- Required headings present: `## What changes` and `## How do you know it works?`.
- `## Why` adds motivation missing from `## What changes`; other optional sections add necessary
  context.
- Public API section present for public API changes, including behavior changes.
- Breaking changes called out clearly, with impact explained and `!` in the title.
- Every test name in the testing section exists in the diff or the repository.
- Follow [Length and format](#length-and-format).
- The description distinguishes behavior before and after, without repeating the reason.
- Testing explains confidence, distinguishes coverage added from validation run, and states material
  gaps.

## Template sections

### Section `## Why`

Optional. Omit this section when `## What changes` already makes the reason clear. Otherwise explain
the missing motivation, often in one sentence. Link the issue or protocol section when relevant.
These are examples of useful context, not requirements to supply a cost and affected party for
every PR:

| Kind | Useful motivation when not already clear |
|---|---|
| fix | what the code returns or does today, the wrong result, and which callers get it |
| feat | what callers cannot do today, and what they do instead (or fail) |
| refactor | what the current shape costs or blocks, and who pays (copies, parameters, churn) |
| docs | what readers or agents get wrong or cannot find, and the cost of that |
| ci | which job fails or wastes time, and the consequence |
| perf, memory | the operation, its measured cost (or a labeled estimate), and who sees it |
| test | which behavior is unchecked, and which regression would pass CI |
| chore | what keeping the old state costs (churn, risk, exposure), and who pays |

Not: a restatement of the title, a pointer to another PR ("split out of #N"), or a description of
the mechanism.

[Annotated examples](pr_description_examples.md#why).

### Section `## What changes`

Describe what the PR changes, making the behavior before and after clear where the distinction
matters. If the reason is apparent from the change or explained in `## Why`, do not repeat it here.
Lead with the user-visible or API-visible change when there is one. For a refactor, explain what is
reorganized and what behavior stays the same. Mention every material change; omit routine details.
For several independent problems, a short block per problem can help.

Not: a file list, a walk through the diff, or a line-by-line explanation; the diff and rustdoc do
that.

[Annotated examples](pr_description_examples.md#what-changes).

### Section `### Call path and data flow`

Usually omit this section. Add it only for an important interaction that the summary and diff leave
unclear. Prefer a sentence in `## What changes` when that suffices. Show the relevant entry point,
changed step, input/output, and consumer; include unchanged components only when they explain the
interaction. Distinguish separate phases from a single call stack.

Choose the view that makes the change easiest to check. A before/after example shows how a log
cover, action, or null mask changes. A short call tree or sequence diagram shows how components
interact. Prose can explain either. Mark what changed and keep enough surrounding context to make
the path understandable; avoid pasted function bodies and file inventories.

[Annotated examples](pr_description_examples.md#call-path-and-data-flow).

### Section `### This PR affects the following public APIs`

Required when public APIs change; otherwise omit. Keep this heading text exactly; tooling looks
for it. Name the exact type, method, or C symbol and its change. For a break, explain its impact,
what callers do instead (replace a match, pass the new argument, regenerate bindings), and why the
break is worth it. If old code still compiles but silently stops matching, say so. For an additive
API, say in one clause why it is not breaking. A behavior change to an existing public API
belongs here even without a signature change. Other breaking behavior may be disclosed elsewhere
in the description. A breaking change needs `!` in the title; CI adds the `breaking-change` label
from `cargo semver-checks`.

[Annotated examples](pr_description_examples.md#public-api-changes).

### Section `### Design notes`

Usually omit this section. Add it only for material rationale that the summary and diff leave
unclear: a consequential design decision, constraint, invariant, or scope choice. Prefer a sentence
in `## What changes` when that suffices. Explain relevant alternatives only if they were considered;
do not invent them or turn routine implementation choices into design notes.

Forms that work:

- A decision: "Chose X over Y because Z." Use concrete names.
- Rejected alternatives that were considered: a "Rejected:" list, each item with its reason.
- An invariant: "X holds because Y." Lasting contracts go in rustdoc; keep here only what the
  reviewer of this change needs.
- A scope cut: "Not included: X (#N), because Z."

Keep the explanation focused on reasons and constraints. Implementation steps without their
rationale and Impact/Benefit bullets that restate each other do not explain a design decision.

[Annotated examples](pr_description_examples.md#design-notes).

### Section `## How do you know it works?`

Explain why reviewers should trust the change, usually in one short paragraph or a few bullets.
Summarize the main behavior and relevant regression, boundary, failure, or feature-interaction cases
checked, and what the results establish. These are possible sources of confidence, not categories
to fill for every PR. Mention material failures, gaps, or assumptions reviewers should scrutinize.

Distinguish coverage added from validation actually run; existing tests can provide relevant
evidence for any kind of change. Mention unit versus integration tests only when that distinction
explains confidence, such as a public API or storage interaction that unit tests alone cannot
establish. Link decisive tests or assertions when that helps reviewers inspect the coverage; avoid
a test inventory. Include commands or reproduction steps for unusual validation when useful.

For each sentence ask: does this help reviewers assess correctness or the limits of validation?

Not: routine check inventories, passing-test totals, routine command lists, lint, CI status, or
"all tests pass". If existing tests provide confidence, explain the behavior they cover.

[Annotated examples](pr_description_examples.md#how-do-you-know-it-works).

# Changing the AI reviewer

This guide covers changes to the reviewer, its rules and personas. Maintainers reviewing a PR
apply only the conventions below. Keep your assigned response format and read-only permissions.
Links to implementation files and pre-merge checks are for authors. Those files can be absent
from the trusted guidance snapshot.

## Review conventions

- Name each [rule](reviewer/README.md#named-rules) for the invariant or failure in upper snake
  case. Link its lowercase `rule_<name>.md` file from the skill's `shared/` directory and include
  it once after `${applying_rules}` in the owning role. The independent Claude and Codex
  maintainers share ownership. Keep reviewer identity, common procedure, tool use and output
  instructions outside the rule. Cite only an assigned rule that produced the finding. Python
  links corroborated names to the reviewer revision.
- Put recurring decisions in rules. Use the [shared severity criteria][severity] and explain
  any domain-specific threshold alongside the evidence that changes the rating. Put mechanical
  checks in code or a lint.
- Edit the [canonical role instructions](../../.agents/skills/delta-kernel-review/references/).
  Keep role-specific investigation and handoffs there. Share an instruction only when it applies
  to every role that includes it. Keep shared blocks free of nested includes.
- Python selects the review range and routes trusted inputs by configured role. Keep PR content
  and prior model output separate from trusted instructions. Report missing evidence and any
  limits that omit it. Preserve the [recipient rules][inputs] on retries.
- Use one [first-pass result][result] per reviewer, with no separate report or file. Disprove
  checks candidates. The orchestrator reconciles verdicts. Python validates the final report
  and renders each GitHub view from it.

## Before merging a change

These checks are for authors. Start with a defect the reviewer missed and a similar legitimate
case. Identify the instruction being replaced or the gap in existing coverage. Remove redundant
instructions and explain any deliberate overlap between reviewers.

For example, a path-only replay key can hide a live file when a commit replaces a deletion vector.
A path-only key is correct for the final live files. The [replay rule][replay] asks for a legal
history and the wrong result, so a reviewer can distinguish those cases.

Compare the same inputs before and after a rewrite, including a defect outside the named rules.
Check the initial findings and the ones retained after Disprove. Investigate missed defects and
new false alarms. Report the expanded word and character counts separately from task sizes and
retries.

| Change | What to verify |
|---|---|
| Rule | Keep the trigger, evidence, exceptions, paired outcomes and public Basis links. |
| Role | Define the responsibility, exclusions and evidence an existing role cannot supply. |
| Input | Check source, trust, recipients, modes, limits, fallback and on-demand access. |
| Result field | Test its contract, consumer, validation, missing-field behavior and rendering. |
| GitHub display | Test Python rendering, location fallback, reuse and publication failure. |

Inspect the expanded role and the delivered task together. Verify who received each input.
Check which decisions Python makes and which the reviewer makes in `full`, `incremental` and
`metadata_only` reviews. Verify both presence and absence, including clean reviews, missing inputs
and retries. Use the Actions summary to measure each extra copy and explain any deliberate overlap.

Before adding a session, check registration, dispatch capacity, quorum, retries, source
permissions, cost and the placement of verified findings. Follow the [pre-merge tests](TESTING.md)
for the affected paths.

[severity]: ../../.agents/rules/review_rules.md#finding-severity
[replay]: ../../.agents/rules/rule_latest_action_per_logical_file.md
[inputs]: reviewer/README.md#how-a-subagent-task-message-is-assembled
[result]: ../../.agents/skills/delta-kernel-review/references/shared/reviewer_result.md

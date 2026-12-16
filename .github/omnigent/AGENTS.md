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
case. Explain where existing coverage falls short and remove any instructions the change replaces.

| Change | What to verify |
|---|---|
| Rule | Show the trigger, required evidence, exceptions, paired examples and public basis. |
| Role | Define the responsibility, exclusions and evidence an existing role cannot supply. |
| Input | Identify its source, trust, recipients, missing-input behavior and on-demand access. |
| Result field | Name its consumer. Update the shared contract, validator and round-trip tests. |
| GitHub display | Test Python rendering, location fallback, reuse and publication failure. |

Inspect the expanded role and the delivered task together. Check which decisions Python makes
and which the reviewer makes in `full`, `incremental` and `metadata_only` reviews. Verify both
presence and absence, including clean reviews, missing inputs and retries. Use the Actions
summary to measure each extra copy and explain any deliberate overlap.

Before adding a session, check registration, dispatch capacity, quorum, retries, source
permissions, cost and the placement of verified findings. Follow the [pre-merge tests](TESTING.md)
for the affected paths.

[inputs]: reviewer/README.md#how-a-subagent-task-message-is-assembled
[result]: ../../.agents/skills/delta-kernel-review/references/shared/reviewer_result.md

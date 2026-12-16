---
name: delta-kernel-review
description: Review delta-kernel-rs changes using the repository's AI reviewer prompts.
---

These prompts target the Omnigent CI reviewer, including `sys_session_send` dispatch,
per-run markers, and `repository: guidance` tools. Adapt those bindings when running elsewhere.
Install `.agents/rules/` alongside `.agents/skills/` so the relative rule links resolve.

Follow the [orchestrator prompt](references/orchestrator.md), using the matching references
when dispatching reviewers:

- [Delta protocol reviewer](references/delta-protocol-reviewer.md)
- [Error validity reviewer](references/error-validity-reviewer.md)
- [Maintainer Claude reviewer](references/maintainer-claude-reviewer.md)
- [Maintainer Codex reviewer](references/maintainer-codex-reviewer.md)
- [Architecture reviewer](references/architecture-reviewer.md)
- [Test coverage reviewer](references/test-coverage-reviewer.md)
- [Documentation reviewer](references/docs-reviewer.md)
- [Disprove reviewer](references/disprove-reviewer.md)

`${name}` placeholders refer to the matching files in [shared](references/shared/),
including links to the [review rules](../../rules/). A role's `${rule_name}` includes assign
its rules. Use the uppercase heading as the rule ID.

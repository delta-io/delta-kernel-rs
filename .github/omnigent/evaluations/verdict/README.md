# Verdict behavioral replay corpus

Frozen cases for testing `/verdict` verification behavior (`verdict.py`) after changing verifier
instructions, deterministic gates, models, or source-context handling.

Each case separates frozen PR/discussion/source inputs (`<name>.input.json`) from digest-bound
expected labels (`<name>.labels.json`). Runs execute real `verdict.verify()` against an in-memory
read-only GitHub fake and a materialized source tree; no PR comments or approvals are ever posted.

## Cases

| Case | Exercises | Expected outcome | LLM called |
| --- | --- | --- | --- |
| `fixed` | Inline request substantiated in final patch and head source | `approved` | Yes |
| `unsubstantiated` | Author replied "Done" and resolved thread without fixing code | `withheld` | Yes |
| `mixed` | Two requests, one fixed and one unfixed; withhold cites only the unfixed item | `withheld` | Yes |
| `pre_llm_unresolved_thread` | Outdated unresolved thread stops at pre-LLM gate | `withheld` | No |
| `nit_declined_and_withdrawn` | Substantively declined labeled Nit + same-author withdrawn request | `approved` | Yes |
| `out_of_scope_isolation` | Trusted AI review `### Out of scope` notes stripped from model input | `approved` | Yes |

## Dispatch through GitHub Actions

Dispatch `AI PR Verdict` (`workflow_dispatch`) from the default branch:

- **Live PR dry run (no comment, no approval):** set `pr` to a fixture PR number and `dry_run: true`.
  `report` and `approve` are skipped and the outcome is written to the workflow step summary.
- **Frozen corpus replay:** leave `pr` empty and select `evaluation_case` (`all` or one case name).
  Runs inside `verify`'s package-free Python + `npm ci` environment, scores against `.labels.json`,
  screens artifacts for credentials, and uploads replay evidence for 7 days.

## Run locally

`verdict_eval.py` uses only the Python standard library and runs without installing PyYAML:

```sh
python3 -E -S .github/omnigent/verdict_eval.py run all \
  --model "$MODEL" --runtime local --check-labels --output /tmp/verdict-eval
```

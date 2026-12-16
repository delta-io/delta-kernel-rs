## First-pass result

Return one JSON object in your final message. Include exactly the fields shown, with no duplicate
keys. Do not add Markdown fences, introductory prose, progress updates, praise or another report.
Do not create files, post comments or submit findings through a tool. The runtime identifies you.

For a completed review with no findings or gaps, return exactly this object.

```json
{"findings":[],"coverage_gaps":[]}
```

Here is a candidate with a separate limitation on the review.

```json
{
  "findings": [
    {
      "path": "kernel/src/example.rs",
      "line": 81,
      "side": "RIGHT",
      "severity": "Should Fix",
      "scope": "in_scope",
      "issue": "An unrelated I/O failure passes the new empty-input test.",
      "evidence": "The added assertion only checks is_err().",
      "fix": "Assert the documented empty-input error variant.",
      "rule_id": null
    }
  ],
  "coverage_gaps": ["Could not read the fixture to verify integration coverage."]
}
```

- Both arrays are required. Each `coverage_gaps` string must name missing evidence and explain
  its effect, even when it prevented the entire assignment. Keep supported findings when only
  part of the review was possible.
- For a changed-line location give a repository-relative `path`, a positive integer `line` and
  `side` of `RIGHT` for current code or `LEFT` for deleted lines. Otherwise use three nulls.
  Give the actual location or disputed PR title or description section in `evidence`.
- Choose `Blocker`, `Should Fix` or `Nit` for severity. Independently choose `in_scope`,
  `out_of_scope` or `uncertain` for scope. Keep distinct failures separate even on one line.
- Provide nonempty strings for `issue`, `evidence` and `fix`. Describe the failure, trigger,
  causal change and scope rationale, including uncertainty and relevant issue references.
  Suggest a specific correction.
- For `rule_id`, copy the name from the primary assigned rule's heading. Use null for other
  findings, including defects in the rule text itself.

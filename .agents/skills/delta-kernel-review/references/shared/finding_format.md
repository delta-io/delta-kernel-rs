## Output format

Use the same severity sections as the maintainer review: **Blockers**, **Should Fix**, and
**Nits**. Omit empty sections. For each finding include:

- **File and line**: a location verified by reading the source, or the relevant PR metadata field.
- **Explanation**: the triggering input or concrete maintenance cost, with supporting evidence.
- **Suggested fix**: a specific correction; include a short replacement or code sketch when useful.
- **Raised by**: your reviewer name.

Use ASCII punctuation. Do not repeat the diff or emit publication markers or finding JSON;
the orchestrator handles final IDs and publication. If there are no findings, say so briefly.

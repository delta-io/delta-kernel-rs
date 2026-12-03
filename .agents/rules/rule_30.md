### rule_30: documentation states accurate and consistent facts

**Applies when:** Reviewing documentation or comments touched by a change, or claims elsewhere
that the change affects, including references and usage examples.

**Question:** Do descriptive claims agree with the intended contract and implementation, and do
affected explanations, names, links, and examples remain correct and consistent? Check parameter,
return-value, and error semantics where documented, including public safety claims.

**A finding must show:** The quoted claim or broken reference, the behavior or API it concerns,
the causal documentation or code change, and source evidence of the mismatch and its consequence.
Follow relevant callees and check the intended contract before deciding which statement is wrong.
For an example, identify the incompatible API use or incorrect result; do not claim compilation or
execution without execution evidence. Distinguish statements about what the code does from
requirements the code must meet. If the code violates a valid documented requirement, report the
code defect and keep the requirement.

**Do not flag:** A correct requirement merely because the implementation violates it. Accurate
cross-references, including test references, are legitimate. Different levels of detail across
rustdoc and the guide are valid when they agree. An intentional API change may require updating
affected descriptions; it does not by itself make the new contract wrong.

**Example input (illustrative):** `ColumnName::parent` returns `None` for
`ColumnName::new(["user"])`; a nested column returns its enclosing column name.

**Incorrect:** Describe a top-level column's parent as an empty `ColumnName`, leading callers to
expect `Some` for `ColumnName::new(["user"]).parent()`.

**Correct:** State that a top-level column has no parent and returns `None`; a column named
`["user", "address"]` has parent `Some(ColumnName::new(["user"]))`.

**Basis:** Kernel's
[documentation ownership](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#documentation-ownership)
and [comment and doc style](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#comment--doc-style);
`ColumnName::parent` in `kernel/src/expressions/column_names.rs`.

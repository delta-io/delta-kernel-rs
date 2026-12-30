### rule_16: misleading names and partial renames

**Applies when:** Reviewing newly introduced or renamed file names, modules, types, constants,
fields, functions, methods, enum variants, or metrics in the selected diff.

**Question:** Does a name misrepresent the value's scope, source, or role at use sites, reuse a
term with an established Rust/std or project meaning (such as `result` vs. `std::result::Result`,
or `state` as state machine vs. tracked info), or leave a partial rename behind elsewhere, including
unchanged code, file names, or docs?

Use `try_new` for private and crate-visible inherent constructors returning `Result<Self>` or
`KernelResult<Self>`, including existing ones in scope. Exclude `pub` and `#[internal_api]` APIs.

**A finding must show:** The concrete use site where the name creates confusion (grouping repeated
occurrences from one partial rename into a single finding) and the more accurate name that matches
the concept or sibling Rust, proto, FFI, or wire convention.

**Do not flag:** Different names for distinct roles (such as a conflict version vs. a range start),
or subjective naming preferences where neither name misleads a reader at use sites.

**Example input (illustrative):** The catalog covers versions through 10 while storage lists
version 11, and both values are in scope; or a PR renames `LogTail` to `WinningCommits` in one
module while leaving `log_tail.rs` and sibling doc references using `LogTail`.

**Incorrect:** Call the catalog bound `latest_version` where both values are in scope, or leave
mixed `LogTail` / `WinningCommits` terminology across sibling modules and file names.

**Correct:** Use `max_catalog_version` for 10 so its source and bound are unambiguous, and finish
the rename consistently across types, modules, file names, and docs.

**Basis:** [API naming conventions](../../AGENTS/api-naming.md) and
[finding-scope policy](review_rules.md).

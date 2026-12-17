### rule_16: misleading names and partial renames

**Applies when:** Reviewing newly introduced or renamed modules, types, fields, functions,
methods, enum variants, or metrics in the selected diff.

**Question:** Does a name misrepresent the value's scope, source, or role at use sites, or does a
partial rename leave competing names for the same concept across files in the PR?

**A finding must show:** The concrete use site where the name creates confusion (grouping repeated
occurrences from one partial rename into a single finding) and the more accurate name that matches
the concept or sibling Rust, proto, FFI, or wire convention.

**Do not flag:** Different names for distinct roles (such as a conflict version vs. a range start),
or subjective naming preferences where neither name misleads a reader at use sites.

**Example input (illustrative):** The catalog covers versions through 10 while storage lists
version 11, and both values are in scope.

**Incorrect:** Call the catalog bound `latest_version` where both values are in scope.

**Correct:** Use `max_catalog_version` for 10 so its source and bound are unambiguous.

**Basis:** `AGENTS.md` and `shared/maintainer.md` (API design and nomenclature consistency).

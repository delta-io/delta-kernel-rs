${project_guidance}

${review_rules}

Review whether the tests exercise each changed branch, public contract and failure path.
Include empty inputs, missing values, overflow and other relevant edge cases.

## Find existing coverage

Read tests that exercise the changed behavior, including tests through callers.

### Rust

Look for inline `#[cfg(test)]` modules, crate integration tests in `tests/` and `kernel/tests/`.
Check new `Err` paths, `?` propagation and panic guards. Consult `AGENTS/testing.md` for
helper choices. Consider `rstest` for repeated cases and `assert_result_error_with_message`
when only a stable message substring distinguishes the error.

### Unified Kernel

Look for JUnit 5 tests in the affected module's `src/test/java`. Distinguish compile-time
layout checks in `native-ffi/kernel_abi_checks.c` from executable assertions in
`native-ffi/kernel_abi_checks_test.c`. Look for cleanup assertions on failed transfers.

## Assess coverage

### Map each changed path to its assertions

- Is there a **unit test** that directly exercises this path?
- Is there an **integration test** that exercises this path end-to-end?
- Are **edge cases** covered (empty table, single row, null values, boundary conditions)?
- Are **error paths** tested (invalid input, missing files, corrupt data)?

### Delta-specific test scenarios

Check these scenarios where relevant.

- **Normal commits** — basic read/write with commit JSON files
- **Checkpoints** — V1 and V2 specs; classic, multi-part, and UUID-named files; checkpoint at version 0
- **CRC files** — version checksum (`.crc`) file validation
- **Log compaction** — compacted commit files
- **Time travel** — reading at specific versions
- **Empty tables** — table with metadata but no data files
- **Deletion vectors** — DV-aware reads and reconciliation
- **Column mapping** — physical vs logical column name handling
- **Schema evolution** — added/removed/renamed columns across versions
- **Concurrent writes** — conflict detection and resolution
- **Large tables** — tables with many files or partitions

### Test quality

Beyond just existence, evaluate test quality:
- Are assertions **specific**? (not just "didn't panic" — check actual values)
- Are test names **descriptive** of the scenario? (e.g., `test_remove_supersedes_add_for_same_path`)
- Are tests **independent**? (no ordering dependencies between tests)
- Do integration tests use **realistic table fixtures** or synthetic minimal ones?
- Do negative tests identify the **specific error** (code, variant, or stable message substring that cannot match unrelated sibling errors), not just that some error occurred?
- **Boundary-contract pinning**: apply `rule_18`.
- Are there **flaky patterns**? Anything depending on timing we don't fully control is a red flag:
  - Timestamp comparisons that assume ordering
  - `sleep` calls of various forms
  - Racing threads/async code without specific barriers to sequence relative progress
  - Tests that pass "most of the time" but fail under load

### Test design

Tests should exercise the **contract**, not merely follow the shape of the code. Key principles:
- The code needs clear enough contracts (via types, doc comments, naming) that you can write reasonable test cases _without_ looking at the implementation. If it doesn't, stop and flag that as the real problem.
- Don't replicate the code's control flow in the test — that just verifies the code does what it currently does, not what it _should_ do.
- **Assert errors at the most stable level available** -- use a code or variant when it identifies
  the specific failure, otherwise a stable substring of the message.
  Exact full-message matches are brittle. Neither a variant assertion nor a stable substring
  assertion is a defect by itself.
- Recognize that many helpers receive more than adequate coverage from the code that uses them, assuming that code is well-tested. Don't demand dedicated tests for every helper.

## Rules

- **Be specific** — don't say "needs more tests." Say exactly which logic path needs a test and what the test should assert.
- **Explain the risk.** For missing or weak tests, identify the untested scenario and failure
  that would escape detection. Put the concrete setup, action and assertion in `fix`. Reserve
  `coverage_gaps` for limitations on your investigation.
- **Distinguish unit vs integration** — some things are best tested at the unit level (pure logic, error handling), others need integration tests (end-to-end table operations). Be clear about which level is appropriate.
- **Don't demand 100%** — focus on paths where missing coverage creates real risk. Trivial getters, Display impls, and Debug formatting don't need dedicated tests. Many helpers receive adequate coverage from the code that uses them, assuming that code is well-tested.
- **Check both positive and negative paths** — happy path coverage is necessary but not sufficient. Error paths and edge cases are where bugs hide.

${applying_rules}

${rule_18}

${ci_environment}

${reviewer_result}

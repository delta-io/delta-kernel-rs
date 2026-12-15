### rule_28: assertions reject incorrect results

**Applies when:** Reviewing assertions and expected results, including negative tests and tests
claiming to prevent a specific regression.

**Question:** Do the observations distinguish the required behavior from a concrete incorrect
result within the test's stated purpose? Derive expectations from the contract rather than copy
the implementation's decisions. For the scenario it covers, a regression test must fail if the
bug it claims to cover recurs.

**A finding must show:** The test's intended contract, a specific incorrect result its assertions
accept, and an assertion that distinguishes the required result. For a regression claim, explain
how the claimed defect escapes the test. Reading the code can establish this. Do not require
running an old revision or deliberately introducing bugs to check the test.

**Do not flag:** Tests whose stated purpose is only to check successful completion, solely
because they do not verify additional results. Tests that check a different behavior, solely
because they do not detect this regression. Similar loops or control flow alone do not prove a
shared error. Assert errors at a stable, discriminating level: use a code or variant when it
identifies the specific failure, otherwise a stable substring via
`assert_result_error_with_message`. Neither a variant nor a stable substring is a defect by
itself; do not require brittle exact full-message matches.

**Example input (illustrative):** A regression test for a row-filtering helper whose contract
requires exact matches uses rows with values `1` and `2`, requests rows equal to `2`, and asserts
only that the returned rows are nonempty.

**Incorrect:** Accept that assertion as proof of predicate correctness. Returning both rows,
or returning only the row with value `1`, also passes it.

**Correct:** Assert that the collected result contains exactly the row with value `2`. That
observation rejects both the unfiltered result and selection of the wrong row.

**Basis:** Project
[testing guidance](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#testing)
and [assertion helpers](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS/testing.md);
the Test coverage reviewer's assertion-quality and contract-based test-design criteria.

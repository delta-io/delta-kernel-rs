### rule_27: material changed behavior has appropriate coverage

**Applies when:** Reviewing coverage of new or changed behavior, including its relevant success,
error and boundary cases.

**Question:** Do existing or added tests check the required behavior at a level that would catch
a concrete failure? Check tests of the changed code and its callers before reporting a gap.
Unit tests exercise internals and may use public APIs for setup; integration tests exercise
public APIs end-to-end. Choose the level that can expose the risk.

**A finding must show:** The changed behavior and its contract, a concrete failure that existing
direct and indirect tests would miss, and a proposed test whose setup, action and assertion can
detect it. Explain why the selected test level and scenario exercise that risk.

**Do not flag:** Adequate coverage through tested callers or at one appropriate test level.
Trivial getters, Display/Debug formatting and mechanical changes do not automatically need
dedicated tests. Do not demand 100% coverage or every cloud,
feature or table-state combination; identify a material risk relevant to the change.

**Example input (illustrative):** A change supports loading a snapshot from a checkpoint after
earlier JSON commits have been deleted. Its tests retain all JSON commits and only exercise a
complete JSON replay.

**Incorrect:** Treat those tests as sufficient: they still pass if checkpoint loading is broken
because the JSON history supplies the state.

**Correct:** Add a public-API test that loads the snapshot with the required checkpoint present
and the earlier JSON commits absent, then checks the expected version, schema and live files.
This exercises the checkpoint-dependent behavior without requiring a separate test for each helper.

**Basis:** Project
[testing guidance](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#testing)
and [test setup guidance](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS/testing.md);
the Test coverage reviewer's coverage discovery and scenario-selection process.

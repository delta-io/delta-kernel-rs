#!/usr/bin/env bash
set -euo pipefail

rule="$(dirname "$0")/../rules/test-error-substring.yml"
actual=$(ast-grep scan --rule "$rule" --stdin --update-all --color never <<'RUST' | sed '/^Applied [0-9][0-9]* changes$/d'
#[tokio::test(flavor = "multi_thread")]
async fn rejects_invalid_input() {
    assert!(plain.is_err());
    assert!(plain.unwrap_err().to_string().contains("missing"));
    #[cfg(unix)]
    /* Keep the platform-specific check. */
    assert!(guarded.is_err());
    assert!(guarded.unwrap_err().to_string()
        .contains("missing"));
    assert!(commented.is_err()); // Keep this explanation.
    assert!(commented.unwrap_err().to_string()
        .contains("missing"));
}

#[rstest::rstest]
fn keeps_other_assertions() {
    assert!(other.is_err());
    assert!(result.unwrap_err().to_string()
        .contains("missing"));
    assert!(custom.is_err(), "custom diagnostic");
    assert!(custom.unwrap_err().to_string()
        .contains("missing"));
}
RUST
)

diff -u --label expected - --label actual <(printf '%s\n' "$actual") <<'RUST'
#[tokio::test(flavor = "multi_thread")]
async fn rejects_invalid_input() {
    ::test_utils::assert_result_error_with_message(plain, "missing");
    #[cfg(unix)]
    /* Keep the platform-specific check. */
    assert!(guarded.is_err());
    ::test_utils::assert_result_error_with_message(guarded, "missing");
    assert!(commented.is_err()); // Keep this explanation.
    ::test_utils::assert_result_error_with_message(commented, "missing");
}

#[rstest::rstest]
fn keeps_other_assertions() {
    assert!(other.is_err());
    ::test_utils::assert_result_error_with_message(result, "missing");
    assert!(custom.is_err(), "custom diagnostic");
    ::test_utils::assert_result_error_with_message(custom, "missing");
}
RUST

/// This is a compilation test to ensure that the default-engine feature flags are working
/// correctly.
///
/// Run (from workspace root) with:
/// 1. `cargo b -p feature_tests --features default-engine-rustls`
/// 2. `cargo b -p feature_tests --features default-engine-native-tls`
///
/// These run in our build CI.
pub fn test_default_engine_feature_flags() {
    #[cfg(any(
        feature = "default-engine-native-tls",
        feature = "default-engine-rustls"
    ))]
    {
        #[allow(unused_imports)]
        use delta_kernel_default_engine::DefaultEngine;
    }
}

/// Regression tests for feature combinations and TLS crypto provider selection.
///
/// rustls 0.23 panics at runtime if both `aws-lc-rs` and `ring` features are active and no
/// provider is explicitly installed. object_store always brings `ring` transitively, so kernel
/// must avoid adding `aws-lc-rs` to the same rustls instance.
///
/// Two APIs are tested because they behave differently:
///  - `rustls::ClientConfig::builder()` relies on auto-detection and panics on dual providers.
///  - `reqwest::Client::new()` explicitly constructs its provider, so it always succeeds.
#[cfg(test)]
mod tests {
    // Verifies that `default-engine-native-tls` does not leak aws-lc-rs into the rustls
    // feature set. If this panics, kernel's reqwest is pulling in `default-tls` again.
    //
    // Excluded when `default-engine-rustls` is also active (e.g. --all-features) because
    // that feature inherently adds aws-lc-rs, making the dual-provider panic unavoidable.
    #[test]
    #[cfg(all(
        feature = "default-engine-native-tls",
        not(feature = "default-engine-rustls")
    ))]
    fn test_native_tls_rustls_builder_no_dual_provider_panic() {
        let _config = rustls::ClientConfig::builder();
    }

    #[test]
    #[cfg(feature = "default-engine-native-tls")]
    fn test_native_tls_reqwest_client_no_panic() {
        let _client = reqwest::Client::new();
    }

    // Arrow 59's object_store selects ring while reqwest selects aws-lc-rs, so rustls cannot
    // determine the process-level provider. This also applies when both Arrow versions are
    // enabled because Cargo unifies the rustls feature set.
    #[test]
    #[cfg(all(feature = "default-engine-rustls", feature = "arrow-59"))]
    #[should_panic(expected = "Could not automatically determine the process-level CryptoProvider")]
    fn test_arrow_59_rustls_builder_has_dual_provider_panic() {
        let _config = rustls::ClientConfig::builder();
    }

    // Arrow 60's object_store and reqwest dependencies both select aws-lc-rs, so rustls can
    // determine the process-level provider when Arrow 59 is absent.
    #[test]
    #[cfg(all(feature = "default-engine-rustls", not(feature = "arrow-59")))]
    fn test_arrow_60_rustls_builder_no_dual_provider_panic() {
        let _config = rustls::ClientConfig::builder();
    }

    #[test]
    #[cfg(feature = "default-engine-rustls")]
    fn test_rustls_reqwest_client_no_panic() {
        let _client = reqwest::Client::new();
    }

    #[cfg(feature = "internal-api")]
    mod invariant_assertions {
        use delta_kernel as kernel;
        use kernel::utils::{invariant_assert, invariant_assert_eq, invariant_assert_ne};
        use rstest::rstest;

        #[test]
        fn invariant_asserts_work_without_a_direct_tracing_dependency() {
            let value = String::from("value");
            invariant_assert!(!value.is_empty());
            invariant_assert_eq!(value, String::from("value"));
            invariant_assert_ne!(value, String::from("other"), "value should differ");
        }

        #[rstest]
        #[case::satisfied(true)]
        #[cfg_attr(
            debug_assertions,
            should_panic(expected = "condition from another crate")
        )]
        #[case::violated(false)]
        fn invariant_assert_condition_from_another_crate(#[case] satisfied: bool) {
            invariant_assert!(satisfied, "condition from another crate");
        }

        #[rstest]
        #[case::equal(1)]
        #[cfg_attr(
            debug_assertions,
            should_panic(expected = "equality from another crate")
        )]
        #[case::different(2)]
        fn invariant_assert_equality_from_another_crate(#[case] right: i32) {
            invariant_assert_eq!(1, right, "equality from another crate");
        }

        #[rstest]
        #[case::different(2)]
        #[cfg_attr(
            debug_assertions,
            should_panic(expected = "inequality from another crate")
        )]
        #[case::equal(1)]
        fn invariant_assert_inequality_from_another_crate(#[case] right: i32) {
            invariant_assert_ne!(1, right, "inequality from another crate");
        }
    }
}

mod golden;

macro_rules! golden_cases {
    ($($test:ident: ($fixture:literal, $case:literal)),+ $(,)?) => {
        const CASES: &[(&str, &str)] = &[$(($fixture, $case)),+];
        $(#[test]
        fn $test() {
            golden::run($fixture, $case);
        })+
    };
}

golden_cases! {
    writer_basic_valid: ("writer-basic", "bounded-valid"),
    writer_basic_missing_target: ("writer-basic", "missing-target"),
    writer_basic_unsupported: ("writer-basic", "unsupported"),
    writer_no_provenance_promoted: ("writer-no-provenance", "promoted"),
    writer_no_provenance_warning: ("writer-no-provenance", "warning"),
    writer_bad_protocol_invalid: ("writer-bad-protocol", "invalid"),
    writer_basic_content_only: ("writer-basic", "content-only"),
    writer_basic_combined: ("writer-basic", "combined"),
    writer_basic_json_url: ("writer-basic", "json-url"),
    raw_fidelity_original: ("raw-fidelity", "original"),
    metadata_bootstrap: ("metadata-orders", "bootstrap"),
    metadata_order_metadata_first: ("metadata-orders", "metadata-first"),
    metadata_order_protocol_first: ("metadata-orders", "protocol-first"),
    metadata_duplicate_original: ("metadata-duplicates", "original"),
    metadata_duplicate_repaired: ("metadata-duplicates", "repaired"),
    metadata_duplicate_warning: ("metadata-duplicates", "original-warn"),
    metadata_forward_promoted: ("metadata-forward-fields", "promoted"),
    metadata_forward_warning: ("metadata-forward-fields", "warning"),
    metadata_forward_excluded: ("metadata-forward-fields", "excluded"),
    metadata_gap_promoted: ("metadata-semantic-gap", "blocked-promoted"),
    metadata_gap_warning: ("metadata-semantic-gap", "blocked-warning"),
    metadata_arrow_bootstrap: ("metadata-arrow", "bootstrap"),
    metadata_arrow_ict_enabled: ("metadata-arrow", "enabled"),
    metadata_arrow_ict_decreasing: ("metadata-arrow", "decreasing-clock"),
    metadata_arrow_ict_recovered: ("metadata-arrow", "recovered-clock"),
    metadata_arrow_malformed_options: ("metadata-arrow", "malformed-metadata"),
    checkpoint_crc_optional_promoted: ("checkpoint-claims", "optional-promoted"),
    checkpoint_crc_optional_warning: ("checkpoint-claims", "optional-warning"),
    checkpoint_independent_state: ("checkpoint-claims", "independent-state"),
}

#[test]
fn corpus_registration_matches_archive_entries() {
    golden::validate(CASES).unwrap();
}

pub mod common;

use std::sync::Arc;

use common::RuleObservations;
use delta_integrity::lint::{self, Config};
use delta_kernel::arrow::array::{RecordBatch, StructArray};

#[test]
fn native_provenance_presence_uses_the_supplied_action_rows() {
    let batch = RecordBatch::try_from_iter([(
        "commitInfo",
        Arc::new(StructArray::new_empty_fields(1, None)) as _,
    )])
    .unwrap();
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    let observations = RuleObservations::new(report, &["log.commitInfo.presence"]);
    assert!(
        observations.findings().is_empty(),
        "{}",
        observations.to_text()
    );
    assert!(observations.is_complete(), "{}", observations.to_text());
}

#[test]
fn native_history_obligations_explain_the_missing_original_evidence() {
    let report = lint::inspect_arrow(&[], 3, &Config::default());
    for id in ["LOG.BASELINE", "LOG.HISTORY", "LOG.ARTIFACT"] {
        let observations = RuleObservations::new(report.clone(), &[id]);
        assert!(!observations.is_complete());
        assert!(
            observations.findings().iter().any(|finding| {
                finding.observed.contains("original") && !finding.observed.contains("phase omitted")
            }),
            "{}",
            observations.to_text()
        );
    }
}

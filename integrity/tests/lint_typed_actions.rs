use std::fs;
use std::io::Cursor;
use std::sync::Arc;

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};
use delta_kernel::actions::get_all_actions_schema;
use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use rstest::rstest;
use serde_json::{Value, json};

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn lines() -> Vec<Value> {
    vec![
        json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        json!({"metaData":{"id":"typed","format":{"provider":"parquet","options":{}},
            "schemaString":"{\"type\":\"struct\",\"fields\":[]}",
            "partitionColumns":[],"configuration":{}}}),
        json!({"add":{"path":"a","partitionValues":{},"size":-5,
            "modificationTime":-1,"dataChange":true,"tags":{"nullable":null},
            "deletionVector":{"storageType":"i","pathOrInlineDv":"", "sizeInBytes":0,
                "cardinality":0}}}),
        json!({"remove":{"path":"b","dataChange":true,"size":-7,
            "deletionVector":{"storageType":"i","pathOrInlineDv":"", "sizeInBytes":0,
                "cardinality":0}}}),
    ]
}

fn text(lines: &[Value]) -> String {
    lines.iter().map(|v| format!("{v}\n")).collect()
}

#[rstest]
fn whole_commit_configuration_is_independent_of_action_order(#[values(false, true)] reverse: bool) {
    // GIVEN: syntactically constructible actions with semantic negatives and two unsupported DVs.
    let table = tempfile::tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    let mut values = lines();
    if reverse {
        values.reverse();
    }
    let input = text(&values);
    fs::write(
        table.path().join("_delta_log/00000000000000000000.json"),
        &input,
    )
    .unwrap();
    // WHEN: the public local path supplies its actual table URL to canonical preparation.
    let report = lint::inspect_local(table.path().to_str().unwrap(), 0, &config()).unwrap();
    // THEN: both actions reach the typed rule; negative sizes remain independently observable.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "content.dv.feature" && f.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(violations.len(), 4, "{}", report.to_text());
    for finding in violations {
        let origin = finding.primary.as_ref().unwrap();
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == origin.source)
        );
        assert_eq!(
            origin.path.last(),
            Some(&lint::PathSegment::Key("deletionVector".into()))
        );
    }
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.rule == "content.action.ranges" && f.kind == DiagnosticKind::Violation)
            .count(),
        2
    );
}

#[rstest]
#[case::bad_config(true, false)]
#[case::bad_action(false, true)]
fn configuration_or_action_construction_failure_retains_independent_evidence(
    #[case] bad_config: bool,
    #[case] bad_action: bool,
) {
    // GIVEN: an independent size operand beside either bad configuration or a bad action sibling.
    let mut values = lines();
    if bad_config {
        values[1]["metaData"]["schemaString"] = json!("not schema JSON");
    }
    if bad_action {
        values[2]["add"]["stats"] = json!({"unreadable":"string required"});
    }
    let input = text(&values);
    // WHEN: raw and native entry points have no acquired table URL.
    let raw = lint::inspect_commits(&[RawCommit::new(0, &*input)], 0, &config()).unwrap();
    let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
    if !bad_action {
        let batches = ReaderBuilder::new(Arc::new(schema))
            .build(Cursor::new(&input))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let native = lint::inspect_arrow(&batches, 0, &config());
        assert!(
            native
                .findings()
                .iter()
                .any(|f| f.rule == "content.action.ranges" && f.kind == DiagnosticKind::Violation)
        );
        assert!(
            native
                .findings()
                .iter()
                .any(|f| f.rule == "content.dv.feature" && f.kind == DiagnosticKind::Blocked)
        );
    }
    // THEN: canonical prerequisites leave explicit gaps while independent contradictions survive.
    assert!(
        raw.findings()
            .iter()
            .any(|f| f.rule == "content.dv.feature" && f.kind == DiagnosticKind::Blocked)
    );
    assert!(
        raw.findings()
            .iter()
            .any(|f| f.rule == "content.dv.feature" && f.kind == DiagnosticKind::Violation)
    );
    assert_eq!(
        raw.findings()
            .iter()
            .filter(|f| f.rule == "content.action.ranges" && f.kind == DiagnosticKind::Violation)
            .count(),
        2
    );
}

#[rstest]
fn absent_dv_is_inapplicable_even_without_a_constructible_configuration(
    #[values(false, true)] null: bool,
    #[values(false, true)] bad_config: bool,
    #[values("raw", "native", "local")] backend: &str,
) {
    // GIVEN: absence of a DV is known independently of configuration construction.
    let mut values = lines();
    values.pop();
    if null {
        values[2]["add"]["deletionVector"] = Value::Null;
    } else {
        values[2]["add"]
            .as_object_mut()
            .unwrap()
            .remove("deletionVector");
    }
    if bad_config {
        values[1]["metaData"]["schemaString"] = json!("invalid schema");
    }
    let input = text(&values);
    let table = tempfile::tempdir().unwrap();
    // WHEN: the complete public pipeline observes the action in its actual frontend.
    let report = match backend {
        "raw" => lint::inspect_commits(&[RawCommit::new(0, &*input)], 0, &config()).unwrap(),
        "native" => {
            let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
            let batches = ReaderBuilder::new(Arc::new(schema))
                .build(Cursor::new(&input))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            lint::inspect_arrow(&batches, 0, &config())
        }
        _ => {
            fs::create_dir(table.path().join("_delta_log")).unwrap();
            fs::write(
                table.path().join("_delta_log/00000000000000000000.json"),
                &input,
            )
            .unwrap();
            lint::inspect_local(table.path().to_str().unwrap(), 0, &config()).unwrap()
        }
    };
    // THEN: an unavailable unneeded provider cannot introduce a DV obligation.
    assert!(
        !report
            .findings()
            .iter()
            .any(|f| f.rule == "content.dv.feature"),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .coverage()
            .iter()
            .any(|c| c.rule == "content.dv.feature"
                && c.subject == lint::Subject::Commit
                && c.disposition == lint::Disposition::Inapplicable)
    );
}

use delta_kernel::{KernelError, Version};
use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::occ::test_support::{
    WinnerTable, commit_info, domain, metadata, protocol, removed_domain, txn,
};

fn unpartitioned_metadata() -> Value {
    let mut action = metadata();
    action["metaData"]["partitionColumns"] = json!([]);
    action
}

#[test]
fn facts_are_in_version_order_with_their_txn_and_domain_actions() {
    let table = WinnerTable::new(&[
        (
            1,
            vec![commit_info("WRITE"), txn("app-a"), domain("app.x", "{}")],
        ),
        (
            2,
            vec![
                commit_info("DELETE"),
                protocol(),
                removed_domain("app.y"),
                txn("app-b"),
            ],
        ),
    ]);

    let facts = table.facts();

    let expected = vec![
        WinnerFacts {
            version: 1,
            operation: Some("WRITE".to_string()),
            is_blind_append: false,
            is_manifest_commit: false,
            changes_protocol: false,
            metadata: None,
            app_ids: vec!["app-a".to_string()],
            domains: vec![DomainChange {
                domain: "app.x".to_string(),
                removed: false,
            }],
        },
        WinnerFacts {
            version: 2,
            operation: Some("DELETE".to_string()),
            is_blind_append: false,
            is_manifest_commit: false,
            changes_protocol: true,
            metadata: None,
            app_ids: vec!["app-b".to_string()],
            domains: vec![DomainChange {
                domain: "app.y".to_string(),
                removed: true,
            }],
        },
    ];
    assert_eq!(facts, expected);
}

#[test]
fn partition_change_compares_with_the_metadata_before_each_winner() {
    let table = WinnerTable::new(&[
        (1, vec![commit_info("WRITE"), metadata()]),
        (2, vec![commit_info("WRITE"), unpartitioned_metadata()]),
        (3, vec![commit_info("WRITE"), unpartitioned_metadata()]),
        (4, vec![commit_info("WRITE"), metadata()]),
    ]);

    let changes: Vec<(Version, bool)> = table
        .facts()
        .iter()
        .map(|fact| {
            let metadata = fact.metadata.as_ref().unwrap();
            (fact.version, metadata.partition_columns_changed)
        })
        .collect();

    assert_eq!(changes, [(1, false), (2, true), (3, false), (4, true)]);
}

#[rstest]
#[case::identity_tag("true", true)]
#[case::other_tag_value("TRUE", false)]
fn identity_only_needs_the_exact_tag_value(#[case] tag: &str, #[case] identity_only: bool) {
    let info = json!({"commitInfo": {
        "timestamp": 0,
        "operation": "UPDATE SCHEMA",
        "tags": {"delta.identity.schemaUpdate": tag},
    }});
    let table = WinnerTable::new(&[(1, vec![info, metadata()])]);

    let facts = table.facts();

    let expected = Some(MetadataChange {
        identity_only,
        partition_columns_changed: false,
    });
    assert_eq!(facts[0].metadata, expected);
}

#[rstest]
#[case::empty_commit_file(vec![])]
#[case::two_commit_infos(vec![commit_info("WRITE"), commit_info("DELETE")])]
#[case::two_protocols(vec![commit_info("WRITE"), protocol(), protocol()])]
#[case::two_metadata_actions(vec![commit_info("WRITE"), metadata(), metadata()])]
#[case::schema_that_doesnt_parse(vec![
    commit_info("WRITE"),
    {
        let mut action = metadata();
        action["metaData"]["schemaString"] = json!("not a schema");
        action
    },
])]
#[case::txn_without_app_id(vec![
    commit_info("WRITE"),
    json!({"txn": {"version": 3, "lastUpdated": 0}}),
])]
#[case::domain_without_name(vec![
    commit_info("WRITE"),
    json!({"domainMetadata": {"configuration": "{}", "removed": false}}),
])]
#[case::domain_without_removed(vec![
    commit_info("WRITE"),
    json!({"domainMetadata": {"domain": "app.x", "configuration": "{}"}}),
])]
fn malformed_winner_fails_with_an_invalid_log(#[case] actions: Vec<Value>) {
    let table = WinnerTable::new(&[(1, vec![commit_info("WRITE")]), (2, actions)]);

    let error = table.try_facts().unwrap_err();

    let invalid_log = matches!(error.without_backtrace(), KernelError::InvalidLogSegment(_));
    assert!(invalid_log, "unexpected error: {error:?}");
}

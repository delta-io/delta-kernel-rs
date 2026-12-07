use std::sync::Arc;

use delta_kernel::arrow::array::{ArrayRef, RecordBatch, StringArray, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field};
use rstest::rstest;
use serde_json::{Value, json};

use delta_integrity::lint::{self, Config, DiagnosticKind, RawCommit};

#[test]
fn partial_remove_retains_known_orphan_check() {
    // GIVEN: complete earlier history contains a different original add.
    let commits = [
        RawCommit::new(
            0,
            concat!(
                r#"{"add":{"path":"a","partitionValues":{},"size":1,"modificationTime":0,"#,
                r#""dataChange":true}}"#,
            ),
        ),
        RawCommit::new(1, r#"{"remove":{"path":"b"}}"#),
    ];
    // WHEN: the public pipeline inspects a remove without its unrelated required flag.
    let report = lint::inspect_commits(&commits, 1, &config()).unwrap();
    // THEN: the known missing predecessor is still a located contradiction.
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[test]
fn partial_duplicate_adds_preserve_both_original_paths() {
    // GIVEN: two partial adds share a path but lack unrelated canonical fields.
    let input = "{\"add\":{\"path\":\"same\"}}\n{\"add\":{\"path\":\"same\"}}";
    // WHEN: the public pipeline inspects their original source cohort.
    let report = lint::inspect_commits(&[RawCommit::new(0, input)], 0, &config()).unwrap();
    // THEN: path uniqueness retains both observed witnesses.
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.file.unique" && f.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.primary.as_ref().unwrap().source.first_line, 2);
    assert!(finding.related.iter().any(|r| r.source.first_line == 1));
}

#[rstest]
#[case::same(false, false)]
#[case::different_with_remove(true, true)]
#[case::different_without_remove(true, false)]
fn active_dv_replacement_requires_matching_remove(#[case] changed: bool, #[case] remove: bool) {
    // GIVEN: the legacy transfer's active DV has cardinality four at offset zero.
    let old = file_add("a", Some(dv(0, 4)));
    let mut new = file_add("a", Some(dv(if changed { 4 } else { 0 }, 2)));
    new["add"]["stats"] = json!("{\"numRecords\":10}");
    let mut selected = vec![new];
    if remove {
        selected.push(json!({"remove":{"path":"a","dataChange":true,
        "deletionVector":old["add"]["deletionVector"]}}));
    }
    // WHEN: cardinality decreases, with or without an identity change and predecessor removal.
    let report = lint::inspect_commits(
        &[
            RawCommit::new(0, old.to_string()),
            RawCommit::new(1, lines(&selected)),
        ],
        1,
        &config(),
    )
    .unwrap();
    // THEN: identity, rather than cardinality ordering, determines whether removal is mandatory.
    assert_eq!(
        has(&report, "content.file.identity", DiagnosticKind::Violation),
        changed && !remove,
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::missing(None, false)]
#[case::matching(Some(0), false)]
#[case::wrong_identity(Some(2), false)]
#[case::matching_partial_remove(Some(0), true)]
fn partial_add_replacement_keeps_key_relationships(
    #[case] removed_offset: Option<i64>,
    #[case] partial_remove: bool,
) {
    // GIVEN: unrelated required add fields are absent; the DV identity is fully known.
    let old = file_add("a", Some(dv(0, 4)));
    let mut actions = vec![json!({"add":{"path":"a","deletionVector":dv(4, 2)}})];
    if let Some(offset) = removed_offset {
        let mut remove = json!({"remove":{"path":"a","dataChange":true,
            "deletionVector":dv(offset, 4)}});
        if partial_remove {
            remove["remove"]["dataChange"] = json!("wrong");
        }
        actions.push(remove);
    }
    // WHEN: the source pipeline evaluates only the selected original.
    let inputs = [(0, old.to_string()), (1, lines(&actions))];
    let report = inspect(&inputs, 1);
    // THEN: canonical Add/Remove construction is not a prerequisite for a known contradiction.
    assert_eq!(
        replacement_violation(&report),
        removed_offset != Some(0),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::open_source("open")]
#[case::unknown_remove("unknown_remove")]
#[case::external_alias("external_alias")]
#[case::prior_path_alias("prior_path_alias")]
#[case::gap("gap")]
#[case::unknown_prior_identity("unknown_prior_identity")]
fn uncertain_replacement_never_manufactures_missing_remove(#[case] scenario: &str) {
    // GIVEN: identity, URI interpretation, history or remove enumeration is unknown.
    let mut old = file_add("a", Some(dv(0, 4)));
    let mut new = file_add("a", Some(dv(4, 2)));
    let mut selected = new.to_string();
    if scenario == "external_alias" {
        new["add"]["deletionVector"]["pathOrInlineDv"] = json!("s3://bucket/./dv.bin");
        selected = new.to_string();
    } else if scenario == "prior_path_alias" {
        old["add"]["path"] = json!("%61");
    } else if scenario == "unknown_prior_identity" {
        old["add"]["deletionVector"]["offset"] = json!("bad");
    } else if scenario == "open" {
        selected.push_str("\n{");
    } else if scenario == "unknown_remove" {
        selected.push_str("\n{\"remove\":{\"path\":\"a\",\"path\":\"b\"}}");
    }
    let target = if scenario == "gap" { 2 } else { 1 };
    let inputs = [(0, old.to_string()), (target, selected)];
    // WHEN: the public pipeline preserves uncertainty beside the new add.
    let report = inspect(&inputs, target);
    // THEN: no missing-remove contradiction is inferred from an unknown negative lookup.
    assert!(!replacement_violation(&report), "{}", report.to_text());
    assert!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::repeated(false)]
#[case::readded(true)]
fn inactive_original_add_still_justifies_tombstone(#[case] readd: bool) {
    // GIVEN: a qualified original add has already been removed once.
    let add = file_add("a", None);
    let remove = json!({"remove":{"path":"a","dataChange":true}}).to_string();
    let middle = if readd {
        add.to_string()
    } else {
        remove.clone()
    };
    let inputs = [
        (0, add.to_string()),
        (1, remove.clone()),
        (2, middle),
        (3, remove),
    ];
    // WHEN: another original removal names the same logical identity.
    let report = inspect(&inputs, 3);
    // THEN: active membership is unnecessary for an original ADD predecessor witness.
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::escaped("dir/%61")]
#[case::dot_segment("dir/./a")]
fn historical_alias_barrier_keeps_remove_absence_unknown(#[case] old_path: &str) {
    // GIVEN: a prior spelling may identify the selected literal data path.
    let inputs = [
        (0, file_add(old_path, None).to_string()),
        (
            1,
            r#"{"remove":{"path":"dir/a","dataChange":true}}"#.to_owned(),
        ),
    ];
    // WHEN: the same original history is queried for a negative predecessor fact.
    let report = inspect(&inputs, 1);
    // THEN: the real historical spelling remains a witness to the localized gap.
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    let finding = report
        .findings()
        .iter()
        .find(|f| f.rule == "content.file.identity" && f.kind == DiagnosticKind::Blocked)
        .unwrap();
    assert!(finding.related.iter().any(|r| r.source.version == 0));
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::no_dv_to_dv(false, true)]
#[case::dv_to_no_dv(true, false)]
fn presence_of_dv_is_part_of_live_identity(#[case] old_dv: bool, #[case] new_dv: bool) {
    // GIVEN: the selected add changes whether a DV is present at the same data path.
    let inputs = [
        (0, file_add("a", old_dv.then(|| dv(0, 4))).to_string()),
        (1, file_add("a", new_dv.then(|| dv(0, 2))).to_string()),
    ];
    // WHEN: the current source contains no remove for the known active identity.
    let report = inspect(&inputs, 1);
    // THEN: optional DV absence is an identity component rather than a default descriptor.
    assert!(replacement_violation(&report), "{}", report.to_text());
}

#[rstest]
#[case::add("add")]
#[case::remove("remove")]
fn unique_uses_kind_and_path_across_different_dvs(#[case] kind: &str) {
    // GIVEN: two partial actions share a path but have different qualified DV offsets.
    let inputs = [(
        0,
        lines(&[
            json!({kind:{"path":"a","deletionVector":dv(0, 1)}}),
            json!({kind:{"path":"a","deletionVector":dv(4, 1)}}),
        ]),
    )];
    // WHEN: both original occurrences belong to one source cohort.
    let report = inspect(&inputs, 0);
    // THEN: a different DV does not excuse a duplicate same-kind action at the same path.
    assert!(
        has(&report, "content.file.unique", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[test]
fn alternatives_cannot_lend_a_replacement_remove() {
    // GIVEN: only a different alternative source supplies the old identity's remove.
    let add = file_add("a", Some(dv(4, 2)));
    let inputs = [
        (0, file_add("a", Some(dv(0, 4))).to_string()),
        (1, add.to_string()),
        (
            1,
            lines(&[
                add,
                json!({"remove":{"path":"a","dataChange":true,"deletionVector":dv(0, 4)}}),
            ]),
        ),
    ];
    // WHEN: the selected source-cohort union remains ambiguous.
    let report = inspect(&inputs, 1);
    // THEN: another source's remove cannot prove this add's transition complete or corrupt.
    assert!(!replacement_violation(&report), "{}", report.to_text());
    assert!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.unique", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::distinct(false)]
#[case::duplicate(true)]
fn uniqueness_distinguishes_alternative_sources_from_same_source_duplicates(
    #[case] duplicate: bool,
) {
    // GIVEN: alternatives each have one add, or one alternative actually repeats its add.
    let one = file_add("a", None).to_string();
    let other = if duplicate {
        format!("{one}\n{one}")
    } else {
        one.clone()
    };
    let inputs = [(0, one), (0, other)];
    // WHEN: source-qualified original occurrences are checked together.
    let report = inspect(&inputs, 0);
    // THEN: only a repeated action within one real cohort is a uniqueness contradiction.
    assert_eq!(
        has(&report, "content.file.unique", DiagnosticKind::Violation),
        duplicate,
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "content.file.unique", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::add("add", 0, true, false)]
#[case::remove_bootstrap("remove", 0, false, true)]
#[case::remove_unknown("remove", 3, false, false)]
fn native_partial_actions_keep_independent_identity_queries(
    #[case] kind: &str,
    #[case] version: u64,
    #[case] duplicate: bool,
    #[case] orphan: bool,
) {
    // GIVEN: canonical native strings supply paths without a complete Add or Remove.
    let paths = if duplicate { vec!["a", "a"] } else { vec!["a"] };
    let action = StructArray::from(vec![(
        Arc::new(Field::new("path", DataType::Utf8, true)),
        Arc::new(StringArray::from(paths)) as ArrayRef,
    )]);
    let batch = RecordBatch::try_from_iter([(kind, Arc::new(action) as ArrayRef)]).unwrap();
    // WHEN: the native public entry point preserves only actual rows and its history boundary.
    let report = lint::inspect_arrow(&[batch], version, &config());
    // THEN: typed paths establish duplicate/orphan facts independently of unrelated fields.
    assert_eq!(
        has(&report, "content.file.unique", DiagnosticKind::Violation),
        duplicate,
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(&report, "content.file.identity", DiagnosticKind::Violation),
        orphan,
        "{}",
        report.to_text()
    );
    if version != 0 {
        assert!(has(
            &report,
            "content.file.identity",
            DiagnosticKind::Blocked
        ));
    }
    assert!(
        report
            .findings()
            .iter()
            .filter(|f| matches!(
                f.rule.as_str(),
                "content.file.identity" | "content.file.unique"
            ))
            .filter_map(|f| f.primary.as_ref())
            .all(|p| p.span.is_none())
    );
}

#[rstest]
#[case::null(false)]
#[case::duplicate(true)]
fn native_unqualified_paths_do_not_become_string_keys(#[case] duplicate: bool) {
    // GIVEN: the action's path is null or has two original native columns.
    let field = Arc::new(Field::new("path", DataType::Utf8, true));
    let mut fields = vec![(
        field.clone(),
        Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
    )];
    if duplicate {
        fields = vec![
            (
                field.clone(),
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
            ),
            (field, Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
        ];
    }
    let batch =
        RecordBatch::try_from_iter([("remove", Arc::new(StructArray::from(fields)) as ArrayRef)])
            .unwrap();
    // WHEN: native path qualification is consumed by both scoped queries.
    let report = lint::inspect_arrow(&[batch], 0, &config());
    // THEN: unavailable keys stay blocked rather than proving uniqueness or an orphan.
    for rule in ["content.file.unique", "content.file.identity"] {
        assert!(
            !has(&report, rule, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
        assert!(
            has(&report, rule, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::statistics("stats", json!("{\"numRecords\":11}"))]
#[case::tags("tags", json!({"owner":"another"}))]
#[case::row_backfill("baseRowId", json!(7))]
fn same_identity_readds_allow_independent_metadata_updates(
    #[case] field: &str,
    #[case] value: Value,
) {
    // GIVEN: an unchanged live identity is re-added with metadata or row-tracking defaults.
    let old = file_add("a", None);
    let mut new = old.clone();
    new["add"][field] = value;
    // WHEN: the selected original updates a file without changing its identity.
    let report = inspect(&[(0, old.to_string()), (1, new.to_string())], 1);
    // THEN: file lifecycle does not impose a statistics-only re-add exception.
    for rule in ["content.file.identity", "content.file.unique"] {
        assert!(
            !has(&report, rule, DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
        assert!(
            !has(&report, rule, DiagnosticKind::Blocked),
            "{}",
            report.to_text()
        );
    }
}

#[rstest]
#[case::add("add")]
#[case::remove("remove")]
fn raw_rejected_unrelated_flag_keeps_known_identity(#[case] action: &str) {
    // GIVEN: an object-valued flag rejects full Arrow decoding beside qualified identity fields.
    let mut current = if action == "add" {
        file_add("a", Some(dv(4, 2)))
    } else {
        json!({"remove":{"path":"orphan","dataChange":true}})
    };
    current[action]["dataChange"] = json!({"bad":true});
    let inputs = [
        (0, file_add("a", Some(dv(0, 4))).to_string()),
        (1, current.to_string()),
    ];
    // WHEN: the public pipeline reads the original rejected action and its independent fields.
    let report = inspect(&inputs, 1);
    // THEN: malformed-source evidence and the known identity contradiction are both retained.
    assert!(
        has(&report, "LOG.STRUCTURE", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::null_path("null_path")]
#[case::numeric_path("numeric_path")]
#[case::duplicate_path("duplicate_path")]
#[case::duplicate_dv("duplicate_dv")]
#[case::duplicate_offset("duplicate_offset")]
#[case::wrong_storage("wrong_storage")]
fn raw_rejection_preserves_unknown_identity_keys(
    #[case] key: &str,
    #[values("add", "remove")] action: &str,
) {
    // GIVEN: a rejected flag is accompanied by a malformed or duplicated identity operand.
    let payload = match key {
        "null_path" => r#""path":null"#.to_owned(),
        "numeric_path" => r#""path":5"#.to_owned(),
        "duplicate_path" => r#""path":"a","path":"b""#.to_owned(),
        "duplicate_dv" => format!(
            r#""path":"a","deletionVector":{},"deletionVector":{}"#,
            dv(0, 1),
            dv(4, 1)
        ),
        "duplicate_offset" => concat!(
            r#""path":"a","deletionVector":{"storageType":"p","pathOrInlineDv":"#,
            r#""s3://bucket/dv.bin","offset":0,"offset":4,"sizeInBytes":4,"cardinality":1}"#,
        )
        .to_owned(),
        "wrong_storage" => format!(
            r#""path":"a","deletionVector":{}"#,
            json!({"storageType":5,"pathOrInlineDv":"s3://bucket/dv.bin",
                "offset":4,"sizeInBytes":4,"cardinality":1})
        ),
        _ => unreachable!(),
    };
    let raw = format!(r#"{{"{action}":{{{payload},"dataChange":{{"bad":true}}}}}}"#);
    let inputs = [(0, file_add("a", Some(dv(0, 4))).to_string()), (1, raw)];
    // WHEN: independent canonical projections are qualified against every original occurrence.
    let report = inspect(&inputs, 1);
    // THEN: recovery does not turn unknown identity into absence or select a duplicate key.
    assert!(
        has(&report, "LOG.STRUCTURE", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::malformed_dv(false)]
#[case::duplicate_dv(true)]
fn recovered_paths_keep_uniqueness_beside_unqualified_dvs(#[case] duplicate: bool) {
    // GIVEN: both original paths are known, but each DV and unrelated flag is unqualified.
    let payload = if duplicate {
        format!(
            r#""deletionVector":{},"deletionVector":{}"#,
            dv(0, 1),
            dv(4, 1)
        )
    } else {
        r#""deletionVector":{"storageType":5}"#.to_owned()
    };
    let one = format!(r#"{{"add":{{"path":"a",{payload},"dataChange":{{"bad":true}}}}}}"#);
    let inputs = [(0, format!("{one}\n{one}"))];
    // WHEN: the rejected full actions retain their independent canonical path projections.
    let report = inspect(&inputs, 0);
    // THEN: duplicate path policy remains strict without inventing a usable DV identity.
    assert!(
        has(&report, "content.file.unique", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::add("add")]
#[case::remove("remove")]
fn matching_remove_is_known_beside_either_rejected_flag(#[case] rejected: &str) {
    // GIVEN: a changed active DV is paired with the correct original identity's Remove.
    let old = file_add("a", Some(dv(0, 4)));
    let mut add = file_add("a", Some(dv(4, 2)));
    let mut remove = json!({"remove":{"path":"a","dataChange":true,"deletionVector":dv(0, 4)}});
    if rejected == "add" {
        add["add"]["dataChange"] = json!({"bad":true});
    } else {
        remove["remove"]["dataChange"] = json!({"bad":true});
    }
    let inputs = [(0, old.to_string()), (1, lines(&[add, remove]))];
    // WHEN: one full canonical action rejects its unrelated flag.
    let report = inspect(&inputs, 1);
    // THEN: the actual matching identity remains proved and the malformed source stays visible.
    assert!(
        has(&report, "LOG.STRUCTURE", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::same("same")]
#[case::changed_offset("changed_offset")]
#[case::changed_descriptor("changed_descriptor")]
#[case::ambiguous_offset("ambiguous_offset")]
fn uuid_dv_readds_preserve_exact_identity_before_external_equivalence(
    #[case] identity: &str,
    #[values("stats", "tags")] update: &str,
) {
    // GIVEN: complete original history contains a qualified UUID-backed deletion vector.
    let descriptor = json!({"storageType":"u","pathOrInlineDv":"ab^-aqEH.-t@S}K{vb[*k^",
        "offset":4,"sizeInBytes":40,"cardinality":6});
    let old = file_add("a", Some(descriptor));
    let mut new = old.clone();
    if update == "stats" {
        new["add"]["stats"] = json!("{\"numRecords\":10,\"tightBounds\":false}");
    } else {
        new["add"]["tags"] = json!({"owner":"updated"});
    }
    if identity == "changed_offset" {
        new["add"]["deletionVector"]["offset"] = json!(8);
    } else if identity == "changed_descriptor" {
        new["add"]["deletionVector"]["pathOrInlineDv"] = json!("cd^-aqEH.-t@S}K{vb[*k^");
    }
    let selected = if identity == "ambiguous_offset" {
        new.to_string()
            .replace("\"offset\":4", "\"offset\":4,\"offset\":8")
    } else {
        new.to_string()
    };
    let inputs = [(0, old.to_string()), (1, selected)];
    // WHEN: a metadata-only re-add is compared with its qualified active identity.
    let report = inspect(&inputs, 1);
    // THEN: exact equality needs no interpretation; unequal or ambiguous external keys stay gaps.
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        identity != "same",
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
fn exact_existing_uuid_key_survives_unrelated_unsupported_paths(
    #[values("", "ab")] prefix: &str,
    #[values("a", "file:///tmp/lifecycle/a.parquet")] path: &str,
    #[values(false, true)] unrelated: bool,
) {
    // GIVEN: either existing UUID-prefix form has an original exact active identity.
    let descriptor = json!({"storageType":"u",
        "pathOrInlineDv":format!("{prefix}{}", z85::encode([0_u8; 16])),
        "offset":4,"sizeInBytes":40,"cardinality":6});
    let old = file_add(path, Some(descriptor));
    let mut prior = vec![old.clone()];
    if unrelated {
        prior.push(file_add("file:///unrelated/table/other.parquet", None));
    }
    let mut new = old;
    new["add"]["tags"] = json!({"owner":"updated"});
    let inputs = [(0, lines(&prior)), (1, new.to_string())];
    // WHEN: a metadata-only re-add queries the independently known existing key.
    let report = inspect(&inputs, 1);
    // THEN: positive exact evidence needs neither URI normalization nor a negative alias proof.
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        !has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

#[rstest]
#[case::changed_absolute("changed_absolute", false)]
#[case::unproved_absolute_alias("absolute_alias", false)]
#[case::new_literal_with_prior_alias("new_literal", false)]
#[case::known_missing_remove("missing_remove", true)]
fn positive_reuse_does_not_certify_changed_or_unproved_keys(
    #[case] scenario: &str,
    #[case] violation: bool,
) {
    // GIVEN: keys change or alias; only one case has a proved conflicting active identity.
    let descriptor = json!({"storageType":"u","pathOrInlineDv":z85::encode([0_u8; 16]),
        "offset":4,"sizeInBytes":40,"cardinality":6});
    let absolute = "file:///tmp/lifecycle/a.parquet";
    let mut old = file_add(absolute, Some(descriptor));
    let mut new = old.clone();
    let mut prior = Vec::new();
    if scenario == "changed_absolute" {
        new["add"]["deletionVector"]["offset"] = json!(8);
    } else if scenario == "absolute_alias" {
        new["add"]["path"] = json!("file:///tmp/lifecycle/./a.parquet");
    } else if scenario == "new_literal" {
        old["add"]["path"] = json!("a");
        new["add"]["path"] = json!("b");
        prior.push(file_add("%62", None));
    } else {
        old = file_add("a", Some(dv(0, 4)));
        new = file_add("a", Some(dv(4, 2)));
        prior.push(file_add("%62", None));
    }
    prior.push(old);
    let inputs = [(0, lines(&prior)), (1, new.to_string())];
    // WHEN: there is no qualified exact current key in the BEFORE map.
    let report = inspect(&inputs, 1);
    // THEN: unproved changes stay gaps, while independently known missing Removes still violate.
    assert_eq!(
        has(&report, "content.file.identity", DiagnosticKind::Violation),
        violation,
        "{}",
        report.to_text()
    );
    assert!(
        has(&report, "content.file.identity", DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert_original_bytes(&inputs, &report);
}

fn config() -> Config {
    Config {
        metadata: false,
        content: true,
        warnings_as_errors: false,
    }
}

fn dv(offset: i64, cardinality: i64) -> Value {
    json!({"storageType":"p","pathOrInlineDv":"s3://bucket/dv.bin",
        "offset":offset,"sizeInBytes":4,"cardinality":cardinality})
}

fn file_add(path: &str, descriptor: Option<Value>) -> Value {
    let mut add = json!({"add":{"path":path,"partitionValues":{},"size":1,
        "modificationTime":0,"dataChange":true,"stats":"{\"numRecords\":10}"}});
    if let Some(descriptor) = descriptor {
        add["add"]["deletionVector"] = descriptor;
    }
    add
}

fn lines(actions: &[Value]) -> String {
    actions.iter().map(|a| format!("{a}\n")).collect()
}

fn has(report: &lint::Report, rule: &str, kind: DiagnosticKind) -> bool {
    report
        .findings()
        .iter()
        .any(|f| f.rule == rule && f.kind == kind)
}

fn inspect(inputs: &[(u64, String)], target: u64) -> lint::Report {
    let commits: Vec<_> = inputs
        .iter()
        .map(|(v, s)| RawCommit::new(*v, s.clone()))
        .collect();
    lint::inspect_commits(&commits, target, &config()).unwrap()
}

fn replacement_violation(report: &lint::Report) -> bool {
    report.findings().iter().any(|f| {
        f.rule == "content.file.identity"
            && f.kind == DiagnosticKind::Violation
            && f.expected.contains("replacing an active")
    })
}

fn assert_original_bytes(inputs: &[(u64, String)], report: &lint::Report) {
    for source in report
        .sources()
        .iter()
        .filter(|s| s.id.source.ends_with(".json"))
    {
        assert!(inputs.iter().any(|(v, input)| {
            *v == source.id.version
                && input
                    .as_bytes()
                    .get(source.id.byte_offset..source.id.byte_offset + source.bytes.len())
                    == Some(source.bytes.as_slice())
        }));
    }
}

use bytes::Bytes;
use delta_kernel::FileMeta;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use crate::lint::artifacts::actions::FileKey;
use crate::lint::artifacts::{Artifact, Checkpoint, claims, compaction, decode, replay};
use crate::lint::{Fact, RawCommit, actions, facts, metadata};

const PM: &str = concat!(
    "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,",
    "\"readerFeatures\":[\"v2Checkpoint\"],\"writerFeatures\":[\"v2Checkpoint\"]}}\n",
    "{\"metaData\":{\"id\":\"history-root\",",
    "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
    "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
    "\"partitionColumns\":[],\"configuration\":{}}}\n",
);

fn add(path: &str, size: i64) -> String {
    json!({"add":{"path":path,"size":size,"modificationTime":0,
        "partitionValues":{},"dataChange":false}})
    .to_string()
        + "\n"
}

fn remove(path: &str) -> String {
    json!({"remove":{"path":path,"dataChange":false}}).to_string() + "\n"
}

fn artifact(source: &str, kind: &str, content: String) -> Artifact {
    let bytes = Bytes::from(content);
    Artifact {
        version: Some(0),
        source: source.into(),
        kind: kind.into(),
        file: FileMeta::new(Url::parse(source).unwrap(), 0, bytes.len() as u64),
        bytes: Some(bytes),
        read_error: None,
    }
}

fn checkpoint(body: &str, sidecar: &str, complete: bool) -> Checkpoint {
    let root = artifact(
        concat!(
            "memory:///table/_delta_log/00000000000000000000.checkpoint.",
            "12345678-1234-1234-1234-123456789abc.json"
        ),
        "checkpoint",
        format!("{PM}{body}"),
    );
    let decoded_root = decode::decode(0, &root);
    let roots_complete = decoded_root.complete;
    let mut actions = decoded_root.actions;
    let root_action_count = actions.len();
    if !sidecar.is_empty() {
        let sidecar = artifact(
            "memory:///table/_delta_log/_sidecars/observed.json",
            "sidecar",
            sidecar.into(),
        );
        actions.extend(decode::decode(1, &sidecar).actions);
    }
    Checkpoint {
        version: 0,
        roots: vec![0],
        sidecars: Vec::new(),
        actions,
        complete,
        v2: true,
        roots_complete,
        root_action_count,
        origin: root.origin(),
    }
}

#[rstest]
#[case::add_remove(0)]
#[case::remove_add(1)]
#[case::repeated_adds(2)]
fn corrupt_snapshot_file_groups_are_ambiguous_without_selecting_a_payload(#[case] order: u8) {
    // GIVEN: a materialized snapshot has a known conflicting key and an independent valid key.
    let conflict = match order {
        0 => add("a", 1) + &remove("a"),
        1 => remove("a") + &add("a", 2),
        _ => add("a", 1) + &add("a", 2),
    };
    let checkpoint = checkpoint(&(conflict + &add("b", 3)), "", true);

    // WHEN: a candidate is seeded from its own observed contents, without an original oracle.
    let state = replay::State::from_checkpoint(&checkpoint, None);

    // THEN: all witnesses survive, no first/last payload wins, and unrelated facts stay usable.
    let key = FileKey {
        path: "a".into(),
        dv: None,
    };
    assert!(matches!(state.files[&key].fact, Fact::Ambiguous { .. }));
    assert_eq!(state.files[&key].origins().len(), 2);
    assert!(state.files[&key].field("size").integer().is_none());
    assert_eq!(
        state.files[&FileKey {
            path: "b".into(),
            dv: None
        }]
            .field("size")
            .integer(),
        Some(3)
    );
    assert!(!state.files_closed);
    assert!(matches!(state.prior_add(&key), Fact::Unavailable { .. }));
}

#[test]
fn root_nonfile_state_cannot_come_from_a_sidecar_or_require_file_closure() {
    // GIVEN: a missing sidecar leaves files open; an observed sidecar contains forbidden P&M.
    let body = concat!(
        "{\"domainMetadata\":{\"domain\":\"root\",\"configuration\":\"r\",",
        "\"removed\":false}}\n",
    );
    let sidecar = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"domainMetadata\":{\"domain\":\"ghost\",\"configuration\":\"s\",",
        "\"removed\":false}}\n",
        "{\"txn\":{\"appId\":\"ghost\",\"version\":99}}\n",
    );
    let checkpoint = checkpoint(body, sidecar, false);

    // WHEN: the root's closure and the file/sidecar closure are consumed separately.
    let state = replay::State::from_checkpoint(&checkpoint, None);

    // THEN: only the actual root supplies nonfile state, without proving original history.
    assert_eq!(state.protocol.field("minReaderVersion").integer(), Some(3));
    assert_eq!(state.metadata.field("id").string(), Some("history-root"));
    assert!(state.domains.contains_key("root"));
    assert!(!state.domains.contains_key("ghost"));
    assert!(!state.txns.contains_key("ghost"));
    assert!(!state.files_closed);
    assert!(matches!(
        state.last_add("anything"),
        Fact::Unavailable { .. }
    ));
}

#[rstest]
#[case::absent(None, false)]
#[case::null(Some(Value::Null), false)]
#[case::empty(Some(json!([])), true)]
fn crc_omitted_collections_never_seed_a_false_empty_snapshot(
    #[case] files: Option<Value>,
    #[case] known: bool,
) {
    // GIVEN: a CRC has independently readable P&M and an optional allFiles claim.
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut crc = json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"],
        "numProtocol":1,"numMetadata":1,"numFiles":0,"tableSizeBytes":0});
    if let Some(files) = files {
        crc["allFiles"] = files;
    }
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000000.crc",
        "checksum",
        crc.to_string(),
    )];
    let prepared = claims::Prepared::new(&artifacts);

    // WHEN: the actual optional collection qualification governs root initialization.
    let state = replay::State::from_crc(&prepared.crcs[0].1, None);

    // THEN: known P&M does not certify absent/NULL files or any original add-history absence.
    assert_eq!(state.metadata.field("id").string(), Some("history-root"));
    assert!(state.files.is_empty());
    assert_eq!(state.files_closed, known);
    assert!(matches!(state.last_add("a"), Fact::Unavailable { .. }));
}

#[rstest]
#[case::add_remove(false)]
#[case::remove_add(true)]
fn range_pairs_follow_actual_producer_order_and_do_not_become_original_commits(
    #[case] reverse: bool,
) {
    // GIVEN: one source-proven range contains an Add/Remove pair in either source order.
    let body = if reverse {
        remove("a") + &add("a", 2)
    } else {
        add("a", 1) + &remove("a")
    };
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000000.00000000000000000001.compacted.json",
        "compaction",
        body,
    )];
    let decoded = [decode::decode(0, &artifacts[0])];
    let compacted = compaction::prepare(&artifacts, &decoded);
    let mut state = replay::State::default();

    // WHEN: the candidate transition consumes the whole actual inclusive range once.
    state.apply_compaction(&compacted[0], None);

    // THEN: the final kind follows source order while original-history lookbacks remain unknown.
    let key = FileKey {
        path: "a".into(),
        dv: None,
    };
    assert_eq!(state.files.contains_key(&key), reverse);
    assert_eq!(state.removes.contains_key(&key), !reverse);
    assert_eq!(state.version, Some(1));
    assert!(matches!(state.prior_add(&key), Fact::Unavailable { .. }));
}

#[test]
fn an_unknown_range_key_cannot_leave_a_stale_expected_payload_or_history_witness() {
    // GIVEN: one original add precedes a materialized range with an unknown removal identity.
    let raw = [RawCommit::new(0, add("a", 1))];
    let input = facts::prepare(&raw, 0);
    let env = input.commits[0].environment();
    let typed = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &typed.nodes);
    let mut state = replay::State::default();
    state.advance(&originals[0]);
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000001.00000000000000000002.compacted.json",
        "compaction",
        "{\"remove\":{\"dataChange\":false}}\n".into(),
    )];
    let decoded = [decode::decode(0, &artifacts[0])];
    let compacted = compaction::prepare(&artifacts, &decoded);

    // WHEN: no independent original range can repair the unknown cancellation or association.
    state.apply_compaction(&compacted[0], None);

    // THEN: no old file payload or index lookup certifies the materialized ending state.
    assert!(state.files.is_empty());
    assert!(!state.files_closed);
    assert!(matches!(state.last_add("a"), Fact::Unavailable { .. }));
}

#[rstest]
#[case::converges(true, false, false, 1, 1)]
#[case::different_local(false, false, false, 2, 0)]
#[case::different_table(true, true, false, 2, 0)]
#[case::real_add_converges(true, false, true, 1, 1)]
#[case::real_add_different_local(false, false, true, 2, 0)]
#[case::real_add_different_table(true, true, true, 2, 0)]
fn actual_range_diamond_joins_only_equal_locals_and_successor_state(
    #[case] converge: bool,
    #[case] changed_table: bool,
    #[case] real_add: bool,
    #[case] findings: usize,
    #[case] joins: usize,
) {
    // GIVEN: an actual inclusive range forks the original prefix at version zero.
    let raw = [
        RawCommit::new(0, PM.to_owned() + &add("retained", 1)),
        RawCommit::new(
            1,
            "{\"commitInfo\":{\"dataChange\":false}}\n".to_owned()
                + &if real_add {
                    add("arrived", 2).replace("false", "true")
                } else {
                    String::new()
                },
        ),
        RawCommit::new(2, "{\"commitInfo\":{}}\n"),
        RawCommit::new(3, add("bad", -1)),
    ];
    let inputs = facts::prepare(&raw, 3);
    let env = inputs.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &inputs.commits);
    let originals = actions::originals(&inputs.commits, &prepared.nodes);
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000001.00000000000000000002.compacted.json",
        "compaction",
        if real_add {
            add("arrived", if changed_table { 3 } else { 2 })
        } else if changed_table {
            remove("retained")
        } else {
            String::new()
        },
    )];
    let decoded = [decode::decode(0, &artifacts[0])];
    let compactions = compaction::prepare(&artifacts, &decoded);
    let recipe = crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_state(crate::lint::visit::typed::commit_info())
    .with_local_state(Vec::<i64>::new)
    .on_add(|add, state, local, d| {
        if add.path() == "retained" {
            local.push(add.size() + 10);
        }
        if add.path() == "arrived" {
            assert!(add.data_change(), "the original event flag was normalized");
            local.push(2);
        }
        if add.size() < 0 {
            d.gap("size", "range diamond field gap");
            d.violation_here(
                "range diamond suffix",
                format!(
                    "local={local:?}; current_ci={:?}",
                    state.commit_info_data_change(),
                ),
            );
        }
    })
    .on_commit(move |state, local, _| {
        if state.commit_info_data_change() == Some(false) {
            local.push(7);
        } else if converge {
            local.truncate(1);
        }
    })
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let driver = super::Scheduler::new(checks, 3).unwrap();
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());
    builder.sources.extend(inputs.sources.iter().cloned());
    builder
        .sources
        .extend(decoded.iter().flat_map(|d| d.sources.iter().cloned()));
    builder.canonical = crate::lint::visit::canonical::Cache::new(
        originals
            .iter()
            .flat_map(|c| &c.actions)
            .chain(compactions.iter().flat_map(|c| &c.actions)),
    );
    // WHEN: the production artifact driver uses its sole original cursor and shared scheduler.
    let mut drivers = [driver];
    super::super::inspect_with_history(
        &originals,
        &inputs.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut drivers,
        &mut builder,
    );
    let driver = &drivers[0];

    // THEN: exact joins save one suffix invocation and retain both actual derivation witnesses.
    assert_eq!(driver.joins(), joins);
    assert_eq!(
        driver.peak(),
        2,
        "straight-line commits retained extra prefix states"
    );
    let report = builder.finish();
    let suffix: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "range diamond suffix")
        .collect();
    assert_eq!(suffix.len(), findings, "{}", report.to_text());
    for finding in &suffix {
        assert!(finding.observed.contains("current_ci=None"));
        assert_eq!(finding.primary.as_ref().unwrap().source.version, 3);
        for origin in finding.primary.iter().chain(&finding.related) {
            assert!(
                report
                    .sources()
                    .iter()
                    .any(|source| source.id == origin.source)
            );
        }
    }
    if joins == 1 {
        assert!(suffix[0].observed.contains("local=[11]"));
        let reset = &inputs.commits[2].sources[0].origins[0].source;
        assert!(
            suffix[0]
                .related
                .iter()
                .any(|origin| &origin.source == reset),
            "the resetting version-two original event was lost at the join"
        );
        let gaps: Vec<_> = report
            .findings()
            .iter()
            .filter(|finding| finding.observed == "range diamond field gap")
            .collect();
        assert_eq!(gaps.len(), 1);
        assert!(gaps[0].related.iter().any(|origin| &origin.source == reset));
        assert!(
            gaps[0]
                .related
                .iter()
                .any(|origin| origin.source == inputs.sources[2].id)
        );
        assert!(
            suffix[0]
                .related
                .iter()
                .any(|o| o.source.source.ends_with("compacted.json"))
        );
        assert!(suffix[0].related.iter().any(|o| o.source.version == 1));
    } else if !converge {
        assert!(
            suffix
                .iter()
                .any(|finding| finding.observed.contains(if real_add {
                    "local=[11, 2, 7]"
                } else {
                    "local=[11, 7]"
                }))
        );
        assert!(
            suffix
                .iter()
                .any(|finding| finding.observed.contains("local=[11]"))
        );
    }
    for finding in &suffix {
        assert!(
            finding
                .related
                .iter()
                .any(|origin| origin.source == inputs.sources[2].id),
            "the original prefix Add which contributed the local value was lost"
        );
    }
}

#[rstest]
#[case::range_starts_from_zero(true)]
#[case::prefix_is_not_selected(false)]
fn unselected_originals_remain_an_oracle_without_becoming_a_candidate_prefix(
    #[case] complete: bool,
) {
    // GIVEN: originals contain a known prefix while the recipe selects only an actual compacted
    // range.
    let raw = [
        RawCommit::new(0, PM.to_owned() + &add("retained", 1)),
        RawCommit::new(1, add("arrived", 2)),
        RawCommit::new(2, "{\"commitInfo\":{}}\n"),
    ];
    let inputs = facts::prepare(&raw, 2);
    let env = inputs.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &inputs.commits);
    let originals = actions::originals(&inputs.commits, &prepared.nodes);
    let start = if complete { 0 } else { 1 };
    let artifact = artifact(
        &format!("memory:///table/_delta_log/{start:020}.00000000000000000002.compacted.json"),
        "compaction",
        if complete {
            PM.to_owned() + &add("retained", 1) + &add("arrived", 2)
        } else {
            add("arrived", 2)
        },
    );
    let decoded = [decode::decode(0, &artifact)];
    let mut sources = super::Sources::ALL;
    sources.originals = false;
    let recipe =
        crate::lint::visit::history::visit_log_history(super::Bounds::SelectedFrom(0), sources)
            .with_local_state(|| ())
            .on_add(|_, _, _, d| d.violation_here("unselected original was visited", "unexpected"))
            .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let mut histories = [super::Scheduler::new(checks, 2).unwrap()];
    let mut builder = crate::lint::report::Builder::new(2, &crate::lint::Config::default());
    builder.sources.extend(inputs.sources);
    builder.sources.extend(decoded[0].sources.clone());
    // WHEN: the driver reconstructs from the selected range without visiting original actions.
    super::super::inspect_with_history(
        &originals,
        &inputs.commits,
        &[artifact],
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );
    // THEN: only selected materialized contents establish the candidate prefix and its closure.
    let candidates: Vec<_> = histories[0].candidate_states().collect();
    assert_eq!(candidates.len(), 1);
    let candidate = candidates[0];
    assert_eq!(candidate.files_closed, complete);
    assert_eq!(
        candidate.metadata.field("id").string(),
        complete.then_some("history-root")
    );
    assert_eq!(
        candidate.files.contains_key(&FileKey {
            path: "retained".into(),
            dv: None
        }),
        complete
    );
    let report = builder.finish();
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.expected == "unselected original was visited")
    );
}

#[test]
fn history_definition_errors_fail_execution_instead_of_asserting_a_table_gap() {
    let reason = super::Scheduler::new(&[], 0).err().unwrap();
    let mut builder = crate::lint::report::Builder::new(0, &crate::lint::Config::default());
    super::failed(&[], &reason, &mut builder);
    let report = builder.finish();
    assert_eq!(report.exit_code(), 2, "{}", report.to_text());
    assert!(matches!(
        report.execution(),
        crate::lint::Execution::Failed(_)
    ));
}

#[rstest]
#[case::unit(false)]
#[case::current_ci(true)]
fn repeated_identical_actual_source_alternatives_merge_with_a_bounded_frontier(#[case] ci: bool) {
    // GIVEN: six real source forks have identical effects but distinct original evidence.
    let mut raw = vec![RawCommit::new(0, PM.to_owned())];
    for version in 1..=6 {
        for occurrence in 0..2 {
            let mut commit = RawCommit::new(
                version,
                add(&format!("file-{version}"), 1) + "{\"commitInfo\":{\"dataChange\":false}}\n",
            );
            commit.source = format!("memory:///cohort-{occurrence}/{version:020}.json");
            raw.push(commit);
        }
    }
    raw.push(RawCommit::new(7, add("negative", -1)));
    let input = facts::prepare(&raw, 7);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let recipe: Box<dyn crate::lint::visit::history::Recipe> = if ci {
        Box::new(sequence_recipe(crate::lint::visit::typed::commit_info()))
    } else {
        Box::new(sequence_recipe(()))
    };
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", recipe.as_ref())];
    let mut histories = [super::Scheduler::new(checks, 7).unwrap()];
    let mut builder = crate::lint::report::Builder::new(7, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());
    // WHEN: the shared driver traverses six real source forks and the unique negative suffix.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &[],
        &[],
        None,
        &mut histories,
        &mut builder,
    );
    // THEN: qualified joins bound the frontier and retain every source witness in one finding.
    let report = builder.finish();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "one effect per actual source path")
        .collect();
    assert_eq!(findings.len(), 1, "{}", report.to_text());
    assert_eq!(findings[0].observed, "6");
    assert_eq!(histories[0].joins(), if ci { 11 } else { 6 });
    assert_eq!(histories[0].peak(), if ci { 4 } else { 2 });
    for commit in raw
        .iter()
        .filter(|commit| (1..=6).contains(&commit.version))
    {
        assert!(
            findings[0]
                .related
                .iter()
                .any(|origin| origin.source.source == commit.source)
        );
    }
    for origin in findings[0].primary.iter().chain(&findings[0].related) {
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == origin.source)
        );
    }
    assert!(findings[0].related.iter().any(|origin| !origin.unique));
    let public = crate::lint::inspect_commits(&raw, 7, &crate::lint::Config::default()).unwrap();
    assert_eq!(
        public
            .findings()
            .iter()
            .filter(|finding| finding.rule == "LOG.HISTORY"
                && finding
                    .observed
                    .starts_with("multiple original sources for version"))
            .count(),
        6
    );
}

#[rstest]
#[case::wrong_source(0)]
#[case::wrong_version(1)]
#[case::wrong_occurrence(2)]
#[case::empty_wrong_occurrence(3)]
fn rejected_cohort_references_leave_prefix_state_and_emission_clock_unchanged(#[case] fault: u8) {
    // GIVEN: a qualified prefix precedes two real source alternatives and a deliberately mismatched
    // reference.
    let raw = [
        RawCommit::new(0, PM.to_owned() + &add("old", 1)),
        RawCommit::new(1, PM.replace("history-root", "chosen-a")),
        RawCommit::new(1, PM.replace("history-root", "chosen-b")),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let actions: Vec<_> = originals[1]
        .actions
        .iter()
        .filter(|action| {
            action
                .node
                .origins()
                .iter()
                .all(|origin| origin.source.occurrence == 0)
        })
        .cloned()
        .collect();
    let mut selected = actions::Commit {
        version: 1,
        closed: true,
        protocol: actions
            .iter()
            .find(|action| action.name == "protocol")
            .unwrap()
            .node
            .clone(),
        metadata: actions
            .iter()
            .find(|action| action.name == "metaData")
            .unwrap()
            .node
            .clone(),
        actions,
        statistics: Default::default(),
    };
    let mut state = replay::State::default();
    state.advance(&originals[0]);
    let before = state.clone();
    if fault == 1 {
        selected.version = 2;
    }
    if fault == 3 {
        selected.actions.clear();
    }
    let source = &input.commits[1].sources[usize::from(fault == 0)];
    let occurrence = usize::from(fault >= 2);
    // WHEN: the transition receives a wrong source, version or occurrence, including an empty
    // action list.
    let result = state.advance_cohort(&selected, source, occurrence);
    // THEN: rejection leaves all prefix state and original-emission storage unchanged.
    assert!(result.is_err(), "mismatched actual cohort was accepted");
    assert_eq!(state.version, Some(0));
    assert_eq!(state.metadata.field("id").string(), Some("history-root"));
    assert_eq!(state.protocol.subject, before.protocol.subject);
    assert_eq!(state.commit_info.subject, before.commit_info.subject);
    assert_eq!(state.commit_info.origins(), before.commit_info.origins());
    assert!(std::sync::Arc::ptr_eq(&state.files, &before.files));
    assert!(state.shares_original_history(&before));
}

#[test]
fn an_open_actual_cohort_cannot_install_known_pm_but_keeps_independent_typed_occurrences() {
    // GIVEN: a malformed source contains P&M and an independently typed negative Add after a known
    // prefix.
    let raw = [
        RawCommit::new(0, PM.to_owned() + &add("old", 1)),
        RawCommit::new(
            1,
            PM.replace("history-root", "open") + &add("bad", -7) + "not-json\n",
        ),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits[1].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let mut originals = actions::originals(&input.commits, &prepared.nodes);
    let mut state = replay::State::default();
    state.advance(&originals[0]);
    // A caller's closed flag cannot override the independently observed source closure.
    // WHEN: a caller claims closure and the actual open source is dispatched through typed hooks.
    originals[1].closed = true;
    state
        .advance_cohort(&originals[1], &input.commits[1].sources[0], 0)
        .unwrap();
    // THEN: the source cannot install known P&M or files despite the caller closure claim.
    assert!(!state.protocol.kind(metadata::Kind::Object));
    assert!(!state.metadata.kind(metadata::Kind::Object));
    assert!(state.files.is_empty());
    let view = actions::CommitView {
        actions: &state.prepared_actions,
        closed: false,
        ..originals[1].view()
    };
    let cache = crate::lint::visit::canonical::Cache::new(view.actions);
    let frame = crate::lint::visit::typed::Prepared::with_cache(&view, None, &cache);
    let check = crate::lint::visit::visit_commits().assert_add(|add, _, d| {
        if add.size() < 0 {
            d.violation_here("independent open-source add", add.size().to_string());
        }
    });
    let mut builder = crate::lint::report::Builder::new(1, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());
    crate::lint::visit::typed::Finished::check(
        &check,
        &frame,
        &mut crate::lint::rules::RuleRun {
            builder: &mut builder,
            id: "LOG.HISTORY",
            closed: false,
        },
    );
    assert!(builder.finish().findings().iter().any(|finding| {
        finding.expected == "independent open-source add" && finding.observed == "-7"
    }));
}

fn sequence_recipe<P: crate::lint::visit::typed::Provider + 'static>(
    provider: P,
) -> impl crate::lint::visit::history::Recipe {
    crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ORIGINALS,
    )
    .with_state(provider)
    .with_local_state(|| 0i64)
    .on_add(|add, _, sum, d| {
        if add.size() < 0 {
            d.violation_here("one effect per actual source path", sum.to_string());
        } else {
            *sum += add.size();
        }
    })
    .finish_history()
}

#[test]
fn an_empty_actual_source_pair_is_valid_and_shares_unchanged_prefix_storage() {
    // GIVEN: an actual closed empty commit follows a qualified populated prefix.
    let raw = [
        RawCommit::new(0, PM.to_owned() + &add("retained", 1)),
        RawCommit::new(1, ""),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits[1].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let mut state = replay::State::default();
    state.advance(&originals[0]);
    let before = state.clone();
    let source = &input.commits[1].sources[0];
    assert!(source.enumeration_closed);
    assert_eq!(source.origins.len(), 1);
    assert!(source.raw.bytes.is_empty());
    // WHEN: the transition consumes the matching empty actual-source reference.
    state.advance_cohort(&originals[1], source, 0).unwrap();
    // THEN: the version advances while unchanged table and original-history storage remain shared.
    assert_eq!(state.version, Some(1));
    assert_eq!(state.metadata.field("id").string(), Some("history-root"));
    assert!(std::sync::Arc::ptr_eq(&state.files, &before.files));
    assert!(std::sync::Arc::ptr_eq(&state.domains, &before.domains));
    assert!(std::sync::Arc::ptr_eq(&state.txns, &before.txns));
    assert!(state.shares_original_history(&before));
}

#[test]
fn existing_end_assertion_borrows_the_explicit_history_local_for_a_checkpoint_frame() {
    // GIVEN: one actual checkpoint and an existing history-local accumulator are independently
    // prepared.
    let artifacts = [artifact(
        concat!(
            "memory:///table/_delta_log/00000000000000000000.checkpoint.",
            "12345678-1234-1234-1234-123456789abc.json"
        ),
        "checkpoint",
        PM.to_owned() + "{\"checkpointMetadata\":{\"version\":0}}\n",
    )];
    let decoded = [decode::decode(0, &artifacts[0])];
    let checkpoints = super::super::checkpoint::prepare(&artifacts, &decoded);
    assert_eq!(checkpoints.len(), 1);
    let cache = crate::lint::visit::canonical::Cache::new(&checkpoints[0].actions);
    let frame = crate::lint::visit::artifacts::CheckpointFrame::new(
        &checkpoints[0],
        &decoded,
        &cache,
        &artifacts,
        None,
    );
    let check = crate::lint::visit::typed::EndAssertion::<
        crate::lint::visit::artifacts::ArtifactVersion,
        _,
        crate::lint::visit::artifacts::CheckpointRoot,
    >::new(
        |state: &crate::lint::visit::typed::State<
            '_,
            crate::lint::visit::artifacts::ArtifactVersion,
            crate::lint::visit::artifacts::CheckpointRoot,
        >,
         local: &mut Vec<u64>,
         d: &mut crate::lint::visit::typed::Diagnostics<'_, '_>| {
            local.push(state.artifact_version());
            d.violation_here(
                "actual checkpoint observation",
                state.artifact_version().to_string(),
            );
        },
    );
    let mut local = vec![9u64];
    let mut builder = crate::lint::report::Builder::new(0, &crate::lint::Config::default());
    builder.sources.extend(decoded[0].sources.iter().cloned());
    // WHEN: the existing end assertion borrows the explicit local for this checkpoint frame.
    {
        let mut execution = check.start_with_local(&frame, &mut local);
        execution.finish(
            &frame,
            &mut crate::lint::rules::RuleRun {
                builder: &mut builder,
                id: "LOG.HISTORY",
                closed: true,
            },
        );
    }
    // THEN: the local advances and the diagnostic retains the original checkpoint anchor and bytes.
    assert_eq!(local, [9, 0]);
    let report = builder.finish();
    let finding = report
        .findings()
        .iter()
        .find(|finding| finding.expected == "actual checkpoint observation")
        .unwrap();
    assert_eq!(finding.primary.as_ref().unwrap(), &checkpoints[0].origin);
    assert!(
        report
            .sources()
            .iter()
            .any(|source| source.id == finding.primary.as_ref().unwrap().source)
    );
}

#[rstest]
#[case::empty("", "", true, true)]
#[case::live_root(
    "{\"domainMetadata\":{\"domain\":\"root\",\"configuration\":\"v\",\"removed\":false}}\n",
    "",
    true,
    true
)]
#[case::missing_file_sidecar(
    "{\"domainMetadata\":{\"domain\":\"root\",\"configuration\":\"v\",\"removed\":false}}\n",
    "",
    false,
    true
)]
#[case::forbidden_sidecar(
    "",
    "{\"domainMetadata\":{\"domain\":\"ghost\",\"configuration\":\"v\",\"removed\":false}}\n",
    true,
    true
)]
#[case::unknown_key(
    "{\"domainMetadata\":{\"configuration\":\"v\",\"removed\":false}}\n",
    "",
    true,
    false
)]
#[case::unknown_entry(
    "{\"domainMetadata\":{\"domain\":\"root\",\"configuration\":\"v\"}}\n",
    "",
    true,
    false
)]
#[case::unreadable_root("{", "", false, false)]
fn checkpoint_live_domains_close_independently_of_files_and_prior_record_history(
    #[case] root: &str,
    #[case] sidecar: &str,
    #[case] complete: bool,
    #[case] live: bool,
) {
    // GIVEN: a root and optional sidecar have independently qualified domain and file populations.
    let checkpoint = checkpoint(root, sidecar, complete);
    // WHEN: the candidate is initialized from that actual checkpoint without original history.
    let state = replay::State::from_checkpoint(&checkpoint, None);
    // THEN: live closure does not establish past-record absence or import forbidden sidecar
    // domains.
    assert_eq!(state.live_domains_closed, live);
    assert!(
        !state.domains_closed,
        "a current live snapshot cannot prove prior-record absence"
    );
    assert!(!state.domains.contains_key("ghost"));
    if root.contains("\"domain\":\"root\"") && live {
        assert_eq!(
            state.domains["root"].field("configuration").string(),
            Some("v")
        );
    }
}

#[rstest]
#[case::absent(None, false)]
#[case::null(Some(Value::Null), false)]
#[case::empty(Some(json!([])), true)]
#[case::live(Some(json!([{"domain":"root","configuration":"v","removed":false}])), true)]
#[case::malformed(Some(json!("not an array")), false)]
#[case::unknown_key(Some(json!([{"configuration":"v","removed":false}])), false)]
#[case::unknown_entry(Some(json!([{"domain":"root","configuration":"v"}])), false)]
#[case::tombstone(Some(json!([{"domain":"root","configuration":"v","removed":true}])), false)]
#[case::duplicate(Some(json!([
    {"domain":"root","configuration":"v","removed":false},
    {"domain":"root","configuration":"w","removed":false}
])), false)]
fn crc_live_domain_closure_requires_a_qualified_present_population(
    #[case] domains: Option<Value>,
    #[case] live: bool,
) {
    // GIVEN: a same-version checksum varies domain presence, shape, keys and tombstones.
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut body = json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"],
        "numProtocol":1,"numMetadata":1,"numFiles":0,"tableSizeBytes":0});
    if let Some(domains) = domains {
        body["domainMetadata"] = domains;
    }
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000000.crc",
        "checksum",
        body.to_string(),
    )];
    let prepared = claims::Prepared::new(&artifacts);
    // WHEN: a candidate starts from the checksum alone.
    let state = replay::State::from_crc(&prepared.crcs[0].1, None);
    // THEN: only a qualified explicit live population closes, independently of files and prior
    // records.
    assert_eq!(state.live_domains_closed, live);
    assert!(!state.domains_closed);
    assert!(
        !state.files_closed,
        "omitted allFiles must not become an empty live-file population"
    );
    if live && !state.domains.is_empty() {
        assert_eq!(
            state.domains["root"].field("configuration").string(),
            Some("v")
        );
    }
}

#[rstest]
#[case::live(
    "{\"domainMetadata\":{\"domain\":\"user\",\"configuration\":\"w\",\"removed\":false}}\n",
    true,
    true,
    1
)]
#[case::removed(
    "{\"domainMetadata\":{\"domain\":\"user\",\"configuration\":\"v\",\"removed\":true}}\n",
    true,
    true,
    0
)]
#[case::unknown_key(
    "{\"domainMetadata\":{\"configuration\":\"w\",\"removed\":false}}\n",
    false,
    false,
    0
)]
#[case::unknown_value(
    "{\"domainMetadata\":{\"domain\":\"user\",\"configuration\":\"w\"}}\n",
    false,
    true,
    0
)]
#[case::noop("", true, true, 1)]
fn original_and_range_transitions_keep_live_domains_separate_from_record_history(
    #[case] update: &str,
    #[case] live: bool,
    #[case] records: bool,
    #[case] active: usize,
    #[values(false, true)] range: bool,
) {
    // GIVEN: a qualified live domain precedes a live, removed, unknown or absent domain update.
    let raw = [
        RawCommit::new(
            0,
            PM.to_owned()
                + concat!(
                    "{\"domainMetadata\":{\"domain\":\"user\",",
                    "\"configuration\":\"v\",\"removed\":false}}\n"
                ),
        ),
        RawCommit::new(1, update),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits[1].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let mut state = replay::State::default();
    state.advance(&originals[0]);
    let before = state.clone();
    // WHEN: the same update arrives as an original commit or one actual compacted range.
    if range {
        let artifacts = [artifact(
            "memory:///table/_delta_log/00000000000000000001.00000000000000000001.compacted.json",
            "compaction",
            update.into(),
        )];
        let decoded = [decode::decode(0, &artifacts[0])];
        let ranges = compaction::prepare(&artifacts, &decoded);
        assert_eq!(ranges.len(), 1);
        state.apply_compaction(&ranges[0], None);
    } else {
        state.advance(&originals[1]);
    }
    // THEN: live-domain and record-history closure remain separate and no-op storage stays shared.
    assert_eq!(state.live_domains_closed, live);
    assert_eq!(state.domains_closed, records);
    if live {
        assert_eq!(
            state
                .domains
                .values()
                .filter(|node| node.field("removed").boolean() == Some(false))
                .count(),
            active
        );
    }
    if update.is_empty() {
        assert!(std::sync::Arc::ptr_eq(&state.domains, &before.domains));
        assert!(std::sync::Arc::ptr_eq(&state.txns, &before.txns));
    }
    assert_eq!(
        before.domains["user"].field("configuration").string(),
        Some("v")
    );
}

#[test]
fn artifact_observations_update_history_local_without_seeding_or_visiting_artifact_adds() {
    // GIVEN: originals and same-version CRC/checkpoint artifacts include a distinct artifact-only
    // Add.
    let raw = [
        RawCommit::new(0, PM.to_owned() + &add("old", 1)),
        RawCommit::new(1, add("bad", -1)),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits[1].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let artifacts = [
        artifact(
            concat!(
                "memory:///table/_delta_log/00000000000000000000.checkpoint.",
                "12345678-1234-1234-1234-123456789abc.json"
            ),
            "checkpoint",
            PM.to_owned()
                + &add("artifact-only", 99)
                + "{\"checkpointMetadata\":{\"version\":0}}\n",
        ),
        artifact(
            "memory:///table/_delta_log/00000000000000000000.crc",
            "checksum",
            json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"],
                "numProtocol":1,"numMetadata":1,"numFiles":1,"tableSizeBytes":1})
            .to_string(),
        ),
    ];
    let decoded = [decode::decode(0, &artifacts[0])];
    let recipe = crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_local_state(Vec::<String>::new)
    .on_add(|add, _, local, d| {
        if add.size() < 0 {
            d.violation_here("observation history local", local.join(","));
        } else {
            local.push(add.path().to_owned());
        }
    })
    .on_checkpoint(
        |state: &crate::lint::visit::typed::State<
            '_,
            crate::lint::visit::artifacts::ArtifactVersion,
            crate::lint::visit::artifacts::CheckpointRoot,
        >,
         local,
         _| {
            local.push(format!("checkpoint{}", state.artifact_version()));
        },
    )
    .on_crc(
        |state: &crate::lint::visit::typed::State<
            '_,
            crate::lint::visit::artifacts::ArtifactVersion,
            crate::lint::visit::artifacts::claims::CrcRoot,
        >,
         local,
         _| {
            local.push(format!("crc{}", state.artifact_version()));
        },
    )
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let mut histories = [super::Scheduler::new(checks, 1).unwrap()];
    let mut builder = crate::lint::report::Builder::new(1, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());
    builder.sources.extend(decoded[0].sources.iter().cloned());
    for first_line in [0, 1] {
        let mut id = artifacts[1].origin().source;
        id.first_line = first_line;
        builder.sources.push(crate::lint::Source {
            id,
            bytes: artifacts[1].bytes.as_ref().unwrap().to_vec(),
        });
    }
    // WHEN: the production driver invokes the selected artifact observation hooks between
    // originals.
    let original = super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    )
    .unwrap();
    // THEN: observations mutate only the existing local and never install a root or artifact Add
    // visit.
    assert_eq!(
        histories[0].candidate_states().count(),
        0,
        "observing an artifact silently seeded a root"
    );
    assert_eq!(
        original.files[&FileKey {
            path: "old".into(),
            dv: None
        }]
            .field("size")
            .integer(),
        Some(1)
    );
    let report = builder.finish();
    let finding = report
        .findings()
        .iter()
        .find(|finding| finding.expected == "observation history local")
        .unwrap();
    assert_eq!(finding.observed, "old,crc0,checkpoint0");
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "checkpoint.state.adds"
                && finding.kind == crate::lint::DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    for artifact in &artifacts {
        assert!(
            finding
                .related
                .iter()
                .any(|origin| origin.source.source == artifact.source)
        );
    }
    for origin in finding.primary.iter().chain(&finding.related) {
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == origin.source)
        );
    }
}

#[rstest]
#[case::checkpoint(false, false, true)]
#[case::crc_complete(true, false, true)]
#[case::crc_partial(true, true, true)]
#[case::missing_checkpoint(false, false, false)]
fn explicit_root_policies_seed_only_selected_artifacts_and_never_original_events(
    #[case] crc: bool,
    #[case] partial: bool,
    #[case] present: bool,
) {
    // GIVEN: an unselected original has a distinct file; a selected root carries its own facts.
    let raw = [RawCommit::new(0, PM.to_owned() + &add("oracle-only", 7))];
    let input = facts::prepare(&raw, 0);
    let env = input.commits[0].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut body = json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"],
        "numProtocol":1,"numMetadata":1,"numFiles":1,"tableSizeBytes":3});
    if !partial {
        body["allFiles"] =
            json!([serde_json::from_str::<Value>(&add("root-only", 3)).unwrap()["add"]]);
    }
    let artifacts: Vec<_> = if !present {
        Vec::new()
    } else if crc {
        vec![artifact(
            "memory:///table/_delta_log/00000000000000000000.crc",
            "checksum",
            body.to_string(),
        )]
    } else {
        vec![artifact(
            concat!(
                "memory:///table/_delta_log/00000000000000000000.checkpoint.",
                "12345678-1234-1234-1234-123456789abc.json"
            ),
            "checkpoint",
            PM.to_owned() + &add("root-only", 3) + "{\"checkpointMetadata\":{\"version\":0}}\n",
        )]
    };
    let decoded: Vec<_> = artifacts
        .iter()
        .enumerate()
        .filter(|(_, a)| a.kind == "checkpoint")
        .map(|(index, artifact)| decode::decode(index, artifact))
        .collect();
    let recipe = crate::lint::visit::history::visit_log_history(
        super::Bounds::Versions(0..=0),
        super::Sources {
            originals: false,
            checkpoints: true,
            crcs: true,
            compactions: false,
        },
    )
    .with_local_state(|| 0usize)
    .on_add(|_, _, local, _| *local += 1)
    .on_checkpoint(|_, local, d| d.violation_here("root observation local", local.to_string()))
    .on_crc(|_, local, d| d.violation_here("root observation local", local.to_string()))
    .starting_from_checkpoint()
    .starting_from_crc()
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let mut histories = [super::Scheduler::new(checks, 0).unwrap()];
    let mut builder = crate::lint::report::Builder::new(0, &crate::lint::Config::default());

    // WHEN: the same fixed driver observes originals and then checks each selected artifact.
    let original = super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    )
    .unwrap();
    let candidates: Vec<_> = histories[0].candidate_states().collect();

    // THEN: only the explicit root creates a candidate; no root action becomes an original visit.
    assert_eq!(candidates.len(), usize::from(present));
    if present {
        let candidate = candidates[0];
        assert_eq!(candidate.version, Some(0));
        assert_eq!(
            candidate.metadata.field("id").string(),
            Some("history-root")
        );
        assert!(!candidate.files.contains_key(&FileKey {
            path: "oracle-only".into(),
            dv: None
        }));
        assert_eq!(candidate.files_closed, !partial);
        if !partial {
            assert_eq!(
                candidate.files[&FileKey {
                    path: "root-only".into(),
                    dv: None
                }]
                    .field("size")
                    .integer(),
                Some(3)
            );
        }
    }
    assert!(original.files.contains_key(&FileKey {
        path: "oracle-only".into(),
        dv: None
    }));
    let report = builder.finish();
    let observed: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "root observation local")
        .collect();
    assert_eq!(observed.len(), usize::from(present));
    assert!(observed.iter().all(|finding| finding.observed == "0"));
    if !present {
        assert!(
            report
                .findings()
                .iter()
                .any(|finding| finding.rule == "LOG.HISTORY"
                    && finding.kind == crate::lint::DiagnosticKind::Blocked
                    && finding.observed.contains("selected reconstruction root"))
        );
    }
}

struct UnprovedProvider;
impl crate::lint::visit::typed::Provider for UnprovedProvider {
    type Value<'a> = ();
    fn get(_: &crate::lint::visit::typed::Prepared<'_>) -> Result<(), String> {
        Ok(())
    }
}
struct MissingProvider;
impl crate::lint::visit::typed::Provider for MissingProvider {
    type Value<'a> = ();
    fn get(_: &crate::lint::visit::typed::Prepared<'_>) -> Result<(), String> {
        Err("the requested history analysis is unavailable".into())
    }
}

#[rstest]
#[case::proved(0, 1, 1)]
#[case::unproved(1, 0, 2)]
#[case::missing(2, 0, 2)]
fn grouped_rules_keep_providers_and_findings_independent_at_a_real_diamond(
    #[case] provider: u8,
    #[case] joins: usize,
    #[case] suffixes: usize,
) {
    // GIVEN: two requirements share bounds/source traversal, but declare their own provider.
    let raw = [
        RawCommit::new(0, PM.to_owned()),
        RawCommit::new(1, add("arrived", 2)),
        RawCommit::new(2, ""),
        RawCommit::new(3, add("bad", -1)),
    ];
    let input = facts::prepare(&raw, 3);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000001.00000000000000000002.compacted.json",
        "compaction",
        add("arrived", 2),
    )];
    let decoded = [decode::decode(0, &artifacts[0])];
    let unit = grouped_recipe((), "independent unit");
    let other: Box<dyn crate::lint::visit::history::Recipe> = match provider {
        0 => Box::new(grouped_recipe((), "dependent check")),
        1 => Box::new(grouped_recipe(UnprovedProvider, "dependent check")),
        _ => Box::new(grouped_recipe(MissingProvider, "dependent check")),
    };
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", &unit), ("LOG.BASELINE", other.as_ref())];
    let groups = super::groups(checks);
    assert_eq!(groups.len(), 1);
    let mut histories: Vec<_> = groups
        .iter()
        .map(|group| super::Scheduler::new(group, 3).unwrap())
        .collect();
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());

    // WHEN: the production driver traverses the originals and range once for both checks.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );

    // THEN: the unit rule shares execution independently; companion equality remains unproved.
    assert_eq!(histories[0].joins(), joins);
    assert_eq!(histories[0].peak(), 2);
    let report = builder.finish();
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.expected == "independent unit")
            .count(),
        1
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.expected == "dependent check")
            .count(),
        if provider == 2 { 0 } else { suffixes }
    );
    let unit = report
        .findings()
        .iter()
        .find(|finding| finding.expected == "independent unit")
        .unwrap();
    for source in &input.sources {
        assert!(
            unit.primary
                .iter()
                .chain(&unit.related)
                .any(|origin| origin.source == source.id)
        );
    }
    assert!(
        unit.related
            .iter()
            .any(|origin| origin.source.source == artifacts[0].source)
    );
    if provider == 2 {
        assert!(report.findings().iter().any(|f| f.rule == "LOG.BASELINE"
            && f.kind == crate::lint::DiagnosticKind::Blocked
            && f.observed.contains("requested history analysis")));
    }
}

fn grouped_recipe<P: crate::lint::visit::typed::Provider + 'static>(
    provider: P,
    label: &'static str,
) -> impl crate::lint::visit::history::Recipe {
    crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_state(provider)
    .with_local_state(|| ())
    .on_add(move |add, _, _, d| {
        if add.size() < 0 {
            d.violation_here(label, add.size().to_string());
        }
    })
    .on_remove(|_, _, _, _| {})
    .finish_history()
}

#[rstest]
fn rooted_restore_borrows_only_qualified_original_emission_associations(
    #[values(false, true)] crc: bool,
    #[values(false, true)] missing: bool,
) {
    // GIVEN: p's file is removed, metadata changes to q, and an explicit root precedes RESTORE.
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let metadata = |name: &str| {
        let mut metadata = pm[1]["metaData"].clone();
        metadata["schemaString"] = json!({"type":"struct","fields":[
            {"name":name,"type":"long","nullable":true,"metadata":{}}]})
        .to_string()
        .into();
        metadata
    };
    let old_metadata = metadata("p");
    let current_metadata = metadata("q");
    let mut file: Value = serde_json::from_str(&add("a", 1)).unwrap();
    file["add"]["stats"] = r#"{"numRecords":1,"minValues":{"p":3}}"#.into();
    let mut raw = Vec::new();
    if !missing {
        raw.push(RawCommit::new(
            0,
            format!("{}\n{}\n{file}\n", pm[0], json!({"metaData":old_metadata})),
        ));
    }
    raw.extend([
        RawCommit::new(1, remove("a")),
        RawCommit::new(2, format!("{}\n", json!({"metaData":current_metadata}))),
        RawCommit::new(
            3,
            format!(
                "{}\n{file}\n",
                json!({"commitInfo":{
            "operation":"RESTORE","operationParameters":{"version":"0"}}})
            ),
        ),
    ]);
    let input = facts::prepare(&raw, 3);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let mut root = if crc {
        artifact(
            "memory:///table/_delta_log/00000000000000000002.crc",
            "checksum",
            json!({"protocol":pm[0]["protocol"],"metadata":current_metadata,
                "numFiles":0,"tableSizeBytes":0,"numProtocol":1,"numMetadata":1,"allFiles":[]})
            .to_string(),
        )
    } else {
        artifact(
            concat!(
                "memory:///table/_delta_log/00000000000000000002.checkpoint.",
                "12345678-1234-1234-1234-123456789abc.json"
            ),
            "checkpoint",
            format!(
                "{}\n{}\n{{\"checkpointMetadata\":{{\"version\":2}}}}\n",
                pm[0],
                json!({"metaData":current_metadata})
            ),
        )
    };
    root.version = Some(2);
    let artifacts = [root];
    let decoded: Vec<_> = if crc {
        Vec::new()
    } else {
        vec![decode::decode(0, &artifacts[0])]
    };
    let recipe = crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_local_state(|| ())
    .on_commit(|_, _, _| {})
    .starting_from_checkpoint()
    .starting_from_crc()
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let mut histories = [super::Scheduler::new(checks, 3).unwrap()];
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());

    // WHEN: the original cursor supplies associations; each root consumes its own values.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );

    // THEN: known old p survives; absent history never borrows current q as a statistics schema.
    let candidate = histories[0].candidate_states().next().unwrap();
    let file = &candidate.files[&FileKey {
        path: "a".into(),
        dv: None,
    }];
    let schema = crate::lint::stats::emission_schema(file).and_then(|n| n.struct_type().cloned());
    let physical = crate::lint::stats::file_schema(file).and_then(|n| n.struct_type().cloned());
    assert_eq!(schema.is_some(), !missing);
    assert_eq!(physical.is_some(), !missing);
    if let Some(schema) = schema {
        assert!(schema.fields().any(|field| field.name() == "p"));
        assert!(!schema.fields().any(|field| field.name() == "q"));
        assert_eq!(
            crate::lint::stats::emission_metadata(file)
                .unwrap()
                .origins()[0]
                .source
                .version,
            0
        );
    }
    assert_eq!(
        candidate.metadata.field("schemaString").string(),
        current_metadata["schemaString"].as_str()
    );
    assert!(candidate.commit_info.field("operation").string() == Some("RESTORE"));
}

#[rstest]
#[case::source_excluded(false, true, false, 0)]
#[case::bounds_excluded(true, true, true, 0)]
#[case::observation_only(true, false, false, 1)]
fn root_source_bounds_and_start_policy_remain_independent(
    #[case] selected: bool,
    #[case] start: bool,
    #[case] outside: bool,
    #[case] observations: usize,
) {
    // GIVEN: a real checkpoint disagrees with an original and one policy prerequisite is absent.
    let raw = [RawCommit::new(0, PM), RawCommit::new(1, "")];
    let input = facts::prepare(&raw, 1);
    let env = input.commits[1].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let artifacts = [artifact(
        concat!(
            "memory:///table/_delta_log/00000000000000000000.checkpoint.",
            "12345678-1234-1234-1234-123456789abc.json"
        ),
        "checkpoint",
        PM.to_owned() + &add("unexplained", 1) + "{\"checkpointMetadata\":{\"version\":0}}\n",
    )];
    let decoded = [decode::decode(0, &artifacts[0])];
    let visitor = crate::lint::visit::history::visit_log_history(
        super::Bounds::Versions(if outside { 1..=1 } else { 0..=0 }),
        super::Sources {
            originals: false,
            checkpoints: selected,
            crcs: false,
            compactions: false,
        },
    )
    .with_local_state(|| ())
    .on_checkpoint(|_, _, d| d.violation_here("observed root scope", "observed"));
    let recipe = if start {
        visitor.starting_from_checkpoint()
    } else {
        visitor
    }
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let mut histories = [super::Scheduler::new(checks, 1).unwrap()];
    let mut builder = crate::lint::report::Builder::new(1, &crate::lint::Config::default());

    // WHEN: both independent artifact analysis and the selected recipe traverse the fixed driver.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );

    // THEN: observation and initialization are separate; independent corruption is still checked.
    assert_eq!(
        histories[0]
            .candidate_states()
            .filter(|state| state.version.is_some())
            .count(),
        0
    );
    let report = builder.finish();
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|f| f.expected == "observed root scope")
            .count(),
        observations
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|f| f.rule == "checkpoint.state.adds"
                && f.kind == crate::lint::DiagnosticKind::Violation)
    );
}

#[rstest]
#[case::available(false)]
#[case::unavailable(true)]
fn valid_explicit_bounds_assess_evidence_inside_the_requested_interval(#[case] missing: bool) {
    // GIVEN: the rule requests a valid interval independently of the audit endpoint.
    let mut raw = vec![RawCommit::new(0, PM), RawCommit::new(1, "")];
    if !missing {
        raw.push(RawCommit::new(2, ""));
    }
    raw.push(RawCommit::new(3, ""));
    let input = facts::prepare(&raw, 3);
    let env = input.commits.last().unwrap().environment();
    let graph = super::Graph::new(&env, &input.commits);
    let recipe = crate::lint::visit::history::visit_log_history(
        super::Bounds::Versions(1..=2),
        super::Sources::ORIGINALS,
    )
    .with_state(crate::lint::visit::history::OriginalHistory)
    .on_history(|state, d| state.require_originals(d))
    .finish_history();
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());

    // WHEN: the actual finished history recipe scopes its original-source proof.
    crate::lint::visit::typed::Finished::check(
        &recipe,
        &graph,
        &mut crate::lint::rules::RuleRun {
            builder: &mut builder,
            id: "LOG.HISTORY",
            closed: true,
        },
    );

    // THEN: absent evidence is a gap, while valid bounded evidence causes no execution error.
    let report = builder.finish();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|f| f.rule == "LOG.HISTORY")
        .collect();
    assert_eq!(findings.len(), usize::from(missing));
    assert!(
        findings
            .iter()
            .all(|f| f.kind == crate::lint::DiagnosticKind::Blocked)
    );
    assert_eq!(report.execution(), &crate::lint::Execution::Finished);
}

#[rstest]
#[case::covered(0, 3, false, false)]
#[case::outside(4, 5, false, true)]
#[case::missing_tail(1, 5, false, true)]
#[case::missing_interior(0, 3, true, true)]
fn review_incremental_requested_interval_cannot_complete_without_visits(
    #[case] first: u64,
    #[case] last: u64,
    #[case] hole: bool,
    #[case] blocked: bool,
) {
    // GIVEN: valid requested bounds can extend beyond the retained original interval.
    let raw: Vec<_> = (0..=3)
        .filter(|version| !hole || *version != 2)
        .map(|version| RawCommit::new(version, if version == 0 { PM } else { "" }))
        .collect();
    let input = facts::prepare(&raw, 3);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let check = crate::lint::visit::history::visit_log_history(
        super::Bounds::Versions(first..=last),
        super::Sources::ORIGINALS,
    )
    .with_local_state(|| ())
    .on_commit(|_, _, _| {})
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &check)];
    let mut histories = [super::Scheduler::new(checks, 3).unwrap()];
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());

    // WHEN: the actual artifact driver reaches the available endpoint and finalizes the recipe.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &[],
        &[],
        None,
        &mut histories,
        &mut builder,
    );
    let report = builder.finish();

    // THEN: missing requested input is an incomplete obligation, not successful execution or error.
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "LOG.HISTORY" && finding.kind == crate::lint::DiagnosticKind::Blocked
        })
        .collect();
    assert_eq!(!gaps.is_empty(), blocked, "{}", report.to_text());
    let coverage = report
        .coverage()
        .iter()
        .find(|entry| entry.rule == "LOG.HISTORY" && entry.subject == crate::lint::Subject::Commit)
        .unwrap();
    assert_eq!(
        coverage.disposition == crate::lint::Disposition::Blocked,
        blocked
    );
    assert_eq!(coverage.enumeration_closed, !blocked);
    assert_eq!(report.execution(), &crate::lint::Execution::Finished);
}

#[rstest]
#[case::ready_unproved(false)]
#[case::missing(true)]
fn review_repeated_source_forks_isolate_the_independent_rule(#[case] missing: bool) {
    // GIVEN: six actual source alternatives accompany one independently shareable recipe.
    let mut raw = vec![RawCommit::new(0, PM)];
    for version in 1..=6 {
        for occurrence in 0..2 {
            let mut commit = RawCommit::new(version, add(&format!("file-{version}"), 1));
            commit.source = format!("memory:///review-{occurrence}/{version:020}.json");
            raw.push(commit);
        }
    }
    raw.push(RawCommit::new(7, add("bad", -1)));
    let input = facts::prepare(&raw, 7);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let unit = grouped_recipe((), "independent unit");
    let other: Box<dyn crate::lint::visit::history::Recipe> = if missing {
        Box::new(grouped_recipe(MissingProvider, "dependent check"))
    } else {
        Box::new(grouped_recipe(UnprovedProvider, "dependent check"))
    };
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", &unit), ("LOG.BASELINE", other.as_ref())];
    let mut histories = [super::Scheduler::new(checks, 7).unwrap()];
    let mut builder = crate::lint::report::Builder::new(7, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());

    // WHEN: a single shared driver traverses every actual cohort and the unique negative suffix.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &[],
        &[],
        None,
        &mut histories,
        &mut builder,
    );
    let report = builder.finish();

    // THEN: the independent execution joins; unproved compositions remain explicit bounded gaps.
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|finding| { finding.expected == "independent unit" })
            .count(),
        1,
        "{}",
        report.to_text()
    );
    assert!(histories[0].peak() <= 8, "frontier {}", histories[0].peak());
    assert!(
        report.findings().iter().any(|finding| {
            finding.rule == "LOG.BASELINE"
                && finding.kind == crate::lint::DiagnosticKind::Blocked
                && finding.observed.contains("composition")
        }),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| { finding.expected == "dependent check" })
    );
    let unresolved = report
        .findings()
        .iter()
        .find(|finding| finding.rule == "LOG.BASELINE" && finding.observed.contains("composition"))
        .unwrap();
    for commit in raw
        .iter()
        .filter(|commit| (1..=6).contains(&commit.version))
    {
        assert!(
            unresolved
                .primary
                .iter()
                .chain(&unresolved.related)
                .any(|origin| { origin.source.source == commit.source })
        );
    }
}

#[rstest]
#[case::clean(false)]
#[case::one_finding(true)]
fn review_provenance_expands_only_when_reporting_needs_it(#[case] emit: bool) {
    // GIVEN: distinct original parents form a linear history with one optional final violation.
    let mut raw: Vec<_> = (0..=15)
        .map(|version| RawCommit::new(version, if version == 0 { PM } else { "" }))
        .collect();
    raw.push(RawCommit::new(16, add("last", if emit { -1 } else { 1 })));
    let input = facts::prepare(&raw, 16);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let check = grouped_recipe((), "lazy witness violation");
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &check)];
    let mut histories = [super::Scheduler::new(checks, 16).unwrap()];
    let mut builder = crate::lint::report::Builder::new(16, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());
    crate::lint::report::take_provenance_work();

    // WHEN: callbacks run through the existing driver, with no timing or mocked traversal.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &[],
        &[],
        None,
        &mut histories,
        &mut builder,
    );
    let work = crate::lint::report::take_provenance_work();
    let report = builder.finish();

    // THEN: clean callbacks expand zero witnesses; one final finding expands the prefix once.
    assert_eq!(work, if emit { 18 } else { 0 });
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "lazy witness violation")
        .collect();
    assert_eq!(findings.len(), usize::from(emit));
    if emit {
        for commit in &raw {
            assert!(
                findings[0]
                    .primary
                    .iter()
                    .chain(&findings[0].related)
                    .any(|origin| { origin.source.version == commit.version })
            );
        }
    }
}

#[rstest]
#[case::ready_unproved(false, false, false)]
#[case::missing(true, false, false)]
#[case::mixed_pending(false, true, false)]
#[case::current_ci_ready(false, true, true)]
fn review_repeated_compaction_diamonds_bound_unproved_compositions(
    #[case] missing: bool,
    #[case] mixed: bool,
    #[case] ci: bool,
) {
    // GIVEN: six disjoint actual minor-compaction ranges agree with their original commit pairs.
    let mut raw = vec![RawCommit::new(0, PM)];
    let mut artifacts = Vec::new();
    for slot in 0..6 {
        let start = slot * 2 + 1;
        let end = start + 1;
        let body = add(&format!("range-{slot}"), 1);
        raw.push(RawCommit::new(start, body.clone()));
        let summary = if mixed && end == 2 {
            "{\"commitInfo\":{\"dataChange\":false}}\n"
        } else {
            ""
        };
        raw.push(RawCommit::new(end, summary));
        if mixed && end == 2 {
            let mut alternative = RawCommit::new(end, summary);
            alternative.source = "memory:///mixed/cohort-b.json".into();
            raw.push(alternative);
        }
        artifacts.push(artifact(
            &format!("memory:///table/_delta_log/{start:020}.{end:020}.compacted.json"),
            "compaction",
            body,
        ));
    }
    raw.push(RawCommit::new(13, add("negative", -1)));
    let input = facts::prepare(&raw, 13);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let decoded: Vec<_> = artifacts
        .iter()
        .enumerate()
        .map(|(index, artifact)| decode::decode(index, artifact))
        .collect();
    let unit = grouped_recipe((), "independent range unit");
    let other: Box<dyn crate::lint::visit::history::Recipe> = if ci {
        Box::new(grouped_recipe(
            crate::lint::visit::typed::commit_info(),
            "dependent range check",
        ))
    } else if missing {
        Box::new(grouped_recipe(MissingProvider, "dependent range check"))
    } else {
        Box::new(grouped_recipe(UnprovedProvider, "dependent range check"))
    };
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", &unit), ("LOG.BASELINE", other.as_ref())];
    let mut histories = [super::Scheduler::new(checks, 13).unwrap()];
    let mut builder = crate::lint::report::Builder::new(13, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());
    for decoded in &decoded {
        builder.sources.extend(decoded.sources.iter().cloned());
    }

    // WHEN: one driver follows all six real original/range choices and the unique suffix.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );
    let peak = histories[0].peak();
    let report = builder.finish();
    let independent = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "independent range unit")
        .count();
    let dependent = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "dependent range check")
        .count();
    println!(
        "actual range fork counters: peak={peak}, independent={independent}, dependent={dependent}"
    );

    // THEN: sharing the unit must not leave its unproved companion enumerating path products.
    assert_eq!(independent, 1);
    assert!(
        peak <= 8,
        "actual peak={peak}; dependent suffix callbacks={dependent}"
    );
    assert_eq!(dependent, usize::from(ci));
    if ci {
        assert!(!report.findings().iter().any(|finding| {
            finding.rule == "LOG.BASELINE" && finding.observed.contains("composition")
        }));
        return;
    }
    let gap = report
        .findings()
        .iter()
        .find(|finding| finding.rule == "LOG.BASELINE" && finding.observed.contains("composition"))
        .expect("unvisited range compositions require an explicit gap");
    for artifact in &artifacts {
        assert!(
            gap.primary
                .iter()
                .chain(&gap.related)
                .any(|origin| origin.source.source == artifact.source)
        );
    }
}

#[rstest]
#[case::partial_crc_sources(true, false, false, false)]
#[case::missing_prefix_ranges(false, true, false, false)]
#[case::partial_crc_mixed(true, true, true, false)]
#[case::known_unequal(false, false, false, true)]
fn review_unknown_table_state_bounds_uncertain_choices_without_merging_known_unequal(
    #[case] partial_crc: bool,
    #[case] ranges: bool,
    #[case] mixed: bool,
    #[case] known: bool,
) {
    // GIVEN: partial roots or a missing prefix leave table comparison unknown at actual forks.
    let mut raw = if known {
        vec![RawCommit::new(0, PM)]
    } else {
        Vec::new()
    };
    let mut artifacts = Vec::new();
    let selected = if ranges {
        for slot in 0..6 {
            let start = slot * 2 + 1;
            let end = start + 1;
            let body = if slot == 0 {
                PM.to_owned()
            } else {
                String::new()
            } + &add(&format!("uncertain-{slot}"), 1);
            raw.push(RawCommit::new(start, body.clone()));
            raw.push(RawCommit::new(end, ""));
            if mixed && end == 2 {
                let mut alternative = RawCommit::new(end, "");
                alternative.source = "memory:///uncertain/mixed-b.json".into();
                raw.push(alternative);
            }
            artifacts.push(artifact(
                &format!("memory:///table/_delta_log/{start:020}.{end:020}.compacted.json"),
                "compaction",
                body,
            ));
        }
        13
    } else {
        let versions = if known { 2 } else { 6 };
        for version in 1..=versions {
            for occurrence in 0..2 {
                let body = if version == 1 && !known {
                    PM.to_owned()
                } else {
                    String::new()
                } + &add(
                    &format!("uncertain-{version}"),
                    if known { occurrence + 1 } else { 1 },
                );
                let mut commit = RawCommit::new(version, body);
                commit.source = format!("memory:///uncertain/{occurrence}/{version:020}.json");
                raw.push(commit);
            }
        }
        versions + 1
    };
    raw.push(RawCommit::new(selected, add("independent-negative", -7)));
    if partial_crc {
        let pm: Vec<Value> = PM
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        artifacts.push(artifact(
            "memory:///table/_delta_log/00000000000000000000.crc",
            "checksum",
            json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"],
                "numProtocol":1,"numMetadata":1,"numFiles":0,"tableSizeBytes":0})
            .to_string(),
        ));
    }
    let input = facts::prepare(&raw, selected);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let decoded: Vec<_> = artifacts
        .iter()
        .enumerate()
        .filter(|(_, a)| a.kind != "checksum")
        .map(|(index, artifact)| decode::decode(index, artifact))
        .collect();
    let unit = uncertain_table_recipe((), "uncertain table unit", partial_crc);
    let other = uncertain_table_recipe(UnprovedProvider, "uncertain table dependent", partial_crc);
    let checks: Vec<(&str, &dyn crate::lint::visit::history::Recipe)> = if known {
        vec![("LOG.HISTORY", &unit)]
    } else {
        vec![("LOG.HISTORY", &unit), ("LOG.BASELINE", &other)]
    };
    let mut histories = [super::Scheduler::new(&checks, selected).unwrap()];
    let config = crate::lint::Config {
        content: true,
        ..Default::default()
    };
    let mut builder = crate::lint::report::Builder::new(selected, &config);
    builder.sources.extend(input.sources.iter().cloned());
    for decoded in &decoded {
        builder.sources.extend(decoded.sources.iter().cloned());
    }
    for artifact in artifacts
        .iter()
        .filter(|artifact| artifact.kind == "checksum")
    {
        for first_line in [0, 1] {
            let mut id = artifact.origin().source;
            id.first_line = first_line;
            builder.sources.push(crate::lint::Source {
                id,
                bytes: artifact.bytes.as_ref().unwrap().to_vec(),
            });
        }
    }

    // WHEN: the actual driver traverses source/range choices and an independent negative Add.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );
    let peak = histories[0].peak();
    let report = builder.finish();
    println!("unknown table actual counters: peak={peak}, known={known}");

    // THEN: unknown comparison is bounded incomplete coverage; qualified inequality stays runnable.
    assert_eq!(report.execution(), &crate::lint::Execution::Finished);
    assert!(peak <= 8, "actual peak={peak}");
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == "LOG.HISTORY" && finding.observed.contains("composition"))
        .collect();
    assert_eq!(gaps.is_empty(), known, "{}", report.to_text());
    let units = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "uncertain table unit")
        .count();
    assert_eq!(units, if known { 4 } else { 0 });
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "content.action.ranges"
            && finding.kind == crate::lint::DiagnosticKind::Violation
    }));
    if let Some(gap) = gaps.first() {
        for artifact in &artifacts {
            assert!(
                gap.primary
                    .iter()
                    .chain(&gap.related)
                    .any(|origin| origin.source.source == artifact.source)
            );
        }
        for source in &input.sources {
            assert!(
                gap.primary
                    .iter()
                    .chain(&gap.related)
                    .any(|origin| origin.source == source.id)
            );
        }
        assert!(gap.primary.iter().chain(&gap.related).all(|origin| {
            report
                .sources()
                .iter()
                .any(|source| source.id == origin.source)
        }));
    }
}

fn uncertain_table_recipe<P: crate::lint::visit::typed::Provider + 'static>(
    provider: P,
    label: &'static str,
    partial_crc: bool,
) -> impl crate::lint::visit::history::Recipe {
    let mut visitor = crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_state(provider)
    .with_local_state(|| ())
    .on_add(move |add, _, _, d| {
        if add.size() < 0 {
            d.violation_here(label, add.size().to_string());
        }
    });
    if partial_crc {
        visitor = visitor.starting_from_crc();
    }
    visitor.finish_history()
}

#[rstest]
#[case::checkpoint(false)]
#[case::crc(true)]
fn integration_69_barrier_forks_and_associates_only_same_version_originals(#[case] crc: bool) {
    // GIVEN: an actual unsupported original path precedes an independent later alias.
    let first = add("first%20alias", 1);
    let raw = [
        RawCommit::new(0, format!("{PM}{first}")),
        RawCommit::new(1, add("second%20alias", 2)),
    ];
    let input = facts::prepare(&raw, 1);
    let environment = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&environment, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let mut original = replay::State::default();
    original.advance(&originals[0]);
    let witnesses = original.unresolved_add_paths().to_vec();
    assert!(!witnesses.is_empty());
    assert!(witnesses.iter().all(|origin| origin.source.version == 0));

    // WHEN: one branch advances and a materialized root borrows original history by version.
    let mut fork = original.clone();
    assert!(fork.shares_original_history(&original));
    fork.advance(&originals[1]);
    let root = checkpoint(&first, "", true);
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let file: Value = serde_json::from_str(&first).unwrap();
    let artifacts = [artifact(
        "memory:///table/_delta_log/00000000000000000000.crc",
        "checksum",
        json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"],
            "numProtocol":1,"numMetadata":1,"numFiles":1,"tableSizeBytes":1,
            "allFiles":[file["add"]]})
        .to_string(),
    )];
    let claims = claims::Prepared::new(&artifacts);
    let associated = if crc {
        replay::State::from_crc(&claims.crcs[0].1, Some(&original))
    } else {
        replay::State::from_checkpoint(&root, Some(&original))
    };
    let wrong_version = if crc {
        replay::State::from_crc(&claims.crcs[0].1, Some(&fork))
    } else {
        replay::State::from_checkpoint(&root, Some(&fork))
    };

    // THEN: fork writes are isolated and only matching originals lend the negative-proof barrier.
    assert_eq!(original.unresolved_add_paths(), witnesses);
    assert!(fork.unresolved_add_paths().len() > witnesses.len());
    assert!(!fork.shares_original_history(&original));
    assert_eq!(associated.unresolved_add_paths(), witnesses);
    assert!(associated.shares_original_history(&original));
    assert!(wrong_version.unresolved_add_paths().is_empty());
    assert!(matches!(
        wrong_version.last_add("unseen"),
        Fact::Unavailable { .. }
    ));
}

#[rstest]
#[case::original_gap(0)]
#[case::reversed_range(1)]
#[case::nonadjacent_range(2)]
#[case::unknown_range_path(3)]
#[case::unknown_original_path(4)]
fn integration_69_barrier_resets_with_each_emission_index_invalidation(#[case] reset: u8) {
    // GIVEN: the original index and barrier both contain a qualified unsupported path witness.
    let raw = [
        RawCommit::new(0, format!("{PM}{}", add("old%20alias", 1))),
        RawCommit::new(1, "{\"add\":{\"size\":1,\"dataChange\":false}}\n"),
        RawCommit::new(2, add("new", 1)),
    ];
    let input = facts::prepare(&raw, 2);
    let environment = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&environment, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let mut state = replay::State::default();
    state.advance(&originals[0]);
    assert!(!state.unresolved_add_paths().is_empty());
    assert!(matches!(state.last_add("old%20alias"), Fact::Usable { .. }));

    // WHEN: each actual original/range invalidation discards the previous emission index.
    if reset == 0 || reset == 4 {
        state.advance(&originals[if reset == 0 { 2 } else { 1 }]);
    } else {
        let (start, end) = match reset {
            1 => (2, 1),
            2 => (2, 3),
            _ => (1, 2),
        };
        let body = if reset == 3 {
            "{\"remove\":{\"dataChange\":false}}\n".into()
        } else {
            add("new", 1)
        };
        let artifacts = [artifact(
            &format!("memory:///table/_delta_log/{start:020}.{end:020}.compacted.json"),
            "compaction",
            body,
        )];
        let decoded = [decode::decode(0, &artifacts[0])];
        let ranges = compaction::prepare(&artifacts, &decoded);
        assert_eq!(ranges.len(), 1);
        assert!(ranges[0].complete);
        state.apply_compaction(&ranges[0], None);
    }

    // THEN: neither stale aliases nor an empty barrier certify absence after the missing history.
    assert!(state.unresolved_add_paths().is_empty());
    assert!(matches!(
        state.last_add("old%20alias"),
        Fact::Unavailable { .. }
    ));
}

#[test]
fn integration_69_successor_equality_retains_removed_alias_history() {
    // GIVEN: equal ending file/tombstone state has different actual original alias histories.
    let alias = add("old%20alias", 1);
    let left_raw = [
        RawCommit::new(0, format!("{PM}{alias}")),
        RawCommit::new(1, remove("old%20alias")),
        RawCommit::new(2, add("same", 2)),
    ];
    let right_raw = [
        RawCommit::new(0, PM),
        RawCommit::new(1, remove("old%20alias")),
        RawCommit::new(2, add("same", 2)),
    ];
    let left_input = facts::prepare(&left_raw, 2);
    let right_input = facts::prepare(&right_raw, 2);
    let left_env = left_input.commits.last().unwrap().environment();
    let right_env = right_input.commits.last().unwrap().environment();
    let left_prepared = metadata::prepare_actions(&left_env, &left_input.commits);
    let right_prepared = metadata::prepare_actions(&right_env, &right_input.commits);
    let left_commits = actions::originals(&left_input.commits, &left_prepared.nodes);
    let right_commits = actions::originals(&right_input.commits, &right_prepared.nodes);
    let mut left = replay::State::default();
    let mut right = replay::State::default();
    for commit in &left_commits {
        left.advance(commit);
    }
    for commit in &right_commits {
        right.advance(commit);
    }
    let cache = crate::lint::visit::canonical::Cache::new(
        left_commits
            .iter()
            .chain(&right_commits)
            .flat_map(|commit| &commit.actions),
    );

    // WHEN: qualified successor contents are compared at the same traversal position.
    assert!(super::equivalence::same_successor(
        &left,
        &left,
        &cache,
        &left_input.commits
    ));
    assert!(super::equivalence::same_successor(
        &right,
        &right,
        &cache,
        &right_input.commits
    ));

    // THEN: a differing negative-proof dependency prevents a join despite equal live identities.
    assert!(left.files.keys().eq(right.files.keys()));
    assert!(left.removes.keys().eq(right.removes.keys()));
    assert!(!left.unresolved_add_paths().is_empty());
    assert!(right.unresolved_add_paths().is_empty());
    assert!(!super::equivalence::same_successor(
        &left,
        &right,
        &cache,
        &left_input.commits
    ));
}

#[rstest]
#[case::encoded_unit(false, false, false)]
#[case::encoded_current_ci(true, false, false)]
#[case::common_barrier(false, true, false)]
#[case::known_unequal(false, false, true)]
fn integration_alias_join_uncertainty_bounds_source_forks_without_hiding_known_inequality(
    #[case] ci: bool,
    #[case] common: bool,
    #[case] unequal: bool,
) {
    // GIVEN: actual source cohorts have either unproved alias joins or qualified
    // equal/unequal state.
    let mut raw = vec![RawCommit::new(
        0,
        if common {
            format!("{PM}{}", add("common%20barrier", 0))
        } else {
            PM.into()
        },
    )];
    let versions = if unequal { 2 } else { 6 };
    for version in 1..=versions {
        for occurrence in 0..2 {
            let path = if common {
                format!("file-{version}")
            } else {
                format!("file%2D{version}")
            };
            let size = if unequal { occurrence + 1 } else { 1 };
            let mut commit = RawCommit::new(
                version,
                add(&path, size) + "{\"commitInfo\":{\"dataChange\":false}}\n",
            );
            commit.source = format!("memory:///alias-cohort-{occurrence}/{version:020}.json");
            raw.push(commit);
        }
    }
    let selected = versions + 1;
    raw.push(RawCommit::new(selected, add("independent-negative", -1)));
    let input = facts::prepare(&raw, selected);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let recipe: Box<dyn crate::lint::visit::history::Recipe> = if ci {
        Box::new(sequence_recipe(crate::lint::visit::typed::commit_info()))
    } else {
        Box::new(sequence_recipe(()))
    };
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", recipe.as_ref())];
    let mut histories = [super::Scheduler::new(checks, selected).unwrap()];
    let config = crate::lint::Config {
        content: true,
        ..Default::default()
    };
    let mut builder = crate::lint::report::Builder::new(selected, &config);
    builder.sources.extend(input.sources.iter().cloned());

    // WHEN: the existing driver reaches every actual choice and independent selected Add.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &[],
        &[],
        None,
        &mut histories,
        &mut builder,
    );
    let peak = histories[0].peak();
    let report = builder.finish();
    let uncertain = !common && !unequal;
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == "LOG.HISTORY" && finding.observed.contains("composition"))
        .collect();
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "one effect per actual source path")
        .collect();
    println!(
        "alias forks: peak={peak}, gaps={}, findings={}",
        gaps.len(),
        findings.len()
    );

    // THEN: unproved joins become bounded gaps; common barriers and known inequality stay runnable.
    assert!(peak <= 8, "actual peak={peak}; {}", report.to_text());
    assert_eq!(!gaps.is_empty(), uncertain, "{}", report.to_text());
    assert_eq!(
        findings.len(),
        if uncertain {
            0
        } else if unequal {
            4
        } else {
            1
        }
    );
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "content.action.ranges"
            && finding.kind == crate::lint::DiagnosticKind::Violation
    }));
    if uncertain {
        for source in raw
            .iter()
            .filter(|commit| (1..=versions).contains(&commit.version))
        {
            assert!(gaps.iter().any(|gap| {
                gap.primary
                    .iter()
                    .chain(&gap.related)
                    .any(|origin| origin.source.source == source.source)
            }));
        }
    }
}

#[test]
fn integration_fresh_checkpoint_root_keeps_its_first_choice_beside_an_incomplete_peer() {
    // GIVEN: a missing prefix leaves an old branch incomplete before a fresh checkpoint root.
    let mut raw = vec![
        RawCommit::new(1, format!("{PM}{}", add("prefix", 3))),
        RawCommit::new(2, ""),
    ];
    for occurrence in 0..2 {
        let mut commit = RawCommit::new(3, add("negative", -1));
        commit.source = format!("memory:///fresh-root-{occurrence}/00000000000000000003.json");
        raw.push(commit);
    }
    let input = facts::prepare(&raw, 3);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let mut artifacts = [artifact(
        concat!(
            "memory:///table/_delta_log/00000000000000000002.checkpoint.",
            "12345678-1234-1234-1234-123456789abc.json"
        ),
        "checkpoint",
        format!(
            "{PM}{}{{\"checkpointMetadata\":{{\"version\":2}}}}\n",
            add("prefix", 3)
        ),
    )];
    artifacts[0].version = Some(2);
    let decoded = [decode::decode(0, &artifacts[0])];
    let recipe = crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_local_state(|| 0i64)
    .on_add(|add, _, local, d| {
        if add.size() < 0 {
            d.violation_here("fresh root first choice", local.to_string());
        } else {
            *local += add.size();
        }
    })
    .starting_from_checkpoint()
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &recipe)];
    let mut histories = [super::Scheduler::new(checks, 3).unwrap()];
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());
    builder.sources.extend(input.sources.iter().cloned());
    builder.sources.extend(decoded[0].sources.iter().cloned());

    // WHEN: the actual driver creates the root and reaches its first two-source choice.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    );
    let report = builder.finish();
    let fresh: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.expected == "fresh root first choice" && finding.observed == "0")
        .collect();

    // THEN: the qualified fresh root checks both choices with its independent new local state.
    assert_eq!(fresh.len(), 2, "{}", report.to_text());
    for finding in fresh {
        assert!(
            finding
                .primary
                .iter()
                .chain(&finding.related)
                .any(|origin| origin.source.source == artifacts[0].source)
        );
    }
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "LOG.HISTORY"
                && finding.kind == crate::lint::DiagnosticKind::Blocked)
    );
}

#[rstest]
#[case::complete_prefix(false, false)]
#[case::missing_lookback_original(true, false)]
#[case::missing_selected(false, true)]
fn selected_assertions_bootstrap_shared_state_without_prefix_hooks_or_observations(
    #[case] hole: bool,
    #[case] missing_selected: bool,
) {
    // GIVEN: three bootstrap versions, prefix artifacts, and exactly one selected original.
    let raw: Vec<_> = (0..=3)
        .filter(|v| (!hole || *v != 1) && (!missing_selected || *v != 3))
        .map(|v| RawCommit::new(v, if v == 0 { PM } else { "" }))
        .collect();
    let input = facts::prepare(&raw, 3);
    let env = input.commits.last().unwrap().environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let observations = std::sync::atomic::AtomicUsize::new(0);
    let check = crate::lint::visit::history::visit_log_history(
        super::Bounds::Selected,
        super::Sources::ALL,
    )
    .with_local_state(|| 0usize)
    .bootstrap_from(0)
    .on_commit(|_, local, d| {
        assert_eq!(
            *local, 0,
            "a bootstrap original mutated the assertion local"
        );
        *local += 1;
        calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        d.evaluated_here();
    })
    .on_checkpoint(|_, _, _| {
        observations.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    })
    .on_crc(|_, _, _| {
        observations.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    })
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &check)];
    let mut histories = [super::Scheduler::new(checks, 3).unwrap()];
    let artifacts = [
        artifact(
            "memory:///table/_delta_log/\
                00000000000000000000.checkpoint.12345678-1234-1234-1234-123456789abc.json",
            "checkpoint",
            format!("{{\"checkpointMetadata\":{{\"version\":0}}}}\n{PM}"),
        ),
        artifact(
            "memory:///table/_delta_log/00000000000000000000.crc",
            "crc",
            "{\"numFiles\":0}".into(),
        ),
    ];
    let decoded = [decode::decode(0, &artifacts[0])];
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());
    // WHEN: the existing driver traverses the declared lookback and reaches the selected scope.
    super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        None,
        &mut histories,
        &mut builder,
    );
    let report = builder.finish();
    // THEN: only the selected hook ran, with fresh local state; artifact observation stayed scoped.
    assert_eq!(
        calls.load(std::sync::atomic::Ordering::Relaxed),
        usize::from(!missing_selected)
    );
    assert_eq!(observations.load(std::sync::atomic::Ordering::Relaxed), 0);
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "LOG.HISTORY")
        .collect();
    assert_eq!(!gaps.is_empty(), missing_selected);
    if missing_selected {
        assert!(gaps.iter().any(|d| d.observed.contains("version 3")));
    }
}

#[test]
fn bootstrap_after_assertion_start_is_an_operational_definition_error() {
    // GIVEN: the authored bootstrap starts after its selected assertion version.
    let check = crate::lint::visit::history::visit_log_history(
        super::Bounds::Selected,
        super::Sources::ORIGINALS,
    )
    .with_local_state(|| ())
    .bootstrap_from(4)
    .on_commit(|_, _, _| {})
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] = &[("LOG.HISTORY", &check)];
    // WHEN: the production scheduler validates the declaration through its existing error channel.
    let reason = super::Scheduler::new(checks, 3).err().unwrap();
    assert!(reason.contains("bootstrap starts after"));
    let mut builder = crate::lint::report::Builder::new(3, &crate::lint::Config::default());
    super::failed(checks, &reason, &mut builder);
    let report = builder.finish();
    // THEN: invalid authored scope fails inspection instead of clamping or blaming table evidence.
    assert_eq!(report.exit_code(), 2);
    assert!(matches!(
        report.execution(),
        crate::lint::Execution::Failed(_)
    ));
}

#[test]
fn history_grouping_includes_the_declared_read_only_bootstrap() {
    // GIVEN: equal assertion bounds and source kinds with different requested lookback prefixes.
    let first = crate::lint::visit::history::visit_log_history(
        super::Bounds::Selected,
        super::Sources::ORIGINALS,
    )
    .with_local_state(|| ())
    .bootstrap_from(0)
    .on_commit(|_, _, _| {})
    .finish_history();
    let second = crate::lint::visit::history::visit_log_history(
        super::Bounds::Selected,
        super::Sources::ORIGINALS,
    )
    .with_local_state(|| ())
    .bootstrap_from(1)
    .on_commit(|_, _, _| {})
    .finish_history();
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", &first), ("metadata.transition", &second)];
    // WHEN/THEN: shared execution never conflates distinct analysis input declarations.
    assert_eq!(super::groups(checks).len(), 2);
}

#[rstest]
fn tuple_history_dependency_activates_roots_only_for_requested_analyses(
    #[values(false, true)] crc: bool,
    #[values(false, true)] reverse: bool,
    #[values(false, true)] requested: bool,
) {
    // GIVEN: a fresh root can lend current P&M but cannot establish original event history.
    let raw = [
        RawCommit::new(0, PM),
        RawCommit::new(1, "{\"commitInfo\":{}}"),
    ];
    let input = facts::prepare(&raw, 1);
    let env = input.commits[1].environment();
    let prepared = metadata::prepare_actions(&env, &input.commits);
    let originals = actions::originals(&input.commits, &prepared.nodes);
    let pm: Vec<Value> = PM
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let artifacts = if crc {
        vec![artifact(
            "memory:///table/_delta_log/00000000000000000000.crc",
            "checksum",
            json!({"protocol":pm[0]["protocol"],"metadata":pm[1]["metaData"]}).to_string(),
        )]
    } else {
        vec![artifact(
            concat!(
                "memory:///table/_delta_log/00000000000000000000.checkpoint.",
                "12345678-1234-1234-1234-123456789abc.json"
            ),
            "checkpoint",
            PM.to_owned() + "{\"checkpointMetadata\":{\"version\":0}}\n",
        )]
    };
    let decoded: Vec<_> = artifacts
        .iter()
        .enumerate()
        .filter(|(_, a)| a.kind == "checkpoint")
        .map(|(i, a)| decode::decode(i, a))
        .collect();
    let recipe: Box<dyn crate::lint::visit::history::Recipe> = if !requested {
        Box::new(history_root_dependency_recipe(((), ())))
    } else if reverse {
        Box::new(history_root_dependency_recipe((
            (),
            metadata::historical::HistoricalMetadata,
        )))
    } else {
        Box::new(history_root_dependency_recipe((
            metadata::historical::HistoricalMetadata,
            (),
        )))
    };
    let checks: &[(&str, &dyn crate::lint::visit::history::Recipe)] =
        &[("LOG.HISTORY", recipe.as_ref())];
    let mut histories = [super::Scheduler::new(checks, 1).unwrap()];
    let mut builder = crate::lint::report::Builder::new(1, &crate::lint::Config::default());
    // WHEN: the production driver activates dependencies through erased recipes and provider
    // tuples.
    let original = super::super::inspect_with_history(
        &originals,
        &input.commits,
        &artifacts,
        &decoded,
        Some(true),
        &mut histories,
        &mut builder,
    )
    .unwrap();
    // THEN: both tuple orders activate each actual root; an unrequested root stays dormant.
    assert_eq!(recipe.metadata_history_requested(), requested);
    assert_eq!(original.metadata_history.is_some(), requested);
    let candidates: Vec<_> = histories[0].candidate_states().collect();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].metadata_history.is_some(), requested);
    assert_eq!(candidates[0].version, Some(1));
    assert!(
        !builder
            .finish()
            .findings()
            .iter()
            .any(|d| d.rule == "LOG.HISTORY")
    );
}

fn history_root_dependency_recipe<P: crate::lint::visit::typed::Provider + 'static>(
    provider: P,
) -> impl crate::lint::visit::history::Recipe {
    crate::lint::visit::history::visit_log_history(
        super::Bounds::SelectedFrom(0),
        super::Sources::ALL,
    )
    .with_state(provider)
    .with_local_state(|| ())
    .on_commit(|_, _, d| d.evaluated_here())
    .starting_from_checkpoint()
    .starting_from_crc()
    .finish_history()
}

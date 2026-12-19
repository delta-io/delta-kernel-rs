use itertools::Itertools as _;
use rstest::rstest;
use test_utils::{add_commit, assert_result_error_with_message};
use url::Url;

use super::*;
use crate::actions::{Add, Metadata, Protocol, Remove};
use crate::commit_range::CommitOrdering;
use crate::commit_range::tests::{
    VALID_METADATA_LINE, VALID_PROTOCOL_LINE, engine_with_commits, range_over, stored_as,
};
use crate::engine::sync::SyncEngine;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::memory::InMemory;
use crate::object_store::path::Path;
use crate::plans::PlanExecutorExt as _;
use crate::table_changes::test_utils::{
    row_tracking_add, row_tracking_properties, row_tracking_protocol, row_tracking_setup_actions,
    test_deletion_vector,
};
use crate::table_changes::{
    TableChanges, TableChangesFileAction, TableChangesListingMode, TableChangesScanFile,
};
use crate::table_properties::COLUMN_MAPPING_MODE;
use crate::unit_test_utils::{Action, serialize_actions};
use crate::{Engine, Error, LogPath};

/// An in-memory table whose commits, from version 0, are `commits`.
async fn table_with(commits: &[String]) -> (Arc<dyn Engine>, &'static str) {
    let commits = Vec::from_iter(
        commits
            .iter()
            .enumerate()
            .map(|(version, commit)| (version as u64, commit.as_str())),
    );
    engine_with_commits(&commits).await
}

/// The rows of the file changes plan of `range` over `versions`, sorted by version and path, or
/// `None` if there is no plan.
fn file_changes(
    range: &CommitRange,
    engine: &dyn Engine,
    versions: &[Version],
) -> Option<Vec<FileChange>> {
    let plan = range.file_changes_plan(versions).unwrap()?;
    let rows: Vec<FileChange> = engine
        .require_plan_executor()
        .unwrap()
        .execute_plan_into(plan)
        .unwrap();
    Some(sorted(rows))
}

fn sorted(rows: impl IntoIterator<Item = FileChange>) -> Vec<FileChange> {
    rows.into_iter()
        .sorted_by(|a, b| (a.version, &a.path).cmp(&(b.version, &b.path)))
        .collect()
}

fn create_line() -> String {
    [VALID_PROTOCOL_LINE, VALID_METADATA_LINE].join("\n")
}

/// The JSON line of an `action` (`add` or `remove`) for `path` that records the present fields of
/// `side`, and the `modificationTime` that a snapshot requires of an `add`.
fn action_line(action: &str, path: &str, data_change: bool, side: &FileChangeSide) -> String {
    let mut fields = serde_json::Map::new();
    fields.insert("path".into(), path.into());
    fields.insert("dataChange".into(), data_change.into());
    if action == "add" {
        fields.insert("modificationTime".into(), 1.into());
    }
    let mut insert = |name: &str, value: Option<serde_json::Value>| {
        if let Some(value) = value {
            fields.insert(name.into(), value);
        }
    };
    insert("size", side.size.map(Into::into));
    insert(
        "partitionValues",
        side.partition_values
            .as_ref()
            .map(|values| serde_json::to_value(values).unwrap()),
    );
    insert(
        "deletionVector",
        side.deletion_vector
            .as_ref()
            .map(|dv| serde_json::to_value(dv).unwrap()),
    );
    insert("baseRowId", side.base_row_id.map(Into::into));
    insert(
        "defaultRowCommitVersion",
        side.default_row_commit_version.map(Into::into),
    );
    serde_json::json!({ action: fields }).to_string()
}

fn add(path: &str, side: &FileChangeSide) -> String {
    action_line("add", path, true, side)
}

fn remove(path: &str, side: &FileChangeSide) -> String {
    action_line("remove", path, true, side)
}

/// A file of `size` bytes in an unpartitioned table, without a deletion vector, whose row IDs
/// start at `10 * size`.
fn file(size: i64) -> FileChangeSide {
    FileChangeSide {
        size: Some(size),
        partition_values: Some(HashMap::new()),
        deletion_vector: None,
        base_row_id: Some(10 * size),
        default_row_commit_version: Some(0),
    }
}

/// A side that records none of its fields.
fn bare() -> FileChangeSide {
    FileChangeSide {
        size: None,
        partition_values: None,
        deletion_vector: None,
        base_row_id: None,
        default_row_commit_version: None,
    }
}

fn with_dv(side: FileChangeSide, dv: &DeletionVectorDescriptor) -> FileChangeSide {
    FileChangeSide {
        deletion_vector: Some(dv.clone()),
        ..side
    }
}

fn with_partition_values(side: FileChangeSide, values: &[(&str, Option<&str>)]) -> FileChangeSide {
    let values = values
        .iter()
        .map(|(name, value)| (name.to_string(), value.map(str::to_string)));
    FileChangeSide {
        partition_values: Some(values.collect()),
        ..side
    }
}

// Paths of persisted deletion vectors, which must be valid 20-character z85-encoded UUIDs.
const TEST_DV_PATH_1: &str = "vBn[lx{q8@P<9BNH/isA";
const TEST_DV_PATH_2: &str = "U5OWRz5k%CFT.Td}yCPW";

fn dv1() -> DeletionVectorDescriptor {
    test_deletion_vector(TEST_DV_PATH_1, 2)
}

fn dv2() -> DeletionVectorDescriptor {
    test_deletion_vector(TEST_DV_PATH_2, 3)
}

/// The row of `path` in the commit of `version`, with the action counts `[add, remove]`.
fn row(
    version: i64,
    path: &str,
    add: Option<FileChangeSide>,
    remove: Option<FileChangeSide>,
    [num_add_actions, num_remove_actions]: [i64; 2],
) -> FileChange {
    FileChange {
        version,
        path: path.to_string(),
        add,
        remove,
        num_add_actions,
        num_remove_actions,
    }
}

const COMMIT_INFO_LINE: &str = r#"{"commitInfo":{"timestamp":0,"operation":"WRITE"}}"#;
const CDC_LINE: &str =
    r#"{"cdc":{"path":"_change_data/c","partitionValues":{},"size":1,"dataChange":false}}"#;
const TXN_LINE: &str = r#"{"txn":{"appId":"app","version":1}}"#;

#[rstest]
#[case::add_only(
    vec![add("a", &file(1))],
    vec![row(1, "a", Some(file(1)), None, [1, 0])],
)]
#[case::remove_only(
    vec![remove("a", &file(1))],
    vec![row(1, "a", None, Some(file(1)), [0, 1])],
)]
#[case::add_without_optional_fields(
    vec![add("a", &bare())],
    vec![row(1, "a", Some(bare()), None, [1, 0])],
)]
#[case::remove_without_optional_fields(
    vec![remove("a", &bare())],
    vec![row(1, "a", None, Some(bare()), [0, 1])],
)]
#[case::same_path_pair_with_deletion_vectors(
    vec![remove("a", &with_dv(file(1), &dv1())), add("a", &with_dv(file(1), &dv2()))],
    vec![row(1, "a", Some(with_dv(file(1), &dv2())), Some(with_dv(file(1), &dv1())), [1, 1])],
)]
#[case::different_paths(
    vec![remove("a", &file(1)), add("b", &file(2))],
    vec![row(1, "a", None, Some(file(1)), [0, 1]), row(1, "b", Some(file(2)), None, [1, 0])],
)]
#[case::other_actions_next_to_file_actions(
    vec![
        COMMIT_INFO_LINE.to_string(),
        CDC_LINE.to_string(),
        TXN_LINE.to_string(),
        remove("a", &file(1)),
        add("b", &file(2)),
    ],
    vec![row(1, "a", None, Some(file(1)), [0, 1]), row(1, "b", Some(file(2)), None, [1, 0])],
)]
#[case::duplicate_adds(
    vec![add("a", &file(1)), add("a", &file(1)), remove("a", &file(1))],
    vec![row(1, "a", Some(file(1)), Some(file(1)), [2, 1])],
)]
#[case::duplicate_removes(
    vec![remove("a", &file(1)), add("a", &file(2)), remove("a", &file(1))],
    vec![row(1, "a", Some(file(2)), Some(file(1)), [1, 2])],
)]
#[case::actions_without_data_change(
    vec![action_line("remove", "a", false, &file(1)), action_line("add", "b", false, &file(2))],
    vec![],
)]
#[case::duplicate_adds_without_data_change_have_no_row(
    vec![action_line("add", "a", false, &file(1)), action_line("add", "a", false, &file(2))],
    vec![],
)]
#[case::actions_without_data_change_flag_are_left_out(
    vec![
        r#"{"add":{"path":"a","size":1,"modificationTime":1}}"#.to_string(),
        r#"{"add":{"path":"b","size":2,"modificationTime":1}}"#.to_string(),
        remove("b", &file(3)),
    ],
    vec![row(1, "b", None, Some(file(3)), [0, 1])],
)]
#[case::actions_without_path_are_left_out(
    vec![
        r#"{"add":{"size":1,"dataChange":true}}"#.to_string(),
        r#"{"remove":{"size":2,"dataChange":true}}"#.to_string(),
        add("b", &file(3)),
    ],
    vec![row(1, "b", Some(file(3)), None, [1, 0])],
)]
#[case::paths_are_compared_as_recorded(
    vec![remove("a%20b", &file(1)), add("a b", &file(1))],
    vec![row(1, "a b", Some(file(1)), None, [1, 0]), row(1, "a%20b", None, Some(file(1)), [0, 1])],
)]
#[case::absolute_uri_path(
    vec![add("s3://bucket/t/a", &file(1))],
    vec![row(1, "s3://bucket/t/a", Some(file(1)), None, [1, 0])],
)]
#[case::null_partition_values(
    vec![add("p=x/a", &with_partition_values(file(1), &[("p", Some("x")), ("q", None)]))],
    vec![row(
        1,
        "p=x/a",
        Some(with_partition_values(file(1), &[("p", Some("x")), ("q", None)])),
        None,
        [1, 0],
    )],
)]
#[tokio::test]
async fn lists_the_file_changes_of_a_commit(
    #[case] actions: Vec<String>,
    #[case] expected: Vec<FileChange>,
) {
    // GIVEN: a table whose version 1 holds `actions`
    let (engine, table_root) = table_with(&[create_line(), actions.join("\n")]).await;
    let range = range_over(engine.as_ref(), table_root, 1, 1);

    // WHEN: the file changes plan of the range over version 1 runs
    let rows = file_changes(&range, engine.as_ref(), &[1]).unwrap();

    // THEN: each path that the commit changes data for has one row, with the actions as recorded
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn same_path_in_several_commits_has_a_row_per_commit() {
    let commits = [
        create_line(),
        add("a", &file(1)),
        remove("a", &file(1)),
        add("a", &file(2)),
    ];
    let (engine, table_root) = table_with(&commits).await;
    let range = range_over(engine.as_ref(), table_root, 0, 3);

    let rows = file_changes(&range, engine.as_ref(), &[0, 1, 2, 3]).unwrap();

    let expected = [
        row(1, "a", Some(file(1)), None, [1, 0]),
        row(2, "a", None, Some(file(1)), [0, 1]),
        row(3, "a", Some(file(2)), None, [1, 0]),
    ];
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn lists_the_file_changes_of_a_staged_commit_in_the_log_tail() {
    // GIVEN: a table whose versions 0 and 1 are published and whose version 2 is only staged, and a
    // range that takes version 2 from the log tail
    let (store, table_root) = (Arc::new(InMemory::new()), "memory:///");
    for (version, commit) in [create_line(), add("a", &file(1))].into_iter().enumerate() {
        add_commit(table_root, store.as_ref(), version as u64, commit)
            .await
            .unwrap();
    }
    let staged = add("b", &file(2));
    let filename = "00000000000000000002.00000000-0000-4000-8000-000000000002.json";
    let staged_path = Path::from(format!("_delta_log/_staged_commits/{filename}"));
    let size = staged.len() as u64;
    store.put(&staged_path, staged.into()).await.unwrap();
    let staged = LogPath::staged_commit(Url::parse(table_root).unwrap(), filename, 0, size);
    let engine = SyncEngine::new_with_store(store);
    let range = CommitRange::builder_for(table_root, 1)
        .with_end_version(2)
        .with_log_tail(vec![staged.unwrap()], 2)
        .build(&engine)
        .unwrap();

    // WHEN: the file changes of both commits are listed
    let rows = file_changes(&range, &engine, &[1, 2]).unwrap();

    // THEN: the staged commit's changes are listed under its version
    let expected = [
        row(1, "a", Some(file(1)), None, [1, 0]),
        row(2, "b", Some(file(2)), None, [1, 0]),
    ];
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn versions_derived_from_the_summaries_list_the_same_changes_as_every_commit() {
    // GIVEN: a table partitioned by `part` under column mapping, whose data files record the
    // partition value under the physical name `col-1`. It inserts two files, compacts them into
    // a third, and deletes that one.
    let schema = Arc::new(StructType::try_new([stored_as("part", 1, "col-1")]).unwrap());
    let configuration = HashMap::from([(COLUMN_MAPPING_MODE.to_string(), "name".to_string())]);
    let metadata =
        Metadata::try_new(None, None, schema, vec!["part".into()], 0, configuration).unwrap();
    let create = serialize_actions([
        Action::Protocol(Protocol::try_new_legacy(2, 5).unwrap()),
        Action::Metadata(metadata),
    ]);
    let in_part = |value: &str, size| with_partition_values(file(size), &[("col-1", Some(value))]);
    let compaction = [
        action_line("remove", "part=1/a", false, &in_part("1", 1)),
        action_line("remove", "part=1/b", false, &in_part("1", 2)),
        action_line("add", "part=1/c", false, &in_part("1", 3)),
    ];
    let commits = [
        [create, add("part=1/a", &in_part("1", 1))].join("\n"),
        add("part=1/b", &in_part("1", 2)),
        compaction.join("\n"),
        remove("part=1/c", &in_part("1", 3)),
    ];
    let (engine, table_root) = table_with(&commits).await;
    let range = range_over(engine.as_ref(), table_root, 0, 3);

    // WHEN: the versions are derived from the summaries as the precondition prescribes, and the
    // plan runs over them and over every commit
    let summaries = range.commit_summaries(engine.as_ref(), None).unwrap();
    let versions = Vec::from_iter(
        summaries
            .iter()
            .filter(|summary| summary.has_data_change() != Some(false))
            .map(|summary| summary.version()),
    );
    let derived = file_changes(&range, engine.as_ref(), &versions).unwrap();
    let every_commit = file_changes(&range, engine.as_ref(), &[0, 1, 2, 3]).unwrap();

    // THEN: the compaction is not in the list, both plans list the same changes, and the
    // partition values keep their physical names
    assert_eq!(versions, [0, 1, 3]);
    let expected = [
        row(0, "part=1/a", Some(in_part("1", 1)), None, [1, 0]),
        row(1, "part=1/b", Some(in_part("1", 2)), None, [1, 0]),
        row(3, "part=1/c", None, Some(in_part("1", 3)), [0, 1]),
    ];
    assert_eq!(derived, expected);
    assert_eq!(every_commit, expected);
}

#[tokio::test]
async fn pairs_the_actions_of_a_path_that_arrive_in_different_batches() {
    // GIVEN: a commit that first removes and then re-adds more files than the JSON reader puts
    // into one batch, so that the remove and the add of a path are in different batches
    const NUM_FILES: usize = 1500;
    let paths = Vec::from_iter((0..NUM_FILES).map(|i| format!("f{i}")));
    let removes = paths.iter().map(|path| remove(path, &file(1)));
    let adds = paths
        .iter()
        .map(|path| add(path, &with_dv(file(1), &dv1())));
    let commit = removes.chain(adds).join("\n");
    let (engine, table_root) = table_with(&[create_line(), commit]).await;
    let range = range_over(engine.as_ref(), table_root, 1, 1);
    let commit_file = range.commit_files[0].location.clone();
    let actions = [ADD_NAME, REMOVE_NAME].map(|name| scan_action_field(name).unwrap());
    let actions = Arc::new(StructType::try_new(actions).unwrap());
    let num_batches = engine
        .json_handler()
        .read_json_files(&[commit_file], actions, None)
        .unwrap()
        .collect::<KernelResult<Vec<_>>>()
        .unwrap()
        .len();
    assert!(num_batches > 1, "the commit must span batches");

    // WHEN: the file changes plan runs
    let rows = file_changes(&range, engine.as_ref(), &[1]).unwrap();

    // THEN: every path has one row that pairs its remove and its add
    let expected = paths.iter().map(|path| {
        let add = with_dv(file(1), &dv1());
        row(1, path, Some(add), Some(file(1)), [1, 1])
    });
    assert_eq!(rows, sorted(expected));
}

#[rstest]
#[tokio::test]
async fn rows_do_not_depend_on_the_order_of_commits_versions_or_actions(
    #[values(CommitOrdering::AscendingOrder, CommitOrdering::DescendingOrder)]
    ordering: CommitOrdering,
    #[values(false, true)] remove_first: bool,
    #[values(&[1, 2][..], &[2, 1][..])] versions: &[Version],
) {
    // GIVEN: a commit that pairs a remove and an add of `a` in the order that `remove_first`
    // selects and adds `b`, and a commit that removes `b`, read in the given orders
    let (remove_a, add_a) = (
        remove("a", &with_dv(file(1), &dv1())),
        add("a", &with_dv(file(1), &dv2())),
    );
    let pair = if remove_first {
        [remove_a, add_a]
    } else {
        [add_a, remove_a]
    };
    let first = [pair.join("\n"), add("b", &file(2))].join("\n");
    let commits = [create_line(), first, remove("b", &file(2))];
    let (engine, table_root) = table_with(&commits).await;
    let range = CommitRange::builder_for(table_root, 1)
        .with_end_version(2)
        .with_ordering(ordering)
        .build(engine.as_ref())
        .unwrap();

    // WHEN: the file changes plan runs
    let rows = file_changes(&range, engine.as_ref(), versions).unwrap();

    // THEN: the rows are the same whatever the orders
    let expected = [
        row(
            1,
            "a",
            Some(with_dv(file(1), &dv2())),
            Some(with_dv(file(1), &dv1())),
            [1, 1],
        ),
        row(1, "b", Some(file(2)), None, [1, 0]),
        row(2, "b", None, Some(file(2)), [0, 1]),
    ];
    assert_eq!(rows, expected);
}

#[rstest]
#[case::every_commit(&[0, 1, 2, 3], Some(vec![1, 2, 3]))]
#[case::subset_in_any_order(&[3, 1], Some(vec![1, 3]))]
#[case::commit_without_file_changes(&[0], Some(vec![]))]
#[case::empty_list(&[], None)]
#[tokio::test]
async fn versions_select_the_commits_that_the_plan_reads(
    #[case] versions: &[Version],
    #[case] expected_versions: Option<Vec<i64>>,
) {
    // GIVEN: a table that is created without files and then adds one file in each of three
    // commits
    let commits = [
        create_line(),
        add("a", &file(1)),
        add("b", &file(2)),
        add("c", &file(3)),
    ];
    let (engine, table_root) = table_with(&commits).await;
    let range = range_over(engine.as_ref(), table_root, 0, 3);

    // WHEN: the plan is restricted to `versions`
    let rows = file_changes(&range, engine.as_ref(), versions);

    // THEN: it reads only those commits, and there is no plan without a commit to read
    let actual_versions = rows.map(|rows| Vec::from_iter(rows.iter().map(|row| row.version)));
    assert_eq!(actual_versions, expected_versions);
}

#[rstest]
#[case::below_the_range(&[0], true, "is not a commit of the range")]
#[case::above_the_range(&[1, 3], true, "is not a commit of the range")]
#[case::repeated(&[2, 1, 2], true, "listed more than once")]
#[case::without_commit_range_validation(&[1], false, "Listing file changes")]
#[case::empty_list_without_commit_range_validation(&[], false, "Listing file changes")]
#[tokio::test]
async fn invalid_version_lists_and_ranges_are_rejected(
    #[case] versions: &[Version],
    #[case] commit_range_validation: bool,
    #[case] token: &str,
) {
    let commits = [create_line(), add("a", &file(1)), add("b", &file(2))];
    let (engine, table_root) = table_with(&commits).await;
    let range = CommitRange::builder_for(table_root, 1)
        .with_end_version(2)
        .with_commit_range_validation(commit_range_validation)
        .build(engine.as_ref())
        .unwrap();

    let result = range.file_changes_plan(versions);

    assert!(
        matches!(&result, Err(Error::Kernel(KernelError::CommitRange(_)))),
        "{result:?}"
    );
    assert_result_error_with_message(result, token);
}

// === Comparison with the imperative listing ===

/// A file change as `(version, path, add, remove)`, the facts that the declarative plan and the
/// imperative listing both report.
type ListedChange = (i64, String, Option<FileChangeSide>, Option<FileChangeSide>);

fn listed_from_plan(change: FileChange) -> ListedChange {
    (change.version, change.path, change.add, change.remove)
}

/// Converts an action of `TableChanges::scan_file_listing` to the facts that the plan reports. The
/// imperative listing fills in what a `remove` does not record from the `add` of its path, so the
/// two listings agree only on removes that record every field.
fn listed_from_imperative(action: TableChangesFileAction) -> ListedChange {
    let side = |file: &TableChangesScanFile| FileChangeSide {
        size: file.size,
        partition_values: Some(
            file.partition_values
                .iter()
                .map(|(name, value)| (name.clone(), Some(value.clone())))
                .collect(),
        ),
        deletion_vector: file.deletion_vector.clone(),
        base_row_id: file.base_row_id,
        default_row_commit_version: file.default_row_commit_version,
    };
    let file = action.add.as_ref().or(action.remove.as_ref()).unwrap();
    (
        file.commit_version,
        file.path.clone(),
        action.add.as_ref().map(side),
        action.remove.as_ref().map(side),
    )
}

/// The changes of versions `1..=end_version` of the row-tracking table at `table_root`, as the
/// plan and as the imperative listing of all changes list them, each sorted by version and path.
fn both_listings(
    engine: &Arc<dyn Engine>,
    table_root: &str,
    end_version: Version,
) -> (Vec<ListedChange>, Vec<ListedChange>) {
    let range = range_over(engine.as_ref(), table_root, 1, end_version);
    let versions = Vec::from_iter(1..=end_version);
    let declarative = file_changes(&range, engine.as_ref(), &versions).unwrap();
    assert!(
        declarative
            .iter()
            .all(|change| change.num_add_actions <= 1 && change.num_remove_actions <= 1)
    );
    let table_root = url::Url::parse(table_root).unwrap();
    let table_changes = TableChanges::try_new_row_tracking_cdf_listing(
        table_root,
        engine.as_ref(),
        1,
        Some(end_version),
    )
    .unwrap();
    let imperative: Vec<_> = Arc::new(table_changes)
        .scan_file_listing(engine.clone(), TableChangesListingMode::AllChanges)
        .unwrap()
        .try_collect()
        .unwrap();
    let imperative = imperative
        .into_iter()
        .map(listed_from_imperative)
        .sorted_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)))
        .collect_vec();
    (
        declarative.into_iter().map(listed_from_plan).collect(),
        imperative,
    )
}

#[tokio::test]
async fn rows_match_the_imperative_listing_where_removes_record_every_field() {
    // GIVEN: a row-tracking table that inserts two files, updates the deletion vector of one,
    // replaces the other, compacts, and updates the deletion vector of the compacted file. Every
    // remove records the fields of the file it removes.
    let remove_file = |add: &Add| Remove {
        path: add.path.clone(),
        data_change: add.data_change,
        partition_values: Some(add.partition_values.clone()),
        size: Some(add.size),
        deletion_vector: add.deletion_vector.clone(),
        base_row_id: add.base_row_id,
        default_row_commit_version: add.default_row_commit_version,
        ..Default::default()
    };
    let without_data_change = |add: &Add| Add {
        data_change: false,
        ..add.clone()
    };
    let schema =
        Arc::new(StructType::try_new([StructField::nullable("id", DataType::INTEGER)]).unwrap());
    let f1 = row_tracking_add("f1", None, true, 0, 0);
    let f2 = row_tracking_add("f2", None, true, 10, 0);
    let f1_dv = row_tracking_add("f1", Some(dv1()), true, 0, 0);
    let f3 = row_tracking_add("f3", None, true, 20, 2);
    let f4 = row_tracking_add("f4", None, false, 30, 3);
    let f4_dv = Add {
        data_change: true,
        deletion_vector: Some(dv2()),
        ..f4.clone()
    };
    let commits = [
        serialize_actions(
            row_tracking_setup_actions(schema)
                .into_iter()
                .chain([Action::Add(f1.clone()), Action::Add(f2.clone())]),
        ),
        serialize_actions([Action::Remove(remove_file(&f1)), Action::Add(f1_dv.clone())]),
        serialize_actions([Action::Remove(remove_file(&f2)), Action::Add(f3.clone())]),
        serialize_actions([
            Action::Remove(remove_file(&without_data_change(&f1_dv))),
            Action::Remove(remove_file(&without_data_change(&f3))),
            Action::Add(f4.clone()),
        ]),
        serialize_actions([
            Action::Remove(remove_file(&Add {
                data_change: true,
                ..f4.clone()
            })),
            Action::Add(f4_dv),
        ]),
    ];
    let (engine, table_root) = table_with(&commits).await;

    // WHEN: the file changes of versions 1 to 4 are listed by the plan and by the imperative
    // listing of all changes
    let (declarative, imperative) = both_listings(&engine, table_root, 4);

    // THEN: both list the same changes
    assert_eq!(declarative.len(), 4);
    assert_eq!(declarative, imperative);
}

#[tokio::test]
async fn remove_sides_hold_only_what_their_actions_record() {
    // GIVEN: a row-tracking table partitioned by `p` whose version 1 updates the deletion vector
    // of one file with a remove that records only its path, removes a second file the same way,
    // and adds a file with a null partition value
    let schema = Arc::new(
        StructType::try_new([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("p", DataType::STRING),
        ])
        .unwrap(),
    );
    let metadata = Metadata::try_new(
        None,
        None,
        schema,
        vec!["p".into()],
        0,
        row_tracking_properties(),
    )
    .unwrap();
    let in_part = |value: Option<&str>, base_row_id| FileChangeSide {
        size: Some(100),
        partition_values: Some(HashMap::from([(
            "p".to_string(),
            value.map(str::to_string),
        )])),
        deletion_vector: None,
        base_row_id: Some(base_row_id),
        default_row_commit_version: Some(0),
    };
    let (f1, f2) = (in_part(Some("x"), 0), in_part(Some("y"), 10));
    let f1_dv = with_dv(f1.clone(), &dv1());
    let f3 = FileChangeSide {
        default_row_commit_version: Some(1),
        ..in_part(None, 20)
    };
    let create = serialize_actions([
        Action::Protocol(row_tracking_protocol()),
        Action::Metadata(metadata),
    ]);
    let commits = [
        [create, add("p=x/f1", &f1), add("p=y/f2", &f2)].join("\n"),
        [
            remove("p=x/f1", &bare()),
            add("p=x/f1", &f1_dv),
            remove("p=y/f2", &bare()),
            add("p=null/f3", &f3),
        ]
        .join("\n"),
    ];
    let (engine, table_root) = table_with(&commits).await;

    let range = range_over(engine.as_ref(), table_root, 1, 1);

    // WHEN: the file changes of version 1 are listed
    let rows = file_changes(&range, engine.as_ref(), &[1]).unwrap();

    // THEN: each remove side holds only what its action records, and the null partition value is
    // kept
    let expected = [
        row(1, "p=null/f3", Some(f3), None, [1, 0]),
        row(1, "p=x/f1", Some(f1_dv), Some(bare()), [1, 1]),
        row(1, "p=y/f2", None, Some(bare()), [0, 1]),
    ];
    assert_eq!(rows, expected);
}

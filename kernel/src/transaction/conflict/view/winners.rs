//! The relations of the winning commits. Each relation scans the winners' commit files with
//! `ScanJson`.

use std::sync::{Arc, LazyLock};

use super::conflict_view::column::{
    ACTION_COUNT, APP_ID, CHANGES_METADATA, CHANGES_PROTOCOL, COMMIT_INFO_COUNT, DATA_CHANGE,
    DOMAIN, IDENTITY_ONLY_METADATA_UPDATE, IS_BLIND_APPEND, IS_MANIFEST_COMMIT, KIND, OPERATION,
    PARTITION, PATH, REMOVED, VERSION,
};
use super::conflict_view::kind;
use crate::actions::{
    ADD_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, METADATA_NAME,
    PROTOCOL_NAME, REMOVE_NAME, SET_TRANSACTION_NAME,
};
use crate::committer::{WinningCommit, WinningCommits};
use crate::expressions::{
    Expression, MapToStructOptions, Predicate, Scalar, col, column_name, lit, null_lit,
};
use crate::path::ParsedLogPath;
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::ScanFile;
use crate::schema::{DataType, SchemaRef, StructField, StructType, lazy_schema_ref};
use crate::transaction::conflict::{CHECKPOINT_NAME, IDENTITY_TAG, IDENTITY_TAG_VALUE};
use crate::{KernelError, KernelResult, Version};

const KEY: &str = "key";
const IDENTITY_TAG_COLUMN: &str = "identity_tag";
const COMMIT_INFO_MARKER: &str = "commit_info";
const ACTION_MARKER: &str = "action";
const PROTOCOL_MARKER: &str = "protocol";
const METADATA_MARKER: &str = "metadata";
const CHECKPOINT_MARKER: &str = "checkpoint";
// Field names of the Delta actions. They differ from the relation column names.
const DATA_CHANGE_FIELD: &str = "dataChange";
const APP_ID_FIELD: &str = "appId";
const PARTITION_VALUES: &str = "partitionValues";

// === winner_commits ===

/// The columns of the `winner_commits` relation.
static WINNER_COMMITS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (OPERATION): STRING,
    not_null (IS_BLIND_APPEND): BOOLEAN,
    not_null (COMMIT_INFO_COUNT): LONG,
    not_null (ACTION_COUNT): LONG,
    not_null (CHANGES_PROTOCOL): BOOLEAN,
    not_null (CHANGES_METADATA): BOOLEAN,
    not_null (IDENTITY_ONLY_METADATA_UPDATE): BOOLEAN,
    not_null (IS_MANIFEST_COMMIT): BOOLEAN,
};

/// The columns of the rows that `winner_commits` aggregates: one marker per action, and the
/// `commitInfo` fields.
static COMMIT_ROW_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (OPERATION): STRING,
    nullable (IS_BLIND_APPEND): BOOLEAN,
    nullable (IDENTITY_TAG_COLUMN): STRING,
    nullable (COMMIT_INFO_MARKER): LONG,
    nullable (ACTION_MARKER): LONG,
    nullable (PROTOCOL_MARKER): LONG,
    nullable (METADATA_MARKER): LONG,
    nullable (CHECKPOINT_MARKER): LONG,
};

static COMMIT_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
        nullable "tags": {
            nullable (IDENTITY_TAG): STRING,
        },
    },
    nullable (PROTOCOL_NAME): {
        nullable "minReaderVersion": INTEGER,
    },
    nullable (METADATA_NAME): {
        nullable "id": STRING,
    },
    nullable (CHECKPOINT_NAME): [ nullable {
        nullable (CHECKPOINT_METADATA_NAME): { nullable "version": LONG },
    } ],
};

/// The relation of one row for each winner, with the counts of its actions.
pub(super) fn winner_commits(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    let seeds = winners
        .commits()
        .iter()
        .map(seed_row)
        .collect::<KernelResult<Vec<_>>>()?;
    let actions = scan_winners(winners, COMMIT_SCAN_SCHEMA.clone())?
        .project(commit_row_expr(), COMMIT_ROW_SCHEMA.clone())?;
    PlanBuilder::union_all([
        PlanBuilder::values(COMMIT_ROW_SCHEMA.clone(), seeds)?,
        actions,
    ])?
    .aggregate_by([column_name!(VERSION)], |aggs| {
        aggs.first_non_null(column_name!(OPERATION))
            .first_non_null(column_name!(IS_BLIND_APPEND))
            .first_non_null(column_name!(IDENTITY_TAG_COLUMN))
            .count(column_name!(COMMIT_INFO_MARKER))
            .count(column_name!(ACTION_MARKER))
            .count(column_name!(PROTOCOL_MARKER))
            .count(column_name!(METADATA_MARKER))
            .count(column_name!(CHECKPOINT_MARKER))
    })?
    .project(winner_commits_expr(), WINNER_COMMITS_SCHEMA.clone())
}

/// A seed row has the version of its winner and NULL in every other column. It gives a winner
/// with no action a row.
fn seed_row(winner: &WinningCommit) -> KernelResult<Vec<Scalar>> {
    let nulls = COMMIT_ROW_SCHEMA
        .fields()
        .skip(1)
        .map(|field| Scalar::Null(field.data_type().clone()));
    Ok(std::iter::once(version_scalar(winner.version)?)
        .chain(nulls)
        .collect())
}

/// One row for each line of a winner commit file. Each action has its own row, and a column is
/// NULL unless its action is present. `lit(1)` marks every line as an action.
fn commit_row_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        col!(COMMIT_INFO_NAME, "operation"),
        col!(COMMIT_INFO_NAME, "isBlindAppend"),
        Expression::column([COMMIT_INFO_NAME, "tags", IDENTITY_TAG]),
        marker(col!(COMMIT_INFO_NAME).is_not_null()),
        lit(1i64),
        marker(col!(PROTOCOL_NAME).is_not_null()),
        marker(col!(METADATA_NAME).is_not_null()),
        marker(col!(CHECKPOINT_NAME).is_not_null()),
    ])
}

fn winner_commits_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        col!(OPERATION),
        Expression::from_pred(is_true(col!(IS_BLIND_APPEND))),
        col!(COMMIT_INFO_MARKER),
        col!(ACTION_MARKER),
        Expression::from_pred(has_rows(PROTOCOL_MARKER)),
        Expression::from_pred(has_rows(METADATA_MARKER)),
        Expression::from_pred(Predicate::and(
            Predicate::not(col!(IDENTITY_TAG_COLUMN).distinct(lit(IDENTITY_TAG_VALUE))),
            has_rows(METADATA_MARKER),
        )),
        Expression::from_pred(has_rows(CHECKPOINT_MARKER)),
    ])
}

// === winner_file_changes ===

/// The `add` and `remove` actions of each winner, with the partition values as a map.
static FILE_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (ADD_NAME): {
        nullable (PATH): STRING,
        nullable (PARTITION_VALUES): { STRING => nullable STRING },
        nullable (DATA_CHANGE_FIELD): BOOLEAN,
    },
    nullable (REMOVE_NAME): {
        nullable (PATH): STRING,
        nullable (PARTITION_VALUES): { STRING => nullable STRING },
        nullable (DATA_CHANGE_FIELD): BOOLEAN,
    },
};

/// One row for each `add` or `remove` action. `KEY` is 1 in every row. It joins each row to the
/// partition check.
static FILE_ROWS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (KIND): STRING,
    nullable (PATH): STRING,
    nullable (DATA_CHANGE): BOOLEAN,
    nullable (PARTITION_VALUES): { STRING => nullable STRING },
    not_null (KEY): LONG,
};

static KEY_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (KEY): LONG,
};

static UNPARTITIONED_FILE_CHANGES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (KIND): STRING,
    nullable (PATH): STRING,
    nullable (DATA_CHANGE): BOOLEAN,
};

/// One row for each `add` or `remove` action of each winner. The partition rule is documented on
/// `ConflictView::winner_file_changes`.
///
/// `partition` holds the physical partition fields with their logical types. `options` parse the
/// timestamp partition values.
pub(super) fn winner_file_changes(
    winners: &WinningCommits,
    partition: Option<&StructType>,
    options: MapToStructOptions,
) -> KernelResult<PlanBuilder> {
    let file_rows = file_rows(winners)?;
    let Some(partition) = partition else {
        return file_rows.project(
            Expression::struct_from([col!(VERSION), col!(KIND), col!(PATH), col!(DATA_CHANGE)]),
            UNPARTITIONED_FILE_CHANGES_SCHEMA.clone(),
        );
    };
    let schema = Arc::new(StructType::try_new(
        UNPARTITIONED_FILE_CHANGES_SCHEMA
            .fields()
            .cloned()
            .chain([StructField::nullable(PARTITION, partition.clone())]),
    )?);
    // A plan cannot start the rule at the first winner that changes the partitioning. The rule
    // therefore covers every row of the range.
    let changing_partitions = winner_commits(winners)?
        .filter(changes_partitioning())?
        .project(Expression::struct_from([lit(1i64)]), KEY_SCHEMA.clone())?;
    let known = file_rows.clone().anti_join(
        changing_partitions.clone(),
        [column_name!(KEY)],
        [column_name!(KEY)],
    )?;
    let known = known.project(
        file_change_expr(Expression::map_to_struct(col!(PARTITION_VALUES), options)),
        schema.clone(),
    )?;
    let unknown = file_rows
        .semi_join(
            changing_partitions,
            [column_name!(KEY)],
            [column_name!(KEY)],
        )?
        .project(file_change_expr(null_lit(partition.clone())), schema)?;
    PlanBuilder::union_all([known, unknown])
}

/// Holds for a winner that may change the partition layout: a `protocol` action, or a `metaData`
/// action without the identity flag. A NULL flag counts as a layout change.
fn changes_partitioning() -> Predicate {
    Predicate::or_from([
        col!(CHANGES_PROTOCOL).distinct(lit(false)),
        Predicate::and(
            col!(CHANGES_METADATA).distinct(lit(false)),
            Predicate::not(is_true(col!(IDENTITY_ONLY_METADATA_UPDATE))),
        ),
    ])
}

/// The `add` and `remove` rows of every winner, in the layout of `FILE_ROWS_SCHEMA`.
fn file_rows(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    let scan = scan_winners(winners, FILE_SCAN_SCHEMA.clone())?;
    let adds = scan
        .clone()
        .filter(col!(ADD_NAME).is_not_null())?
        .project(file_row_expr(kind::ADD, ADD_NAME), FILE_ROWS_SCHEMA.clone())?;
    let removes = scan.filter(col!(REMOVE_NAME).is_not_null())?.project(
        file_row_expr(kind::REMOVE, REMOVE_NAME),
        FILE_ROWS_SCHEMA.clone(),
    )?;
    PlanBuilder::union_all([adds, removes])
}

fn file_row_expr(kind: &str, action: &str) -> Expression {
    Expression::struct_from([
        col!(VERSION),
        lit(kind),
        Expression::column([action, PATH]),
        Expression::column([action, DATA_CHANGE_FIELD]),
        Expression::column([action, PARTITION_VALUES]),
        lit(1i64),
    ])
}

/// The output columns of a partitioned `winner_file_changes`.
fn file_change_expr(partition: Expression) -> Expression {
    Expression::struct_from([
        col!(VERSION),
        col!(KIND),
        col!(PATH),
        col!(DATA_CHANGE),
        partition,
    ])
}

// === winner_domain_changes and winner_app_ids ===

static DOMAIN_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (DOMAIN_METADATA_NAME): {
        nullable (DOMAIN): STRING,
        nullable (REMOVED): BOOLEAN,
    },
};

static WINNER_DOMAIN_CHANGES_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (DOMAIN): STRING,
    not_null (REMOVED): BOOLEAN,
};

/// One row for each `domainMetadata` action of a winner. The NULL rules are documented on
/// `ConflictView::winner_domain_changes`.
pub(super) fn winner_domain_changes(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    scan_winners(winners, DOMAIN_SCAN_SCHEMA.clone())?
        .filter(col!(DOMAIN_METADATA_NAME).is_not_null())?
        .project(
            Expression::struct_from([
                col!(VERSION),
                col!(DOMAIN_METADATA_NAME, DOMAIN),
                Expression::coalesce([col!(DOMAIN_METADATA_NAME, REMOVED), lit(true)]),
            ]),
            WINNER_DOMAIN_CHANGES_SCHEMA.clone(),
        )
}

static APP_ID_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (SET_TRANSACTION_NAME): {
        nullable (APP_ID_FIELD): STRING,
    },
};

static WINNER_APP_IDS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (APP_ID): STRING,
};

/// One row for each `txn` action of a winner. The NULL rule is documented on
/// `ConflictView::winner_app_ids`.
pub(super) fn winner_app_ids(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    scan_winners(winners, APP_ID_SCAN_SCHEMA.clone())?
        .filter(col!(SET_TRANSACTION_NAME).is_not_null())?
        .project(
            Expression::struct_from([col!(VERSION), col!(SET_TRANSACTION_NAME, APP_ID_FIELD)]),
            WINNER_APP_IDS_SCHEMA.clone(),
        )
}

// === Test helper ===

/// The winner relations of `ConflictView`, as the view builds them for one set of winners.
#[cfg(any(test, feature = "test-utils"))]
pub struct WinnerRelations {
    /// One row for each winner. See `ConflictView::winner_commits`.
    pub commits: PlanBuilder,
    /// One row for each file action of a winner. See `ConflictView::winner_file_changes`.
    pub files: PlanBuilder,
    /// One row for each domain action of a winner. See `ConflictView::winner_domain_changes`.
    pub domains: PlanBuilder,
    /// One row for each `txn` action of a winner. See `ConflictView::winner_app_ids`.
    pub app_ids: PlanBuilder,
}

/// Builds the winner relations of `winners`. `partition` is the value of
/// `ConflictView::partition_schema`, with nullable fields. `options` parses the partition values as
/// `ConflictView::winner_file_changes` does.
#[cfg(any(test, feature = "test-utils"))]
pub fn winner_relations(
    winners: &WinningCommits,
    partition: Option<&StructType>,
    options: MapToStructOptions,
) -> KernelResult<WinnerRelations> {
    Ok(WinnerRelations {
        commits: winner_commits(winners)?,
        files: winner_file_changes(winners, partition, options)?,
        domains: winner_domain_changes(winners)?,
        app_ids: winner_app_ids(winners)?,
    })
}

// === Helpers ===

/// A `ScanJson` of the winners' commit files, with each row's winner version in `VERSION`.
fn scan_winners(winners: &WinningCommits, schema: SchemaRef) -> KernelResult<PlanBuilder> {
    let files = winners
        .commits()
        .iter()
        .map(|winner| {
            let parsed: ParsedLogPath = winner.log_path.clone().into();
            Ok(ScanFile {
                meta: parsed.location,
                file_constants: vec![version_scalar(winner.version)?],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::scan_json(files, &[VERSION], schema)
}

fn version_scalar(version: Version) -> KernelResult<Scalar> {
    let version = i64::try_from(version).map_err(|_| {
        KernelError::internal_error(format!("Winner version {version} is too large"))
    })?;
    Ok(version.into())
}

/// 1 when `predicate` holds, NULL otherwise, so `count` over a marker column gives the matches.
fn marker(predicate: Predicate) -> Expression {
    Expression::case_when([(predicate, lit(1i64))], null_lit(DataType::LONG))
}

/// Holds when a counted column is above zero.
fn has_rows(count: &str) -> Predicate {
    Expression::column([count]).gt(lit(0i64))
}

/// Holds for a boolean `value` that is TRUE. NULL gives FALSE.
fn is_true(value: Expression) -> Predicate {
    Predicate::not(value.distinct(lit(true)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::engine::sync::SyncEngine;
    use crate::unit_test_utils::plans::{execute_plan, json_rows};

    /// A NULL layout flag counts as a layout change. A row with no layout change does not match.
    #[test]
    fn rows_with_null_layout_flags_match_changes_partitioning() {
        // GIVEN: rows with NULL and with false or true layout flags
        let schema = Arc::new(
            StructType::try_new([
                StructField::nullable(CHANGES_PROTOCOL, DataType::BOOLEAN),
                StructField::nullable(CHANGES_METADATA, DataType::BOOLEAN),
                StructField::nullable(IDENTITY_ONLY_METADATA_UPDATE, DataType::BOOLEAN),
            ])
            .unwrap(),
        );
        let null = Scalar::Null(DataType::BOOLEAN);
        let rows = vec![
            vec![null.clone(), Scalar::from(false), null.clone()],
            vec![Scalar::from(false), null.clone(), null.clone()],
            vec![Scalar::from(false), Scalar::from(false), null],
            vec![Scalar::from(false), Scalar::from(true), Scalar::from(true)],
        ];
        let plan = PlanBuilder::values(schema, rows)
            .unwrap()
            .filter(changes_partitioning())
            .unwrap()
            .build()
            .unwrap();
        // WHEN: the filter keeps the rows that match the layout predicate
        let batches = execute_plan(&SyncEngine::new(), plan).unwrap();
        let expected = vec![
            json!({
                CHANGES_PROTOCOL: null,
                CHANGES_METADATA: false,
                IDENTITY_ONLY_METADATA_UPDATE: null,
            }),
            json!({
                CHANGES_PROTOCOL: false,
                CHANGES_METADATA: null,
                IDENTITY_ONLY_METADATA_UPDATE: null,
            }),
        ];
        // THEN: a NULL flag matches, and a row with no layout change does not
        assert_eq!(json_rows(&batches, true).unwrap(), expected);
    }
}

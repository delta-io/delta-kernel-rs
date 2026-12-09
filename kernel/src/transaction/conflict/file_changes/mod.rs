//! The `add` and `remove` actions of the winning commits, as a plan.
//!
//! Each winner's commit file is read with `ScanJson`. A file's partition is NULL when the
//! partition is unknown. See [`winner_file_changes`].

#[cfg(test)]
mod tests;

use std::sync::{Arc, LazyLock};

use winner_file_columns::column::{DATA_CHANGE, KIND, PARTITION, PATH, VERSION};
use winner_file_columns::kind;

use super::winner_facts::{IDENTITY_TAG, IDENTITY_TAG_VALUE};
use crate::actions::{ADD_NAME, COMMIT_INFO_NAME, METADATA_NAME, PROTOCOL_NAME, REMOVE_NAME};
use crate::committer::WinningCommits;
use crate::expressions::{
    Expression, MapToStructOptions, Predicate, col, column_name, lit, null_lit,
};
use crate::path::ParsedLogPath;
use crate::plans::PlanBuilder;
use crate::plans::ir::nodes::ScanFile;
use crate::schema::{DataType, SchemaRef, StructField, StructType, lazy_schema_ref};
use crate::table_configuration::TableConfiguration;
use crate::{KernelResult, version_as_i64};

/// The names and values of the `winner_file_changes` relation.
pub mod winner_file_columns {
    /// The column names of the `winner_file_changes` relation.
    pub mod column {
        /// The version of the winner.
        pub const VERSION: &str = "version";
        /// The kind of the file action. See [`super::kind`].
        pub const KIND: &str = "kind";
        /// The raw `path` string of the file action.
        pub const PATH: &str = "path";
        /// The `dataChange` flag of the file action.
        pub const DATA_CHANGE: &str = "data_change";
        /// The partition values of the file action. Absent on an unpartitioned table.
        pub const PARTITION: &str = "partition";
    }

    /// The values of the `kind` column. Treat any other value as a conflict or an error, never as
    /// no conflict.
    pub mod kind {
        /// An `add` action.
        pub const ADD: &str = "add";
        /// A `remove` action.
        pub const REMOVE: &str = "remove";
    }
}

/// The `dataChange` field of a file action in the commit file.
const DATA_CHANGE_FIELD: &str = "dataChange";
/// The `partitionValues` field of a file action in the commit file.
const PARTITION_VALUES: &str = "partitionValues";
/// The join key of the file rows and the layout-changing winners. It is 1 in every row.
const KEY: &str = "key";
const IDENTITY_TAG_COLUMN: &str = "identity_tag";
const PROTOCOL_MARKER: &str = "protocol";
const METADATA_MARKER: &str = "metadata";
const CHANGES_PROTOCOL: &str = "changes_protocol";
const CHANGES_METADATA: &str = "changes_metadata";
const IDENTITY_ONLY: &str = "identity_only";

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

/// One row for each `add` or `remove` action. `KEY` is 1 in every row.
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

/// The commit actions that decide whether a winner changes the partition layout.
static LAYOUT_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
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
};

/// One row for each line of a winner commit file. A marker is NULL unless its action is present.
static LAYOUT_ROW_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (IDENTITY_TAG_COLUMN): STRING,
    nullable (PROTOCOL_MARKER): LONG,
    nullable (METADATA_MARKER): LONG,
};

/// One row for each winner, with its layout flags.
static LAYOUT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (CHANGES_PROTOCOL): BOOLEAN,
    not_null (CHANGES_METADATA): BOOLEAN,
    not_null (IDENTITY_ONLY): BOOLEAN,
};

/// Returns one row for each `add` or `remove` action of each winner, with the partition of the
/// file.
///
/// `partition` holds the physical partition fields with their logical types, or is `None` for an
/// unpartitioned table. `options` parse the partition values, such as timestamps with a zone.
///
/// The partition is NULL for a file whose partition is unknown. This applies to:
///
/// - an `add` or `remove` without `partitionValues`;
/// - every file of the range when any winner changes the partition layout. A winner changes the
///   layout when it has a `protocol` action, or a `metaData` action that is not identity-only. A
///   plan cannot start the rule at the first such winner, so it covers the whole range.
pub(super) fn winner_file_changes(
    winners: &WinningCommits,
    partition: Option<&StructType>,
    options: &MapToStructOptions,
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
    let changing_layout = layout_changing_winners(winners)?;
    let known = file_rows.clone().anti_join(
        changing_layout.clone(),
        [column_name!(KEY)],
        [column_name!(KEY)],
    )?;
    let known = known.project(
        file_change_expr(Expression::map_to_struct(
            col!(PARTITION_VALUES),
            options.clone(),
        )),
        schema.clone(),
    )?;
    let unknown = file_rows
        .semi_join(changing_layout, [column_name!(KEY)], [column_name!(KEY)])?
        .project(file_change_expr(null_lit(partition.clone())), schema)?;
    PlanBuilder::union_all([known, unknown])
}

/// Returns the physical partition fields of `table` with their logical types. `None` when the
/// table is unpartitioned.
pub(crate) fn partition_schema(table: &TableConfiguration) -> KernelResult<Option<StructType>> {
    let fields: Vec<StructField> = table
        .physical_partition_fields()
        .map(|(field, physical_name)| {
            StructField::nullable(physical_name, field.data_type().clone())
        })
        .collect();
    if fields.is_empty() {
        return Ok(None);
    }
    Ok(Some(StructType::try_new(fields)?))
}

/// Returns one `KEY` row for each winner that changes the partition layout.
///
/// A winner changes the layout when it has a `protocol` action, or a `metaData` action that is
/// not identity-only. A winner with no action has no row here.
fn layout_changing_winners(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    let actions = scan_winners(winners, LAYOUT_SCAN_SCHEMA.clone())?
        .project(layout_row_expr(), LAYOUT_ROW_SCHEMA.clone())?;
    actions
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.first_non_null(column_name!(IDENTITY_TAG_COLUMN))
                .count(column_name!(PROTOCOL_MARKER))
                .count(column_name!(METADATA_MARKER))
        })?
        .project(layout_expr(), LAYOUT_SCHEMA.clone())?
        .filter(changes_partitioning())?
        .project(Expression::struct_from([lit(1i64)]), KEY_SCHEMA.clone())
}

/// One row for each line of a winner commit file, with the markers of its action.
fn layout_row_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        Expression::column([COMMIT_INFO_NAME, "tags", IDENTITY_TAG]),
        marker(col!(PROTOCOL_NAME).is_not_null()),
        marker(col!(METADATA_NAME).is_not_null()),
    ])
}

/// The layout flags of a winner, from its aggregated markers.
fn layout_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        Expression::from_pred(has_rows(PROTOCOL_MARKER)),
        Expression::from_pred(has_rows(METADATA_MARKER)),
        Expression::from_pred(Predicate::and(
            Predicate::not(col!(IDENTITY_TAG_COLUMN).distinct(lit(IDENTITY_TAG_VALUE))),
            has_rows(METADATA_MARKER),
        )),
    ])
}

/// Holds for a winner that may change the partition layout: a `protocol` action, or a `metaData`
/// action without the identity flag. A NULL flag counts as a layout change.
fn changes_partitioning() -> Predicate {
    Predicate::or_from([
        col!(CHANGES_PROTOCOL).distinct(lit(false)),
        Predicate::and(
            col!(CHANGES_METADATA).distinct(lit(false)),
            Predicate::not(is_true(col!(IDENTITY_ONLY))),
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

/// A `ScanJson` of the winners' commit files, with each row's winner version in `VERSION`.
fn scan_winners(winners: &WinningCommits, schema: SchemaRef) -> KernelResult<PlanBuilder> {
    let files = winners
        .commits()
        .iter()
        .map(|winner| {
            let parsed: ParsedLogPath = winner.log_path.clone().into();
            Ok(ScanFile {
                meta: parsed.location,
                file_constants: vec![version_as_i64(winner.version)?.into()],
            })
        })
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::scan_json(files, &[VERSION], schema)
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

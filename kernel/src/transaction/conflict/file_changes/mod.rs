//! The `add` and `remove` actions of the winning commits, as a plan.
//!
//! Each winner's commit file is read with `ScanJson`. A file's partition is NULL when the
//! partition is unknown. See [`winner_file_changes`].

#[cfg(test)]
mod tests;

use std::sync::{Arc, LazyLock};

use winner_file_columns::column::{DATA_CHANGE, KIND, PARTITION, PATH, VERSION};
use winner_file_columns::kind;

use super::winner_facts::winner_facts_columns::column as fact;
use super::winner_facts::winner_facts_plan;
use super::winner_plan::{is_true, scan_winner_files};
use crate::KernelResult;
use crate::actions::{ADD_NAME, REMOVE_NAME};
use crate::expressions::{
    Expression, MapToStructOptions, Predicate, col, column_name, lit, null_lit,
};
use crate::plans::PlanBuilder;
use crate::schema::{SchemaRef, StructField, StructType, lazy_schema_ref};
use crate::table_configuration::TableConfiguration;
use crate::winning_commits::WinningCommits;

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

    /// The values of the `kind` column.
    pub mod kind {
        /// An `add` action.
        pub const ADD: &str = "add";
        /// A `remove` action.
        pub const REMOVE: &str = "remove";
    }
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

/// Returns one row for each `add` or `remove` action of each winner, with the partition of the
/// file.
///
/// `partition` holds the physical partition fields with their logical types, or is `None` for an
/// unpartitioned table. `options` parse the partition values, such as timestamps with a zone.
///
/// The partition is NULL for a file whose partition is unknown, as
/// `ConflictView::winner_file_changes` describes.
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

/// Returns one `KEY` row for each winner that changes the partition layout.
///
/// A winner changes the layout when it has a `protocol` action, or a `metaData` action that is
/// not identity-only. A manifest or malformed winner also changes the layout, as the partition
/// rule of [`ConflictView::winner_file_changes`](super::ConflictView::winner_file_changes) says.
/// A NULL manifest or malformed flag counts the same way. A winner with only untracked actions
/// has no row here.
fn layout_changing_winners(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    winner_facts_plan(winners)?
        .filter(layout_changing_predicate())?
        .project(Expression::struct_from([lit(1i64)]), KEY_SCHEMA.clone())
}

/// The filter over winner facts rows that selects the winners that change the layout.
fn layout_changing_predicate() -> Predicate {
    Predicate::or_from([
        Expression::column([fact::PROTOCOL]).is_not_null(),
        Predicate::and(
            Expression::column([fact::METADATA]).is_not_null(),
            Predicate::not(is_true(Expression::column([fact::IDENTITY_ONLY]))),
        ),
        // True for TRUE and NULL: `distinct(false)` is FALSE only for FALSE.
        Expression::column([fact::IS_MANIFEST_COMMIT]).distinct(lit(false)),
        Expression::column([fact::MALFORMED]).distinct(lit(false)),
    ])
}

/// The `add` and `remove` rows of every winner, in the layout of `FILE_ROWS_SCHEMA`.
fn file_rows(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    let scan = scan_winner_files(winners, FILE_SCAN_SCHEMA.clone())?;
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

fn file_row_expr(file_kind: &str, action: &str) -> Expression {
    Expression::struct_from([
        col!(VERSION),
        lit(file_kind),
        Expression::column([action, PATH_FIELD]),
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

// === Plan internals ===

/// The `path` field of a file action in the commit file.
const PATH_FIELD: &str = "path";
/// The `dataChange` field of a file action in the commit file.
const DATA_CHANGE_FIELD: &str = "dataChange";
/// The `partitionValues` field of a file action in the commit file.
const PARTITION_VALUES: &str = "partitionValues";
/// The join key of the file rows and the layout-changing winners. It is 1 in every row.
const KEY: &str = "key";

/// The `add` and `remove` actions of each winner, with the partition values as a map.
static FILE_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (ADD_NAME): {
        nullable (PATH_FIELD): STRING,
        nullable (PARTITION_VALUES): { STRING => nullable STRING },
        nullable (DATA_CHANGE_FIELD): BOOLEAN,
    },
    nullable (REMOVE_NAME): {
        nullable (PATH_FIELD): STRING,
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

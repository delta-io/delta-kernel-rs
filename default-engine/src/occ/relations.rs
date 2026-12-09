//! Plan helpers over the winner file rows of a conflict view and the staged paths of T.
//!
//! The file rows have the columns of [`winner_file_columns::column`]. The staged paths of T are a
//! `Values` relation with one `path` column.

use std::sync::LazyLock;

use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData as _};
use delta_kernel::expressions::{ColumnName, Expression, Predicate, Scalar, col, column_name, lit};
use delta_kernel::plans::{Operation, PlanBuilder, PlanExecutor, PlanResult};
use delta_kernel::schema::{ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use delta_kernel::transaction::winner_file_columns::column::{KIND, PATH, VERSION};
use delta_kernel::transaction::winner_file_columns::kind;
use delta_kernel::{KernelError, KernelResult, Version};

static VERSION_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
};

/// The `path` column of T's staged paths, and of the winner file rows that a check compares.
static PATH_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (PATH): STRING,
};

/// The `version` and `path` of a winner file row.
static VERSION_PATH_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    not_null (PATH): STRING,
};

/// The column that holds the key of a file check.
const KEY: &str = "key";

/// The `key` of a file check, which is NULL only in the result of an empty aggregate.
static KEY_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable (KEY): LONG,
};

/// Holds for the rows whose `kind` equals `name`.
pub(super) fn kind_is(name: &str) -> Predicate {
    col!(KIND).eq(lit(name))
}

/// Holds for the rows whose `kind` is NULL or not one of `kinds`.
pub(super) fn kind_not_in(kinds: &[&str]) -> Predicate {
    Predicate::and_from(kinds.iter().map(|name| col!(KIND).distinct(lit(*name))))
}

/// Returns whether `relation` has at least one row. The rows are not projected, so a NULL in any
/// column does not fail the run.
pub(super) fn has_rows(executor: &dyn PlanExecutor, relation: PlanBuilder) -> KernelResult<bool> {
    let plan = relation.build()?;
    let result = executor.execute_op(Operation::QueryPlan(plan))?;
    for batch in result.into_data()? {
        if !batch?.is_empty() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Runs `relation`, which holds a `version` column, and returns its distinct versions in ascending
/// order.
pub(super) fn run_versions(
    executor: &dyn PlanExecutor,
    relation: PlanBuilder,
) -> KernelResult<Vec<Version>> {
    let plan = relation.build()?;
    let mut versions = versions(executor.execute_op(Operation::QueryPlan(plan))?)?;
    versions.sort_unstable();
    versions.dedup();
    Ok(versions)
}

/// Keeps only the `version` column of `relation`.
pub(super) fn versions_of(relation: PlanBuilder) -> KernelResult<PlanBuilder> {
    relation.project(
        Expression::struct_from([col!(VERSION)]),
        VERSION_SCHEMA.clone(),
    )
}

/// Keeps only the `version` and `path` columns of `relation`.
pub(super) fn version_paths_of(relation: PlanBuilder) -> KernelResult<PlanBuilder> {
    relation.project(
        Expression::struct_from([col!(VERSION), col!(PATH)]),
        VERSION_PATH_SCHEMA.clone(),
    )
}

/// The `Values` relation of `paths`, with one `path` column.
pub(super) fn path_values<'a>(
    paths: impl IntoIterator<Item = &'a str>,
) -> KernelResult<PlanBuilder> {
    let rows = paths
        .into_iter()
        .map(|path| vec![Scalar::from(path)])
        .collect();
    PlanBuilder::values(PATH_SCHEMA.clone(), rows)
}

/// Returns the `version` of each row of `winner` whose `path` is also a row of `txn_paths`.
///
/// `winner` holds `version` and `path`. `txn_paths` holds `path`. NULL paths never match. The
/// winner rows reach this only after [`detect_conflicts`](super::detect_conflicts) has failed
/// any NULL winner path.
pub(super) fn path_matches(
    winner: PlanBuilder,
    txn_paths: PlanBuilder,
) -> KernelResult<PlanBuilder> {
    let matched = winner.filter(col!(PATH).is_not_null())?.semi_join(
        txn_paths.filter(col!(PATH).is_not_null())?,
        [column_name!(PATH)],
        [column_name!(PATH)],
    )?;
    versions_of(matched)
}

/// The `version` values of `versions`, as a `Values` relation.
pub(super) fn version_values(versions: &[Version]) -> KernelResult<PlanBuilder> {
    let rows = versions
        .iter()
        .map(|version| {
            let version = i64::try_from(*version).map_err(|_| {
                KernelError::internal_error(format!("Winner version {version} is too large"))
            })?;
            Ok(vec![Scalar::from(version)])
        })
        .collect::<KernelResult<Vec<_>>>()?;
    PlanBuilder::values(VERSION_SCHEMA.clone(), rows)
}

/// Returns the `version` and `path` of each `add` row of `files`.
pub(super) fn adds_of(files: PlanBuilder) -> KernelResult<PlanBuilder> {
    version_paths_of(files.filter(kind_is(kind::ADD))?)
}

/// Returns the `version` and `path` of each `remove` row of `files`.
pub(super) fn removes_of(files: PlanBuilder) -> KernelResult<PlanBuilder> {
    version_paths_of(files.filter(kind_is(kind::REMOVE))?)
}

/// Keeps the `key` of each row of `relation`, which holds `version`, as `key` computes it.
pub(super) fn keys_of(relation: PlanBuilder, key: Expression) -> KernelResult<PlanBuilder> {
    relation.project(Expression::struct_from([key]), KEY_SCHEMA.clone())
}

/// Keeps the smallest `key` of `relation` in one row. The row holds NULL when `relation` is empty.
pub(super) fn min_key_of(relation: PlanBuilder) -> KernelResult<PlanBuilder> {
    relation.aggregate_ungrouped(|aggregate| aggregate.min(column_name!(KEY)))
}

/// Runs `relation`, which holds the one row of [`min_key_of`], and returns its key, or `None`
/// when the key is NULL.
pub(super) fn run_min_key(
    executor: &dyn PlanExecutor,
    relation: PlanBuilder,
) -> KernelResult<Option<i64>> {
    let plan = relation.build()?;
    let result = executor.execute_op(Operation::QueryPlan(plan))?;
    let mut visitor = MinKeyVisitor::default();
    for batch in result.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor.0)
}

/// Collects the smallest non-NULL `key` of the visited rows.
#[derive(Default)]
struct MinKeyVisitor(Option<i64>);

impl RowVisitor for MinKeyVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| KEY_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [key] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected key getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            let key: Option<i64> = key.get_opt(row, KEY)?;
            if let Some(key) = key {
                self.0 = Some(self.0.map_or(key, |min| min.min(key)));
            }
        }
        Ok(())
    }
}

/// Collects the `version` column of a plan result, in the order that the engine returns them.
pub(super) fn versions(result: PlanResult) -> KernelResult<Vec<Version>> {
    let mut visitor = VersionVisitor::default();
    for batch in result.into_data()? {
        visitor.visit_rows_of(batch?.as_ref())?;
    }
    Ok(visitor.0)
}

/// Collects the `version` column of the visited rows.
#[derive(Default)]
struct VersionVisitor(Vec<Version>);

impl RowVisitor for VersionVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| VERSION_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [version_column] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected version getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            let version: i64 = version_column.get(row, VERSION)?;
            self.0.push(Version::try_from(version).map_err(|_| {
                KernelError::internal_error(format!("Negative winner version {version}"))
            })?);
        }
        Ok(())
    }
}

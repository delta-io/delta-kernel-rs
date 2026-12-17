//! Plan helpers over the winner file rows of a conflict view and the staged paths of T.
//!
//! The file rows have the columns of [`winner_file_columns::column`]. The staged paths of T are a
//! `Values` relation with one `path` column.

use std::sync::LazyLock;

use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData as _};
use delta_kernel::expressions::{ColumnName, Expression, Predicate, Scalar, col, column_name, lit};
use delta_kernel::plans::{PlanBuilder, PlanResult};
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

/// Holds for the rows whose `kind` equals `name`.
pub(super) fn kind_is(name: &str) -> Predicate {
    col!(KIND).eq(lit(name))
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
/// `winner` holds `version` and `path`. `txn_paths` holds `path`. NULL paths never match.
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

/// Returns the `version` and `path` of each `add` row of `files`.
pub(super) fn adds_of(files: PlanBuilder) -> KernelResult<PlanBuilder> {
    version_paths_of(files.filter(kind_is(kind::ADD))?)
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

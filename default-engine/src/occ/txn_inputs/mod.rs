//! The inputs of a transaction T that the default checks compare with a conflict view.

use std::sync::LazyLock;

use delta_kernel::engine_data::{
    FilteredEngineData, FilteredRowVisitor, GetData, RowIndexIterator, RowVisitor, TypedGetData,
};
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{ColumnNamesAndTypes, DataType};
use delta_kernel::{KernelError, KernelResult};

/// Returns the `path` of each selected row of `files`.
pub(super) fn selected_paths(files: &FilteredEngineData) -> KernelResult<Vec<String>> {
    let mut visitor = PathVisitor::default();
    FilteredRowVisitor::visit_rows_of(&mut visitor, files)?;
    Ok(visitor.0)
}

/// The `path` column of the staged file rows.
static PATH_COLUMN: LazyLock<ColumnNamesAndTypes> =
    LazyLock::new(|| (vec![ColumnName::new(["path"])], vec![DataType::STRING]).into());

/// Collects the `path` of each visited row. A NULL `path` fails the visit with
/// [`KernelError::MissingData`].
#[derive(Default)]
struct PathVisitor(Vec<String>);

impl PathVisitor {
    fn push_paths<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: impl Iterator<Item = usize>,
    ) -> KernelResult<()> {
        let [path] = getters else {
            return Err(KernelError::internal_error(format!(
                "Unexpected path getter count {}",
                getters.len()
            )));
        };
        for row in rows {
            self.0.push(path.get(row, "path")?);
        }
        Ok(())
    }
}

impl RowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        PATH_COLUMN.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.push_paths(getters, 0..row_count)
    }
}

impl FilteredRowVisitor for PathVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        RowVisitor::selected_column_names_and_types(self)
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> KernelResult<()> {
        self.push_paths(getters, rows)
    }
}

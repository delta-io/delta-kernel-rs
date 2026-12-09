use delta_kernel_derive::internal_api;
use url::Url;

use crate::plans::ir::nodes::WriteJson;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::{FileMeta, KernelError, KernelResult};

/// Writes out ordered [`RelationRef`] inputs as JSON and returns metadata for the written file.
///
/// - `executor` holds the relations and runs the write plan.
/// - `actions` yields the commit action relations in write order.
/// - `path` is the destination JSON file URL.
#[internal_api]
pub(crate) fn write_commit_json_declarative(
    executor: &dyn ScopedPlanExecutor,
    actions: impl IntoIterator<Item = RelationRef>,
    path: Url,
) -> KernelResult<FileMeta> {
    let actions = Vec::from_iter(actions.into_iter().map(PlanBuilder::relation_source));
    let schema = actions
        .first()
        .ok_or_else(|| KernelError::generic("Commit requires at least one action relation"))?
        .schema()
        .clone();
    let write = WriteJson::new(schema, path.clone()).with_ordered(true);
    let plan = PlanBuilder::write_json(actions, write)?
        .project_file_meta()?
        .build()?;
    let file_meta: FileMeta = executor.execute_plan_into(plan)?;
    debug_assert_eq!(file_meta.location, path);
    Ok(file_meta)
}

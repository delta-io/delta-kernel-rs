use delta_kernel_derive::internal_api;
use url::Url;

use crate::plans::ir::nodes::WriteJson;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::{FileMeta, KernelResult};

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
    let plan = PlanBuilder::write_json(
        actions.into_iter().map(PlanBuilder::relation_source),
        WriteJson::new(path.clone()).with_ordered(true),
    )?
    .project_file_meta()?
    .build()?;
    let file_meta: FileMeta = executor.execute_plan_into(plan)?;
    debug_assert_eq!(file_meta.location, path);
    Ok(file_meta)
}

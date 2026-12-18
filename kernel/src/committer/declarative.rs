use delta_kernel_derive::internal_api;
use url::Url;

use crate::coroutine::kernel::{
    Channel, StaticWorkflow, drive_with_plan_executor, execute_query_plan_into, static_workflow,
};
use crate::plans::ir::nodes::WriteJson;
use crate::plans::{PlanBuilder, PlanExecutor, RelationRef};
use crate::{FileMeta, KernelResult};

/// Writes out ordered [`RelationRef`] inputs as JSON and returns metadata for the written file.
///
/// - `executor` holds the relations and runs the write plan.
/// - `actions` yields the commit action relations in write order.
/// - `path` is the destination JSON file URL.
#[internal_api]
pub(crate) fn write_commit_json_declarative(
    executor: &dyn PlanExecutor,
    actions: impl IntoIterator<Item = RelationRef>,
    path: Url,
) -> KernelResult<FileMeta> {
    let workflow = write_commit_json_declarative_workflow(actions, path);
    drive_with_plan_executor(executor, workflow)
}

/// Returns a lazy workflow for [`write_commit_json_declarative`].
///
/// This function collects relation handles at construction. The workflow builds the plan when
/// first driven. The connector must execute the plan in the scope that owns the input relations.
#[internal_api]
pub(crate) fn write_commit_json_declarative_workflow(
    actions: impl IntoIterator<Item = RelationRef>,
    path: Url,
) -> StaticWorkflow<FileMeta> {
    let actions = Vec::from_iter(actions);
    static_workflow!(|channel| write_commit_json_declarative_with_channel(channel, actions, path))
}

pub(super) async fn write_commit_json_declarative_with_channel(
    channel: &Channel,
    actions: impl IntoIterator<Item = RelationRef>,
    path: Url,
) -> KernelResult<FileMeta> {
    let plan = PlanBuilder::write_json(
        actions.into_iter().map(PlanBuilder::relation_source),
        WriteJson::new(path.clone()).with_ordered(true),
    )?
    .project_file_meta()?
    .build()?;
    let file_meta: FileMeta = execute_query_plan_into(channel, plan).await?;
    debug_assert_eq!(file_meta.location, path);
    Ok(file_meta)
}

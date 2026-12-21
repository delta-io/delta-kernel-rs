use delta_kernel_derive::internal_api;
use url::Url;

use crate::plans::ir::nodes::WriteJson;
use crate::plans::{PlanBuilder, PlanExecutor, PlanExecutorExt, RelationRef};
use crate::utils::invariant_assert_eq;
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
    let plan = PlanBuilder::write_json(
        actions.into_iter().map(PlanBuilder::relation_source),
        WriteJson::new(path.clone()).with_ordered(true),
    )?
    .project_file_meta()?
    .build()?;
    let file_meta: FileMeta = executor.execute_plan_into(plan)?;
    invariant_assert_eq!(
        file_meta.location,
        path,
        "commit executor returned file location different from the requested path",
    );
    Ok(file_meta)
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use rstest::rstest;
    use test_utils::LoggingTest;

    use super::*;
    use crate::Engine;
    use crate::actions::LOG_COMMIT_INFO_SCHEMA;
    use crate::engine::sync::SyncEngine;
    use crate::plans::{Operation, PlanResult};
    use crate::schema::ToSchema;

    struct ReturnedLocation(Url);

    impl PlanExecutor for ReturnedLocation {
        fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
            assert!(matches!(op, Operation::QueryPlan(_)));
            let batch = SyncEngine::new()
                .evaluation_handler()
                .create_many(
                    FileMeta::schema_ref().clone(),
                    vec![vec![self.0.as_str().into(), 1i64.into(), 0i64.into()]],
                )
                .expect("file metadata fixture must match its schema");
            Ok(PlanResult::Data(Box::new(std::iter::once(Ok(batch)))))
        }
    }

    #[rstest]
    #[case::matching("expected.json")]
    #[case::unexpected("unexpected.json")]
    fn commit_output_invariant_checks_executor_location(#[case] filename: &str) {
        // GIVEN: An executor that may return metadata for a different output path.
        let logs = LoggingTest::new();
        let requested = Url::parse("memory:///expected.json").unwrap();
        let returned = requested.join(filename).unwrap();
        let executor = ReturnedLocation(returned.clone());
        let actions = [RelationRef::new("actions", LOG_COMMIT_INFO_SCHEMA.clone())];

        // WHEN: The commit path consumes the executor's file metadata.
        let result = catch_unwind(AssertUnwindSafe(|| {
            write_commit_json_declarative(&executor, actions, requested.clone())
        }));

        // THEN: Mismatches panic in debug and are diagnosed without gating release execution.
        if returned != requested && cfg!(debug_assertions) {
            let panic = result.unwrap_err();
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(message.contains("commit executor returned file location"));
            assert!(message.contains(&format!("{returned:?}")));
            assert!(message.contains(&format!("{requested:?}")));
        } else {
            assert_eq!(result.unwrap().unwrap().location, returned);
        }
        if returned != requested {
            assert!(
                logs.logs()
                    .contains("commit executor returned file location")
            );
        } else {
            assert!(!logs.logs().contains("Invariant violated:"));
        }
    }
}

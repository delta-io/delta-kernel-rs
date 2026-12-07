//! Matches deletion-vector descriptors to their scan rows and prepares replacement file actions.

use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::file_stats::FileTotals;
use super::prepare::project_to_actions;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{ADD_NAME, ADD_SCHEMA, REMOVE_NAME};
use crate::crc::size_to_u64;
use crate::expressions::{
    Expression, Predicate, UnaryExpressionOp, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, PlanExecutorExt, RelationRef, ScopedPlanExecutor};
use crate::scan::scan_row_schema;
use crate::schema::{DataType, SchemaRef, StructField, ToSchema, lazy_schema_ref, schema_ref};
use crate::transaction::actions::build_remove_action_projection;
use crate::{KernelError, KernelResult};

pub(super) static DESCRIPTOR_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null "path": STRING,
    not_null "deletionVector": (DeletionVectorDescriptor::to_schema()),
};

/// Matches each staging call independently so a file from another call cannot satisfy a descriptor.
pub(super) fn match_updates(
    executor: &dyn ScopedPlanExecutor,
    updates: &[(RelationRef, RelationRef)],
    check_uniqueness: bool,
) -> KernelResult<(Option<RelationRef>, FileTotals)> {
    if updates.is_empty() {
        return Ok((None, FileTotals::default()));
    }
    let inputs = updates
        .iter()
        .map(|(descriptors, files)| match_files(descriptors, files))
        .collect::<KernelResult<Vec<_>>>()?;
    let plan = PlanBuilder::union_all(inputs)?.build()?;
    let matches = executor.execute_and_retain("dv_matches", plan)?;

    let summary = PlanBuilder::relation_source(matches.clone())
        .project(
            Expression::struct_from([MatchError::project(check_uniqueness), col!("file.size")]),
            schema_ref! { nullable "error": (MatchError::to_schema()), nullable "size": LONG },
        )?
        .aggregate_ungrouped(|agg| {
            agg.count_star()
                .first_non_null(column_name!("error"))
                .sum(column_name!("size"))
        })?
        .build()?;
    let summary: MatchSummary = executor.execute_plan_into(summary)?;
    if let Some(error) = summary.error {
        return Err(error.into_kernel_error(check_uniqueness));
    }
    let count = u64::try_from(summary.count)
        .map_err(|_| KernelError::internal_error("Negative DV update count"))?;
    let bytes = size_to_u64(summary.size.unwrap_or_default())?;
    Ok(((count > 0).then_some(matches), FileTotals { count, bytes }))
}

#[derive(ToSchema, TryFromStructData)]
struct MatchSummary {
    count: i64,
    error: Option<MatchError>,
    size: Option<i64>,
}

#[derive(ToSchema, TryFromStructData)]
struct MatchError {
    path: Option<String>,
    descriptors: i64,
    files: i64,
    invalid_descriptor: bool,
    same_id: bool,
}

impl MatchError {
    fn project(check_uniqueness: bool) -> Expression {
        let mut valid_storage_types = vec![lit("i"), lit("p"), lit("u")];
        if cfg!(feature = "adaptive-metadata-in-dev") {
            valid_storage_types.push(lit("r"));
        }
        let invalid_descriptor = Predicate::or_from([
            col!("newDv.storageType").is_null(),
            Predicate::not(Predicate::or_from(
                valid_storage_types
                    .into_iter()
                    .map(|ty| col!("newDv.storageType").eq(ty)),
            )),
            col!("newDv.pathOrInlineDv").is_null(),
            col!("newDv.sizeInBytes").is_null(),
            col!("newDv.cardinality").is_null(),
        ]);
        // Only storage type, path and offset identify a deletion vector.
        let same_id =
            Predicate::and_from(["storageType", "pathOrInlineDv", "offset"].map(|field| {
                Predicate::not(
                    Expression::column(["newDv", field]).distinct(Expression::column([
                        "file",
                        "deletionVector",
                        field,
                    ])),
                )
            }));
        let invalid_match = Predicate::or_from([
            col!("path").is_null(),
            col!("descriptors").ne(lit(1i64)),
            col!("files").ne(lit(1i64)),
            invalid_descriptor.clone(),
            col!("wideStats").is_null(),
            Predicate::and(Predicate::literal(check_uniqueness), same_id.clone()),
        ]);
        Expression::struct_with_nullability_from(
            [
                col!("path"),
                col!("descriptors"),
                col!("files"),
                Expression::from(invalid_descriptor),
                Expression::from(same_id),
            ],
            Expression::from(invalid_match),
        )
    }

    fn into_kernel_error(self, check_uniqueness: bool) -> KernelError {
        let path = self.path.as_deref().unwrap_or("<null>");
        let reason = if self.descriptors != 1 || self.files != 1 || self.path.is_none() {
            format!(
                "Number of matched DV files does not match number of new DV descriptors for '{path}': {} files, {} descriptors",
                self.files, self.descriptors
            )
        } else if self.invalid_descriptor {
            format!("Invalid deletion vector descriptor for '{path}'")
        } else if check_uniqueness && self.same_id {
            format!(
                "Transaction contains AddFile and RemoveFile actions for path '{path}' with the same deletion vector ID"
            )
        } else {
            format!(
                "update_deletion_vectors: stats for {path} is missing numRecords or it is not a non-negative integer"
            )
        };
        KernelError::invalid_transaction_state(reason)
    }
}

fn match_files(descriptors: &RelationRef, files: &RelationRef) -> KernelResult<PlanBuilder> {
    let schema = schema_ref! {
        nullable "path": STRING,
        nullable "descriptorRow": BOOLEAN,
        nullable "newDv": (DeletionVectorDescriptor::to_schema()),
        nullable "file": (scan_row_schema()),
    };
    let descriptor_source = PlanBuilder::relation_source(descriptors.clone());
    let files = PlanBuilder::relation_source(files.clone()).semi_join(
        descriptor_source.clone(),
        [column_name!("path")],
        [column_name!("path")],
    )?;
    let descriptors = descriptor_source.project(
        Expression::struct_from([
            col!("path"),
            lit(true),
            col!("deletionVector"),
            null_lit(scan_row_schema()),
        ]),
        schema.clone(),
    )?;
    let file = Expression::struct_from(
        scan_row_schema()
            .fields()
            .map(|f| Expression::column([f.name()])),
    );
    let files = files.project(
        Expression::struct_from([
            col!("path"),
            null_lit(DataType::BOOLEAN),
            null_lit(DeletionVectorDescriptor::to_schema()),
            file,
        ]),
        schema,
    )?;
    PlanBuilder::union_all([descriptors, files])?
        .aggregate_by([column_name!("path")], |agg| {
            agg.aggregate_as(Agg::count(column_name!("descriptorRow")), "descriptors")
                .aggregate_as(Agg::count(column_name!("file")), "files")
                .first_non_null(column_name!("newDv"))
                .first_non_null(column_name!("file"))
        })?
        .filter(col!("descriptors").gt(lit(0i64)))?
        .project_patch(|patch| {
            patch.append(
                StructField::nullable("wideStats", DataType::STRING),
                Expression::unary(UnaryExpressionOp::WidenFileStats, col!("file.stats")),
            )
        })
}

pub(super) fn actions(
    matches: &RelationRef,
    timestamp: i64,
    data_change: bool,
    adaptive_metadata: bool,
) -> KernelResult<[PlanBuilder; 2]> {
    let input = PlanBuilder::relation_source(matches.clone());
    let remove_input = input.clone().project(col!("file"), scan_row_schema())?;
    let remove = project_to_actions(
        remove_input,
        REMOVE_NAME,
        build_remove_action_projection(timestamp, data_change, false, adaptive_metadata),
    )?;
    let add = Expression::struct_from(ADD_SCHEMA.fields().map(
        |field| match field.name().as_str() {
            "dataChange" => lit(data_change),
            "stats" => col!("wideStats"),
            "deletionVector" => col!("newDv"),
            name @ ("partitionValues"
            | "tags"
            | "clusteringProvider"
            | "baseRowId"
            | "defaultRowCommitVersion") => {
                Expression::column(["file", "fileConstantValues", name])
            }
            name @ ("path" | "size" | "modificationTime") => Expression::column(["file", name]),
            _ => null_lit(field.data_type().clone()),
        },
    ));
    Ok([remove, project_to_actions(input, ADD_NAME, add)?])
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use serde_json::json;
    use test_utils::read_actions_from_commit;
    use url::Url;

    use super::*;
    use crate::committer::FileSystemCommitter;
    use crate::engine::sync::SyncEngine;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::metrics::MetricEvent;
    use crate::transaction::create_table::create_table;
    use crate::transaction::declarative::test_utils::stage_rows;
    use crate::transaction::{Declarative, UpdateTableOperation};
    use crate::unit_test_utils::{CapturingReporter, install_thread_local_metrics_reporter};
    use crate::{Result, Snapshot};

    const NEW_DV: (&str, &str) = ("i", "new");

    #[rstest]
    #[case::replace(
        "f",
        1,
        NEW_DV,
        r#"{"numRecords":2,"unknown":123456789.123456789123456789}"#,
        None
    )]
    #[case::missing("absent", 1, NEW_DV, "{}", Some("Number of matched DV files"))]
    #[case::duplicate_descriptor("f", 2, NEW_DV, "{}", Some("2 descriptors"))]
    #[case::invalid_stats("f", 1, NEW_DV, r#"{"unknown":12}"#, Some("missing numRecords"))]
    #[case::negative_count("f", 1, NEW_DV, r#"{"numRecords":-1}"#, Some("non-negative integer"))]
    #[case::fractional_count("f", 1, NEW_DV, r#"{"numRecords":2.5}"#, Some("non-negative integer"))]
    #[case::string_count("f", 1, NEW_DV, r#"{"numRecords":"2"}"#, Some("non-negative integer"))]
    #[case::invalid_descriptor(
        "f", 1, ("x", "new"), r#"{"numRecords":2}"#,
        Some("Invalid deletion vector descriptor for 'f'")
    )]
    #[case::same_dv_identity(
        "f", 1, ("i", "old"), r#"{"numRecords":2}"#,
        Some("AddFile and RemoveFile actions for path 'f' with the same deletion vector ID")
    )]
    fn updates_only_matched_files(
        #[case] descriptor_path: &str,
        #[case] descriptor_count: usize,
        #[case] replacement: (&str, &str),
        #[case] stats: &str,
        #[case] expected_error: Option<&str>,
    ) -> Result<()> {
        // GIVEN: A DV-enabled table and a scan relation containing one candidate and an unrelated
        // file.
        let dir = tempfile::tempdir().map_err(KernelError::from)?;
        let url = Url::from_directory_path(dir.path()).unwrap();
        let engine = SyncEngine::new();
        let executor = SyncPlanExecutor::default().get_scoped();
        create_table(
            url.as_str(),
            schema_ref! {nullable "id": LONG},
            "test",
            true,
        )
        .with_table_properties([("delta.enableDeletionVectors", "true")])
        .build(&engine, Box::new(FileSystemCommitter::new()))?
        .commit(&engine)?
        .unwrap_committed();
        let snapshot = Snapshot::builder_for(url.clone()).build(&engine)?;
        let reporter = Arc::new(CapturingReporter::default());
        let _guard = install_thread_local_metrics_reporter(reporter.clone());
        let mut txn = snapshot
            .update_table(UpdateTableOperation::Write, "test", true)
            .with_execution_mode::<Declarative>()
            .build(&engine, Box::new(FileSystemCommitter::new()))?;
        let old = json!({"storageType":"i","pathOrInlineDv":"old","sizeInBytes":3,"cardinality":1});
        let (storage_type, dv_path) = replacement;
        let new = json!({
            "storageType": storage_type, "pathOrInlineDv": dv_path,
            "sizeInBytes": 3, "cardinality": 2
        });
        let file = json!({"path":"f","size":3,"modificationTime":1,"stats":stats,"deletionVector":old,
            "fileConstantValues":{"partitionValues":{},"tags":{"tag":"A"},"baseRowId":42,"defaultRowCommitVersion":1}});
        let descriptors = stage_rows(
            &executor,
            DESCRIPTOR_SCHEMA.clone(),
            std::iter::repeat_n(
                json!({"path":descriptor_path,"deletionVector":new}),
                descriptor_count,
            ),
        )?;
        let files = stage_rows(
            &executor,
            scan_row_schema(),
            [file, json!({"path":"unrelated"})],
        )?;

        // WHEN: Matching and validation run in the executor that owns the staged relations.
        txn.update_deletion_vectors_ref(descriptors, files)?;
        let result = txn.commit_declarative(&engine, &executor);

        // THEN: A failed validation leaves the commit absent. A replacement retains the logical
        // file's constants and widens its statistics without rounding unknown numeric fields.
        if let Some(expected) = expected_error {
            let error = result.unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            assert!(
                !dir.path()
                    .join("_delta_log/00000000000000000001.json")
                    .exists()
            );
        } else {
            let version = result?.unwrap_committed().commit_version();
            let metrics = reporter
                .events()
                .into_iter()
                .find_map(|event| match event {
                    MetricEvent::TransactionCommitSuccess(metrics) => Some(metrics),
                    _ => None,
                })
                .unwrap();
            assert_eq!(metrics.num_dv_updates, 1);
            assert_eq!((metrics.num_add_files, metrics.num_remove_files), (0, 0));
            assert_eq!(
                (metrics.add_files_bytes, metrics.remove_files_bytes),
                (0, 0)
            );
            let adds = read_actions_from_commit(&url, version, "add").unwrap();
            let removes = read_actions_from_commit(&url, version, "remove").unwrap();
            assert_eq!(adds.len(), 1);
            assert_eq!(removes.len(), 1);
            let add = &adds[0];
            let remove = &removes[0];
            assert_eq!(add["deletionVector"], new);
            assert_eq!(remove["deletionVector"], old);
            assert_eq!(add["baseRowId"], 42);
            assert_eq!(add["tags"]["tag"], "A");
            assert_eq!(remove["stats"], stats);
            let widened = add["stats"].as_str().unwrap();
            assert!(widened.contains(r#""tightBounds":false"#));
            assert!(widened.contains("123456789.123456789123456789"));
        }
        Ok(())
    }
}

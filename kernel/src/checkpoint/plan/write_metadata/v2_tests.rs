use ::test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};
use rstest::rstest;

use super::*;
use crate::Snapshot;
use crate::actions::{
    CheckpointMetadata, DOMAIN_METADATA_FIELD, METADATA_FIELD, PROTOCOL_FIELD,
    SET_TRANSACTION_FIELD, SetTransaction,
};
use crate::arrow::record_batch::RecordBatch;
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt as _};
use crate::engine::sync::SyncEngine;
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{Scalar, TryFromStructRows as _};
use crate::last_checkpoint_hint::HintAction;
use crate::plans::{Operation, PlanExecutor, ScopedPlanExecutor};
use crate::schema::schema_ref;

fn execute(executor: &dyn PlanExecutor, plan: Plan) -> KernelResult<Vec<RecordBatch>> {
    executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?
        .map(|batch| batch?.try_into_record_batch())
        .collect()
}

fn assert_rows(
    executor: &dyn PlanExecutor,
    plan: Plan,
    rows: Vec<Vec<Scalar>>,
) -> KernelResult<()> {
    let expected = PlanBuilder::values(plan.schema.clone(), rows)?.build()?;
    assert_eq!(execute(executor, plan)?, execute(executor, expected)?);
    Ok(())
}

fn file_results(
    executor: &dyn ScopedPlanExecutor,
    name: &str,
    rows: Vec<Vec<Scalar>>,
) -> KernelResult<RelationRef> {
    executor.execute_and_retain(
        name,
        PlanBuilder::values(
            schema_ref! {
                not_null "path": STRING,
                not_null "size": LONG,
                not_null "file_modification": LONG,
            },
            rows,
        )?
        .build()?,
    )
}

#[rstest]
#[case::v2_classic(Some("classic"))]
#[case::v2_parquet(Some("parquet"))]
#[tokio::test]
async fn checkpoint_statistics_match_reconciliation_and_write_results(
    #[case] manifest_format: Option<&str>,
    #[values(0, 3)] files: usize,
) -> KernelResult<(), Box<dyn std::error::Error>> {
    let v2 = manifest_format.is_some();
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_features(if v2 {
            FeatureSet::new().v2_checkpoint()
        } else {
            FeatureSet::new()
        })
        .with_data(files, 1)
        .build()
        .unwrap();
    let engine = SyncEngine::new_with_store(table.store().clone());
    let executor = SyncPlanExecutor::new(Some(table.store().clone())).get_scoped();
    let snapshot = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    let mut writer = snapshot.create_checkpoint_writer(&engine)?;
    writer.v2_checkpoint_config = V2CheckpointConfig::WithSidecar {
        file_actions_per_sidecar_hint: None,
    };
    let legacy = writer.checkpoint_data(&engine)?;
    let legacy_state = legacy.state();
    for batch in legacy {
        batch?;
    }
    assert!(legacy_state.is_exhausted());
    assert_eq!(legacy_state.add_actions_count(), files as i64);

    let (actions, content_counts, sidecars, sidecar_count, sidecar_bytes) = {
        let (content, non_content) = writer.declarative_v2_checkpoint_data_plans(&engine)?;
        let content = executor.execute_and_retain("content", content)?;
        let actions = executor.execute_and_retain("non-content", non_content)?;
        let counts = executor.execute_and_retain(
            "content-counts",
            action_counts(PlanBuilder::relation_source(content.clone()), true)?.build()?,
        )?;
        assert_rows(
            &executor,
            PlanBuilder::relation_source(counts.clone()).build()?,
            vec![vec![(files as i64).into(), (files as i64).into()]],
        )?;
        // File boundaries do not determine action counts: three adds span two sidecars.
        let descriptors = if files == 0 {
            vec![]
        } else {
            vec![
                vec!["a.parquet".into(), 128i64.into(), 5i64.into()],
                vec!["b.parquet".into(), 256i64.into(), 6i64.into()],
            ]
        };
        let sidecar_count = descriptors.len() as i64;
        let sidecar_bytes = if files == 0 { 0i64 } else { 384i64 };
        let sidecars = file_results(&executor, "sidecars", descriptors)?;
        let expected = if files == 0 {
            vec![]
        } else {
            vec![
                vec![Scalar::Struct(
                    Sidecar::new("a.parquet".into(), 128, 5, None).into(),
                )],
                vec![Scalar::Struct(
                    Sidecar::new("b.parquet".into(), 256, 6, None).into(),
                )],
            ]
        };
        assert_rows(
            &executor,
            CheckpointWriter::declarative_sidecar_actions_plan(sidecars.clone())?,
            expected,
        )?;
        let actions = executor.execute_and_retain(
            "manifest",
            writer.declarative_v2_checkpoint_manifest_plan(
                actions,
                sidecars.clone(),
                counts.clone(),
                content.schema(),
            )?,
        )?;
        (
            actions,
            Some(counts),
            Some(sidecars),
            sidecar_count,
            sidecar_bytes,
        )
    };
    let uuid_root = v2 && manifest_format != Some("classic");
    let root_path = if let Some(format) = manifest_format.filter(|_| uuid_root) {
        format!(
            "{:020}.checkpoint.00000000-0000-0000-0000-000000000001.{format}",
            writer.version
        )
    } else {
        format!("{:020}.checkpoint.parquet", writer.version)
    };
    let root_meta = FileMeta::new(
        writer.snapshot.log_segment().log_root.join(&root_path)?,
        17,
        1024,
    );
    let root = file_results(
        &executor,
        "root",
        vec![vec![root_path.clone().into(), 1024i64.into(), 17i64.into()]],
    )?;
    let checkpoint_schema = actions.schema().clone();
    let prefetch = if uuid_root {
        execute(
            &executor,
            CheckpointWriter::declarative_last_checkpoint_prefetch_plan(actions.clone())?,
        )?
    } else {
        vec![]
    };
    let counts = PlanBuilder::union_all([
        PlanBuilder::relation_source(content_counts.unwrap()),
        action_counts(PlanBuilder::relation_source(actions), false)?,
    ])?;
    let plan = checkpoint_totals(counts, sidecars, Some(root))?.build()?;
    let batches = execute(&executor, plan)?;
    assert_eq!(batches.len(), 1);
    let statistics = LastCheckpointHintStats::collect_batches(
        batches
            .into_iter()
            .map(|batch| Ok(Box::new(ArrowEngineData::new(batch)) as Box<dyn crate::EngineData>)),
    )?;
    let prefetch_rows =
        if uuid_root {
            CheckpointHintActions::collect_batches(prefetch.into_iter().map(|batch| {
                Ok(Box::new(ArrowEngineData::new(batch)) as Box<dyn crate::EngineData>)
            }))?
            .into_hint()?
        } else {
            LastCheckpointV2::default()
        };
    let bytes = writer.serialize_checkpoint_hint(
        &statistics,
        &root_meta,
        checkpoint_schema.clone(),
        prefetch_rows,
    )?;
    assert!(bytes.starts_with(br#"{"version":1,"size":"#));
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert!(value["checksum"].is_null());
    assert!(value.get("checkpointFiles").is_none());
    let hint: LastCheckpointHint = serde_json::from_slice(&bytes)?;
    assert_eq!(hint.version, writer.snapshot.version());
    assert_eq!(hint.size, legacy_state.actions_count() + sidecar_count);
    assert_eq!(hint.parts, None);
    assert_eq!(hint.size_in_bytes, Some(1024 + sidecar_bytes));
    assert_eq!(hint.num_of_add_files, Some(files as i64));
    assert_eq!(hint.checkpoint_schema, Some(checkpoint_schema.clone()));
    assert!(hint.applies_to(&[ParsedLogPath::new(root_meta.clone()).unwrap()]));
    if uuid_root {
        let locator = hint.v2_checkpoint.unwrap();
        assert_eq!(locator.path, root_path);
        assert_eq!(locator.size_in_bytes, Some(1024));
        assert_eq!(locator.modification_time, Some(17));
        let sidecars = locator.sidecar_files.unwrap();
        assert_eq!(sidecars.len() as i64, sidecar_count);
        if files != 0 {
            assert_eq!(
                sidecars,
                vec![
                    Sidecar::new("a.parquet".into(), 128, 5, None),
                    Sidecar::new("b.parquet".into(), 256, 6, None),
                ]
            );
        }
        let non_content = locator.non_file_actions.unwrap();
        assert_eq!(non_content.len(), 3);
        let metadata = non_content
            .iter()
            .find_map(|action| match action {
                HintAction::CheckpointMetadata(metadata) => Some(metadata),
                _ => None,
            })
            .unwrap();
        assert_eq!(metadata.version, writer.version);
        let tags = metadata.tags.as_ref().unwrap();
        assert_eq!(tags["sidecarNumActions"], files.to_string());
        assert_eq!(tags["numOfAddFiles"], files.to_string());
        assert_eq!(tags["sidecarSizeInBytes"], sidecar_bytes.to_string());
        let schema: StructType = serde_json::from_str(&tags[SIDECAR_FILE_SCHEMA_TAG])?;
        assert_eq!(
            schema
                .fields()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["add", "remove"]
        );
    } else {
        assert_eq!(hint.v2_checkpoint, None);
    }
    Ok(())
}

#[rstest]
fn prefetch_lists_are_complete_or_omitted(
    #[values(0, 27, 28)] transaction_count: usize,
    #[values(0, 30, 31)] sidecar_count: usize,
) -> KernelResult<()> {
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .build()
        .unwrap();
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root())
        .build(&engine)
        .unwrap();
    let executor = SyncPlanExecutor::new(None).get_scoped();
    let schema = Arc::new(schema! {
        (&SET_TRANSACTION_FIELD),
        (&SIDECAR_FIELD),
        (&CHECKPOINT_METADATA_FIELD),
        (&PROTOCOL_FIELD),
        (&METADATA_FIELD),
        (&DOMAIN_METADATA_FIELD),
    });
    let action_row = |name: &str, action: Scalar| -> Vec<Scalar> {
        schema
            .fields()
            .map(|field| {
                if field.name() == name {
                    action.clone()
                } else {
                    Scalar::null(field.data_type().clone())
                }
            })
            .collect()
    };
    let mut rows = vec![
        action_row(
            "protocol",
            snapshot.table_configuration().protocol().clone().into(),
        ),
        action_row(
            "metaData",
            snapshot.table_configuration().metadata().clone().into(),
        ),
        action_row(
            "checkpointMetadata",
            CheckpointMetadata {
                version: 7,
                tags: None,
            }
            .into(),
        ),
    ];
    for index in 0..transaction_count {
        rows.push(action_row(
            "txn",
            SetTransaction {
                app_id: format!("app-{index}"),
                version: index as i64,
                last_updated: Some(17),
            }
            .into(),
        ));
    }
    for index in 0..sidecar_count {
        rows.push(action_row(
            "sidecar",
            Sidecar::new(format!("{index}.parquet"), 128, 17, None).into(),
        ));
    }
    let manifest =
        executor.execute_and_retain("manifest", PlanBuilder::values(schema, rows)?.build()?)?;
    let batches = execute(
        &executor,
        CheckpointWriter::declarative_last_checkpoint_prefetch_plan(manifest)?,
    )?;
    let hint = CheckpointHintActions::collect_batches(
        batches
            .into_iter()
            .map(|batch| Ok(Box::new(ArrowEngineData::new(batch)) as Box<dyn crate::EngineData>)),
    )?
    .into_hint()?;
    let non_content_count = 3 + transaction_count;
    assert_eq!(
        hint.non_file_actions.as_ref().map(Vec::len),
        (non_content_count <= 30).then_some(non_content_count)
    );
    assert_eq!(
        hint.sidecar_files.as_ref().map(Vec::len),
        (sidecar_count <= 30).then_some(sidecar_count)
    );
    if let Some(actions) = hint.non_file_actions {
        assert_eq!(
            actions
                .iter()
                .filter(|action| matches!(action, HintAction::CheckpointMetadata(_)))
                .count(),
            1
        );
        assert_eq!(
            actions
                .iter()
                .filter(|action| matches!(action, HintAction::Txn(_)))
                .count(),
            transaction_count
        );
    }
    if let Some(sidecars) = hint.sidecar_files {
        let mut actual = sidecars
            .into_iter()
            .map(|sidecar| sidecar.path)
            .collect::<Vec<_>>();
        let mut expected = (0..sidecar_count)
            .map(|index| format!("{index}.parquet"))
            .collect::<Vec<_>>();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
    }
    Ok(())
}

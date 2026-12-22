use std::sync::Arc;

use ::test_utils::add_commit;
use ::test_utils::table_builder::{
    DataLayoutConfig, FeatureSet, LogState, TableConfig, TestTableBuilder, checkpoint_json_stats,
    checkpoint_struct_stats, no_checkpoint_stats,
};
use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::actions::{Add, LOG_ADD_SCHEMA};
use crate::arrow::array::{Array, ArrayRef, BooleanArray, StringArray, StructArray};
use crate::arrow::compute::filter_record_batch;
use crate::arrow::datatypes::{DataType as ArrowDataType, Schema as ArrowSchema};
use crate::arrow::json::WriterBuilder;
use crate::arrow::json::writer::JsonArray;
use crate::arrow::record_batch::RecordBatch;
use crate::arrow::util::pretty::pretty_format_batches;
use crate::crc::Crc;
use crate::engine::DelegatingEngine;
use crate::engine::arrow_conversion::TryIntoArrow as _;
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::sync::SyncEngine;
use crate::expressions::{Predicate as Pred, column_name, expr};
use crate::metrics::{CheckpointSource, ReplayBase, ScanPlanOutcome};
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::object_store::ObjectStoreExt as _;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::object_store::memory::InMemory;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::object_store::path::Path;
use crate::plans::ir::nodes::Operator;
use crate::plans::{Operation as PlanOperation, Plan, PlanBuilder, RelationRef};
use crate::scan::{PartitionValuesOptions, Scan, StatsOptions, StructStats};
use crate::schema::{SchemaRef, StructType};
use crate::struct_patch::project_struct_preserving_nulls;
#[cfg(feature = "adaptive-metadata-in-dev")]
use crate::unit_test_utils::adaptive_metadata_fixtures::{
    commit_files, create_adaptive_metadata_table,
};
use crate::unit_test_utils::{assert_scan_plan_metrics, load_test_table};
use crate::{Engine, Error, KernelResult, PredicateRef, Result, Snapshot, Version};

// Normalizes metadata for comparison: the imperative path splits fields between the data batch
// and fileConstantValues, while the declarative path returns them in an add struct.
fn normalized_metadata_batch(
    field: impl Fn(&str) -> ArrayRef,
    json_stats: Option<ArrayRef>,
    stats_parsed: Option<ArrayRef>,
    partitions_parsed: Option<ArrayRef>,
) -> KernelResult<RecordBatch> {
    let mut columns = vec![
        ("path", field("path")),
        ("size", field("size")),
        ("modificationTime", field("modificationTime")),
    ];
    if let Some(stats) = json_stats {
        columns.push(("stats", stats));
    }
    columns.extend([
        ("partitionValues", field("partitionValues")),
        ("deletionVector", field("deletionVector")),
        ("baseRowId", field("baseRowId")),
        ("defaultRowCommitVersion", field("defaultRowCommitVersion")),
        ("tags", field("tags")),
        ("clusteringProvider", field("clusteringProvider")),
    ]);
    if let Some(stats) = stats_parsed {
        columns.push(("stats_parsed", stats));
    }
    if let Some(partitions) = partitions_parsed {
        columns.push(("partitionValues_parsed", partitions));
    }
    Ok(RecordBatch::try_from_iter(columns)?)
}

fn imperative_metadata(scan: Scan, engine: &dyn Engine) -> Result<Vec<RecordBatch>> {
    let mut batches = vec![];
    for metadata in scan.scan_metadata(engine)? {
        let (data, selection) = metadata?.scan_files.into_parts();
        let batch = filter_record_batch(
            &data.try_into_record_batch()?,
            &BooleanArray::from(selection),
        )
        .map_err(KernelError::from)?;
        if batch.num_rows() == 0 {
            continue;
        }
        let constants = batch
            .column_by_name("fileConstantValues")
            .expect("file constants")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("file constants struct");
        batches.push(normalized_metadata_batch(
            |name| {
                batch
                    .column_by_name(name)
                    .or_else(|| constants.column_by_name(name))
                    .unwrap_or_else(|| panic!("metadata field {name}"))
                    .clone()
            },
            batch
                .column_by_name(STATS)
                .or_else(|| constants.column_by_name(STATS))
                .cloned(),
            batch.column_by_name("stats_parsed").cloned(),
            batch.column_by_name("partitionValues_parsed").cloned(),
        )?);
    }
    Ok(batches)
}

pub(super) fn declarative_metadata(
    scan: &Scan,
    engine: &dyn Engine,
) -> KernelResult<Vec<RecordBatch>> {
    let Some(plan) = scan.declarative_metadata_scan_plan(engine)? else {
        return Ok(vec![]);
    };
    declarative_plan_metadata(plan, engine)
}

fn declarative_plan_metadata(plan: Plan, engine: &dyn Engine) -> KernelResult<Vec<RecordBatch>> {
    let output_schema: ArrowSchema = plan.schema.as_ref().try_into_arrow()?;
    let batches = engine
        .plan_executor()
        .unwrap()
        .execute_op(PlanOperation::QueryPlan(plan))?
        .into_data()?;

    let mut projected = vec![];
    for batch in batches {
        let batch = batch?.try_into_record_batch()?;
        assert_eq!(batch.schema().as_ref(), &output_schema);
        if batch.num_rows() == 0 {
            continue;
        }
        let add = batch
            .column_by_name(ADD_NAME)
            .expect("add column")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("add struct");
        projected.push(normalized_metadata_batch(
            |name| {
                add.column_by_name(name)
                    .unwrap_or_else(|| panic!("add.{name}"))
                    .clone()
            },
            add.column_by_name(STATS).cloned(),
            add.column_by_name(STATS_PARSED).cloned(),
            add.column_by_name(PARTITION_VALUES_PARSED).cloned(),
        )?);
    }
    Ok(projected)
}

#[rstest]
#[case::commits(false, false, false)]
#[case::checkpoint(true, false, false)]
#[case::sidecars(true, true, false)]
#[case::crc(false, false, true)]
#[tokio::test]
async fn relation_refresh_reuses_reordered_rows_through_add_remove_and_replacement(
    #[case] checkpoint: bool,
    #[case] sidecars: bool,
    #[case] crc: bool,
    #[values("none", "name", "id")] mapping: &str,
    #[values(DataLayoutConfig::Unpartitioned, DataLayoutConfig::PartitionedAllTypes)]
    layout: DataLayoutConfig,
    #[values(false, true)] native_stats: bool,
) -> Result<()> {
    // GIVEN: a complete relation from one base source, independent of its producing scan.
    let mut log = LogState::with_latest_version(2);
    if checkpoint {
        log = log.with_checkpoint_at([1]);
    }
    if sidecars {
        log = log.with_sidecars_if_enabled(Some(1));
    }
    let mut features = FeatureSet::new().column_mapping(mapping);
    if sidecars {
        features = features.v2_checkpoint();
    }
    let table = TestTableBuilder::new()
        .with_log_state(log)
        .with_features(features)
        .with_table_config(checkpoint_struct_stats())
        .with_data_layout(layout)
        .with_data(2, 3)
        .build()
        .expect("metadata refresh fixture");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let executor = engine.plan_executor().unwrap();
    let base = Snapshot::builder_for(table.table_root())
        .at_version(1)
        .build(&engine)?;
    let produce = |snapshot: Arc<Snapshot>| -> Result<Plan> {
        let producer = snapshot
            .scan_builder()
            .with_stats(StatsOptions::all())
            .with_partition_values(PartitionValuesOptions::with_struct())
            .build()?;
        Ok(producer.declarative_metadata_scan_plan(&engine)?.unwrap())
    };
    let produced = executor.execute_and_retain("base-source", produce(base.clone())?)?;
    let batches = executor
        .execute_plan(PlanBuilder::relation_source(produced.clone()).build()?)?
        .into_data()?
        .map(|batch| batch?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, JsonArray>(Vec::new());
    writer
        .write_batches(&batches.iter().collect::<Vec<_>>())
        .map_err(KernelError::from)?;
    writer.finish().map_err(KernelError::from)?;
    let rows: Vec<Value> =
        serde_json::from_slice(&writer.into_inner()).map_err(KernelError::from)?;
    let produced = if crc {
        // Populate a complete allFiles CRC; checksum writes retain aggregate metadata only.
        let all_files = rows
            .iter()
            .map(|row| serde_json::from_value::<Add>(row[ADD_NAME].clone()))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(KernelError::from)?;
        let base = Arc::new(Snapshot::new_with_crc(
            base.log_segment().clone(),
            base.table_configuration().clone(),
            Some(Arc::new(Crc {
                version: 1,
                all_files: Some(all_files),
                ..Default::default()
            })),
            false, /* built_as_latest */
            false, /* skipped_new_checkpoints */
        )?);
        let plan = produce(base)?;
        assert!(
            plan.nodes
                .iter()
                .any(|node| matches!(node.op, Operator::Values(_)))
        );
        assert!(
            plan.nodes
                .iter()
                .all(|node| !matches!(node.op, Operator::ScanJson(_) | Operator::ScanParquet(_)))
        );
        executor.execute_and_retain("crc-base-source", plan)?
    } else {
        produced
    };
    let removed = rows[0][ADD_NAME]["path"].clone();
    let mut replacement = rows[1][ADD_NAME].clone();
    let payload = replacement.as_object_mut().unwrap();
    payload.remove(STATS_PARSED);
    payload.remove(PARTITION_VALUES_PARSED);
    payload.insert("tags".into(), json!({ "refresh": "replacement" }));
    payload.insert("dataChange".into(), json!(false));
    let input = reordered_refresh_input(produced, native_stats)?;
    let mut relation = executor.execute_and_retain("reordered-base", input)?;
    let mut base_version = 1;

    for target_version in 2..=4 {
        // WHEN: the tail adds a file, removes a cached file, then replaces a surviving Add.
        if target_version == 3 {
            add_commit(
                table.table_root(),
                table.store().as_ref(),
                3,
                json!({ "remove": { "path": removed, "dataChange": false } }).to_string(),
            )
            .await
            .expect("fixture remove commit");
        } else if target_version == 4 {
            add_commit(
                table.table_root(),
                table.store().as_ref(),
                4,
                json!({ "add": replacement }).to_string(),
            )
            .await
            .expect("fixture replacement commit");
        }
        let target = Snapshot::builder_for(table.table_root())
            .at_version(target_version)
            .build(&engine)?;
        let plan = target
            .clone()
            .plan_metadata_refresh(
                &engine,
                base_version,
                relation.clone(),
                StatsOptions::all_struct(),
                PartitionValuesOptions::with_struct(),
            )?
            .expect("the relation and complete tail support incremental refresh");

        // THEN: the plan reads the retained relation and only this interval's JSON commit.
        let mut relation_sources = 0;
        let mut commits = Vec::new();
        for node in &plan.nodes {
            match &node.op {
                Operator::RelationSource(source) => {
                    assert_eq!(source.id(), relation.id());
                    relation_sources += 1;
                }
                Operator::ScanJson(scan) => {
                    commits.extend(scan.files.iter().map(|file| file.meta.location.to_string()));
                }
                Operator::ScanParquet(_) => panic!("refresh must not read a checkpoint"),
                _ => {}
            }
        }
        assert_eq!(relation_sources, 1);
        assert_eq!(commits.len(), 1);
        assert!(commits[0].ends_with(&format!("{target_version:020}.json")));

        // THEN: each retained result matches an independent imperative reconstruction and
        // becomes the next input without recreating the producer or its configuration.
        relation = executor.execute_and_retain("refreshed", plan)?;
        let actual = declarative_plan_metadata(
            PlanBuilder::relation_source(relation.clone()).build()?,
            &engine,
        )?;
        let expected = imperative_metadata(
            target
                .scan_builder()
                .with_stats(StatsOptions::all_struct())
                .with_partition_values(PartitionValuesOptions::with_struct())
                .build()?,
            &engine,
        )?;
        assert_metadata_eq(&actual, &without_columns(&expected, &[STATS])?, "refresh")?;
        base_version = target_version;
    }
    Ok(())
}

#[rstest]
#[case::inline("i")]
#[case::relative("u")]
#[case::absolute("p")]
#[tokio::test]
async fn relation_refresh_reconciles_deletion_vector_identities_and_null_parents(
    #[case] storage: &str,
) -> Result<()> {
    // GIVEN: one path with separate live Adds for no DV and two distinct DV identities.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(0))
        .with_features(FeatureSet::new().deletion_vectors())
        .build()
        .expect("DV relation fixture");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let executor = engine.plan_executor().unwrap();
    let (path, offset) = match storage {
        "i" => (
            "^Bg9^0rr910000000000iXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
            None,
        ),
        "u" => ("vBn[lx{q8@P<9BNH/isA", Some(1)),
        "p" => ("file:///deletion_vector.bin", Some(1)),
        _ => panic!("DV storage case"),
    };
    let first = json!({
        "storageType": storage,
        "pathOrInlineDv": path,
        "offset": offset,
        "sizeInBytes": 44,
        "cardinality": 6,
    });
    let mut second = first.clone();
    if storage == "i" {
        second["pathOrInlineDv"] = json!("");
        second["sizeInBytes"] = json!(0);
        second["cardinality"] = json!(0);
    } else {
        second["offset"] = json!(37);
    }
    let add = |dv: Value, marker: &str| {
        json!({
            "add": {
                "path": "same.parquet",
                "partitionValues": {},
                "size": 100,
                "modificationTime": 1,
                "dataChange": false,
                "stats": "{\"numRecords\":10}",
                "deletionVector": dv,
                "tags": { "marker": marker },
            }
        })
    };
    let actions = [
        add(Value::Null, "without-dv"),
        add(first.clone(), "first"),
        add(second.clone(), "second"),
    ];
    add_commit(
        table.table_root(),
        table.store().as_ref(),
        1,
        actions
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .await
    .expect("DV fixture base commit");
    let base = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let produced = base
        .scan_builder()
        .with_stats(StatsOptions::none())
        .build()?
        .declarative_metadata_scan_plan(&engine)?
        .unwrap();
    let produced = executor.execute_and_retain("dv-base", produced)?;
    let reordered = reordered_refresh_input(produced, false /* native_stats */)?;
    let mut relation = executor.execute_and_retain("dv-reordered", reordered)?;
    for version in 2..=3 {
        // WHEN: one DV is removed and another replaced; the next commit removes only the no-DV
        // Add. Nullable parents and all identity fields must survive relation normalization.
        let removed_dv = if version == 2 {
            first.clone()
        } else {
            Value::Null
        };
        let mut actions = vec![json!({
            "remove": {
                "path": "same.parquet",
                "dataChange": false,
                "deletionVector": removed_dv,
            }
        })];
        if version == 2 {
            actions.push(add(second.clone(), "replacement"));
        }
        add_commit(
            table.table_root(),
            table.store().as_ref(),
            version,
            actions
                .iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
        .await
        .expect("DV fixture tail commit");
        let target = Snapshot::builder_for(table.table_root()).build(&engine)?;
        let plan = target
            .clone()
            .plan_metadata_refresh(
                &engine,
                version - 1,
                relation,
                StatsOptions::none(),
                PartitionValuesOptions::default(),
            )?
            .expect("DV metadata relation and tail are usable");
        relation = executor.execute_and_retain("dv-refreshed", plan)?;

        // THEN: refresh preserves the other identities and each winning Add's full descriptor.
        let actual = declarative_plan_metadata(
            PlanBuilder::relation_source(relation.clone()).build()?,
            &engine,
        )?;
        let expected = imperative_metadata(
            target
                .scan_builder()
                .with_stats(StatsOptions::none())
                .build()?,
            &engine,
        )?;
        assert_eq!(metadata_row_count(&actual), (4 - version) as usize);
        assert_metadata_eq(
            &actual,
            &without_columns(&expected, &[STATS])?,
            "DV refresh",
        )?;
    }
    Ok(())
}

fn reordered_refresh_input(relation: RelationRef, native_stats: bool) -> KernelResult<Plan> {
    let DataType::Struct(add) = relation.schema().field(ADD_NAME).unwrap().data_type() else {
        panic!("add schema");
    };
    let omitted = if native_stats { STATS } else { STATS_PARSED };
    let mut fields: Vec<_> = add
        .fields()
        .filter(|field| field.name() != omitted)
        .cloned()
        .collect();
    for field in &mut fields {
        if field.name() == STATS_PARSED || field.name() == "deletionVector" {
            let DataType::Struct(stats) = field.data_type() else {
                panic!("nested metadata schema");
            };
            let mut children: Vec<_> = stats.fields().cloned().collect();
            children.reverse();
            field.data_type = StructType::try_new(children)?.into();
        }
    }
    fields.reverse();
    let add = StructType::try_new(fields)?;
    let expression = Expr::struct_from([
        project_struct_preserving_nulls([ADD_NAME], &add),
        lit("extra field"),
    ]);
    let schema = schema_ref! {
        nullable ADD_NAME: (add),
        nullable "source_marker": STRING,
    };
    PlanBuilder::relation_source(relation)
        .project(expression, schema)?
        .build()
}

#[rstest]
#[case::partial_native_partitions(PARTITION_VALUES_PARSED, true)]
#[case::partial_native_statistics_with_json(STATS_PARSED, true)]
#[case::partial_native_statistics_without_json(STATS_PARSED, false)]
fn relation_refresh_recovers_partial_native_fields_from_complete_source_values(
    #[case] native_field: &str,
    #[case] retain_json: bool,
    #[values("none", "name", "id")] mapping: &str,
) -> Result<()> {
    // GIVEN: actual retained rows whose structured metadata omits a requested field.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .with_features(FeatureSet::new().column_mapping(mapping))
        .with_data_layout(DataLayoutConfig::PartitionedAllTypes)
        .build()
        .expect("partial metadata relation fixture");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let executor = engine.plan_executor().unwrap();
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let producer = snapshot
        .clone()
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?
        .declarative_metadata_scan_plan(&engine)?
        .unwrap();
    let produced = executor.execute_and_retain("complete-native", producer)?;
    let DataType::Struct(add) = produced.schema().field(ADD_NAME).unwrap().data_type() else {
        panic!("add schema");
    };
    let DataType::Struct(native) = add.field(native_field).unwrap().data_type() else {
        panic!("native metadata schema");
    };
    let omitted = if native_field == STATS_PARSED {
        "minValues"
    } else {
        native.fields().next().unwrap().name()
    };
    let partial = PlanBuilder::relation_source(produced.clone())
        .project_patch(|patch| {
            let patch = patch.drop_at([ADD_NAME, native_field], omitted);
            if retain_json {
                patch
            } else {
                patch.drop_at([ADD_NAME], STATS)
            }
        })?
        .build()?;
    let partial = executor.execute_and_retain("partial-native", partial)?;

    // WHEN: the current request needs the complete structured output.
    let plan = snapshot.clone().plan_metadata_refresh(
        &engine,
        1,
        partial,
        StatsOptions::all_struct(),
        PartitionValuesOptions::with_struct(),
    )?;

    // THEN: complete source JSON/maps supply missing native fields; missing statistics without
    // an alternative representation explicitly request a rebuild.
    let should_rebuild = native_field == STATS_PARSED && !retain_json;
    let Some(plan) = plan else {
        assert!(should_rebuild);
        return Ok(());
    };
    assert!(!should_rebuild);
    let actual = declarative_plan_metadata(plan, &engine)?;
    let expected = imperative_metadata(
        snapshot
            .scan_builder()
            .with_stats(StatsOptions::all_struct())
            .with_partition_values(PartitionValuesOptions::with_struct())
            .build()?,
        &engine,
    )?;
    assert_metadata_eq(
        &actual,
        &without_columns(&expected, &[STATS])?,
        "partial native",
    )?;
    Ok(())
}

#[test]
fn relation_refresh_keeps_typed_empty_and_same_version_inputs_and_surfaces_eviction() -> Result<()>
{
    // GIVEN: a typed empty relation at version zero, with no producing Scan.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1))
        .build()
        .expect("empty relation fixture");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let executor = engine.plan_executor().unwrap();
    let mut relation = executor.execute_and_retain(
        "empty-base",
        PlanBuilder::values(LOG_ADD_SCHEMA.clone(), vec![])?.build()?,
    )?;
    for version in 0..=1 {
        // WHEN: the same version is requested, followed by a version containing an Add.
        let target = Snapshot::builder_for(table.table_root())
            .at_version(version)
            .build(&engine)?;
        let plan = target
            .clone()
            .plan_metadata_refresh(
                &engine,
                0,
                relation,
                StatsOptions::none(),
                PartitionValuesOptions::default(),
            )?
            .expect("empty input is a usable relation, not a rebuild signal");
        assert!(plan.schema.contains(ADD_NAME));
        relation = executor.execute_and_retain("empty-refreshed", plan)?;

        // THEN: the retained result has the same live files as independent reconstruction.
        let actual = declarative_plan_metadata(
            PlanBuilder::relation_source(relation.clone()).build()?,
            &engine,
        )?;
        let expected = imperative_metadata(
            target
                .clone()
                .scan_builder()
                .with_stats(StatsOptions::none())
                .build()?,
            &engine,
        )?;
        assert_metadata_eq(
            &actual,
            &without_columns(&expected, &[STATS])?,
            "empty refresh",
        )?;

        // WHEN: the caller supplies a correctly described relation ID that cannot resolve.
        let missing = RelationRef::new("unresolved", LOG_ADD_SCHEMA.clone());
        let unresolved = target
            .plan_metadata_refresh(
                &engine,
                version,
                missing,
                StatsOptions::none(),
                PartitionValuesOptions::default(),
            )?
            .expect("planning must not mask a missing relation as a rebuild");
        let error = executor.execute_plan(unresolved).err().unwrap();
        // THEN: execution propagates the unresolved ID instead of silently rebuilding.
        assert!(error.to_string().contains("unknown relation id"));
    }
    Ok(())
}

#[rstest]
fn relation_refresh_rejects_missing_action_fields_before_tail_fallback(
    #[values("path", "size", "partitionValues", "modificationTime", "dataChange")] absent: &str,
    #[values(1, 2)] base_version: Version,
) -> Result<()> {
    // GIVEN: a relation missing a required action field; one base also predates the checkpoint.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(2).with_checkpoint_at([2]))
        .build()
        .expect("required-field fixture");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let add = StructType::try_new(
        ADD_SCHEMA
            .fields()
            .filter(|field| field.name() != absent)
            .cloned(),
    )?;
    let relation = RelationRef::new("invalid", schema_ref! { nullable ADD_NAME: (add) });

    // WHEN: metadata refresh validates this input.
    let error = snapshot
        .plan_metadata_refresh(
            &engine,
            base_version,
            relation,
            StatsOptions::none(),
            PartitionValuesOptions::default(),
        )
        .unwrap_err();

    // THEN: malformed input is an error independently of tail availability.
    assert!(
        error
            .to_string()
            .contains(&format!("required field 'add.{absent}'"))
    );
    Ok(())
}

#[test]
fn relation_refresh_distinguishes_missing_stats_future_versions_and_invalid_types() -> Result<()> {
    // GIVEN: a valid Add relation that retained no statistics.
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(1).with_checkpoint_at([1]))
        .build()
        .expect("relation eligibility fixture");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let add = StructType::try_new(
        ADD_SCHEMA
            .fields()
            .filter(|field| field.name() != STATS)
            .cloned(),
    )?;
    let schema: SchemaRef = schema_ref! { nullable ADD_NAME: (add) };
    let input = RelationRef::new("without-stats", schema);

    // WHEN: the current request needs information unavailable from those rows.
    let plan = snapshot.clone().plan_metadata_refresh(
        &engine,
        1,
        input.clone(),
        StatsOptions::all_struct(),
        PartitionValuesOptions::default(),
    )?;
    // THEN: it explicitly requests rebuilding rather than inventing statistics.
    assert!(plan.is_none());

    // WHEN: complete action metadata predates the selected checkpoint and the segment lacks its
    // tail.
    let plan = snapshot.clone().plan_metadata_refresh(
        &engine,
        0,
        RelationRef::new("older-than-checkpoint", LOG_ADD_SCHEMA.clone()),
        StatsOptions::none(),
        PartitionValuesOptions::default(),
    )?;
    // THEN: valid metadata with an unavailable interval also explicitly requests a rebuild.
    assert!(plan.is_none());

    // WHEN: the relation claims a version newer than the target snapshot.
    let error = snapshot
        .clone()
        .plan_metadata_refresh(
            &engine,
            2,
            input,
            StatsOptions::all_struct(),
            PartitionValuesOptions::default(),
        )
        .unwrap_err();
    // THEN: the bad version is an error, rather than a statistics or tail miss.
    assert!(error.to_string().contains("newer than snapshot"));

    // WHEN: a core field has the wrong type, even on a base older than the checkpoint.
    let mut fields: Vec<_> = ADD_SCHEMA.fields().cloned().collect();
    fields
        .iter_mut()
        .find(|field| field.name() == "size")
        .unwrap()
        .data_type = DataType::STRING;
    let invalid = RelationRef::new(
        "wrong-type",
        schema_ref! { nullable ADD_NAME: (StructType::try_new(fields)?) },
    );
    let error = snapshot
        .plan_metadata_refresh(
            &engine,
            0,
            invalid,
            StatsOptions::none(),
            PartitionValuesOptions::default(),
        )
        .unwrap_err();
    // THEN: schema validation is not hidden by rebuild eligibility.
    assert!(error.to_string().contains("'add.size' has type"));
    Ok(())
}

pub(super) fn metadata_row_count(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn assert_metadata_eq(
    actual: &[RecordBatch],
    expected: &[RecordBatch],
    context: &str,
) -> KernelResult<()> {
    fn sorted_json_rows(batches: &[RecordBatch]) -> KernelResult<Vec<Value>> {
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, JsonArray>(Vec::new());
        writer.write_batches(&batches.iter().collect::<Vec<_>>())?;
        writer.finish()?;
        let mut rows: Vec<Value> = serde_json::from_slice(&writer.into_inner())?;
        // Map entry order is immaterial; retain nulls, values, and duplicate rows.
        for row in &mut rows {
            if let Some(stats) = row[STATS].as_str() {
                row[STATS] = serde_json::from_str(stats)?;
            }
            row.sort_all_objects();
        }
        rows.sort_by_cached_key(Value::to_string);
        Ok(rows)
    }

    if let (Some(actual), Some(expected)) = (actual.first(), expected.first()) {
        assert_eq!(actual.schema(), expected.schema(), "{context}");
    }
    let actual = sorted_json_rows(actual)?;
    let expected = sorted_json_rows(expected)?;
    assert_eq!(actual, expected, "{context}");
    Ok(())
}

fn without_columns(batches: &[RecordBatch], excluded: &[&str]) -> KernelResult<Vec<RecordBatch>> {
    batches
        .iter()
        .map(|batch| {
            RecordBatch::try_from_iter(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .filter(|(field, _)| !excluded.contains(&field.name().as_str()))
                    .map(|(field, column)| (field.name(), column.clone())),
            )
            .map_err(Into::into)
        })
        .collect()
}

fn leaf_paths(batches: &[RecordBatch]) -> Vec<String> {
    fn append(field: &crate::arrow::datatypes::Field, prefix: &str, paths: &mut Vec<String>) {
        let path = if prefix.is_empty() {
            field.name().to_string()
        } else {
            format!("{prefix}.{}", field.name())
        };
        if let ArrowDataType::Struct(fields) = field.data_type() {
            for field in fields {
                append(field, &path, paths);
            }
        } else {
            paths.push(path);
        }
    }

    let mut paths = vec![];
    let schema = batches.first().expect("metadata output").schema();
    for field in schema.fields() {
        append(field, "", &mut paths);
    }
    paths.sort_unstable();
    paths
}

#[rstest]
#[case::v2_parquet_manifest("v2-checkpoints-parquet-with-sidecars")]
#[case::v2_json_manifest("v2-checkpoints-json-with-sidecars")]
#[case::v2_parquet_leaf("v2-checkpoints-parquet-without-sidecars")]
#[case::v2_json_leaf("v2-checkpoints-json-without-sidecars")]
#[case::v1_single_part_struct_stats("v1-single-part-struct-stats-only")]
#[case::v1_multi_part_struct_stats("v1-multi-part-struct-stats-only")]
#[case::v1_multi_part_partitioned_struct_stats("v1-multi-part-partitioned-struct-stats-only")]
fn declarative_metadata_matches_imperative_scan(
    #[case] table: &str,
    #[values(
        None,
        Some(Pred::from_expr(expr!(col("id") > 3i64))),
        Some(Pred::from_expr(expr!(col("id") == 2i64))),
        Some(Pred::from_expr(expr!(col("id") <= 0i64))),
        Some(Pred::from_expr(expr!(is_not_null(col("id")))))
    )]
    predicate: Option<Pred>,
) -> Result<()> {
    let (engine, snapshot, _tempdir) = crate::unit_test_utils::load_test_table(table)?;
    let predicate = predicate.map(Arc::new);

    let imperative_builder = snapshot
        .clone()
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct());
    let imperative_builder = match &predicate {
        Some(predicate) => imperative_builder.with_predicate(predicate.clone()),
        None => imperative_builder,
    };
    let expected = imperative_metadata(imperative_builder.build()?, engine.as_ref())?;

    let declarative_builder = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct());
    let declarative_builder = match predicate {
        Some(predicate) => declarative_builder.with_predicate(predicate),
        None => declarative_builder,
    };
    let scan = declarative_builder.build()?;
    let actual = declarative_metadata(&scan, engine.as_ref())?;

    if table.contains("struct-stats-only") {
        assert_metadata_eq(
            &without_columns(&actual, &[STATS])?,
            &without_columns(&expected, &[STATS])?,
            &format!("table {table}"),
        )
    } else {
        assert_metadata_eq(&actual, &expected, &format!("table {table}"))
    }?;
    Ok(())
}

#[rstest]
#[case::parquet_manifest("v2-checkpoints-parquet-with-sidecars")]
#[case::json_manifest("v2-checkpoints-json-with-sidecars")]
#[case::single_json_sidecar("v2-json-sidecars-struct-stats-only")]
#[case::single_parquet_sidecar("v2-parquet-sidecars-struct-stats-only")]
#[case::classic_named_manifest("v2-classic-checkpoint-parquet")]
fn declarative_metadata_resolves_complete_sidecar_lists(
    #[case] table: &str,
    #[values(false, true)] remove_hint: bool,
) -> Result<()> {
    // Given: an unresolved manifest with or without writer hints.
    let (engine, snapshot, _tempdir) = crate::unit_test_utils::load_test_table(table)?;
    let mut segment = snapshot.log_segment().clone();
    if remove_hint {
        segment.last_checkpoint_metadata = None;
    }
    // Exercise checkpoint planning independently of any eligible CRC in the fixture.
    let snapshot = Arc::new(Snapshot::new(
        segment,
        snapshot.table_configuration().clone(),
    )?);
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_stats(StatsOptions::none())
        .build()?;

    // When: scan planning resolves the checkpoint.
    let plan = scan
        .declarative_metadata_scan_plan(engine.as_ref())?
        .expect("metadata plan");

    // Then: static files match the cached complete sidecar list.
    assert!(
        plan.nodes
            .iter()
            .all(|node| !matches!(&node.op, Operator::DynamicScan(_)))
    );
    let resolved = snapshot
        .cached_checkpoint_info()
        .expect("scan populated checkpoint cache")
        .as_ref()
        .unwrap();
    let actual: Vec<_> = plan
        .nodes
        .iter()
        .flat_map(|node| match &node.op {
            Operator::ScanParquet(scan) => {
                scan.files.iter().map(|file| file.meta.clone()).collect()
            }
            _ => vec![],
        })
        .collect();
    assert_eq!(actual.as_slice(), resolved.sidecars.as_ref());

    // Then: executing the plan agrees with independent imperative replay.
    let actual_metadata = declarative_metadata(&scan, engine.as_ref())?;
    let expected_metadata = imperative_metadata(snapshot.scan_builder().build()?, engine.as_ref())?;
    assert_metadata_eq(
        &actual_metadata,
        &without_columns(&expected_metadata, &[STATS])?,
        table,
    )?;
    Ok(())
}

#[rstest]
#[case::json_only(StatsOptions::json_only(), &[JSON_STATS_FIELDS])]
#[case::all_struct(StatsOptions::all_struct(), &[PARSED_STATS_TABLE_ALL_STATS_FIELDS])]
#[case::struct_columns(
    StatsOptions::struct_columns(vec![column_name!("id")]),
    &[ID_STATS_PARSED_FIELDS]
)]
#[case::empty_struct_columns(StatsOptions::struct_columns(vec![]), &[])]
#[case::all(
    StatsOptions::all(),
    &[PARSED_STATS_TABLE_ALL_STATS_FIELDS, JSON_STATS_FIELDS]
)]
#[case::none(StatsOptions::none(), &[])]
fn declarative_metadata_matches_imperative_across_stats_options(
    #[case] stats: StatsOptions,
    #[case] expected_stats_field_groups: &[&[&str]],
) -> Result<()> {
    let (engine, snapshot, _tempdir) = load_test_table("parsed-stats")?;
    let struct_stats = stats.struct_stats.clone();
    let no_stats = !stats.synthesize_json && matches!(&struct_stats, StructStats::None);
    let expected_stats = if no_stats {
        StatsOptions::json_only()
    } else {
        stats.clone()
    };
    let predicate: PredicateRef = Pred::from_expr(expr!(col("id") > 0i64)).into();
    let expected_builder = snapshot
        .clone()
        .scan_builder()
        .with_stats(expected_stats)
        .with_partition_values(PartitionValuesOptions::with_struct())
        .with_predicate(predicate.clone());
    let expected = imperative_metadata(expected_builder.build()?, engine.as_ref())?;
    let builder = snapshot
        .scan_builder()
        .with_stats(stats.clone())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .with_predicate(predicate);
    let scan = builder.build()?;
    let actual = declarative_metadata(&scan, engine.as_ref())?;
    let actual_fields = leaf_paths(&actual);
    let imperative_fields = leaf_paths(&expected);
    let unexpected_fields: Vec<_> = actual_fields
        .iter()
        .filter(|field| !imperative_fields.contains(field))
        .collect();
    assert!(
        unexpected_fields.is_empty(),
        "declarative metadata fields missing from imperative output: {unexpected_fields:?}"
    );
    let actual_stats_fields: Vec<_> = actual_fields
        .into_iter()
        .filter(|field| field == STATS || field.starts_with("stats_parsed."))
        .collect();
    let mut expected_stats_fields: Vec<_> = expected_stats_field_groups
        .iter()
        .flat_map(|fields| fields.iter())
        .map(|field| {
            field
                .strip_prefix("add.")
                .expect("expected add field")
                .to_string()
        })
        .collect();
    expected_stats_fields.sort_unstable();
    assert_eq!(actual_stats_fields, expected_stats_fields);
    let parsed_stats_requested = match &struct_stats {
        StructStats::None => false,
        StructStats::Columns { requested } => !requested.is_empty(),
        StructStats::AllIndexed { .. } => true,
    };
    if !parsed_stats_requested {
        let declarative_schema = actual.first().expect("declarative metadata").schema();
        let imperative_schema = expected.first().expect("imperative metadata").schema();
        assert!(declarative_schema.field_with_name(STATS_PARSED).is_err());
        assert!(imperative_schema.field_with_name(STATS_PARSED).is_err());
    }
    let ignored_stats = if stats.synthesize_json {
        &[][..]
    } else {
        // Imperative metadata retains source JSON when synthesis is disabled.
        &[STATS][..]
    };
    assert_metadata_eq(
        &actual,
        &without_columns(&expected, ignored_stats)?,
        "metadata output options",
    )?;
    Ok(())
}

const ADD_FIELDS: &[&str] = &[
    "add.path",
    "add.size",
    "add.modificationTime",
    "add.dataChange",
    "add.partitionValues",
    "add.deletionVector.storageType",
    "add.deletionVector.pathOrInlineDv",
    "add.deletionVector.offset",
    "add.deletionVector.sizeInBytes",
    "add.deletionVector.cardinality",
    "add.baseRowId",
    "add.defaultRowCommitVersion",
    "add.tags",
    "add.clusteringProvider",
];
const ALL_STATS_PARSED_FIELDS: &[&str] = &[
    "add.stats_parsed.numRecords",
    "add.stats_parsed.nullCount.id",
    "add.stats_parsed.nullCount.value",
    "add.stats_parsed.minValues.id",
    "add.stats_parsed.minValues.value",
    "add.stats_parsed.maxValues.id",
    "add.stats_parsed.maxValues.value",
    "add.stats_parsed.tightBounds",
];
const ID_STATS_PARSED_FIELDS: &[&str] = &[
    "add.stats_parsed.numRecords",
    "add.stats_parsed.nullCount.id",
    "add.stats_parsed.minValues.id",
    "add.stats_parsed.maxValues.id",
    "add.stats_parsed.tightBounds",
];
const PARSED_STATS_TABLE_ALL_STATS_FIELDS: &[&str] = &[
    "add.stats_parsed.numRecords",
    "add.stats_parsed.nullCount.id",
    "add.stats_parsed.nullCount.name",
    "add.stats_parsed.nullCount.age",
    "add.stats_parsed.nullCount.salary",
    "add.stats_parsed.nullCount.ts_col",
    "add.stats_parsed.minValues.id",
    "add.stats_parsed.minValues.name",
    "add.stats_parsed.minValues.age",
    "add.stats_parsed.minValues.salary",
    "add.stats_parsed.minValues.ts_col",
    "add.stats_parsed.maxValues.id",
    "add.stats_parsed.maxValues.name",
    "add.stats_parsed.maxValues.age",
    "add.stats_parsed.maxValues.salary",
    "add.stats_parsed.maxValues.ts_col",
    "add.stats_parsed.tightBounds",
];
const JSON_STATS_FIELDS: &[&str] = &["add.stats"];
const PARTITION_PARSED_FIELDS: &[&str] = &["add.partitionValues_parsed.part"];

#[rstest]
#[case::json_only_string_map(
    StatsOptions::json_only(),
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS, JSON_STATS_FIELDS]
)]
#[case::json_only_with_struct(
    StatsOptions::json_only(),
    PartitionValuesOptions::with_struct(),
    &[ADD_FIELDS, JSON_STATS_FIELDS, PARTITION_PARSED_FIELDS]
)]
#[case::all_struct_string_map(
    StatsOptions::all_struct(),
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS, ALL_STATS_PARSED_FIELDS]
)]
#[case::all_struct_with_struct(
    StatsOptions::all_struct(),
    PartitionValuesOptions::with_struct(),
    &[ADD_FIELDS, ALL_STATS_PARSED_FIELDS, PARTITION_PARSED_FIELDS]
)]
#[case::struct_columns_string_map(
    StatsOptions::struct_columns(vec![column_name!("id")]),
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS, ID_STATS_PARSED_FIELDS]
)]
#[case::struct_columns_with_struct(
    StatsOptions::struct_columns(vec![column_name!("id")]),
    PartitionValuesOptions::with_struct(),
    &[ADD_FIELDS, ID_STATS_PARSED_FIELDS, PARTITION_PARSED_FIELDS]
)]
#[case::empty_struct_columns_string_map(
    StatsOptions::struct_columns(vec![]),
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS]
)]
#[case::empty_struct_columns_with_struct(
    StatsOptions::struct_columns(vec![]),
    PartitionValuesOptions::with_struct(),
    &[ADD_FIELDS, PARTITION_PARSED_FIELDS]
)]
#[case::all_string_map(
    StatsOptions::all(),
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS, ALL_STATS_PARSED_FIELDS, JSON_STATS_FIELDS]
)]
#[case::all_with_struct(
    StatsOptions::all(),
    PartitionValuesOptions::with_struct(),
    &[
        ADD_FIELDS,
        ALL_STATS_PARSED_FIELDS,
        JSON_STATS_FIELDS,
        PARTITION_PARSED_FIELDS,
    ]
)]
#[case::none_string_map(
    StatsOptions::none(),
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS]
)]
#[case::none_with_struct(
    StatsOptions::none(),
    PartitionValuesOptions::with_struct(),
    &[ADD_FIELDS, PARTITION_PARSED_FIELDS]
)]
#[case::both_columns_string_map(
    StatsOptions { synthesize_json: true, ..StatsOptions::struct_columns(vec![column_name!("id")]) },
    PartitionValuesOptions::string_map_only(),
    &[ADD_FIELDS, JSON_STATS_FIELDS, ID_STATS_PARSED_FIELDS]
)]
#[case::both_columns_with_struct(
    StatsOptions { synthesize_json: true, ..StatsOptions::struct_columns(vec![column_name!("id")]) },
    PartitionValuesOptions::with_struct(),
    &[ADD_FIELDS, JSON_STATS_FIELDS, ID_STATS_PARSED_FIELDS, PARTITION_PARSED_FIELDS]
)]
fn declarative_metadata_has_exact_leaf_schema_across_output_options(
    #[case] stats: StatsOptions,
    #[case] partition_values: PartitionValuesOptions,
    #[case] expected_field_groups: &[&[&str]],
    #[values(4, 5)] version: Version,
) {
    (|| -> Result<()> {
        let json_requested = stats.synthesize_json;
        let (engine, latest, _tempdir) =
            load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
        let snapshot = Snapshot::builder_for(latest.table_root().clone())
            .at_version(version)
            .build(engine.as_ref())?;
        let scan = snapshot
            .scan_builder()
            .with_stats(stats)
            .with_partition_values(partition_values)
            .build()?;
        let plan = scan
            .declarative_metadata_scan_plan(engine.as_ref())?
            .expect("metadata plan");
        let actual = engine
            .plan_executor()
            .unwrap()
            .execute_op(PlanOperation::QueryPlan(plan))?
            .into_data()?
            .map(|batch| batch?.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;

        if json_requested {
            for batch in &actual {
                let add = batch
                    .column_by_name(ADD_NAME)
                    .expect("add column")
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("add struct");
                let stats = add
                    .column_by_name(STATS)
                    .expect("requested JSON stats")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("JSON stats");
                assert_eq!(
                    stats.null_count(),
                    0,
                    "requested JSON stats must be populated"
                );
                // JSON must retain columns omitted from the requested structured subset.
                for stats in stats.iter().flatten() {
                    assert!(
                        serde_json::from_str::<Value>(stats).map_err(KernelError::from)?["minValues"]["value"].is_string()
                    );
                }
            }
        }

        let mut expected: Vec<_> = expected_field_groups
            .iter()
            .flat_map(|fields| fields.iter())
            .map(|field| field.to_string())
            .collect();
        // Back references are part of the adaptive-metadata-tree schema; they appear as `add`
        // leaves only when that feature is enabled.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        {
            expected.push("add.backReference.manifest".to_string());
            expected.push("add.backReference.pos".to_string());
        }
        expected.sort_unstable();
        assert_eq!(leaf_paths(&actual), expected);
        Ok(())
    })()
    .unwrap()
}

#[rstest]
#[case::nested(column_name!("nested_struct.inner_int"), false)]
#[case::predicate_only_stats(column_name!("nested_struct.inner_int"), true)]
#[case::no_min_max(column_name!("binary_col"), true)]
fn declarative_metadata_projects_nested_column_mapped_stats(
    #[case] requested: ColumnName,
    #[case] with_predicate: bool,
) -> Result<()> {
    let (engine, snapshot, _tempdir) = load_test_table("stats-writing-all-types/delta")?;
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::struct_columns(vec![requested.clone()]))
        .with_predicate(with_predicate.then(|| {
            Arc::new(Pred::from_expr(expr!(and(
                col("nested_struct.inner_double") > 0.0,
                is_not_null(col("nested_struct.inner_string"))
            ))))
        }))
        .build()?;
    let actual = declarative_metadata(&scan, engine.as_ref())?;
    let parent = "col-481c7590-d3b8-4e9c-b40e-7b7128a972f4";
    let child = "col-7f2f94cf-7082-430c-bba7-852bc6c5215e";
    let stats_paths: Vec<_> = leaf_paths(&actual)
        .into_iter()
        .filter(|path| path.starts_with(STATS_PARSED))
        .collect();
    let expected = if requested == column_name!("binary_col") {
        vec![
            "stats_parsed.nullCount.col-cbe103e8-96dc-4fd7-821e-602cf8902e6b".to_string(),
            "stats_parsed.numRecords".to_string(),
            "stats_parsed.tightBounds".to_string(),
        ]
    } else {
        vec![
            format!("stats_parsed.maxValues.{parent}.{child}"),
            format!("stats_parsed.minValues.{parent}.{child}"),
            format!("stats_parsed.nullCount.{parent}.{child}"),
            "stats_parsed.numRecords".to_string(),
            "stats_parsed.tightBounds".to_string(),
        ]
    };
    assert_eq!(stats_paths, expected);
    Ok(())
}

#[rstest]
#[case::commits(LogState::with_latest_version(4), FeatureSet::new())]
#[case::v1_checkpoint(
    LogState::with_latest_version(4).with_checkpoint_at([4]),
    FeatureSet::new()
)]
#[case::v1_checkpoint_and_commits(
    LogState::with_latest_version(4).with_checkpoint_at([2]),
    FeatureSet::new()
)]
#[case::v2_checkpoint(
    LogState::with_latest_version(4).with_checkpoint_at([4]).with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint()
)]
#[case::v2_checkpoint_and_commits(
    LogState::with_latest_version(4).with_checkpoint_at([2]).with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint()
)]
fn declarative_json_only_disables_metadata_pruning(
    #[case] log_state: LogState,
    #[case] features: FeatureSet,
    #[values(checkpoint_json_stats(), checkpoint_struct_stats())] table_config: TableConfig,
    #[values(
        (Pred::from_expr(expr!(col("value") > 2500i32)), 2),
        (Pred::from_expr(expr!(col("part_string") == "part_2000")), 1)
    )]
    pruning: (Pred, usize),
    #[values(
        PartitionValuesOptions::default(),
        PartitionValuesOptions::with_struct()
    )]
    partitions: PartitionValuesOptions,
) -> Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(log_state)
        .with_features(features)
        .with_table_config(table_config)
        .with_data_layout(DataLayoutConfig::PartitionedAllTypes)
        .build()
        .expect("build partitioned table");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let metadata = |stats, predicate: Option<PredicateRef>| {
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_stats(stats)
            .with_partition_values(partitions.clone())
            .with_predicate(predicate)
            .build()?;
        Ok::<_, Error>(declarative_metadata(&scan, &engine)?)
    };
    let baseline = metadata(StatsOptions::json_only(), None)?;
    assert_eq!(metadata_row_count(&baseline), 4);
    let predicate = Some(Arc::new(pruning.0));
    let pruned = metadata(StatsOptions::all_struct(), predicate.clone())?;
    assert_eq!(metadata_row_count(&pruned), pruning.1);
    let actual = assert_scan_plan_metrics(
        || metadata(StatsOptions::json_only(), predicate),
        |event| assert!(!event.metadata_planning.has_filter),
    )?;
    assert_metadata_eq(
        &actual,
        &baseline,
        "JSON-only disables stats and partition pruning",
    )?;
    Ok(())
}

#[rstest]
#[case::json_commits(
    LogState::with_latest_version(2),
    FeatureSet::new(),
    checkpoint_json_stats(),
    StatsOptions::all(),
    (None, &[(0, 0), (1, 1), (2, 2)][..], (0, 0, 0))
)]
#[case::v1_checkpoint_json(
    LogState::with_latest_version(2).with_checkpoint_at([2]),
    FeatureSet::new(),
    checkpoint_json_stats(),
    StatsOptions::all(),
    (Some(2), &[][..], (1, 0, 1))
)]
#[case::v1_checkpoint_struct(
    LogState::with_latest_version(2).with_checkpoint_at([2]),
    FeatureSet::new(),
    checkpoint_struct_stats(),
    StatsOptions::all_struct(),
    (Some(2), &[][..], (1, 0, 1))
)]
#[case::v1_mixed_struct_only(
    LogState::with_latest_version(2).with_checkpoint_at([1]),
    FeatureSet::new(),
    checkpoint_struct_stats(),
    StatsOptions::all(),
    (Some(1), &[(2, 2)][..], (1, 0, 1))
)]
#[case::v2_checkpoint_json(
    LogState::with_latest_version(2)
        .with_checkpoint_at([2])
        .with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint(),
    checkpoint_json_stats(),
    StatsOptions::all(),
    (Some(2), &[][..], (1, 1, 1))
)]
#[case::v2_mixed_struct(
    LogState::with_latest_version(2)
        .with_checkpoint_at([1])
        .with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint(),
    checkpoint_struct_stats(),
    StatsOptions::all_struct(),
    (Some(1), &[(2, 2)][..], (1, 1, 1))
)]
#[case::v2_mixed_struct_only(
    LogState::with_latest_version(2)
        .with_checkpoint_at([1])
        .with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint(),
    checkpoint_struct_stats(),
    StatsOptions::all(),
    (Some(1), &[(2, 2)][..], (1, 1, 1))
)]
#[case::v2_checkpoint_without_stats(
    LogState::with_latest_version(2)
        .with_checkpoint_at([2])
        .with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint(),
    no_checkpoint_stats(),
    StatsOptions::all_struct(),
    (Some(2), &[][..], (1, 1, 1))
)]
#[case::compaction(
    LogState::with_latest_version(3).with_compaction_ranges([(0, 2)]),
    FeatureSet::new(),
    checkpoint_json_stats(),
    StatsOptions::all(),
    (None, &[(0, 2), (3, 3)][..], (0, 0, 0))
)]
#[case::compaction_after_sidecars(
    LogState::with_latest_version(4).with_checkpoint_at([2])
        .with_sidecars_if_enabled(Some(1)).with_compaction_ranges([(3, 4)]),
    FeatureSet::new().v2_checkpoint().column_mapping("name"),
    checkpoint_struct_stats(),
    StatsOptions::all_struct(),
    (Some(2), &[(3, 4)][..], (1, 1, 1))
)]
fn declarative_metadata_output_options_across_log_shapes(
    #[case] log_state: LogState,
    #[case] features: FeatureSet,
    #[case] table_config: TableConfig,
    #[case] stats: StatsOptions,
    #[case] metrics: ExpectedScanPlanMetrics<'_>,
    #[values(
        PartitionValuesOptions::default(),
        PartitionValuesOptions::with_struct()
    )]
    partitions: PartitionValuesOptions,
) -> Result<()> {
    assert_metadata_output_options(
        log_state,
        features,
        table_config,
        stats,
        partitions,
        metrics,
    )
}

#[rstest]
#[case::v1(
    LogState::with_latest_version(2).with_checkpoint_at([2]),
    FeatureSet::new(),
    (1, 0, 1)
)]
#[case::v2(
    LogState::with_latest_version(2)
        .with_checkpoint_at([2])
        .with_sidecars_if_enabled(None),
    FeatureSet::new().v2_checkpoint(),
    (1, 1, 1)
)]
fn declarative_metadata_synthesizes_json_for_struct_only_checkpoints(
    #[case] log_state: LogState,
    #[case] features: FeatureSet,
    #[case] checkpoint_io: (u64, u64, u64),
    #[values(StatsOptions::json_only(), StatsOptions::all())] stats: StatsOptions,
) {
    assert_metadata_output_options(
        log_state,
        features,
        checkpoint_struct_stats(),
        stats,
        PartitionValuesOptions::with_struct(),
        (Some(2), &[], checkpoint_io),
    )
    .unwrap();
}

#[rstest]
fn declarative_metadata_crc_plan_is_sparse_and_prunes(
    #[values(None, Some(Pred::from_expr(expr!(col("id") > 3i64))))] predicate: Option<Pred>,
) -> Result<()> {
    let (engine, latest, _tempdir) =
        load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
    let snapshot = Snapshot::builder_for(latest.table_root().clone())
        .at_version(4)
        .build(engine.as_ref())?;
    assert_eq!(snapshot.log_segment().checkpoint_version, None);
    let crc = snapshot.base_crc().expect("fixture CRC");
    assert_eq!(crc.version, 4);
    assert!(crc.all_files().is_some());

    let expected_count = if predicate.is_some() { 1 } else { 4 };
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all_struct())
        .with_predicate(predicate.map(Arc::new))
        .build()?;
    let plan = scan
        .declarative_metadata_scan_plan(engine.as_ref())?
        .expect("CRC metadata plan");
    assert!(plan.schema.field(IS_ADD).is_none());
    let values = plan
        .nodes
        .iter()
        .find_map(|node| match &node.op {
            Operator::Values(values) => Some(values),
            _ => None,
        })
        .expect("CRC values source");
    assert_eq!(values.schema.num_fields(), 1);
    assert!(values.rows.iter().all(|row| row.len() == 1));
    assert!(plan.nodes.iter().all(|node| match &node.op {
        Operator::Project(project) => matches!(project.expr.as_ref(), Expr::StructPatch(_)),
        _ => true,
    }));
    let actual = declarative_metadata(&scan, engine.as_ref())?;
    assert_eq!(metadata_row_count(&actual), expected_count);
    for batch in actual {
        assert!(batch.column_by_name(STATS).is_none());
        assert!(batch.column_by_name(STATS_PARSED).is_some());
    }
    Ok(())
}

type ExpectedScanPlanMetrics<'a> = (Option<Version>, &'a [(Version, Version)], (u64, u64, u64));

fn assert_metadata_output_options(
    log_state: LogState,
    features: FeatureSet,
    table_config: TableConfig,
    stats: StatsOptions,
    partitions: PartitionValuesOptions,
    (checkpoint_version, files, checkpoint_io): ExpectedScanPlanMetrics<'_>,
) -> Result<()> {
    let json_requested = stats.synthesize_json;
    let parsed_partitions_requested = partitions.parsed_struct;
    let table = TestTableBuilder::new()
        .with_log_state(log_state)
        .with_features(features)
        .with_table_config(table_config)
        .with_data_layout(DataLayoutConfig::PartitionedAllTypes)
        .build()
        .expect("build output-options table");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let expected = imperative_metadata(
        snapshot
            .clone()
            .scan_builder()
            .with_stats(stats.clone())
            .with_partition_values(partitions.clone())
            .build()?,
        &engine,
    )?;
    let scan = snapshot
        .scan_builder()
        .with_stats(stats)
        .with_partition_values(partitions)
        .with_correlation_id("scan-plan-test")
        .build()?;
    let actual = assert_scan_plan_metrics(
        || declarative_metadata(&scan, &engine),
        |event| {
            assert_eq!(event.outcome, ScanPlanOutcome::Plan);
            event.ctx.assert_table_identity(&scan.snapshot);
            let report = &event.metadata_planning;
            assert_eq!(report.stats, scan.stats);
            assert_eq!(report.partition_values, scan.partition_values_options);
            assert_eq!(event.ctx.correlation_id.as_deref(), Some("scan-plan-test"));
            let replay_base =
                checkpoint_version.map_or(ReplayBase::Empty, |_| ReplayBase::Checkpoint);
            assert_eq!(report.replay_base, Some(replay_base));
            assert_eq!(report.base_version, checkpoint_version);
            assert!(!report.read_collations);
            assert!(!report.has_filter);
            let checkpoint = event.checkpoint.as_ref();
            assert_eq!(
                checkpoint.map(|checkpoint| (
                    checkpoint.version,
                    checkpoint.source,
                    (
                        checkpoint.root_footer_calls,
                        checkpoint.sidecar_footer_calls,
                        checkpoint.metadata_query_calls,
                    ),
                )),
                checkpoint_version.map(|version| (
                    version,
                    Some(CheckpointSource::Resolved),
                    checkpoint_io
                ))
            );
            if let Some(checkpoint) = checkpoint {
                let cached = scan.snapshot.cached_checkpoint_info().unwrap();
                assert_eq!(checkpoint.info.as_deref(), cached.as_deref());
            }
            assert_eq!(
                report.commit_start_version,
                files.first().map(|(lo, _)| *lo)
            );
            assert_eq!(report.commit_end_version, files.last().map(|(_, hi)| *hi));
            assert_eq!(report.commit_total_size_bytes == 0, files.is_empty());
            assert_eq!(report.total_json_bytes, report.commit_total_size_bytes);
            assert_eq!(
                report.total_parquet_bytes == 0,
                checkpoint_version.is_none()
            );
            assert_eq!(
                report.compaction_file_count,
                files.iter().filter(|(lo, hi)| lo != hi).count() as u64
            );
        },
    )?;

    for batches in [&actual, &expected] {
        assert!(
            !batches.is_empty(),
            "partitioned metadata must be populated"
        );
        for batch in batches {
            let parsed = batch.column_by_name(PARTITION_VALUES_PARSED);
            assert_eq!(parsed.is_some(), parsed_partitions_requested);
            if let Some(parsed) = parsed {
                let parsed = parsed.as_any().downcast_ref::<StructArray>().unwrap();
                assert_eq!(parsed.null_count(), 0, "requested parsed partitions");
                for (field, values) in parsed.fields().iter().zip(parsed.columns()) {
                    assert_eq!(values.null_count(), 0, "partition {}", field.name());
                }
            }
        }
    }

    if json_requested {
        for batch in &actual {
            let stats = batch.column_by_name(STATS).expect("requested JSON stats");
            let stats = stats
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("JSON stats");
            assert_eq!(
                stats.null_count(),
                0,
                "requested JSON stats must be populated"
            );
        }
    }

    // JSON synthesis is checked above; the imperative path cannot synthesize native stats.
    assert_metadata_eq(
        &without_columns(&actual, &[STATS])?,
        &without_columns(&expected, &[STATS])?,
        "metadata output options across log shapes",
    )?;
    Ok(())
}

#[rstest]
#[case::gt_three(Pred::from_expr(expr!(col("id") > 3i64)), 2)]
#[case::eq_two(Pred::from_expr(expr!(col("id") == 2i64)), 1)]
#[case::le_zero(Pred::from_expr(expr!(col("id") <= 0i64)), 0)]
fn declarative_metadata_data_skipping(
    #[values(
        "v1-multi-part-struct-stats-only",
        "v2-parquet-sidecars-struct-stats-only",
        "v2-json-sidecars-struct-stats-only"
    )]
    table: &str,
    #[case] predicate: Pred,
    #[case] expected_count: usize,
) -> Result<()> {
    let (engine, snapshot, _tempdir) = crate::unit_test_utils::load_test_table(table)?;
    let predicate = Arc::new(predicate);
    let expected = imperative_metadata(
        snapshot
            .clone()
            .scan_builder()
            .with_predicate(predicate.clone())
            .with_stats(StatsOptions::all())
            .with_partition_values(PartitionValuesOptions::with_struct())
            .build()?,
        engine.as_ref(),
    )?;
    assert_eq!(metadata_row_count(&expected), expected_count);

    let scan = snapshot
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?;
    let actual = assert_scan_plan_metrics(
        || declarative_metadata(&scan, engine.as_ref()),
        |event| assert!(event.metadata_planning.has_filter),
    )?;

    assert_metadata_eq(
        &without_columns(&actual, &[STATS])?,
        &without_columns(&expected, &[STATS])?,
        &format!("table {table}"),
    )?;
    Ok(())
}

#[rstest]
fn declarative_metadata_skips_the_same_files_with_collation_stats_requested(
    #[values(
        StatsOptions::none(),
        StatsOptions::json_only(),
        StatsOptions::all_struct(),
        StatsOptions::all()
    )]
    stats: StatsOptions,
) -> Result<()> {
    // GIVEN: a declarative metadata scan with a predicate that skips files by ordinary stats.
    let (engine, snapshot, _tempdir) = load_test_table("v1-multi-part-struct-stats-only")?;
    let kept_files = |stats: StatsOptions| -> Result<usize> {
        let scan = snapshot
            .clone()
            .scan_builder()
            .with_predicate(Arc::new(Pred::from_expr(expr!(col("id") == 2i64))))
            .with_stats(stats)
            .build()?;
        let metadata = declarative_metadata(&scan, engine.as_ref())?;
        Ok(metadata_row_count(&metadata))
    };
    // WHEN: the scan also requests collation bounds, which metadata plans do not use.
    let requested = stats
        .clone()
        .with_collation_stats("test.ASCII_CI.1", [column_name!("value")]);
    // THEN: the plan still executes and keeps the same files.
    assert_eq!(kept_files(requested)?, kept_files(stats)?);
    Ok(())
}

#[rstest]
#[case::part_zero(Pred::from_expr(expr!(col("part") == 0i32)), 1)]
#[case::part_one(Pred::from_expr(expr!(col("part") == 1i32)), 2)]
#[case::missing_part(Pred::from_expr(expr!(col("part") == 4i32)), 0)]
fn declarative_metadata_partition_values_prune_without_struct_stats(
    #[case] predicate: Pred,
    #[case] expected_count: usize,
) -> Result<()> {
    let (engine, snapshot, _tempdir) =
        crate::unit_test_utils::load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
    let predicate = Arc::new(predicate);
    let expected = imperative_metadata(
        snapshot
            .clone()
            .scan_builder()
            .with_predicate(predicate.clone())
            .with_partition_values(PartitionValuesOptions::with_struct())
            .build()?,
        engine.as_ref(),
    )?;
    assert_eq!(metadata_row_count(&expected), expected_count);

    let scan = snapshot
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(StatsOptions::none())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?;
    assert!(scan.state_info.physical_stats_read_schema().is_none());
    let actual = declarative_metadata(&scan, engine.as_ref())?;

    // The reference scan requests default JSON stats; this scan disables stats to isolate
    // partition pruning. Compare the shared metadata fields.
    assert_metadata_eq(
        &actual,
        &without_columns(&expected, &[STATS])?,
        "partition pruning",
    )?;
    Ok(())
}

#[test]
fn declarative_metadata_partition_is_null_keeps_null_partition() -> Result<()> {
    let (engine, snapshot, _tempdir) = load_test_table("data-reader-timestamp_ntz")?;
    let scan = snapshot
        .scan_builder()
        .with_predicate(Arc::new(Pred::from_expr(expr!(is_null(col(
            "tsNtzPartition"
        ))))))
        .with_stats(StatsOptions::none())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?;
    let actual = declarative_metadata(&scan, engine.as_ref())?;
    let formatted = pretty_format_batches(&actual)
        .map_err(KernelError::from)?
        .to_string();

    assert_eq!(metadata_row_count(&actual), 1, "{formatted}");
    let batch = actual.first().expect("null partition metadata");
    let path = batch
        .column_by_name("path")
        .expect("add.path")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("add.path string");
    assert_eq!(
        path.value(0),
        "tsNtzPartition=__HIVE_DEFAULT_PARTITION__/\
         part-00001-53fd3b3b-7773-459a-921c-bb64bf0bbd03.c000.snappy.parquet",
        "{formatted}"
    );
    let partitions = batch
        .column_by_name(PARTITION_VALUES_PARSED)
        .expect("add.partitionValues_parsed")
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("add.partitionValues_parsed struct");
    assert!(
        partitions
            .column_by_name("tsNtzPartition")
            .expect("add.partitionValues_parsed.tsNtzPartition")
            .is_null(0),
        "{formatted}"
    );
    Ok(())
}

#[test]
fn declarative_metadata_reconstructs_well_formed_stats_and_partitions() -> Result<()> {
    let (engine, snapshot, _tempdir) =
        crate::unit_test_utils::load_test_table("v1-multi-part-partitioned-struct-stats-only")?;
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?;
    let plan = scan
        .declarative_metadata_scan_plan(engine.as_ref())?
        .expect("metadata plan");
    let batches = engine
        .plan_executor()
        .unwrap()
        .execute_op(PlanOperation::QueryPlan(plan))?
        .into_data()?;

    let mut projected = vec![];
    for batch in batches {
        let batch = batch?.try_into_record_batch()?;
        let add = batch
            .column_by_name(ADD_NAME)
            .expect("add column")
            .as_any()
            .downcast_ref::<StructArray>()
            .expect("add struct");
        projected.push(
            RecordBatch::try_from_iter([
                (
                    "stats",
                    add.column_by_name(STATS_PARSED)
                        .expect("add.stats_parsed")
                        .clone(),
                ),
                (
                    "partitionValues",
                    add.column_by_name(PARTITION_VALUES_PARSED)
                        .expect("add.partitionValues_parsed")
                        .clone(),
                ),
            ])
            .map_err(KernelError::from)?,
        );
    }

    let formatted = pretty_format_batches(&projected)
        .map_err(KernelError::from)?
        .to_string();
    let mut actual_rows: Vec<_> = formatted
        .lines()
        .filter(|line| line.starts_with("| {numRecords:"))
        .collect();
    actual_rows.sort_unstable();
    let expected_rows = [
        expected_stats_row(1, 1),
        expected_stats_row(2, 2),
        expected_stats_row(3, 0),
        expected_stats_row(4, 1),
        expected_stats_row(5, 2),
    ];
    assert_eq!(actual_rows, expected_rows, "{formatted}");
    assert!(formatted.contains("| stats"));
    assert!(formatted.contains("| partitionValues |"));
    Ok(())
}

fn expected_stats_row(id: i64, partition: i32) -> String {
    format!(
        "| {{numRecords: 1, nullCount: {{id: 0, value: 0}}, minValues: \
         {{id: {id}, value: value_{id}}}, maxValues: {{id: {id}, value: value_{id}}}, \
         tightBounds: true}} | {{part: {partition}}}       |"
    )
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[rstest]
#[tokio::test]
async fn scan_compaction_selection_uses_snapshot_table_feature(
    #[values(false, true)] adaptive_metadata: bool,
    #[values(false, true)] use_plan: bool,
) -> Result<()> {
    let table = (!adaptive_metadata).then(|| {
        TestTableBuilder::new()
            .with_log_state(LogState::with_latest_version(2))
            .build()
            .unwrap()
    });
    let store = table
        .as_ref()
        .map(|table| table.store().clone())
        .unwrap_or_else(|| Arc::new(InMemory::new()));
    let table_root = table
        .as_ref()
        .map(|table| table.table_root())
        .unwrap_or("memory:///");
    let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
    if adaptive_metadata {
        let root = url::Url::parse(table_root).unwrap();
        create_adaptive_metadata_table(engine.as_ref(), &root, &[]);
        commit_files(engine.as_ref(), &root, &["a.parquet"], &[]);
        commit_files(engine.as_ref(), &root, &["b.parquet"], &[]);
    }
    // A corrupt compaction makes accidental reads observable in every execution path.
    let path = Path::from_url_path(
        url::Url::parse(table_root)
            .unwrap()
            .join("_delta_log/00000000000000000001.00000000000000000002.compacted.json")
            .unwrap()
            .path(),
    )
    .unwrap();
    store.put(&path, "{".into()).await.unwrap();
    let loader = DelegatingEngine::new(engine.clone());
    let loader = if use_plan {
        loader
    } else {
        loader.without_plan_executor()
    };
    let snapshot = Snapshot::builder_for(table_root).build(&loader)?;
    assert_eq!(snapshot.has_adaptive_metadata(), adaptive_metadata);
    let hinted = Snapshot::builder_for(table_root)
        .with_snapshot_hint(snapshot.to_snapshot_hint()?)
        .build(&loader)?;
    for snapshot in [snapshot, hinted] {
        let scan = snapshot.clone().scan_builder().build()?;
        assert_eq!(
            imperative_metadata(snapshot.scan_builder().build()?, engine.as_ref()).is_err(),
            !adaptive_metadata
        );
        let plan = scan
            .declarative_metadata_scan_plan(engine.as_ref())?
            .unwrap();
        assert_eq!(
            plan.nodes.iter().any(|node| match &node.op {
                Operator::ScanJson(scan) => scan.files.iter().any(|file| file
                    .meta
                    .location
                    .path()
                    .ends_with(".compacted.json")),
                _ => false,
            }),
            !adaptive_metadata
        );
        assert_eq!(
            declarative_metadata(&scan, engine.as_ref()).is_err(),
            !adaptive_metadata
        );
    }
    Ok(())
}

#[rstest]
fn declarative_metadata_reconciles_checkpoint_with_later_commits(
    #[values(false, true)] compact: bool,
) -> Result<()> {
    let mut state = LogState::with_latest_version(4).with_checkpoint_at([2]);
    if compact {
        state = state.with_compaction_ranges([(3, 4)]);
    }
    let table = TestTableBuilder::new()
        .with_log_state(state)
        .build()
        .expect("build checkpoint-plus-commits table");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;

    let expected = imperative_metadata(
        snapshot
            .clone()
            .scan_builder()
            .with_stats(StatsOptions::all())
            .with_partition_values(PartitionValuesOptions::with_struct())
            .build()?,
        &engine,
    )?;
    assert_eq!(metadata_row_count(&expected), 4);

    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?;
    let plan = scan.declarative_metadata_scan_plan(&engine)?.unwrap();
    assert_eq!(
        plan.nodes.iter().any(|node| match &node.op {
            Operator::ScanJson(scan) =>
                scan.files
                    .iter()
                    .any(|f| f.meta.location.path().ends_with(".compacted.json")),
            _ => false,
        }),
        compact
    );
    let actual = declarative_metadata(&scan, &engine)?;

    assert_metadata_eq(&actual, &expected, "checkpoint with later commits")?;
    Ok(())
}

#[test]
fn declarative_metadata_pruning_keeps_remove_for_checkpoint_reconciliation() -> Result<()> {
    let (engine, snapshot, _tempdir) = load_test_table("with_checkpoint_no_last_checkpoint")?;
    let scan = snapshot
        .scan_builder()
        .with_predicate(Arc::new(Pred::from_expr(expr!(col("int") > 0i64))))
        .with_stats(StatsOptions::all_struct())
        .build()?;
    let actual = declarative_metadata(&scan, engine.as_ref())?;
    let formatted = pretty_format_batches(&actual)
        .map_err(KernelError::from)?
        .to_string();

    assert_eq!(metadata_row_count(&actual), 1, "{formatted}");
    let path = actual[0]
        .column_by_name("path")
        .expect("add.path")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("add.path string");
    assert_eq!(
        path.value(0),
        "part-00000-70b1dcdf-0236-4f63-a072-124cdbafd8a0-c000.snappy.parquet",
        "{formatted}"
    );
    Ok(())
}

#[rstest]
fn declarative_metadata_prunes_across_v1_log_states(
    #[values(
        LogState::with_latest_version(4),
        LogState::with_latest_version(4).with_checkpoint_at([4]),
        LogState::with_latest_version(4).with_checkpoint_at([2])
    )]
    log_state: LogState,
    #[values(
        (Pred::from_expr(expr!(col("value") > 2500i32)), 2),
        (
            Pred::from_expr(expr!(col("part_string") == "part_2000")),
            1
        )
    )]
    pruning: (Pred, usize),
) -> Result<()> {
    assert_declarative_metadata_matches_imperative(
        log_state,
        FeatureSet::new(),
        pruning.0,
        pruning.1,
    )
}

#[rstest]
fn declarative_metadata_partition_prunes_v2_checkpoints(
    #[values(2, 4)] checkpoint_version: u64,
) -> Result<()> {
    let log_state = LogState::with_latest_version(4)
        .with_checkpoint_at([checkpoint_version])
        .with_sidecars_if_enabled(None);
    assert_declarative_metadata_matches_imperative(
        log_state,
        FeatureSet::new().v2_checkpoint(),
        Pred::from_expr(expr!(col("part_string") == "part_2000")),
        1,
    )
}

fn assert_declarative_metadata_matches_imperative(
    log_state: LogState,
    features: FeatureSet,
    predicate: Pred,
    expected_count: usize,
) -> Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(log_state)
        .with_features(features)
        .with_data_layout(DataLayoutConfig::PartitionedAllTypes)
        .build()
        .expect("build partitioned table");
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let predicate = Arc::new(predicate);

    let expected = imperative_metadata(
        snapshot
            .clone()
            .scan_builder()
            .with_predicate(predicate.clone())
            .with_stats(StatsOptions::all())
            .with_partition_values(PartitionValuesOptions::with_struct())
            .build()?,
        &engine,
    )?;
    assert_eq!(
        metadata_row_count(&expected),
        expected_count,
        "{}",
        table.description()
    );
    let scan = snapshot
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(StatsOptions::all())
        .with_partition_values(PartitionValuesOptions::with_struct())
        .build()?;
    let actual = declarative_metadata(&scan, &engine)?;

    assert_metadata_eq(&actual, &expected, table.description())?;
    Ok(())
}

#[test]
fn test_declarative_metadata_scan_plan_no_executor_returns_unsupported() -> Result<()> {
    let table = TestTableBuilder::new()
        .with_log_state(LogState::with_latest_version(4).with_checkpoint_at([2]))
        .build()
        .expect("build checkpoint-plus-commits table");
    let sync_engine = Arc::new(SyncEngine::new_with_store(table.store().clone()));
    let snapshot = Snapshot::builder_for(table.table_root()).build(sync_engine.as_ref())?;
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_partition_values(PartitionValuesOptions::default().with_timestamp_timezone("UTC"))
        .build()?;

    let no_plan_engine = DelegatingEngine::new(sync_engine).without_plan_executor();
    let err = assert_scan_plan_metrics(
        || scan.declarative_metadata_scan_plan(&no_plan_engine),
        |event| {
            assert_eq!(event.outcome, ScanPlanOutcome::Error);
            event.ctx.assert_table_identity(&scan.snapshot);
            let report = &event.metadata_planning;
            assert_eq!(report.stats, scan.stats);
            assert_eq!(report.partition_values, scan.partition_values_options);
            assert_eq!(report.partition_values.timestamp_timezone(), Some("UTC"));
            assert_eq!(report.replay_base, Some(ReplayBase::Checkpoint));
            assert_eq!(report.base_version, Some(2));
            assert!(!report.has_filter);
            let checkpoint = event.checkpoint.as_ref().unwrap();
            assert!(checkpoint.info.is_none());
            assert_eq!(checkpoint.source, None);
        },
    )
    .unwrap_err();

    assert!(matches!(err, KernelError::Unsupported(_)));

    let scan = snapshot
        .scan_builder()
        .with_predicate(Arc::new(Pred::FALSE))
        .build()?;
    assert!(
        assert_scan_plan_metrics(
            || scan.declarative_metadata_scan_plan(&no_plan_engine),
            |event| {
                assert_eq!(event.outcome, ScanPlanOutcome::Empty);
                event.ctx.assert_table_identity(&scan.snapshot);
                assert!(event.metadata_planning.replay_base.is_none());
                assert!(event.checkpoint.is_none());
            },
        )?
        .is_none()
    );
    assert!(scan.snapshot.cached_checkpoint_info().is_none());
    Ok(())
}

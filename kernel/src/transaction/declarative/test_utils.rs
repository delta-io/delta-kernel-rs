use std::sync::{Arc, LazyLock};

use serde_json::{Value, json};

use crate::KernelResult;
use crate::arrow::array::RecordBatch;
use crate::arrow::compute::concat_batches;
use crate::engine::arrow_conversion::TryIntoArrow;
use crate::engine::arrow_data::{EngineDataArrowExt, fix_nested_null_masks};
use crate::engine::sync::plan::ScopedSyncPlanExecutor;
use crate::expressions::{Expression, MapData, Scalar, col, lit};
use crate::plans::{Operation, PlanBuilder, PlanExecutor, RelationRef, ScopedPlanExecutor};
use crate::scan::log_replay::TAGS_NAME;
use crate::schema::{DataType, MapType, SchemaRef, StructField, lazy_schema_ref, schema_ref};

/// Table-specific statistics schema used by the staged-action fixtures.
pub(super) static STATS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "numRecords": LONG,
    nullable "nullCount": { nullable "physical.id": LONG },
    nullable "minValues": { nullable "physical.id": LONG },
    nullable "maxValues": { nullable "physical.id": LONG },
    nullable "tightBounds": BOOLEAN,
};

/// Partition values of an add, where `None` is a null map.
pub(super) type PartitionValues = Option<&'static [(&'static str, Option<&'static str>)]>;

/// Deletion vector identity staged on a remove: storageType, pathOrInlineDv, and offset. Each
/// field is optional so fixtures can stage partial identities.
pub(super) type DvIdentity = (Option<&'static str>, Option<&'static str>, Option<i32>);

/// Metadata actions accepted by the shared staged-relation fixtures.
#[derive(Debug, Clone)]
pub(super) enum StagedAction {
    Add {
        path: Option<&'static str>,
        partition_values: PartitionValues,
        size: Option<i64>,
        modified: Option<i64>,
        stats: Option<Stats>,
        tags: Option<Value>,
        stats_schema: Option<SchemaRef>,
    },
    Remove {
        path: Option<&'static str>,
        size: Option<i64>,
        deletion_vector: Option<DvIdentity>,
    },
}

impl StagedAction {
    /// Includes tags in this add's metadata and schema.
    pub(super) fn with_tags(mut self, value: Value) -> Self {
        let Self::Add { tags, .. } = &mut self else {
            panic!("Tags are only supported on staged adds");
        };
        *tags = Some(value);
        self
    }

    /// Overrides the statistics schema for this add.
    pub(super) fn with_stats_schema(mut self, schema: SchemaRef) -> Self {
        let Self::Add { stats_schema, .. } = &mut self else {
            panic!("Statistics are only supported on staged adds");
        };
        *stats_schema = Some(schema);
        self
    }

    fn schema(&self) -> SchemaRef {
        match self {
            Self::Add {
                path,
                partition_values,
                size,
                modified,
                tags,
                stats_schema,
                ..
            } => {
                let schema = schema_ref! {
                    (StructField::new("path", DataType::STRING, path.is_none())),
                    (StructField::new(
                        "partitionValues",
                        MapType::new(DataType::STRING, DataType::STRING, true),
                        partition_values.is_none(),
                    )),
                    (StructField::new("size", DataType::LONG, size.is_none())),
                    (StructField::new("modificationTime", DataType::LONG, modified.is_none())),
                    nullable "stats": (stats_schema.as_ref().unwrap_or(&STATS_SCHEMA).clone()),
                };
                if tags.is_some() {
                    schema_ref! {
                        ..(schema.fields()),
                        nullable TAGS_NAME: { STRING => nullable STRING },
                    }
                } else {
                    schema
                }
            }
            Self::Remove { .. } => schema_ref! {
                nullable "path": STRING,
                nullable "size": LONG,
                nullable "deletionVector": {
                    nullable "storageType": STRING,
                    nullable "pathOrInlineDv": STRING,
                    nullable "offset": INTEGER,
                },
            },
        }
    }
}

/// Statistics for the physical column named `physical.id`; `null_parent` masks the stats struct.
#[derive(Debug, Clone, Default)]
pub(super) struct Stats {
    pub num_records: Option<i64>,
    pub null_count: Option<i64>,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub null_parent: bool,
}

impl Stats {
    /// Constructs statistics with only the physical row count populated.
    pub(super) fn with_num_records(num_records: i64) -> Self {
        Self {
            num_records: Some(num_records),
            ..Self::default()
        }
    }
}

/// Constructs an add with no optional metadata.
pub(super) fn add(
    path: Option<&'static str>,
    size: Option<i64>,
    modified: Option<i64>,
) -> StagedAction {
    StagedAction::Add {
        path,
        partition_values: Some(&[]),
        size,
        modified,
        stats: None,
        tags: None,
        stats_schema: None,
    }
}

/// Constructs an add with partition values and default file metadata.
pub(super) fn add_with_partition_values(
    path: &'static str,
    partition_values: PartitionValues,
) -> StagedAction {
    StagedAction::Add {
        path: Some(path),
        partition_values,
        size: Some(1),
        modified: Some(1),
        stats: None,
        tags: None,
        stats_schema: None,
    }
}

/// Constructs an add with statistics and default file metadata.
pub(super) fn add_with_stats(path: &'static str, stats: Stats) -> StagedAction {
    StagedAction::Add {
        path: Some(path),
        partition_values: Some(&[]),
        size: Some(10),
        modified: Some(100),
        stats: Some(stats),
        tags: None,
        stats_schema: None,
    }
}

/// Constructs a remove with the supplied optional field values.
pub(super) fn remove(path: Option<&'static str>, size: Option<i64>) -> StagedAction {
    StagedAction::Remove {
        path,
        size,
        deletion_vector: None,
    }
}

/// Constructs a remove with a deletion vector identity: storageType, pathOrInlineDv, and offset.
pub(super) fn remove_with_dv(
    path: &'static str,
    size: Option<i64>,
    deletion_vector: DvIdentity,
) -> StagedAction {
    StagedAction::Remove {
        path: Some(path),
        size,
        deletion_vector: Some(deletion_vector),
    }
}

/// Materializes a nonempty batch of actions with matching schemas as one retained relation.
pub(super) fn make_ref(
    executor: &ScopedSyncPlanExecutor,
    actions: &[StagedAction],
) -> KernelResult<RelationRef> {
    let first = actions
        .first()
        .expect("A staged relation needs at least one action");
    let schema = first.schema();
    for action in actions.iter().skip(1) {
        assert_eq!(
            action.schema(),
            schema,
            "Staged actions must have matching schemas"
        );
    }
    let mask_stats = actions
        .iter()
        .any(|action| matches!(action, StagedAction::Add { stats: Some(stats), .. } if stats.null_parent));
    let input_schema = if mask_stats {
        schema_ref! { ..(schema.fields()), not_null "statsValid": BOOLEAN }
    } else {
        schema.clone()
    };
    let inputs = actions.iter().map(|action| match action {
        StagedAction::Add {
            path,
            partition_values,
            size,
            modified,
            stats,
            tags,
            ..
        } => {
            let row = json!({
                "path": path, "size": size, "modificationTime": modified,
                "partitionValues": {}, "tags": tags,
                "stats": stats.as_ref().map(|stats| json!({
                    "numRecords": stats.num_records,
                    "nullCount": {"physical.id": stats.null_count},
                    "minValues": {"physical.id": stats.min},
                    "maxValues": {"physical.id": stats.max},
                })),
                "statsValid": stats.as_ref().is_some_and(|stats| !stats.null_parent),
            });
            // Construct maps directly to preserve duplicate keys in invalid test inputs.
            let partition_values = partition_values_scalar(*partition_values)?;
            rows_input(input_schema.clone(), [row])?
                .project_patch(|patch| patch.replace_expr("partitionValues", lit(partition_values)))
        }
        StagedAction::Remove {
            path,
            size,
            deletion_vector,
        } => {
            let deletion_vector =
                deletion_vector.map(|(storage_type, path_or_inline_dv, offset)| {
                    json!({
                        "storageType": storage_type,
                        "pathOrInlineDv": path_or_inline_dv,
                        "offset": offset,
                    })
                });
            rows_input(
                input_schema.clone(),
                [json!({"path": path, "size": size, "deletionVector": deletion_vector})],
            )
        }
    });
    let mut input = PlanBuilder::union_all(inputs.collect::<KernelResult<Vec<_>>>()?)?;
    if mask_stats {
        let StagedAction::Add { stats_schema, .. } = first else {
            panic!("Only staged adds have statistics");
        };
        let stats_schema = stats_schema.as_ref().unwrap_or(&STATS_SCHEMA);
        // Exercise populated child buffers under a null parent.
        let fields = schema.fields().map(|field| {
            if field.name() == "stats" {
                Expression::struct_with_nullability_from(
                    stats_schema
                        .fields()
                        .map(|field| Expression::column(["stats", field.name()])),
                    col!("statsValid"),
                )
            } else {
                Expression::column([field.name()])
            }
        });
        input = input.project(Expression::struct_from(fields), schema.clone())?;
    }
    let batches = executor
        .execute_op(Operation::QueryPlan(input.build()?))?
        .into_data()?
        .map(|batch| batch?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    let batch = concat_batches(&Arc::new(schema.as_ref().try_into_arrow()?), &batches)?;
    // Arrow leaf visitors require parent validity to be propagated to child buffers.
    let batch = RecordBatch::from(fix_nested_null_masks(batch.into()));
    let name = match first {
        StagedAction::Add { .. } => "adds",
        StagedAction::Remove { .. } => "removes",
    };
    executor.create_ref(name, schema, batch)
}

/// Builds a single metadata row with the supplied optional field values.
pub(super) fn fields_input(
    path: Option<&str>,
    size: Option<i64>,
    modified: Option<i64>,
) -> KernelResult<PlanBuilder> {
    add_input(STATS_SCHEMA.clone(), path, size, modified, Some(&[]))
}

/// Builds a single add row with the given stats schema, field values and `partitionValues` map,
/// where `None` is a null map. The `stats` value is null.
pub(super) fn add_input(
    stats_schema: SchemaRef,
    path: Option<&str>,
    size: Option<i64>,
    modified: Option<i64>,
    partition_values: Option<&[(&str, Option<&str>)]>,
) -> KernelResult<PlanBuilder> {
    PlanBuilder::values(
        add_schema(stats_schema.clone()),
        vec![vec![
            string(path),
            partition_values_scalar(partition_values)?,
            long(size),
            long(modified),
            Scalar::Null(DataType::from(stats_schema)),
        ]],
    )
}

/// Schema of an add row with the given stats schema.
pub(super) fn add_schema(stats: SchemaRef) -> SchemaRef {
    schema_ref! {
        nullable "path": STRING,
        nullable "partitionValues": { STRING => nullable STRING },
        nullable "size": LONG,
        nullable "modificationTime": LONG,
        nullable "stats": (stats),
    }
}

fn partition_values_scalar(
    partition_values: Option<&[(&str, Option<&str>)]>,
) -> KernelResult<Scalar> {
    let map_type = MapType::new(DataType::STRING, DataType::STRING, true);
    let Some(entries) = partition_values else {
        return Ok(Scalar::Null(map_type.into()));
    };
    let pairs = entries.iter().map(|(key, value)| (*key, string(*value)));
    Ok(Scalar::Map(MapData::try_new(map_type, pairs)?))
}

/// Parses JSON rows into a retained relation with the supplied action schema.
pub(super) fn stage_rows(
    executor: &ScopedSyncPlanExecutor,
    schema: SchemaRef,
    rows: impl IntoIterator<Item = Value>,
) -> KernelResult<RelationRef> {
    executor.execute_and_retain("staged", rows_input(schema, rows)?.build()?)
}

fn rows_input(
    schema: SchemaRef,
    rows: impl IntoIterator<Item = Value>,
) -> KernelResult<PlanBuilder> {
    let rows = rows
        .into_iter()
        .map(|row| vec![row.to_string().into()])
        .collect();
    PlanBuilder::values(schema_ref! { not_null "json": STRING }, rows)?
        .project(Expression::parse_json(col!("json"), schema.clone()), schema)
}

fn string(value: Option<&str>) -> Scalar {
    value
        .map(|v| Scalar::String(v.into()))
        .unwrap_or(Scalar::Null(DataType::STRING))
}

fn long(value: Option<i64>) -> Scalar {
    value
        .map(Scalar::Long)
        .unwrap_or(Scalar::Null(DataType::LONG))
}

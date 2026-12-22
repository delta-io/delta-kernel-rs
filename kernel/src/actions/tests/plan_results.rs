use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use rstest::rstest;

use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::deletion_vector::DeletionVectorStorageType::Inline;
use crate::actions::{Add, CheckpointMetadata, Format, Metadata, Remove, Sidecar};
use crate::engine::sync::plan::SyncPlanExecutor;
use crate::expressions::{MapData, Scalar, StructData};
use crate::plans::{PlanBuilder, PlanExecutorExt};
use crate::schema::{DataType, ToSchema};
use crate::table_properties::TableProperties;
use crate::{KernelError, KernelResult};

fn add(detailed: bool) -> Add {
    Add {
        path: "added.parquet".to_owned(),
        partition_values: HashMap::from([("partition".to_owned(), "value".to_owned())]),
        size: 123,
        modification_time: 456,
        data_change: true,
        stats: detailed.then(|| r#"{"numRecords":10}"#.to_owned()),
        tags: detailed.then(|| {
            HashMap::from([
                ("tag".to_owned(), Some("value".to_owned())),
                ("nullTag".to_owned(), None),
            ])
        }),
        deletion_vector: detailed
            .then(|| DeletionVectorDescriptor::try_new(Inline, "inline", None, 5, 2).unwrap()),
        base_row_id: detailed.then_some(10),
        default_row_commit_version: detailed.then_some(11),
        clustering_provider: detailed.then(|| "cluster".to_owned()),
        #[cfg(feature = "adaptive-metadata-in-dev")]
        back_reference: detailed.then(|| crate::actions::BackReference {
            manifest: "metadata/leaf.parquet".to_owned(),
            pos: 3,
        }),
    }
}

fn remove(detailed: bool) -> Remove {
    let added = add(detailed);
    Remove {
        path: "removed.parquet".to_owned(),
        deletion_timestamp: detailed.then_some(999),
        data_change: added.data_change,
        extended_file_metadata: detailed.then_some(true),
        partition_values: detailed.then_some(added.partition_values),
        size: detailed.then_some(added.size),
        stats: added.stats,
        tags: detailed.then(|| HashMap::from([("tag".to_owned(), "value".to_owned())])),
        deletion_vector: added.deletion_vector,
        base_row_id: added.base_row_id,
        default_row_commit_version: added.default_row_commit_version,
        #[cfg(feature = "adaptive-metadata-in-dev")]
        back_reference: added.back_reference,
    }
}

fn sidecar(detailed: bool) -> Sidecar {
    Sidecar::new(
        "sidecar%20file.parquet".to_owned(),
        123,
        456,
        detailed.then(|| HashMap::from([("tag".to_owned(), "value".to_owned())])),
    )
}

fn checkpoint_metadata(detailed: bool) -> CheckpointMetadata {
    CheckpointMetadata::new(
        42,
        detailed.then(|| HashMap::from([("tag".to_owned(), "value".to_owned())])),
    )
}

fn metadata(detailed: bool) -> Metadata {
    let options = || HashMap::from([("option".to_owned(), "value".to_owned())]);
    Metadata {
        id: "00000000-0000-0000-0000-000000000000".to_owned(),
        name: detailed.then(|| "table".to_owned()),
        description: detailed.then(|| "description".to_owned()),
        format: Format {
            provider: "parquet".to_owned(),
            options: if detailed { options() } else { HashMap::new() },
        },
        schema_string: Arc::new(r#"{"type":"struct","fields":[]}"#.to_owned()),
        partition_columns: if detailed {
            vec!["part".to_owned()]
        } else {
            vec![]
        },
        created_time: detailed.then_some(1000),
        configuration: TableProperties::new(if detailed { options() } else { HashMap::new() })
            .into(),
    }
}

#[rstest]
#[case::add(add, false)]
#[case::remove(remove, true)]
#[case::sidecar(sidecar, true)]
#[case::checkpoint_metadata(checkpoint_metadata, true)]
#[case::metadata(metadata, false)]
fn actual_actions_round_trip_and_preserve_map_contracts<T>(
    #[case] action: fn(bool) -> T,
    #[case] drop_null_tags: bool,
    #[values(false, true)] detailed: bool,
) -> KernelResult<()>
where
    T: ToSchema
        + TryFrom<StructData, Error = KernelError>
        + Into<StructData>
        + Clone
        + Debug
        + PartialEq,
{
    // GIVEN: annotated maps with injected null entries and Add tags that preserve null values.
    let expected = action(detailed);
    let data: StructData = expected.clone().into();
    let (schema, mut row) = data.into_parts();
    for (field, value) in schema.fields().zip(&mut row) {
        if (field.name() == "partitionValues" || (drop_null_tags && field.name() == "tags"))
            && let Scalar::Map(map) = value
        {
            let mut pairs = map.clone().into_pairs();
            pairs.push(("nullEntry".into(), Scalar::Null(DataType::STRING)));
            *value = Scalar::Map(MapData::from_pairs::<String, String>(pairs, true));
        }
    }
    // WHEN: the action is decoded through typed plan execution.
    let plan = PlanBuilder::values(schema, vec![row])?.build()?;
    let actual: Vec<T> = SyncPlanExecutor::default().execute_plan_into(plan)?;
    // THEN: annotated maps drop injected nulls while Add tags retain their null values.
    assert_eq!(actual, vec![expected]);
    Ok(())
}

#[rstest]
#[case::add_partition(Add { partition_values: HashMap::new(), ..add(false) }, "partitionValues")]
#[case::remove_partition(Remove { partition_values: Some(HashMap::new()), ..remove(false) }, "partitionValues")]
#[case::remove_tags(Remove { tags: Some(HashMap::new()), ..remove(false) }, "tags")]
#[case::sidecar_tags(Sidecar { tags: Some(HashMap::new()), ..sidecar(false) }, "tags")]
#[case::checkpoint_tags(CheckpointMetadata { tags: Some(HashMap::new()), ..checkpoint_metadata(false) }, "tags")]
fn action_maps_preserve_empty_after_dropping_null_entries<T>(
    #[case] expected: T,
    #[case] field_name: &str,
    #[values(false, true)] null_entry: bool,
) -> KernelResult<()>
where
    T: ToSchema
        + TryFrom<StructData, Error = KernelError>
        + Into<StructData>
        + Clone
        + Debug
        + PartialEq,
{
    // GIVEN: a present map that is empty or contains only null-valued entries.
    let data: StructData = expected.clone().into();
    let (schema, mut row) = data.into_parts();
    if null_entry {
        let (index, _) = schema.field_with_index(field_name).unwrap();
        row[index] = Scalar::Map(MapData::from_pairs::<String, String>(
            [("null", None::<String>)],
            true,
        ));
    }
    // WHEN: the action is decoded through typed plan execution.
    let plan = PlanBuilder::values(schema, vec![row])?.build()?;
    let actual: Vec<T> = SyncPlanExecutor::default().execute_plan_into(plan)?;
    // THEN: dropping null entries preserves the present empty map, including Some(empty).
    assert_eq!(actual, vec![expected]);
    Ok(())
}

#[rstest]
#[case::negative_size("i", "inline", None, -1, 1)]
#[case::negative_cardinality("i", "inline", None, 1, -1)]
#[case::negative_offset("p", "file:///dv.bin", Some(-1), 1, 1)]
#[case::inline_offset("i", "inline", Some(0), 1, 1)]
#[case::short_relative_path("u", "short", None, 1, 1)]
#[case::invalid_relative_encoding("u", "____________________", None, 1, 1)]
#[case::non_ascii_relative_encoding("u", "a\u{20ac}aaaaaaaaaaaaaaaaaa", None, 1, 1)]
#[case::invalid_absolute_path("p", "relative", None, 1, 1)]
#[cfg_attr(
    feature = "adaptive-metadata-in-dev",
    case::empty_unencoded_relative("r", "", None, 1, 1)
)]
#[cfg_attr(
    feature = "adaptive-metadata-in-dev",
    case::absolute_unencoded_relative("r", "/dv.bin", None, 1, 1)
)]
#[cfg_attr(
    feature = "adaptive-metadata-in-dev",
    case::url_unencoded_relative("r", "file:///dv.bin", None, 1, 1)
)]
fn deletion_vector_scalar_decoding_retains_constructor_validation(
    #[case] storage: &str,
    #[case] path: &str,
    #[case] offset: Option<i32>,
    #[case] size: i32,
    #[case] cardinality: i64,
    #[values(DeletionVectorDescriptor::try_from, |data| DeletionVectorDescriptor::try_from(Scalar::Struct(data)))]
    convert: fn(StructData) -> KernelResult<DeletionVectorDescriptor>,
) -> KernelResult<()> {
    let storage_type = storage.parse()?;
    let data: StructData = DeletionVectorDescriptor {
        storage_type,
        path_or_inline_dv: path.to_owned(),
        offset,
        size_in_bytes: size,
        cardinality,
    }
    .into();
    let expected = DeletionVectorDescriptor::try_new(storage_type, path, offset, size, cardinality)
        .unwrap_err();
    let actual = convert(data).unwrap_err();
    assert_eq!(actual.to_string(), expected.to_string());
    Ok(())
}

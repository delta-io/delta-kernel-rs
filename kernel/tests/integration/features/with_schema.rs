//! Integration tests for `with_schema`, which changes a table to a complete target schema.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use delta_kernel::arrow::array::{Array, Int32Array, Int64Array, StringArray, new_null_array};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::schema::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, SchemaRef, StructField,
    StructType, schema_ref,
};
use delta_kernel::snapshot::{Snapshot, SnapshotRef};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{Transaction, UpdateTable, UpdateTableOperation};
use delta_kernel::{Engine, KernelError, Result};
use rstest::rstest;
use serde_json::json;
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::{
    assert_result_error_with_message, create_table_and_load_snapshot, read_actions_from_commit,
    test_table_setup, write_batch_to_table,
};

type TestEngine = Arc<DefaultEngine<TokioBackgroundExecutor>>;

fn committer() -> Box<FileSystemCommitter> {
    Box::new(FileSystemCommitter::new())
}

fn base_schema() -> SchemaRef {
    schema_ref! {
        nullable "id": INTEGER,
        nullable "name": STRING,
        nullable "extra": STRING,
        nullable "s": { nullable "a": INTEGER },
    }
}

fn max_column_id(snapshot: &Snapshot) -> i64 {
    snapshot
        .table_properties()
        .column_mapping_max_column_id
        .expect("column mapping tables track the max column ID")
}

/// Makes a new field with its own column mapping ID and physical name.
fn new_field(name: &str, data_type: impl Into<DataType>, nullable: bool, id: i64) -> StructField {
    StructField::new(name, data_type, nullable).add_metadata([
        (
            ColumnMetadataKey::ColumnMappingId.as_ref(),
            MetadataValue::Number(id),
        ),
        (
            ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
            MetadataValue::String(format!("col-new-{id}")),
        ),
    ])
}

/// Returns `schema` with `f` applied to each field. If `f` returns `None`, the field is removed.
fn map_fields(
    schema: &StructType,
    f: impl FnMut(&StructField) -> Option<StructField>,
) -> StructType {
    StructType::try_new(schema.fields().filter_map(f)).unwrap()
}

fn map_field(
    schema: &StructType,
    name: &str,
    f: impl Fn(&StructField) -> StructField,
) -> StructType {
    map_fields(schema, |field| {
        Some(if field.name() == name {
            f(field)
        } else {
            field.clone()
        })
    })
}

fn with_field_appended(schema: &StructType, field: StructField) -> StructType {
    StructType::try_new(schema.fields().cloned().chain([field])).unwrap()
}

fn with_data_type(field: &StructField, data_type: impl Into<DataType>) -> StructField {
    StructField {
        data_type: data_type.into(),
        ..field.clone()
    }
}

fn build_alter(
    snapshot: &SnapshotRef,
    schema: StructType,
    engine: &dyn Engine,
) -> Result<Transaction<UpdateTable>> {
    snapshot
        .clone()
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .with_schema(Arc::new(schema))
        .build(engine, committer())
}

fn alter_to(
    snapshot: &SnapshotRef,
    schema: StructType,
    engine: &dyn Engine,
) -> Result<SnapshotRef> {
    Ok(build_alter(snapshot, schema, engine)?
        .commit(engine)?
        .unwrap_post_commit_snapshot())
}

async fn write_ids(
    snapshot: &SnapshotRef,
    engine: &TestEngine,
    ids: Vec<i32>,
) -> Result<SnapshotRef> {
    let arrow_schema: delta_kernel::arrow::datatypes::SchemaRef = Arc::new(
        snapshot
            .schema()
            .as_ref()
            .try_into_arrow()
            .map_err(KernelError::from)?,
    );
    let num_rows = ids.len();
    let names: Vec<String> = ids.iter().map(|id| format!("name-{id}")).collect();
    let mut columns: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int32Array::from(ids)),
        Arc::new(StringArray::from(names)),
    ];
    for field in arrow_schema.fields().iter().skip(2) {
        columns.push(new_null_array(field.data_type(), num_rows));
    }
    let batch = RecordBatch::try_new(arrow_schema, columns).map_err(KernelError::from)?;
    write_batch_to_table(snapshot, engine.as_ref(), batch, HashMap::new()).await
}

fn read_all(snapshot: &SnapshotRef, engine: &TestEngine) -> Result<Vec<RecordBatch>> {
    let scan = snapshot.clone().scan_builder().build()?;
    test_utils::read_scan(&scan, engine.clone())
}

fn cm_table(
    table_path: &str,
    engine: &dyn Engine,
    cm_mode: &str,
    extra_properties: &[(&str, &str)],
) -> Result<SnapshotRef> {
    let mut properties = vec![("delta.columnMapping.mode", cm_mode)];
    properties.extend_from_slice(extra_properties);
    create_table_and_load_snapshot(table_path, base_schema(), engine, &properties)
}

// === Successful evolution ===

#[rstest]
#[tokio::test]
async fn with_schema_adds_drops_renames_and_relaxes_in_one_commit(
    #[values("name", "id")] cm_mode: &str,
) -> Result<()> {
    // GIVEN: a table with data. The data file has null values in `extra` and `s`.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), cm_mode, &[])?;
    let v1 = write_ids(&v0, &engine, vec![1, 2]).await?;
    let old_max = max_column_id(&v1);

    // WHEN: one commit renames `name` to `full_name`, drops `extra`, adds a top-level and a nested
    // column, and adds a comment
    let target = map_fields(&v1.schema(), |field| match field.name().as_str() {
        "extra" => None,
        "name" => Some(field.with_name("full_name")),
        "id" => Some(field.clone().add_metadata([("comment", "row id")])),
        "s" => {
            let DataType::Struct(inner) = field.data_type() else {
                panic!("s is a struct")
            };
            let inner =
                with_field_appended(inner, new_field("b", DataType::STRING, true, old_max + 2));
            Some(with_data_type(field, inner))
        }
        _ => Some(field.clone()),
    });
    let target = with_field_appended(
        &target,
        new_field("country", DataType::STRING, true, old_max + 1),
    );

    let v2 = alter_to(&v1, target.clone(), engine.as_ref())?;

    // THEN: the new schema is in the commit and in a fresh snapshot, and `maxColumnId` covers the
    // new IDs
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    for snapshot in [&v2, &fresh] {
        assert_eq!(snapshot.version(), 2);
        assert_eq!(snapshot.schema().as_ref(), &target);
        assert_eq!(max_column_id(snapshot), old_max + 2);
    }

    // AND: the renamed column keeps its data because its physical name does not change
    let batches = read_all(&fresh, &engine)?;
    let mut full_names = Vec::new();
    for batch in &batches {
        assert!(batch.column_by_name("extra").is_none());
        let country = batch.column_by_name("country").expect("added column");
        assert_eq!(country.null_count(), batch.num_rows());
        let names = batch
            .column_by_name("full_name")
            .expect("renamed column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string column");
        full_names.extend(names.iter().map(|n| n.unwrap().to_string()));
    }
    full_names.sort();
    assert_eq!(full_names, ["name-1", "name-2"]);
    Ok(())
}

#[tokio::test]
async fn with_schema_widens_type_and_records_type_change() -> Result<()> {
    // GIVEN: a table with type widening and an `int` column that has data
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "name",
        &[("delta.enableTypeWidening", "true")],
    )?;
    let v1 = write_ids(&v0, &engine, vec![7]).await?;

    // WHEN: the column becomes `long`
    let target = map_field(&v1.schema(), "id", |field| {
        with_data_type(field, DataType::LONG)
    });
    let v2 = alter_to(&v1, target, engine.as_ref())?;

    // THEN: the column is `long` and has one `delta.typeChanges` entry
    let id = v2.schema().field("id").cloned().expect("id");
    assert_eq!(id.data_type(), &DataType::LONG);
    let expected_history =
        MetadataValue::Other(json!([{ "fromType": "integer", "toType": "long" }]));
    assert_eq!(
        id.get_config_value(&ColumnMetadataKey::TypeChanges),
        Some(&expected_history)
    );

    // AND: the old `int` data reads as `long`
    let batches = read_all(&v2, &engine)?;
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("long column")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(ids, [7]);

    // WHEN: a later target omits the Delta-managed history
    // THEN: the table keeps it
    let without_history = map_field(&v2.schema(), "id", |field| {
        let mut field = field.clone();
        field
            .metadata
            .remove(ColumnMetadataKey::TypeChanges.as_ref());
        field.add_metadata([("comment", "widened")])
    });
    let v3 = alter_to(&v2, without_history, engine.as_ref())?;
    let id = v3.schema().field("id").cloned().expect("id");
    assert_eq!(
        id.get_config_value(&ColumnMetadataKey::TypeChanges),
        Some(&expected_history)
    );
    assert_eq!(
        id.metadata().get("comment"),
        Some(&MetadataValue::String("widened".into()))
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_during_write_exposes_new_schema_to_write_state() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let target = with_field_appended(
        &v0.schema(),
        new_field("country", DataType::STRING, true, max_column_id(&v0) + 1),
    );

    let txn = v0
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_schema(Arc::new(target))
        .build(engine.as_ref(), committer())?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    assert!(write_context.logical_data_schema().contains("country"));
    let post = txn.commit(engine.as_ref())?.unwrap_post_commit_snapshot();
    assert!(post.schema().contains("country"));
    Ok(())
}

#[tokio::test]
async fn with_schema_relaxes_nullability_and_rejects_tightening() -> Result<()> {
    // GIVEN: a table with a required column and an array that cannot hold null elements
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = Arc::new(StructType::try_new([
        StructField::not_null("id", DataType::INTEGER),
        StructField::nullable("arr", ArrayType::new(DataType::INTEGER, false)),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;

    // WHEN: both become nullable
    let target = map_fields(&v0.schema(), |field| {
        Some(match field.name().as_str() {
            "id" => StructField {
                nullable: true,
                ..field.clone()
            },
            _ => with_data_type(field, ArrayType::new(DataType::INTEGER, true)),
        })
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: the commit and a fresh snapshot have the nullable types
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    for snapshot in [&v1, &fresh] {
        let schema = snapshot.schema();
        assert!(schema.field("id").unwrap().is_nullable());
        assert_eq!(
            schema.field("arr").map(StructField::data_type),
            Some(&DataType::from(ArrayType::new(DataType::INTEGER, true)))
        );
    }

    // AND: making the array elements non-nullable again is rejected
    let tightened = map_field(&v1.schema(), "arr", |field| {
        with_data_type(field, ArrayType::new(DataType::INTEGER, false))
    });
    assert_result_error_with_message(build_alter(&v1, tightened, engine.as_ref()), "non-nullable");
    Ok(())
}

#[tokio::test]
async fn with_schema_keeps_file_column_and_adds_a_field() -> Result<()> {
    // GIVEN: a table with a file column
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("f", DataType::file_type()),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;

    // WHEN: the target schema has the same file column and a new field
    let target = with_field_appended(
        &v0.schema(),
        new_field("c", DataType::STRING, true, max_column_id(&v0) + 1),
    );
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: the file column does not change and the new field exists
    assert_eq!(v1.schema().field("f"), v0.schema().field("f"));
    assert!(v1.schema().contains("c"));
    Ok(())
}

#[rstest]
#[case::alter_table(UpdateTableOperation::AlterTable, false, true)]
#[case::write(UpdateTableOperation::Write, true, false)]
#[tokio::test]
async fn with_schema_with_the_current_schema_writes_metadata_only_for_alter_table(
    #[case] operation: UpdateTableOperation,
    #[case] data_change: bool,
    #[case] expect_metadata: bool,
) -> Result<()> {
    // GIVEN: a table
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;

    // WHEN: a transaction sets the schema that the table already has
    let post = v0
        .clone()
        .update_table(operation, "test-engine", data_change)
        .with_schema(v0.schema())
        .build(engine.as_ref(), committer())?
        .commit(engine.as_ref())?
        .unwrap_post_commit_snapshot();

    // THEN: only ALTER TABLE writes a Metadata action
    let metadata = read_actions_from_commit(post.table_root(), 1, "metaData")?;
    assert_eq!(metadata.len(), usize::from(expect_metadata));
    Ok(())
}

#[tokio::test]
async fn with_schema_reordering_fields_writes_metadata_in_a_data_operation() -> Result<()> {
    // GIVEN: a table
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;

    // WHEN: a data operation sets the same fields in a different order
    let reordered = StructType::try_new(v0.schema().fields().cloned().rev())?;
    let post = v0
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_schema(Arc::new(reordered.clone()))
        .build(engine.as_ref(), committer())?
        .commit(engine.as_ref())?
        .unwrap_post_commit_snapshot();

    // THEN: the commit has a Metadata action with the new order
    assert_eq!(
        read_actions_from_commit(post.table_root(), 1, "metaData")?.len(),
        1
    );
    assert_eq!(post.schema().as_ref(), &reordered);
    Ok(())
}

#[tokio::test]
async fn with_schema_rejects_widening_a_partition_column() -> Result<()> {
    // GIVEN: a table with type widening that is partitioned by an `int` column
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(DataLayout::partitioned(["id"]))
        .with_table_properties([
            ("delta.columnMapping.mode", "name"),
            ("delta.enableTypeWidening", "true"),
        ])
        .build(engine.as_ref(), committer())?
        .commit(engine.as_ref())?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;

    // WHEN: the target widens the partition column
    let target = map_field(&v0.schema(), "id", |field| {
        with_data_type(field, DataType::LONG)
    });

    // THEN: the build fails
    assert_result_error_with_message(
        build_alter(&v0, target, engine.as_ref()),
        "partition column",
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_assigns_ids_only_to_new_fields_without_annotations() -> Result<()> {
    // GIVEN: a table
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let old_max = max_column_id(&v0);
    let supplied_id = old_max + 5;

    // WHEN: the target adds `c` and `e.f` without annotations, and `d` with its own ID and
    // physical name
    let bare_struct = StructField::nullable(
        "e",
        StructType::try_new([StructField::nullable("f", DataType::STRING)])?,
    );
    let target = [
        StructField::nullable("c", DataType::STRING),
        new_field("d", DataType::STRING, true, supplied_id),
        bare_struct,
    ]
    .into_iter()
    .fold(v0.schema().as_ref().clone(), |schema, field| {
        with_field_appended(&schema, field)
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: `d` keeps its values and Kernel gives new values to the other fields
    let schema = v1.schema();
    let d = schema.field("d").expect("supplied field");
    assert_eq!(d.column_mapping_id(), Some(supplied_id));
    assert_eq!(
        d.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName),
        Some(&MetadataValue::String(format!("col-new-{supplied_id}")))
    );

    let DataType::Struct(e) = schema.field("e").expect("added struct").data_type() else {
        panic!("e is a struct")
    };
    let assigned = [
        schema.field("c").expect("added field"),
        schema.field("e").expect("added struct"),
        e.field("f").expect("added nested field"),
    ];
    let mut assigned_ids: Vec<i64> = assigned
        .iter()
        .map(|field| field.column_mapping_id().expect("assigned ID"))
        .collect();
    for field in assigned {
        let physical_name = field
            .get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
            .expect("assigned physical name");
        assert!(
            matches!(physical_name, MetadataValue::String(name) if name.starts_with("col-")
                && !name.starts_with("col-new-"))
        );
    }
    // New IDs start after the largest supplied ID, so they are not equal to it.
    assert!(assigned_ids.iter().all(|id| *id > supplied_id));
    assigned_ids.sort();
    assigned_ids.dedup();
    assert_eq!(assigned_ids.len(), 3);
    assert_eq!(max_column_id(&v1), *assigned_ids.last().unwrap());
    Ok(())
}

/// Returns `field` with `new` added to the struct that `field` has, or that its array elements or
/// map values have.
fn with_field_added_to_inner_struct(field: &StructField, new: StructField) -> StructField {
    let append = |inner: &StructType| DataType::from(with_field_appended(inner, new.clone()));
    let data_type = match field.data_type() {
        DataType::Struct(inner) => append(inner),
        DataType::Array(array) => match array.element_type() {
            DataType::Struct(inner) => ArrayType::new(append(inner), array.contains_null()).into(),
            other => panic!("unexpected element type {other}"),
        },
        DataType::Map(map) => match map.value_type() {
            DataType::Struct(inner) => MapType::new(
                map.key_type().clone(),
                append(inner),
                map.value_contains_null(),
            )
            .into(),
            other => panic!("unexpected value type {other}"),
        },
        other => panic!("unexpected type {other}"),
    };
    with_data_type(field, data_type)
}

#[tokio::test]
async fn with_schema_assigns_ids_to_fields_added_inside_containers() -> Result<()> {
    // GIVEN: a table with a struct, an array of structs, and a map with struct values
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let inner = |name: &str| StructType::try_new([StructField::nullable(name, DataType::INTEGER)]);
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("s", inner("a")?),
        StructField::nullable("arr", ArrayType::new(inner("x")?, true)),
        StructField::nullable("m", MapType::new(DataType::STRING, inner("y")?, true)),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;
    let old_max = max_column_id(&v0);

    // WHEN: the target adds a field without annotations to each inner struct
    let new_field = StructField::nullable("z", DataType::STRING);
    let target = map_fields(&v0.schema(), |field| {
        Some(with_field_added_to_inner_struct(field, new_field.clone()))
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: each new field has a different ID that is larger than the old maximum, and
    // `maxColumnId` is the largest of them
    let mut new_ids = Vec::new();
    for name in ["s", "arr", "m"] {
        let field = v1.schema().field(name).cloned().expect("column");
        let inner = match field.data_type() {
            DataType::Struct(inner) => inner.clone(),
            DataType::Array(array) => match array.element_type() {
                DataType::Struct(inner) => inner.clone(),
                other => panic!("unexpected element type {other}"),
            },
            DataType::Map(map) => match map.value_type() {
                DataType::Struct(inner) => inner.clone(),
                other => panic!("unexpected value type {other}"),
            },
            other => panic!("unexpected type {other}"),
        };
        new_ids.push(
            inner
                .field("z")
                .expect("new field")
                .column_mapping_id()
                .unwrap(),
        );
    }
    assert!(new_ids.iter().all(|id| *id > old_max));
    assert_eq!(HashSet::<i64>::from_iter(new_ids.clone()).len(), 3);
    assert_eq!(max_column_id(&v1), *new_ids.iter().max().unwrap());
    Ok(())
}

#[tokio::test]
async fn with_schema_treats_a_field_without_annotations_as_a_new_column() -> Result<()> {
    // GIVEN: a table with a column `name`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let old_name = v0.schema().field("name").cloned().expect("name");

    // WHEN: the target has a `name` column without annotations
    let target = map_field(&v0.schema(), "name", |_| {
        StructField::nullable("name", DataType::STRING)
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: `name` is a new column with a new ID and a new physical name
    let new_name = v1.schema().field("name").cloned().expect("name");
    assert!(new_name.column_mapping_id() > old_name.column_mapping_id());
    assert_ne!(
        new_name.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName),
        old_name.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_adds_file_columns_without_annotations() -> Result<()> {
    // GIVEN: a table that has a file column, and so supports the file type
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = Arc::new(StructType::try_new([StructField::nullable(
        "f0",
        DataType::file_type(),
    )])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;
    let old_max = max_column_id(&v0);

    // WHEN: the target adds a file column and an array of files, both without annotations
    let target = [
        StructField::nullable("f", DataType::file_type()),
        StructField::nullable("fs", ArrayType::new(DataType::file_type(), true)),
    ]
    .into_iter()
    .fold(v0.schema().as_ref().clone(), |schema, field| {
        with_field_appended(&schema, field)
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: the columns have IDs that are larger than the old maximum
    for name in ["f", "fs"] {
        let field = v1.schema().field(name).cloned().expect("added column");
        assert!(field.column_mapping_id().unwrap() > old_max);
    }
    assert!(max_column_id(&v1) > old_max);
    Ok(())
}

#[tokio::test]
async fn with_schema_keeps_supplied_nested_ids_on_added_array_column() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let old_max = max_column_id(&v0);
    let field = array_field_with_nested_id(old_max + 1, old_max + 2);
    let target = with_field_appended(&v0.schema(), field.clone());

    let v1 = alter_to(&v0, target, engine.as_ref())?;
    assert_eq!(v1.schema().field("arr"), Some(&field));
    assert_eq!(max_column_id(&v1), old_max + 2);
    Ok(())
}

#[tokio::test]
async fn with_schema_widens_clustering_column() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(DataLayout::clustered(["id"]))
        .with_table_properties([
            ("delta.columnMapping.mode", "name"),
            ("delta.enableTypeWidening", "true"),
        ])
        .build(engine.as_ref(), committer())?
        .commit(engine.as_ref())?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    let target = map_field(&v0.schema(), "id", |field| {
        with_data_type(field, DataType::LONG)
    });

    let v1 = alter_to(&v0, target, engine.as_ref())?;
    assert_eq!(
        v1.schema().field("id").map(StructField::data_type),
        Some(&DataType::LONG)
    );
    Ok(())
}

/// Returns the entries of the `delta.columnMapping.nested.ids` annotation of `field`.
fn nested_id_entries(field: &StructField) -> Vec<i64> {
    match field.get_config_value(&ColumnMetadataKey::ColumnMappingNestedIds) {
        Some(MetadataValue::Other(serde_json::Value::Object(entries))) => {
            entries.values().map(|id| id.as_i64().unwrap()).collect()
        }
        other => panic!("expected nested IDs on '{}', got {other:?}", field.name()),
    }
}

/// Adds an array column and a map column without annotations. Kernel must give them IDs and
/// nested IDs.
async fn assert_bare_containers_get_nested_ids(feature_property: &str) -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "id",
        &[(feature_property, "true")],
    )?;
    let old_max = max_column_id(&v0);
    let target = [
        StructField::nullable("arr", ArrayType::new(DataType::INTEGER, true)),
        StructField::nullable(
            "m",
            MapType::new(
                DataType::STRING,
                ArrayType::new(DataType::INTEGER, true),
                true,
            ),
        ),
    ]
    .into_iter()
    .fold(v0.schema().as_ref().clone(), |schema, field| {
        with_field_appended(&schema, field)
    });

    let v1 = alter_to(&v0, target, engine.as_ref())?;
    let schema = v1.schema();
    let mut new_ids = Vec::new();
    for (name, expected_nested) in [("arr", 1), ("m", 3)] {
        let field = schema.field(name).expect("added column");
        let nested = nested_id_entries(field);
        assert_eq!(nested.len(), expected_nested, "nested IDs of '{name}'");
        new_ids.push(field.column_mapping_id().expect("assigned ID"));
        new_ids.extend(nested);
    }
    assert!(new_ids.iter().all(|id| *id > old_max));
    let largest = *new_ids.iter().max().unwrap();
    new_ids.sort();
    new_ids.dedup();
    assert_eq!(new_ids.len(), 6, "all new IDs are unique");
    assert_eq!(max_column_id(&v1), largest);
    Ok(())
}

#[rstest]
#[tokio::test]
async fn with_schema_assigns_nested_ids_on_iceberg_compat_tables(
    #[values("delta.enableIcebergCompatV2", "delta.enableIcebergCompatV3")] feature_property: &str,
) -> Result<()> {
    assert_bare_containers_get_nested_ids(feature_property).await
}

#[cfg(feature = "adaptive-metadata-in-dev")]
#[tokio::test]
async fn with_schema_assigns_nested_ids_on_iceberg_native_v4_tables() -> Result<()> {
    assert_bare_containers_get_nested_ids("delta.enableIcebergNativeV4").await
}

#[tokio::test]
async fn with_schema_does_not_add_nested_ids_without_iceberg_compat() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let target = with_field_appended(
        &v0.schema(),
        StructField::nullable("arr", ArrayType::new(DataType::INTEGER, true)),
    );
    let v1 = alter_to(&v0, target, engine.as_ref())?;
    let arr = v1.schema().field("arr").cloned().expect("added column");
    assert_eq!(
        arr.get_config_value(&ColumnMetadataKey::ColumnMappingNestedIds),
        None
    );
    Ok(())
}

#[rstest]
#[tokio::test]
async fn with_schema_rejects_supplied_container_without_nested_ids_on_iceberg_compat_tables(
    #[values("delta.enableIcebergCompatV2", "delta.enableIcebergCompatV3")] feature_property: &str,
) -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "id",
        &[(feature_property, "true")],
    )?;
    let field = new_field(
        "arr",
        ArrayType::new(DataType::INTEGER, true),
        true,
        max_column_id(&v0) + 1,
    );
    let target = with_field_appended(&v0.schema(), field);
    assert_result_error_with_message(
        build_alter(&v0, target, engine.as_ref()),
        "Expected 1 entries, found 0",
    );
    Ok(())
}

// The V2 case fails in the check for widenings. The V3 case fails in the Iceberg compatibility
// validator, which runs on the new schema.
#[rstest]
#[case::v2_int_to_long("delta.enableIcebergCompatV2", DataType::INTEGER, DataType::LONG, None)]
#[case::v3_int_to_long("delta.enableIcebergCompatV3", DataType::INTEGER, DataType::LONG, None)]
#[case::v2_date_to_timestamp_ntz(
    "delta.enableIcebergCompatV2",
    DataType::DATE,
    DataType::TIMESTAMP_NTZ,
    Some("does not allow this type change")
)]
#[case::v3_date_to_timestamp_ntz(
    "delta.enableIcebergCompatV3",
    DataType::DATE,
    DataType::TIMESTAMP_NTZ,
    Some("does not support type change")
)]
#[tokio::test]
async fn with_schema_applies_iceberg_compat_type_widening_rules(
    #[case] feature_property: &str,
    #[case] from: DataType,
    #[case] to: DataType,
    #[case] error_contains: Option<&str>,
) -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    // The `created_at` column makes the table support `timestamp_ntz`.
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("c", from),
        StructField::nullable("created_at", DataType::TIMESTAMP_NTZ),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[
            (feature_property, "true"),
            ("delta.enableTypeWidening", "true"),
        ],
    )?;
    let target = map_field(&v0.schema(), "c", |field| with_data_type(field, to.clone()));
    let result = build_alter(&v0, target, engine.as_ref());
    match error_contains {
        None => {
            result?;
        }
        Some(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

// === Rejected targets ===

fn add_not_null(schema: &StructType, max_id: i64) -> StructType {
    with_field_appended(schema, new_field("c", DataType::STRING, false, max_id + 1))
}

fn add_id_not_above_max(schema: &StructType, _max_id: i64) -> StructType {
    // The schema does not use ID 0, but 0 is not larger than the maximum ID. A dropped column
    // can leave an ID like this.
    with_field_appended(schema, new_field("c", DataType::STRING, true, 0))
}

fn add_reusing_physical_name(schema: &StructType, max_id: i64) -> StructType {
    let existing = schema
        .field("name")
        .unwrap()
        .get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
        .unwrap()
        .clone();
    let field = new_field("c", DataType::STRING, true, max_id + 1).add_metadata([(
        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
        existing,
    )]);
    with_field_appended(schema, field)
}

fn add_with_default(schema: &StructType, max_id: i64) -> StructType {
    let field = new_field("c", DataType::STRING, true, max_id + 1)
        .add_metadata([("CURRENT_DEFAULT", "'x'")]);
    with_field_appended(schema, field)
}

fn add_with_only_physical_name(schema: &StructType, _max_id: i64) -> StructType {
    let field = StructField::nullable("c", DataType::STRING).add_metadata([(
        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
        MetadataValue::String("col-c".into()),
    )]);
    with_field_appended(schema, field)
}

fn add_with_only_id(schema: &StructType, max_id: i64) -> StructType {
    let field = StructField::nullable("c", DataType::STRING).add_metadata([(
        ColumnMetadataKey::ColumnMappingId.as_ref(),
        MetadataValue::Number(max_id + 1),
    )]);
    with_field_appended(schema, field)
}

fn add_bare_struct_with_partial_child(schema: &StructType, max_id: i64) -> StructType {
    let child = StructField::nullable("x", DataType::STRING).add_metadata([(
        ColumnMetadataKey::ColumnMappingId.as_ref(),
        MetadataValue::Number(max_id + 1),
    )]);
    let parent = StructField::nullable("c", StructType::try_new([child]).unwrap());
    with_field_appended(schema, parent)
}

/// Makes an array column with its own ID and the nested ID `element_id` for the element.
fn array_field_with_nested_id(id: i64, element_id: i64) -> StructField {
    new_field("arr", ArrayType::new(DataType::INTEGER, true), true, id).add_metadata([(
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
        MetadataValue::Other(json!({ format!("col-new-{id}.element"): element_id })),
    )])
}

fn add_nested_id_not_above_max(schema: &StructType, max_id: i64) -> StructType {
    with_field_appended(schema, array_field_with_nested_id(max_id + 1, max_id))
}

fn add_nested_id_equal_to_field_id(schema: &StructType, max_id: i64) -> StructType {
    with_field_appended(schema, array_field_with_nested_id(max_id + 1, max_id + 1))
}

fn tighten_nullability(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "id", |field| StructField {
        nullable: false,
        ..field.clone()
    })
}

fn change_string_to_int(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "name", |field| {
        with_data_type(field, DataType::INTEGER)
    })
}

fn widen_without_feature(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "id", |field| with_data_type(field, DataType::LONG))
}

fn move_nested_field_to_root(schema: &StructType, max_id: i64) -> StructType {
    let DataType::Struct(inner) = schema.field("s").unwrap().data_type() else {
        panic!("s is a struct")
    };
    let moved = inner.field("a").unwrap().clone();
    let emptied =
        StructType::try_new([new_field("b", DataType::STRING, true, max_id + 1)]).unwrap();
    let schema = map_field(schema, "s", |field| with_data_type(field, emptied.clone()));
    with_field_appended(&schema, moved.with_name("a"))
}

fn wrap_existing_column_in_new_struct(schema: &StructType, max_id: i64) -> StructType {
    let wrapped = schema.field("id").unwrap().clone();
    let wrapper = new_field(
        "w",
        StructType::try_new([wrapped]).unwrap(),
        true,
        max_id + 1,
    );
    let without_id = map_fields(schema, |field| {
        (field.name() != "id").then(|| field.clone())
    });
    with_field_appended(&without_id, wrapper)
}

fn add_current_default(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "id", |field| {
        field.clone().add_metadata([("CURRENT_DEFAULT", "1")])
    })
}

fn add_identity_annotation(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "id", |field| {
        field
            .clone()
            .add_metadata([("delta.identity.start", MetadataValue::Number(1))])
    })
}

fn change_physical_name(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "id", |field| {
        field.clone().add_metadata([(
            ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
            "other",
        )])
    })
}

#[rstest]
#[case::add_not_null(add_not_null, "non-nullable")]
#[case::add_id_not_above_max(add_id_not_above_max, "must be greater than")]
#[case::add_reusing_physical_name(add_reusing_physical_name, "already used")]
#[case::add_with_default(add_with_default, "CURRENT_DEFAULT")]
#[case::add_with_only_id(add_with_only_id, "both a column mapping ID and a physical name")]
#[case::add_with_only_physical_name(
    add_with_only_physical_name,
    "both a column mapping ID and a physical name"
)]
#[case::add_bare_struct_with_partial_child(
    add_bare_struct_with_partial_child,
    "both a column mapping ID and a physical name"
)]
#[case::add_nested_id_not_above_max(add_nested_id_not_above_max, "must be greater than")]
#[case::add_nested_id_equal_to_field_id(add_nested_id_equal_to_field_id, "used more than once")]
#[case::tighten_nullability(tighten_nullability, "nullable to non-nullable")]
#[case::change_string_to_int(change_string_to_int, "does not allow this type change")]
#[case::widen_without_feature(widen_without_feature, "typeWidening")]
#[case::move_nested_field_to_root(move_nested_field_to_root, "different parent")]
#[case::wrap_existing_column_in_new_struct(wrap_existing_column_in_new_struct, "different parent")]
#[case::add_current_default(add_current_default, "does not support allowColumnDefaults")]
#[case::add_identity_annotation(add_identity_annotation, "delta.identity.start")]
#[case::change_physical_name(change_physical_name, "inconsistent physical names")]
#[tokio::test]
async fn with_schema_rejects_invalid_target(
    #[case] make_target: fn(&StructType, i64) -> StructType,
    #[case] error_contains: &str,
) -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let target = make_target(&v0.schema(), max_column_id(&v0));
    assert_result_error_with_message(build_alter(&v0, target, engine.as_ref()), error_contains);
    Ok(())
}

#[rstest]
#[case::drop(None, "Cannot drop partition column")]
#[case::rename(Some("renamed"), "Cannot rename partition column")]
#[tokio::test]
async fn with_schema_rejects_dropping_or_renaming_partition_column(
    #[case] rename_to: Option<&str>,
    #[case] error_contains: &str,
) -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(DataLayout::partitioned(["name"]))
        .with_table_properties([("delta.columnMapping.mode", "name")])
        .build(engine.as_ref(), committer())?
        .commit(engine.as_ref())?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    let target = map_fields(&v0.schema(), |field| {
        if field.name() != "name" {
            return Some(field.clone());
        }
        rename_to.map(|name| field.with_name(name))
    });
    assert_result_error_with_message(build_alter(&v0, target, engine.as_ref()), error_contains);
    Ok(())
}

#[tokio::test]
async fn with_schema_rejects_dropping_clustering_column() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(DataLayout::clustered(["name"]))
        .with_table_properties([("delta.columnMapping.mode", "name")])
        .build(engine.as_ref(), committer())?
        .commit(engine.as_ref())?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    let target = map_fields(&v0.schema(), |field| {
        (field.name() != "name").then(|| field.clone())
    });
    assert_result_error_with_message(
        build_alter(&v0, target, engine.as_ref()),
        "clustering column",
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_requires_column_mapping() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = create_table_and_load_snapshot(&table_path, base_schema(), engine.as_ref(), &[])?;
    let target = with_field_appended(&v0.schema(), StructField::nullable("c", DataType::STRING));
    assert_result_error_with_message(
        build_alter(&v0, target, engine.as_ref()),
        "requires column mapping",
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_cannot_be_combined_with_add_column() -> Result<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let result = v0
        .clone()
        .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
        .with_schema(v0.schema())
        .add_column(StructField::nullable("c", DataType::STRING))
        .build(engine.as_ref(), committer());
    assert_result_error_with_message(result, "cannot be combined");
    Ok(())
}

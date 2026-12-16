//! Integration tests for `with_schema`, which changes a table to a complete target schema.

use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::datatypes::SchemaRef as ArrowSchemaRef;
use delta_kernel::arrow::json::writer::JsonArray;
use delta_kernel::arrow::json::{ReaderBuilder, WriterBuilder};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::schema::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, SchemaRef, StructField,
    StructType, schema_ref,
};
use delta_kernel::snapshot::{Snapshot, SnapshotRef};
use delta_kernel::transaction::{Transaction, UpdateTable, UpdateTableOperation};
use delta_kernel::{Engine, KernelError, Result};
use rstest::rstest;
use serde_json::{Value, json};
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::{
    assert_result_error_with_message, create_table_and_load_snapshot, read_actions_from_commit,
    read_scan, test_table_setup,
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

/// Commits a `Write` that sets `target`, if given, and writes `rows`, one JSON object per line.
async fn write_rows(
    snapshot: &SnapshotRef,
    engine: &TestEngine,
    target: Option<StructType>,
    rows: &str,
) -> Result<SnapshotRef> {
    let mut builder =
        snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine", true);
    if let Some(target) = target {
        builder = builder.with_schema(Arc::new(target));
    }
    let mut txn = builder.build(engine.as_ref(), committer())?;
    let context = txn.write_state()?.write_context_builder().build()?;
    let arrow_schema: ArrowSchemaRef = Arc::new(
        context
            .logical_data_schema()
            .as_ref()
            .try_into_arrow()
            .map_err(KernelError::from)?,
    );
    let batch = ReaderBuilder::new(arrow_schema)
        .build(Cursor::new(rows))
        .map_err(KernelError::from)?
        .next()
        .expect("at least one row")
        .map_err(KernelError::from)?;
    let adds = engine
        .write_parquet(&ArrowEngineData::new(batch), &context)
        .await?;
    txn.add_files(adds);
    Ok(txn.commit(engine.as_ref())?.unwrap_post_commit_snapshot())
}

/// Reads `columns` of all rows in the latest version, as JSON objects sorted by their text.
fn read_rows(table_path: &str, engine: &TestEngine, columns: &[&str]) -> Result<Vec<Value>> {
    let snapshot = Snapshot::builder_for(table_path).build(engine.as_ref())?;
    let mut rows = Vec::new();
    for batch in read_scan(&snapshot.scan_builder().build()?, engine.clone())? {
        let indices: Vec<_> = columns
            .iter()
            .map(|column| batch.schema().index_of(column).unwrap())
            .collect();
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build::<_, JsonArray>(Vec::new());
        writer
            .write(&batch.project(&indices).map_err(KernelError::from)?)
            .map_err(KernelError::from)?;
        writer.finish().map_err(KernelError::from)?;
        rows.extend(serde_json::from_slice::<Vec<Value>>(&writer.into_inner()).unwrap());
    }
    rows.sort_by_key(Value::to_string);
    Ok(rows)
}

fn parse_rows(rows: &[&str]) -> Vec<Value> {
    let mut rows: Vec<Value> = rows
        .iter()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    rows.sort_by_key(Value::to_string);
    rows
}

// === Successful evolution ===

#[rstest]
#[case::field("id", r#"{"id": null, "arr": [2], "m": {"a": 2}}"#)]
#[case::array_element("arr", r#"{"id": 2, "arr": [null], "m": {"a": 2}}"#)]
#[case::map_value("m", r#"{"id": 2, "arr": [2], "m": {"a": null}}"#)]
#[tokio::test]
async fn with_schema_relaxing_nullability_writes_metadata_in_a_data_operation(
    #[case] column: &str,
    #[case] new_row: &str,
) -> Result<()> {
    // GIVEN: a table with a required field, an array without null elements, and a map without
    // null values, and a row in it
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = Arc::new(StructType::try_new([
        StructField::not_null("id", DataType::INTEGER),
        StructField::nullable("arr", ArrayType::new(DataType::INTEGER, false)),
        StructField::nullable(
            "m",
            MapType::new(DataType::STRING, DataType::INTEGER, false),
        ),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;
    let old_row = r#"{"id": 1, "arr": [1], "m": {"a": 1}}"#;
    let v1 = write_rows(&v0, &engine, None, old_row).await?;

    // WHEN: a data operation makes `column` nullable and writes a row with a null there
    let target = map_field(&v1.schema(), column, |field| match field.data_type() {
        DataType::Array(_) => with_data_type(field, ArrayType::new(DataType::INTEGER, true)),
        DataType::Map(_) => with_data_type(
            field,
            MapType::new(DataType::STRING, DataType::INTEGER, true),
        ),
        _ => StructField {
            nullable: true,
            ..field.clone()
        },
    });
    let post = write_rows(&v1, &engine, Some(target.clone()), new_row).await?;

    // THEN: the commit has a Metadata action, a fresh snapshot has the nullable type, and both
    // rows read back
    assert_eq!(
        read_actions_from_commit(post.table_root(), 2, "metaData")?.len(),
        1
    );
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(fresh.schema().as_ref(), &target);
    assert_eq!(
        read_rows(&table_path, &engine, &["id", "arr", "m"])?,
        parse_rows(&[old_row, new_row])
    );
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

fn xy_struct() -> StructType {
    StructType::try_new([
        StructField::nullable("x", DataType::INTEGER),
        StructField::nullable("y", DataType::INTEGER),
    ])
    .unwrap()
}

/// Returns `data_type` with the fields of its struct reversed. The struct can be inside an array
/// element or a map value.
fn with_struct_fields_reversed(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Struct(inner) => StructType::try_new(inner.fields().cloned().rev())
            .unwrap()
            .into(),
        DataType::Array(array) => ArrayType::new(
            with_struct_fields_reversed(array.element_type()),
            array.contains_null(),
        )
        .into(),
        DataType::Map(map) => MapType::new(
            map.key_type().clone(),
            with_struct_fields_reversed(map.value_type()),
            map.value_contains_null(),
        )
        .into(),
        other => panic!("no struct in {other:?}"),
    }
}

/// Returns the paths of all struct fields in `schema`, in order. `StructType` equality ignores
/// the field order, so the tests compare these paths.
fn field_paths_in_order(schema: &StructType) -> Vec<String> {
    fn visit(data_type: &DataType, prefix: &str, out: &mut Vec<String>) {
        match data_type {
            DataType::Struct(inner) => {
                for field in inner.fields() {
                    let path = format!("{prefix}{}", field.name());
                    out.push(path.clone());
                    visit(field.data_type(), &format!("{path}."), out);
                }
            }
            DataType::Array(array) => {
                visit(array.element_type(), &format!("{prefix}element."), out)
            }
            DataType::Map(map) => {
                visit(map.key_type(), &format!("{prefix}key."), out);
                visit(map.value_type(), &format!("{prefix}value."), out);
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    visit(&DataType::from(schema.clone()), "", &mut out);
    out
}

#[rstest]
#[case::top_level(DataType::INTEGER, |x, _| json!(x))]
#[case::nested_struct(xy_struct().into(), |x, y| json!({"x": x, "y": y}))]
#[case::array_element(ArrayType::new(xy_struct(), true).into(), |x, y| json!([{"x": x, "y": y}]))]
#[case::map_value(
    MapType::new(DataType::STRING, xy_struct(), true).into(),
    |x, y| json!({"k": {"x": x, "y": y}})
)]
#[tokio::test]
async fn with_schema_reordering_fields_writes_metadata_in_a_data_operation(
    #[case] column_type: DataType,
    #[case] value: fn(i32, i32) -> Value,
) -> Result<()> {
    // GIVEN: a table with a column `c` of `column_type`, a variant column, and a file column
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    // Writing a `file` column needs arrow 60.
    let file =
        cfg!(feature = "arrow-60").then(|| StructField::nullable("f", DataType::file_type()));
    let schema = Arc::new(StructType::try_new(
        [
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("c", column_type),
            StructField::nullable("v", DataType::unshredded_variant()),
        ]
        .into_iter()
        .chain(file),
    )?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;
    let old_row = json!({"id": 1, "c": value(1, 2)}).to_string();
    let v1 = write_rows(&v0, &engine, None, &old_row).await?;

    // WHEN: a data operation sets the same fields in a different order and writes a row. For a
    // struct column, only the fields inside the struct change order.
    let reordered = if matches!(
        v1.schema().field("c").unwrap().data_type(),
        DataType::Primitive(_)
    ) {
        StructType::try_new(v1.schema().fields().cloned().rev())?
    } else {
        map_field(&v1.schema(), "c", |field| {
            with_data_type(field, with_struct_fields_reversed(field.data_type()))
        })
    };
    let new_row = json!({"id": 2, "c": value(3, 4)}).to_string();
    let post = write_rows(&v1, &engine, Some(reordered.clone()), &new_row).await?;

    // THEN: the commit has a Metadata action, a fresh snapshot has the new order, and each row
    // reads back with its own values
    assert_eq!(
        read_actions_from_commit(post.table_root(), 2, "metaData")?.len(),
        1
    );
    assert_eq!(
        read_rows(&table_path, &engine, &["id", "c"])?,
        parse_rows(&[&old_row, &new_row])
    );
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(
        field_paths_in_order(&fresh.schema()),
        field_paths_in_order(&reordered)
    );
    Ok(())
}

// === Rejected targets ===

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
#[case::tighten_nullability(tighten_nullability, "nullable to non-nullable")]
#[case::change_string_to_int(change_string_to_int, "type changes are not supported")]
#[case::move_nested_field_to_root(move_nested_field_to_root, "different parent")]
#[case::wrap_existing_column_in_new_struct(wrap_existing_column_in_new_struct, "different parent")]
#[case::add_current_default(add_current_default, "Cannot change the metadata")]
#[case::add_identity_annotation(add_identity_annotation, "Cannot change the metadata")]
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

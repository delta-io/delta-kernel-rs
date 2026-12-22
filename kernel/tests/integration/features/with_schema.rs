//! Integration tests for `with_schema`, which changes a table to a complete target schema.

use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::array::{
    Array, Int32Array, Int64Array, StringArray, StructArray, new_null_array,
};
use delta_kernel::arrow::datatypes::{DataType as ArrowDataType, SchemaRef as ArrowSchemaRef};
use delta_kernel::arrow::json::writer::JsonArray;
use delta_kernel::arrow::json::{ReaderBuilder, WriterBuilder};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataColumnSpec, MetadataValue, SchemaRef,
    StructField, StructType, schema_ref,
};
use delta_kernel::snapshot::{Snapshot, SnapshotRef};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{Transaction, UpdateTable, UpdateTableOperation};
use delta_kernel::{Engine, Error, KernelError, Result};
use rstest::rstest;
use serde_json::{Value, json};
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use test_utils::{
    assert_result_error_with_message, create_table_and_load_snapshot, read_actions_from_commit,
    read_scan, test_table_setup, write_batch_to_table,
};

type TestEngine = Arc<DefaultEngine<TokioBackgroundExecutor>>;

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
        .build(engine)
}

fn alter_to(
    snapshot: &SnapshotRef,
    schema: StructType,
    engine: &dyn Engine,
) -> Result<SnapshotRef> {
    Ok(build_alter(snapshot, schema, engine)?
        .commit(engine, &FileSystemCommitter)?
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
        Arc::new(Int32Array::from(ids.clone())),
        Arc::new(StringArray::from(names)),
    ];
    for field in arrow_schema.fields().iter().skip(2) {
        // `s.a` holds the ID, so tests can check nested values after a schema change.
        if let (true, ArrowDataType::Struct(children)) = (field.name() == "s", field.data_type()) {
            let a: Arc<dyn Array> = Arc::new(Int32Array::from(ids.clone()));
            let struct_array =
                StructArray::try_new(children.clone(), vec![a], None).map_err(KernelError::from)?;
            columns.push(Arc::new(struct_array));
            continue;
        }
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
    let mut txn = builder.build(engine.as_ref())?;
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
    txn.stage_file_additions(adds);
    Ok(txn
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_post_commit_snapshot())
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
#[tokio::test]
async fn with_schema_adds_drops_and_renames_in_one_commit(
    #[values("name", "id")] cm_mode: &str,
) -> Result<()> {
    // GIVEN: a table with data. The data file has null values in `extra` and `s`.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), cm_mode, &[])?;
    let v1 = write_ids(&v0, &engine, vec![1, 2]).await?;
    let old_max = max_column_id(&v1);

    // WHEN: one commit renames `name` to `full_name`, drops `extra`, adds a top-level column, a
    // column inside the struct `s`, and a struct column `t` with two children, and adds a comment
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
    let children = StructType::try_new([
        new_field("p", DataType::STRING, true, old_max + 4),
        new_field("q", DataType::STRING, true, old_max + 5),
    ])?;
    let target = with_field_appended(&target, new_field("t", children, true, old_max + 3));
    let v2 = alter_to(&v1, target.clone(), engine.as_ref())?;

    // THEN: the new schema is in the commit and in a fresh snapshot, and `maxColumnId` covers the
    // new IDs
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    for snapshot in [&v2, &fresh] {
        assert_eq!(snapshot.version(), 2);
        assert_eq!(snapshot.schema().as_ref(), &target);
        assert_eq!(max_column_id(snapshot), old_max + 5);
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
        let id = batch.column_by_name("id").expect("id column");
        let id = id
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("int column");
        let s = batch.column_by_name("s").expect("struct column");
        let s = s.as_any().downcast_ref::<StructArray>().expect("struct");
        let a = s.column_by_name("a").expect("existing field");
        let a = a.as_any().downcast_ref::<Int32Array>().expect("int column");
        assert_eq!(a, id, "`s.a` keeps its values");
        let b = s.column_by_name("b").expect("added field");
        assert_eq!(b.null_count(), batch.num_rows());
        let t = batch.column_by_name("t").expect("added struct");
        assert_eq!(t.null_count(), batch.num_rows());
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
    // GIVEN: a table and a target schema with a new column
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let target = with_field_appended(
        &v0.schema(),
        new_field("country", DataType::STRING, true, max_column_id(&v0) + 1),
    );

    // WHEN: a data operation sets the target schema
    let txn = v0
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_schema(Arc::new(target))
        .build(engine.as_ref())?;

    // THEN: the write context and the committed snapshot have the new column
    let write_context = txn.write_state()?.write_context_builder().build()?;
    assert!(write_context.logical_data_schema().contains("country"));
    let post = txn
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_post_commit_snapshot();
    assert!(post.schema().contains("country"));
    Ok(())
}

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
#[case::paths_omitted(None, None)]
#[case::paths_with_the_new_name(Some("d"), None)]
#[case::paths_with_the_old_name(Some("c"), Some("__COLLATIONS"))]
#[tokio::test]
async fn with_schema_renames_a_collated_column(
    #[case] target_path: Option<&str>,
    #[case] error_contains: Option<&str>,
) -> Result<()> {
    // GIVEN: a table with a collated string column `c`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let collated = StructField::nullable("c", DataType::STRING).add_metadata([(
        ColumnMetadataKey::Collations.as_ref(),
        MetadataValue::Other(json!({ "c": "icu.UNICODE_CI" })),
    )]);
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("id", DataType::INTEGER),
        collated,
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;

    // WHEN: `c` is renamed to `d`, and the target omits the collation paths or gives them with
    // the new or the old name
    let target = map_field(&v0.schema(), "c", |field| {
        let mut renamed = field.with_name("d");
        renamed
            .metadata
            .retain(|key, _| key.as_str() != ColumnMetadataKey::Collations.as_ref());
        match target_path {
            Some(path) => renamed.add_metadata([(
                ColumnMetadataKey::Collations.as_ref(),
                MetadataValue::Other(json!({ path: "icu.UNICODE_CI" })),
            )]),
            None => renamed,
        }
    });
    let result = build_alter(&v0, target, engine.as_ref());

    // THEN: the paths use the new name in a fresh snapshot, or the old name is rejected
    if let Some(message) = error_contains {
        assert_result_error_with_message(result, message);
        return Ok(());
    }
    result?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(
        fresh
            .schema()
            .field("d")
            .and_then(|field| field.get_config_value(&ColumnMetadataKey::Collations)),
        Some(&MetadataValue::Other(json!({ "d": "icu.UNICODE_CI" })))
    );
    Ok(())
}

#[rstest]
#[case::past_the_32_bit_limit(i64::from(i32::MAX), None, "32-bit")]
#[case::used_by_another_new_field(100, Some(103), "used more than once")]
#[tokio::test]
async fn with_schema_checks_the_reserved_ids_of_a_file_element(
    #[case] element_id: i64,
    #[case] other_field_id: Option<i64>,
    #[case] error_contains: &str,
) -> Result<()> {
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

    // WHEN: an added `array<file>` column gives its element `element_id`, and another new field
    // can take one of the six IDs that the element reserves
    let id = max_column_id(&v0) + 1;
    let field = new_field(
        "files",
        ArrayType::new(DataType::file_type(), true),
        true,
        id,
    )
    .add_metadata([(
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
        MetadataValue::Other(json!({ format!("col-new-{id}.element"): element_id })),
    )]);
    let mut target = with_field_appended(&v0.schema(), field);
    if let Some(other_id) = other_field_id {
        target = with_field_appended(&target, new_field("c", DataType::STRING, true, other_id));
    }

    // THEN: the target is rejected
    assert_result_error_with_message(build_alter(&v0, target, engine.as_ref()), error_contains);
    Ok(())
}

#[rstest]
#[case::rename_the_column(Some("t"), None, None)]
#[case::rename_a_nested_field(None, Some("b"), Some("__CHAR_VARCHAR_TYPE_STRING"))]
#[tokio::test]
async fn with_schema_keeps_the_nested_fields_of_a_char_varchar_column(
    #[case] new_name: Option<&str>,
    #[case] new_nested_name: Option<&str>,
    #[case] error_contains: Option<&str>,
) -> Result<()> {
    // GIVEN: a struct column `s` whose `__CHAR_VARCHAR_TYPE_STRING` names its nested field `a`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let type_string = ("__CHAR_VARCHAR_TYPE_STRING", "struct<a:varchar(5)>");
    let inner = StructType::try_new([StructField::nullable("a", DataType::STRING)])?;
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("s", inner).add_metadata([type_string]),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;

    // WHEN: `s` is renamed, or its nested field `a` is renamed
    let target = map_field(&v0.schema(), "s", |field| {
        let DataType::Struct(inner) = field.data_type() else {
            panic!("s is a struct")
        };
        let inner = match new_nested_name {
            Some(name) => StructType::try_new(inner.fields().map(|f| f.with_name(name))).unwrap(),
            None => inner.as_ref().clone(),
        };
        with_data_type(field, inner).with_name(new_name.unwrap_or("s"))
    });
    let result = build_alter(&v0, target, engine.as_ref());

    // THEN: a rename of `s` keeps the annotation, and a rename of `a` is rejected
    if let Some(message) = error_contains {
        assert_result_error_with_message(result, message);
        return Ok(());
    }
    result?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();
    let fresh: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;
    assert_eq!(
        fresh
            .schema()
            .field("t")
            .and_then(|field| field.metadata().get(type_string.0)),
        Some(&MetadataValue::from(type_string.1))
    );
    Ok(())
}

#[rstest]
#[case::file(DataType::file_type())]
#[case::variant(DataType::unshredded_variant())]
#[tokio::test]
async fn with_schema_keeps_a_file_or_variant_column_and_adds_a_field(
    #[case] column_type: DataType,
) -> Result<()> {
    // GIVEN: a table with a column `f` of `column_type`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let schema = Arc::new(StructType::try_new([
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("f", column_type),
    ])?);
    let v0 = create_table_and_load_snapshot(
        &table_path,
        schema,
        engine.as_ref(),
        &[("delta.columnMapping.mode", "name")],
    )?;

    // WHEN: the target schema has the same `f` column and a new field
    let target = with_field_appended(
        &v0.schema(),
        new_field("c", DataType::STRING, true, max_column_id(&v0) + 1),
    );
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: `f` does not change and the new field exists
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
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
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
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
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

#[rstest]
#[tokio::test]
async fn with_schema_keeps_supplied_nested_ids_on_added_array_column(
    #[values(
        None,
        Some("delta.enableIcebergCompatV2"),
        Some("delta.enableIcebergCompatV3")
    )]
    feature_property: Option<&str>,
) -> Result<()> {
    // GIVEN: a table, with or without Iceberg compatibility
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let properties: Vec<_> = feature_property.map(|p| (p, "true")).into_iter().collect();
    let v0 = cm_table(&table_path, engine.as_ref(), "id", &properties)?;
    let old_max = max_column_id(&v0);

    // WHEN: an array column with its own ID and nested ID is added
    let field = array_field_with_nested_id(old_max + 1, old_max + 2);
    let target = with_field_appended(&v0.schema(), field.clone());
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: Kernel keeps the supplied IDs, and `maxColumnId` covers them
    assert_eq!(v1.schema().field("arr"), Some(&field));
    assert_eq!(max_column_id(&v1), old_max + 2);
    Ok(())
}

#[tokio::test]
async fn with_schema_widens_clustering_column() -> Result<()> {
    // GIVEN: a table clustered by `id`, with type widening
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(DataLayout::clustered(["id"]))
        .with_table_properties([
            ("delta.columnMapping.mode", "name"),
            ("delta.enableTypeWidening", "true"),
        ])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;

    // WHEN: `id` is widened from int to long
    let target = map_field(&v0.schema(), "id", |field| {
        with_data_type(field, DataType::LONG)
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: the new snapshot has the wider type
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
    // GIVEN: a table with `feature_property`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "id",
        &[(feature_property, "true")],
    )?;
    let old_max = max_column_id(&v0);

    // WHEN: an array and a map column without annotations are added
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

    // THEN: each container gets unique nested IDs above the old maximum, and `maxColumnId` covers
    // them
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
async fn with_schema_keeps_supplied_nested_ids_and_assigns_missing_ones_on_iceberg_compat_tables(
    #[values("delta.enableIcebergCompatV2", "delta.enableIcebergCompatV3")] feature_property: &str,
) -> Result<()> {
    // GIVEN: an Iceberg compatibility table
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "id",
        &[(feature_property, "true")],
    )?;

    // WHEN: an added map column has its own ID and a nested ID for its key, but not its value
    let id = max_column_id(&v0) + 1;
    let field = new_field(
        "m",
        MapType::new(DataType::STRING, DataType::INTEGER, true),
        true,
        id,
    )
    .add_metadata([(
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
        MetadataValue::Other(json!({ format!("col-new-{id}.key"): id + 1 })),
    )]);
    let v1 = alter_to(
        &v0,
        with_field_appended(&v0.schema(), field),
        engine.as_ref(),
    )?;

    // THEN: Kernel keeps the key ID and assigns the value ID
    let m = v1.schema().field("m").cloned().expect("added column");
    assert_eq!(
        m.get_config_value(&ColumnMetadataKey::ColumnMappingNestedIds),
        Some(&MetadataValue::Other(json!({
            format!("col-new-{id}.key"): id + 1,
            format!("col-new-{id}.value"): id + 2,
        })))
    );
    assert_eq!(max_column_id(&v1), id + 2);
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
    Some("IcebergCompatV3 is incompatible with a type change")
)]
#[tokio::test]
async fn with_schema_applies_iceberg_compat_type_widening_rules(
    #[case] feature_property: &str,
    #[case] from: DataType,
    #[case] to: DataType,
    #[case] error_contains: Option<&str>,
) -> Result<()> {
    // GIVEN: an Iceberg compatibility table with type widening. The `created_at` column makes the
    // table support `timestamp_ntz`.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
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

    // WHEN: `c` changes from `from` to `to`
    let target = map_field(&v0.schema(), "c", |field| with_data_type(field, to.clone()));
    let result = build_alter(&v0, target, engine.as_ref());

    // THEN: the change succeeds, or fails with `error_contains`
    match error_contains {
        None => {
            result?;
        }
        Some(message) => assert_result_error_with_message(result, message),
    }
    Ok(())
}

// === Rejected targets ===

fn add_metadata_column(schema: &StructType, _max_id: i64) -> StructType {
    with_field_appended(
        schema,
        StructField::create_metadata_column("row_index", MetadataColumnSpec::RowIndex),
    )
}

fn add_timestamp_ntz_without_feature(schema: &StructType, max_id: i64) -> StructType {
    with_field_appended(
        schema,
        new_field("ts", DataType::TIMESTAMP_NTZ, true, max_id + 1),
    )
}

fn add_id_not_above_max(schema: &StructType, _max_id: i64) -> StructType {
    // The schema does not use ID 0, but 0 is not larger than the maximum ID. A dropped column
    // can leave an ID like this.
    with_field_appended(schema, new_field("c", DataType::STRING, true, 0))
}

fn add_id_above_32_bits(schema: &StructType, _max_id: i64) -> StructType {
    let id = i64::from(i32::MAX) + 1;
    with_field_appended(schema, new_field("c", DataType::STRING, true, id))
}

fn add_struct_with_child(schema: &StructType, max_id: i64, child: StructField) -> StructType {
    let children = StructType::try_new([child]).unwrap();
    with_field_appended(schema, new_field("t", children, true, max_id + 1))
}

fn add_child_id_not_above_max(schema: &StructType, max_id: i64) -> StructType {
    // The schema does not use ID 0, but 0 is not larger than the maximum ID.
    let child = new_field("p", DataType::STRING, true, 0);
    add_struct_with_child(schema, max_id, child)
}

fn add_child_reusing_physical_name(schema: &StructType, max_id: i64) -> StructType {
    let existing = schema
        .field("name")
        .unwrap()
        .get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName)
        .unwrap()
        .clone();
    let child = new_field("p", DataType::STRING, true, max_id + 2).add_metadata([(
        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
        existing,
    )]);
    add_struct_with_child(schema, max_id, child)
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

fn add_with_exists_default(schema: &StructType, max_id: i64) -> StructType {
    let field = new_field("c", DataType::STRING, true, max_id + 1)
        .add_metadata([("EXISTS_DEFAULT", "'x'")]);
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

fn add_with_empty_physical_name(schema: &StructType, max_id: i64) -> StructType {
    let field = new_field("c", DataType::STRING, true, max_id + 1).add_metadata([(
        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
        MetadataValue::String(String::new()),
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

fn add_nested_id_above_32_bits(schema: &StructType, max_id: i64) -> StructType {
    with_field_appended(
        schema,
        array_field_with_nested_id(max_id + 1, i64::from(i32::MAX) + 1),
    )
}

fn add_nested_id_with_wrong_key(schema: &StructType, max_id: i64) -> StructType {
    let field = new_field(
        "arr",
        ArrayType::new(DataType::INTEGER, true),
        true,
        max_id + 1,
    )
    .add_metadata([(
        ColumnMetadataKey::ColumnMappingNestedIds.as_ref(),
        MetadataValue::Other(json!({ "wrong.element": max_id + 2 })),
    )]);
    with_field_appended(schema, field)
}

fn add_legacy_nested_ids(schema: &StructType, max_id: i64) -> StructType {
    let field = new_field(
        "arr",
        ArrayType::new(DataType::INTEGER, true),
        true,
        max_id + 1,
    )
    .add_metadata([(
        ColumnMetadataKey::ParquetFieldNestedIds.as_ref(),
        MetadataValue::Other(json!({ format!("col-new-{}.element", max_id + 1): max_id + 2 })),
    )]);
    with_field_appended(schema, field)
}

fn add_two_fields_sharing_a_nested_id(schema: &StructType, max_id: i64) -> StructType {
    let first = array_field_with_nested_id(max_id + 1, max_id + 3);
    let second = array_field_with_nested_id(max_id + 2, max_id + 3).with_name("arr2");
    with_field_appended(&with_field_appended(schema, first), second)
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

fn wrap_existing_column_in_bare_struct(schema: &StructType, _max_id: i64) -> StructType {
    let wrapped = schema.field("id").unwrap().clone();
    let wrapper = StructField::nullable("w", StructType::try_new([wrapped]).unwrap());
    let without_id = map_fields(schema, |field| {
        (field.name() != "id").then(|| field.clone())
    });
    with_field_appended(&without_id, wrapper)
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

fn add_varchar_type(schema: &StructType, _max_id: i64) -> StructType {
    map_field(schema, "name", |field| {
        field
            .clone()
            .add_metadata([("__CHAR_VARCHAR_TYPE_STRING", "varchar(5)")])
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
#[case::top_level(false, "c")]
#[case::nested(true, "s.c")]
#[tokio::test]
async fn with_schema_rejects_non_nullable_additions(
    #[case] nested: bool,
    #[case] expected_path: &str,
) -> Result<()> {
    // GIVEN: The target adds a required column to an existing struct or to the table root.
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let snapshot = cm_table(&table_path, engine.as_ref(), "name", &[])?;
    let added = new_field(
        "c",
        DataType::STRING,
        false, /* nullable */
        max_column_id(&snapshot) + 1,
    );
    let target = if nested {
        map_field(&snapshot.schema(), "s", |field| {
            let DataType::Struct(inner) = field.data_type() else {
                panic!("expected struct")
            };
            with_data_type(field, with_field_appended(inner, added.clone()))
        })
    } else {
        with_field_appended(&snapshot.schema(), added)
    };
    // WHEN: The builder validates the replacement schema.
    let error = build_alter(&snapshot, target, engine.as_ref()).unwrap_err();
    // THEN: The catalog parameter and original diagnostic identify the full logical path.
    let Error::Delta(error) = error else {
        panic!("expected Delta error")
    };
    assert_eq!(
        error.name(),
        "DELTA_CANNOT_CHANGE_DATA_TYPE.ADD_NON_NULLABLE_COLUMN"
    );
    assert_eq!(error.parameters()[0].value(), expected_path);
    let source = error.try_into_kernel_error().unwrap();
    assert!(matches!(source.without_backtrace(), KernelError::Schema(_)));
    assert!(
        source
            .to_string()
            .contains(&format!("Cannot add non-nullable column '{expected_path}'"))
    );
    Ok(())
}

#[rstest]
#[case::add_metadata_column(add_metadata_column, "cannot have metadata columns")]
#[case::add_timestamp_ntz_without_feature(add_timestamp_ntz_without_feature, "timestampNtz")]
#[case::add_id_above_32_bits(add_id_above_32_bits, "32-bit")]
#[case::add_child_id_not_above_max(add_child_id_not_above_max, "must be greater than")]
#[case::add_child_reusing_physical_name(add_child_reusing_physical_name, "already used")]
#[case::add_id_not_above_max(add_id_not_above_max, "must be greater than")]
#[case::add_reusing_physical_name(add_reusing_physical_name, "already used")]
#[case::add_with_default(add_with_default, "CURRENT_DEFAULT")]
#[case::add_with_exists_default(add_with_exists_default, "EXISTS_DEFAULT")]
#[case::add_with_only_id(add_with_only_id, "both a column mapping ID and a physical name")]
#[case::add_with_empty_physical_name(add_with_empty_physical_name, "has an empty")]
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
#[case::add_two_fields_sharing_a_nested_id(
    add_two_fields_sharing_a_nested_id,
    "used more than once"
)]
#[case::add_nested_id_above_32_bits(add_nested_id_above_32_bits, "32-bit")]
#[case::add_legacy_nested_ids(add_legacy_nested_ids, "parquet.field.nested.ids")]
#[case::add_nested_id_with_wrong_key(add_nested_id_with_wrong_key, "does not match its type")]
#[case::tighten_nullability(tighten_nullability, "nullable to non-nullable")]
#[case::change_string_to_int(change_string_to_int, "does not allow this type change")]
#[case::widen_without_feature(widen_without_feature, "typeWidening")]
#[case::move_nested_field_to_root(move_nested_field_to_root, "different parent")]
#[case::wrap_existing_column_in_new_struct(wrap_existing_column_in_new_struct, "different parent")]
#[case::wrap_existing_column_in_bare_struct(
    wrap_existing_column_in_bare_struct,
    "different parent"
)]
#[case::add_current_default(add_current_default, "does not support allowColumnDefaults")]
#[case::add_identity_annotation(add_identity_annotation, "delta.identity.start")]
#[case::add_varchar_type(add_varchar_type, "__CHAR_VARCHAR_TYPE_STRING")]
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
#[case::drop_partition_column(
    DataLayout::partitioned(["name"]),
    None,
    "Cannot drop partition column"
)]
#[case::rename_partition_column(
    DataLayout::partitioned(["name"]),
    Some("renamed"),
    "Cannot rename partition column"
)]
#[case::drop_clustering_column(DataLayout::clustered(["name"]), None, "clustering column")]
#[case::drop_struct_with_clustering_column(
    DataLayout::Clustered { columns: vec![ColumnName::new(["s", "a"])] },
    None,
    "clustering column"
)]
#[tokio::test]
async fn with_schema_rejects_dropping_or_renaming_a_layout_column(
    #[case] layout: DataLayout,
    #[case] rename_to: Option<&str>,
    #[case] error_contains: &str,
) -> Result<()> {
    // GIVEN: a table partitioned or clustered by `name` or by `s.a`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(layout.clone())
        .with_table_properties([("delta.columnMapping.mode", "name")])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;

    // WHEN: the target schema drops or renames the top-level column of the layout column
    let (DataLayout::Clustered { columns } | DataLayout::Partitioned { columns }) = &layout else {
        panic!("unexpected layout")
    };
    let top_level = columns[0].path()[0].clone();
    let target = map_fields(&v0.schema(), |field| {
        if *field.name() != top_level {
            return Some(field.clone());
        }
        rename_to.map(|name| field.with_name(name))
    });

    // THEN: the change is rejected
    assert_result_error_with_message(build_alter(&v0, target, engine.as_ref()), error_contains);
    Ok(())
}

#[tokio::test]
async fn with_schema_renames_a_clustering_column() -> Result<()> {
    // GIVEN: a table clustered by `name`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    create_table(&table_path, base_schema(), "Test/1.0", true)
        .with_data_layout(DataLayout::clustered(["name"]))
        .with_table_properties([("delta.columnMapping.mode", "name")])
        .build(engine.as_ref())?
        .commit(engine.as_ref(), &FileSystemCommitter)?
        .unwrap_committed();
    let v0: SnapshotRef = Snapshot::builder_for(&table_path).build(engine.as_ref())?;

    // WHEN: `name` is renamed
    let target = map_field(&v0.schema(), "name", |field| field.with_name("full_name"));
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: the rename commits without a new clustering domain. The clustering columns use
    // physical names, so they do not change.
    assert!(v1.schema().contains("full_name"));
    assert!(read_actions_from_commit(v1.table_root(), 1, "domainMetadata")?.is_empty());
    Ok(())
}

#[rstest]
#[case::drop(None, &["name"])]
#[case::rename(Some("renamed"), &["name", "renamed"])]
#[tokio::test]
async fn with_schema_updates_stats_columns_on_drop_or_rename(
    #[case] rename_to: Option<&str>,
    #[case] expected: &[&str],
) -> Result<()> {
    // GIVEN: a table whose `delta.dataSkippingStatsColumns` names `name` and `extra`
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "name",
        &[("delta.dataSkippingStatsColumns", "name,extra")],
    )?;

    // WHEN: the target schema drops or renames `extra`
    let target = map_fields(&v0.schema(), |field| {
        if field.name() != "extra" {
            return Some(field.clone());
        }
        rename_to.map(|name| field.with_name(name))
    });
    let v1 = alter_to(&v0, target, engine.as_ref())?;

    // THEN: the same commit updates the property to follow the column
    let expected: Vec<_> = expected
        .iter()
        .map(|name| ColumnName::new([*name]))
        .collect();
    assert_eq!(
        v1.table_properties().data_skipping_stats_columns,
        Some(expected)
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_rejects_a_column_name_reserved_for_change_data_feed() -> Result<()> {
    // GIVEN: a table with Change Data Feed enabled
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "name",
        &[("delta.enableChangeDataFeed", "true")],
    )?;

    // WHEN: the target adds a column named `_change_type`
    let target = with_field_appended(
        &v0.schema(),
        new_field(
            "_change_type",
            DataType::STRING,
            true,
            max_column_id(&v0) + 1,
        ),
    );

    // THEN: the name is rejected
    assert_result_error_with_message(
        build_alter(&v0, target, engine.as_ref()),
        "reserved for Change Data Feed",
    );
    Ok(())
}

#[tokio::test]
async fn with_schema_rejects_a_physical_name_used_by_row_tracking() -> Result<()> {
    // GIVEN: a table with row tracking
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let v0 = cm_table(
        &table_path,
        engine.as_ref(),
        "name",
        &[("delta.enableRowTracking", "true")],
    )?;
    let row_id_column = v0
        .table_properties()
        .materialized_row_id_column_name
        .clone()
        .expect("row tracking sets a materialized row ID column name");

    // WHEN: the target adds a column with the physical name of the materialized row ID column
    let field = new_field("c", DataType::STRING, true, max_column_id(&v0) + 1).add_metadata([(
        ColumnMetadataKey::ColumnMappingPhysicalName.as_ref(),
        row_id_column,
    )]);
    let target = with_field_appended(&v0.schema(), field);

    // THEN: the physical name is rejected
    assert_result_error_with_message(build_alter(&v0, target, engine.as_ref()), "already used");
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
        .build(engine.as_ref());
    assert_result_error_with_message(result, "cannot be combined");
    Ok(())
}

//! Materializes independent Parquet fixtures and observes the public change data feed.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use delta_kernel::Engine;
use delta_kernel::arrow::array::{ArrayRef, Int64Array, StringArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::record_batch::RecordBatch;
use delta_kernel::engine::to_json_bytes;
use delta_kernel::engine_data::FilteredEngineData;
use delta_kernel::parquet::arrow::ArrowWriter;
use delta_kernel::table_changes::TableChanges;
use serde_json::{Value, json};

use super::{ObserverResult, compaction, error_observation, json_rows, physical, string_field};

/// Writes fixture rows and returns byte sizes for the corresponding Delta action fields.
pub(super) fn materialize(program: &Value, root: &Path) -> ObserverResult<BTreeMap<String, u64>> {
    let mut sizes = BTreeMap::new();
    for (field, explicit) in [("dataFiles", false), ("cdcFiles", true)] {
        for file in program[field]
            .as_array()
            .ok_or("missing change data files")?
        {
            let relative = string_field(file, "path")?;
            if sizes.contains_key(&relative) {
                return Err("duplicate physical change data fixture path".into());
            }
            let path = physical::fixture_path(root, &relative)?;
            let rows = file["rows"].as_array().ok_or("missing physical rows")?;
            let mut fields = vec![Field::new("id", DataType::Int64, true)];
            let values = rows
                .iter()
                .map(|row| {
                    let id = if explicit { &row["id"] } else { row };
                    if id.is_null() {
                        Ok(None)
                    } else {
                        id.as_i64().map(Some).ok_or("id must be a signed long")
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(values))];
            if explicit {
                fields.push(Field::new("_change_type", DataType::Utf8, false));
                let kinds = rows
                    .iter()
                    .map(|row| row["_change_type"].as_str().ok_or("missing change type"))
                    .collect::<Result<Vec<_>, _>>()?;
                columns.push(Arc::new(StringArray::from(kinds)));
            }
            let schema = Arc::new(Schema::new(fields));
            let batch = RecordBatch::try_new(schema.clone(), columns)?;
            let mut writer = ArrowWriter::try_new(File::create(&path)?, schema, None)?;
            writer.write(&batch)?;
            writer.close()?;
            sizes.insert(relative, fs::metadata(path)?.len());
        }
    }
    Ok(sizes)
}

/// Executes inclusive version intervals and records each decoded output batch.
pub(super) fn observe(
    program: &Value,
    table_root: &str,
    engine: &dyn Engine,
) -> ObserverResult<Value> {
    let queries = program["observations"]
        .as_array()
        .ok_or("missing change data queries")?;
    let shared = compaction::shared_engine(engine);
    let mut observations = Vec::new();
    for query in queries {
        let start = query["startVersion"]
            .as_u64()
            .ok_or("missing change start version")?;
        let end = query["endVersion"]
            .as_u64()
            .ok_or("missing change end version")?;
        let result = (|| -> ObserverResult<Value> {
            let changes = TableChanges::try_new(table_root, engine, start, Some(end))?;
            let scan = Arc::new(changes).scan_builder().build()?;
            let batches = scan
                .execute(shared.clone())?
                .collect::<delta_kernel::Result<Vec<_>>>()?;
            let rows = to_json_bytes(
                batches
                    .into_iter()
                    .map(|batch| Ok(FilteredEngineData::with_all_rows_selected(batch))),
            )?;
            Ok(json!(json_rows(&rows)?))
        })();
        let mut observation = json!({"startVersion": start, "endVersion": end});
        match result {
            Ok(rows) => observation["rows"] = rows,
            Err(error) => observation["error"] = error_observation(error.as_ref()),
        }
        observations.push(observation);
    }
    Ok(json!({"observations": observations}))
}

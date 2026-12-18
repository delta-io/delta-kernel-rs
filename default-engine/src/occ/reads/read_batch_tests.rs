use std::sync::Arc;

use delta_kernel::arrow::array::{RecordBatch, StringArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::{FilteredEngineData, KernelResult};

use super::ReadFiles;
use crate::occ::test_support::{copy_table, latest_snapshot, test_engine};

fn batch(paths: &[&str], selected: Vec<bool>) -> KernelResult<FilteredEngineData> {
    let schema = Arc::new(Schema::new(vec![Field::new("path", DataType::Utf8, true)]));
    let paths = Arc::new(StringArray::from(paths.to_vec()));
    let rows = RecordBatch::try_new(schema, vec![paths]).unwrap();
    FilteredEngineData::try_new(Box::new(ArrowEngineData::new(rows)), selected)
}

#[test]
fn scan_metadata_collects_selected_paths_across_batches() -> delta_kernel::Result<()> {
    let engine = test_engine();
    let (url, _tempdir) = copy_table("table-without-dv-small")?;
    let snapshot = latest_snapshot(&engine, &url)?;
    let scan = snapshot.scan_builder().build()?;
    let mut metadata = scan.scan_metadata(&engine)?.next().unwrap()?;
    metadata.scan_files = batch(&["excluded.parquet", "a.parquet"], vec![false, true])?;
    let files = ReadFiles::from_scan(&scan)?.with_scan_metadata(&metadata)?;
    metadata.scan_files = batch(
        &["b.parquet", "ignored.parquet", "c.parquet"],
        vec![true, false, true],
    )?;
    let files = files.with_scan_metadata(&metadata)?;
    let actual = files.read_files;
    let expected = vec!["a.parquet", "b.parquet", "c.parquet"];
    assert_eq!(actual, expected);
    Ok(())
}

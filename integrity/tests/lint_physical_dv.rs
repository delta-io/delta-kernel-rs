use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, KernelError, KernelResult};
use url::Url;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use delta_kernel::arrow::array::{Int64Array, RecordBatch};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use rstest::rstest;
use serde_json::{Value, json};
use tempfile::TempDir;

fn payload(indices: &[u64]) -> Vec<u8> {
    let bitmap: RoaringTreemap = indices.iter().copied().collect();
    let mut bytes = 1681511377_u32.to_le_bytes().to_vec();
    bitmap.serialize_into(&mut bytes).unwrap();
    bytes
}

fn inline(indices: &[u64], cardinality: u64) -> Value {
    let mut bytes = payload(indices);
    let size = bytes.len();
    bytes.resize(size.next_multiple_of(4), 0);
    json!({"storageType":"i","pathOrInlineDv":z85::encode(&bytes),
        "sizeInBytes":size,"cardinality":cardinality})
}

fn table(descriptor: Value, rows: usize) -> TempDir {
    let table = tempfile::tempdir().unwrap();
    fs::create_dir(table.path().join("_delta_log")).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fs::write(table.path().join("data.parquet"), &bytes).unwrap();
    let schema = json!({"type":"struct","fields":[{
        "name":"id","type":"long","nullable":true,"metadata":{}}]});
    let lines = [
        json!({"protocol":{"minReaderVersion":3,"minWriterVersion":7,
            "readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}}),
        json!({"metaData":{"id":"12345678-1234-1234-1234-123456789abc",
            "format":{"provider":"parquet","options":{}},"schemaString":schema.to_string(),
            "partitionColumns":[],"configuration":{"delta.enableDeletionVectors":"true"}}}),
        json!({"add":{"path":"data.parquet","size":bytes.len(),"modificationTime":1,
            "partitionValues":{},"dataChange":true,"deletionVector":descriptor,
            "stats":json!({"numRecords":rows}).to_string()}}),
    ];
    fs::write(
        table.path().join("_delta_log/00000000000000000000.json"),
        lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
    table
}

fn inspect(table: &TempDir) -> lint::Report {
    lint::inspect_local(
        table.path().to_str().unwrap(),
        0,
        &Config {
            content: true,
            warnings_as_errors: false,
            ..Config::default()
        },
    )
    .unwrap()
}

#[rstest]
#[case::legal(vec![0, 99], false)]
#[case::matching_cardinality_outside_rows(vec![0, 1000], true)]
fn actual_bitmap_indices_are_bounded_by_independent_footer_rows(
    #[case] indices: Vec<u64>,
    #[case] invalid: bool,
) {
    // GIVEN: the declared cardinality matches a bitmap, including an index beyond physical rows.
    let table = table(inline(&indices, 2), 100);
    // WHEN: the public API inspects original inline bytes and the real file footer.
    let report = inspect(&table);
    // THEN: matching descriptor totals cannot certify an out-of-range row index.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Violation),
        invalid,
        "{}",
        report.to_text()
    );
}

fn external(bytes: &[u8], offset: usize, cardinality: u64, path: &str) -> Value {
    json!({"storageType":"p","pathOrInlineDv":path,"offset":offset,
        "sizeInBytes":bytes.len(),"cardinality":cardinality})
}

fn framed(bytes: &[u8]) -> Vec<u8> {
    let mut file = vec![1];
    file.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    file.extend_from_slice(bytes);
    file.extend_from_slice(&crc32fast::hash(bytes).to_be_bytes());
    file
}

#[rstest]
#[case::legal(false)]
#[case::wrong_checksum(true)]
fn external_payload_checksum_is_checked_independently(#[case] corrupt: bool) {
    // GIVEN: a standard framed bitmap has a matching count and optionally a damaged CRC.
    let data = payload(&[0, 1]);
    let table = table(inline(&[], 0), 100);
    let path = table.path().join("shared.dv");
    let mut file = framed(&data);
    if corrupt {
        *file.last_mut().unwrap() ^= 1;
    }
    fs::write(&path, file).unwrap();
    let descriptor = external(
        &data,
        1,
        2,
        url::Url::from_file_path(&path).unwrap().as_str(),
    );
    let commit_path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&commit_path).unwrap();
    let mut lines: Vec<Value> = original
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    lines[2]["add"]["deletionVector"] = descriptor;
    fs::write(
        &commit_path,
        lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
    // WHEN: the public API reads the referenced original object.
    let report = inspect(&table);
    // THEN: payload checksum corruption is a byte violation despite valid descriptor totals.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Violation),
        corrupt,
        "{}",
        report.to_text()
    );
}

fn replace_descriptor(table: &TempDir, descriptor: Value) {
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&path).unwrap();
    let mut lines: Vec<Value> = original
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    lines[2]["add"]["deletionVector"] = descriptor;
    fs::write(
        path,
        lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
}

#[rstest]
#[case::empty_bitmap(vec![], 0, false)]
#[case::zero_descriptor_is_not_oracle(vec![0], 0, true)]
#[case::wrong_count(vec![0, 1], 1, true)]
#[case::empty_payload_wrong_count(vec![], 2, true)]
fn actual_cardinality_is_decoded_even_when_declared_zero(
    #[case] indices: Vec<u64>,
    #[case] declared: u64,
    #[case] bad: bool,
) {
    // GIVEN: real bitmap contents may disagree with the descriptor, including a zero claim.
    let table = table(inline(&indices, declared), 100);
    // WHEN: physical content inspection decodes the original inline bytes.
    let report = inspect(&table);
    // THEN: cardinality is derived from the bitmap, rather than the descriptor under test.
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.cardinality" && d.kind == DiagnosticKind::Violation),
        bad,
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule.starts_with("content.dv.") && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::native_format(1681511376_u32, DiagnosticKind::Blocked)]
#[case::unrecognized_magic(11_u32, DiagnosticKind::Violation)]
fn unsupported_magic_is_distinct_from_corrupt_magic(
    #[case] magic: u32,
    #[case] kind: DiagnosticKind,
) {
    // GIVEN: a recognizable unsupported native serialization or a corrupt magic value.
    let mut bytes = payload(&[0]);
    bytes[..4].copy_from_slice(&magic.to_le_bytes());
    let size = bytes.len();
    bytes.resize(size.next_multiple_of(4), 0);
    let descriptor = json!({"storageType":"i","pathOrInlineDv":z85::encode(bytes),
        "sizeInBytes":size,"cardinality":1});
    let table = table(descriptor, 100);
    // WHEN: the public API classifies actual original bytes.
    let report = inspect(&table);
    // THEN: unsupported native format does not become a false corruption finding.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == kind),
        "{}",
        report.to_text()
    );
    if kind == DiagnosticKind::Blocked {
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
}

#[test]
fn native_descriptors_run_named_checks_without_object_io() {
    // GIVEN: native canonical actions advertise no DV capability and carry a negative size.
    let mut descriptor = inline(&[0], 1);
    descriptor["sizeInBytes"] = json!(-1);
    let table = table(descriptor, 100);
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let text = fs::read_to_string(&path).unwrap().replace(
        "\"readerFeatures\":[\"deletionVectors\"]",
        "\"readerFeatures\":[]",
    );
    let schema: Schema = delta_kernel::engine::arrow_conversion::TryIntoArrow::try_into_arrow(
        delta_kernel::actions::get_all_actions_schema().as_ref(),
    )
    .unwrap();
    let batches = delta_kernel::arrow::json::ReaderBuilder::new(Arc::new(schema))
        .build(std::io::Cursor::new(text))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    // WHEN: the public native seam receives typed actions without original object access.
    let report = lint::inspect_arrow(
        &batches,
        0,
        &Config {
            content: true,
            warnings_as_errors: false,
            ..Config::default()
        },
    );
    // THEN: source-independent descriptor and feature contradictions remain checkable.
    for rule in ["content.dv.feature", "content.dv.fields"] {
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == rule && d.kind == DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::truncated_prefix("prefix", DiagnosticKind::Violation)]
#[case::truncated_payload("payload", DiagnosticKind::Violation)]
#[case::truncated_checksum("checksum", DiagnosticKind::Violation)]
#[case::wrong_stored_length("stored-length", DiagnosticKind::Violation)]
#[case::wrong_declared_length("declared-length", DiagnosticKind::Violation)]
#[case::bad_file_version("bad-version", DiagnosticKind::Violation)]
#[case::puffin_is_unsupported("puffin", DiagnosticKind::Blocked)]
#[case::future_file_version("future-version", DiagnosticKind::Blocked)]
#[case::absent_offset_uses_zero("absent-offset", DiagnosticKind::Violation)]
#[case::explicit_zero_is_not_rewritten("zero-offset", DiagnosticKind::Violation)]
fn external_framing_uses_actual_ranges_and_qualified_offsets(
    #[case] mutation: &str,
    #[case] kind: DiagnosticKind,
) {
    // GIVEN: a known portable payload is embedded in independently damaged framing.
    let data = payload(&[0, 1]);
    let table = table(inline(&[], 0), 100);
    let path = table.path().join("shared.dv");
    let mut file = framed(&data);
    let mut descriptor = external(
        &data,
        1,
        2,
        url::Url::from_file_path(&path).unwrap().as_str(),
    );
    match mutation {
        "prefix" => file.truncate(3),
        "payload" => file.truncate(10),
        "checksum" => {
            file.pop();
        }
        "stored-length" => file[1..5].copy_from_slice(&1_u32.to_be_bytes()),
        "declared-length" => descriptor["sizeInBytes"] = json!(data.len() + 1),
        "bad-version" => file[0] = 0,
        "puffin" => file[..4].copy_from_slice(b"PFA1"),
        "future-version" => file[0] = 2,
        "absent-offset" => {
            descriptor.as_object_mut().unwrap().remove("offset");
        }
        "zero-offset" => descriptor["offset"] = json!(0),
        _ => unreachable!(),
    }
    fs::write(&path, &file).unwrap();
    replace_descriptor(&table, descriptor);
    // WHEN: the original external object is inspected through the public API.
    let report = inspect(&table);
    // THEN: malformed bytes, unsupported formats and the proven zero default stay distinct.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == kind),
        "{}",
        report.to_text()
    );
    if kind == DiagnosticKind::Blocked {
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Violation),
            "{}",
            report.to_text()
        );
    }
    for origin in report
        .findings()
        .iter()
        .filter(|d| d.rule.starts_with("content.dv."))
        .flat_map(|d| d.primary.iter().chain(d.related.iter()))
        .filter(|origin| origin.source.source.ends_with("shared.dv"))
    {
        let source = report
            .sources()
            .iter()
            .find(|source| source.id == origin.source)
            .unwrap();
        let start = source.id.byte_offset;
        assert_eq!(source.bytes, file[start..start + source.bytes.len()]);
        if let Some(span) = &origin.span {
            assert!(span.end <= source.bytes.len());
        }
    }
}

#[test]
fn inconsistent_footer_counts_cannot_prove_bitmap_bounds() {
    // GIVEN: the file-level row count disagrees with its row group, independently of the bitmap.
    let table = table(inline(&[1000], 1), 100);
    let path = table.path().join("data.parquet");
    let mut bytes = fs::read(&path).unwrap();
    let n = bytes.len();
    let size = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
    let start = n - 8 - size;
    // Compact Thrift i64 100 is zigzag-encoded as c8 01; alter only the first row-count field.
    let field = bytes[start..n - 8]
        .windows(3)
        .position(|b| b == [0x16, 0xc8, 0x01])
        .unwrap();
    bytes[start + field + 1] = 0xc6;
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(bytes.clone()),
    )
    .unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 99);
    assert_eq!(reader.metadata().row_group(0).num_rows(), 100);
    fs::write(path, bytes).unwrap();
    // WHEN: public inspection qualifies actual footer facts before comparing row indices.
    let report = inspect(&table);
    // THEN: the count contradiction stays visible but cannot serve as a bounds oracle.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation)
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn missing_external_bytes_leave_the_bytes_obligation_blocked() {
    // GIVEN: a descriptor names an unavailable external object; the physical file exists.
    let data = payload(&[0]);
    let table = table(inline(&[], 0), 100);
    let path = url::Url::from_file_path(table.path().join("missing.dv")).unwrap();
    replace_descriptor(&table, external(&data, 1, 1, path.as_str()));
    // WHEN: typed missing-object evidence is acquired through the public local seam.
    let report = inspect(&table);
    // THEN: missing bytes are not corruption or an inapplicable byte check.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.missing" && d.kind == DiagnosticKind::Advice)
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule.starts_with("content.dv.") && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
}

struct OwnedBytes(Vec<u8>, Arc<AtomicUsize>);
impl AsRef<[u8]> for OwnedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}
impl Drop for OwnedBytes {
    fn drop(&mut self) {
        self.1.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Clone, Copy, Default)]
enum Failure {
    #[default]
    None,
    Missing,
    Permission,
    Late,
    Empty,
    Extra,
}

struct Executor {
    objects: BTreeMap<Url, Vec<u8>>,
    reads: Arc<Mutex<Vec<Url>>>,
    alive: Arc<AtomicUsize>,
    failure: Failure,
}
impl PlanExecutor for Executor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, .. }) => {
                let files: Vec<_> = self
                    .objects
                    .iter()
                    .filter(|(key, _)| key.as_str().starts_with(url.as_str()))
                    .map(|(key, bytes)| Ok(FileMeta::new(key.clone(), 1, bytes.len() as u64)))
                    .collect();
                Ok(PlanResult::FileMeta(Box::new(files.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                let mut results = Vec::new();
                for (url, range) in files {
                    assert!(
                        range.is_none(),
                        "reuse the existing whole-object acquisition"
                    );
                    self.reads.lock().unwrap().push(url.clone());
                    let physical = !url.path().contains("/_delta_log/");
                    if physical {
                        assert_eq!(self.alive.load(Ordering::SeqCst), 0);
                    }
                    let failure = if url.path().ends_with("shared.dv") {
                        self.failure
                    } else {
                        Failure::None
                    };
                    match failure {
                        Failure::Missing => {
                            results.push(Err(KernelError::file_not_found(url.as_str())));
                            continue;
                        }
                        Failure::Permission => {
                            results.push(Err(std::io::Error::from(
                                std::io::ErrorKind::PermissionDenied,
                            )
                            .into()));
                            continue;
                        }
                        Failure::Empty => continue,
                        _ => {}
                    }
                    if let Some(bytes) = self.objects.get(&url) {
                        self.alive.fetch_add(1, Ordering::SeqCst);
                        results.push(Ok(Bytes::from_owner(OwnedBytes(
                            bytes.clone(),
                            self.alive.clone(),
                        ))));
                        if matches!(failure, Failure::Late) {
                            results.push(Err(KernelError::generic("late DV transport error")));
                        }
                        if matches!(failure, Failure::Extra) {
                            results.push(Ok(Bytes::from_static(b"extra")));
                        }
                    } else {
                        results.push(Err(KernelError::file_not_found(url.as_str())));
                    }
                }
                Ok(PlanResult::Bytes(Box::new(results.into_iter())))
            }
            _ => panic!("DV checks use only listing and original bytes, never row reads"),
        }
    }
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }
}

type TestEngine = (PlanBasedEngine, Url, Arc<Mutex<Vec<Url>>>, Arc<AtomicUsize>);
fn engine(table: &TempDir, failure: Failure) -> TestEngine {
    let root = Url::parse("memory:///table/").unwrap();
    let mut objects = BTreeMap::new();
    for entry in fs::read_dir(table.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            objects.insert(
                root.join(path.file_name().unwrap().to_str().unwrap())
                    .unwrap(),
                fs::read(path).unwrap(),
            );
        }
    }
    let commit = fs::read(table.path().join("_delta_log/00000000000000000000.json")).unwrap();
    objects.insert(
        root.join("_delta_log/00000000000000000000.json").unwrap(),
        commit,
    );
    let reads = Arc::new(Mutex::new(Vec::new()));
    let alive = Arc::new(AtomicUsize::new(0));
    let executor = Executor {
        objects,
        failure,
        reads: reads.clone(),
        alive: alive.clone(),
    };
    (
        PlanBasedEngine::new(None, Arc::new(executor)),
        root,
        reads,
        alive,
    )
}

#[test]
fn shared_ranges_are_read_once_and_keep_each_descriptor_witness() {
    // GIVEN: two DV ranges share one object; two descriptors also share the first range.
    let table = table(inline(&[], 0), 100);
    let first = payload(&[0, 1]);
    let second = payload(&[0, 1000]);
    let mut bytes = framed(&first);
    let offset = bytes.len();
    bytes.extend_from_slice(&framed(&second)[1..]);
    fs::write(table.path().join("shared.dv"), &bytes).unwrap();
    fs::copy(
        table.path().join("data.parquet"),
        table.path().join("other.parquet"),
    )
    .unwrap();
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&path).unwrap();
    let mut lines: Vec<Value> = original
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let mut second_add = lines[2].clone();
    let mut third_add = lines[2].clone();
    lines[2]["add"]["deletionVector"] = external(&first, 1, 0, "memory:///table/shared.dv");
    second_add["add"]["deletionVector"] = external(&second, offset, 2, "memory:///table/shared.dv");
    third_add["add"]["path"] = json!("other.parquet");
    third_add["add"]["deletionVector"] = external(&first, 1, 0, "memory:///table/shared.dv");
    lines.extend([second_add, third_add]);
    fs::write(
        path,
        lines.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
    let (engine, root, reads, alive) = engine(&table, Failure::None);
    // WHEN: a declarative table inspection checks every descriptor over cached object/range facts.
    let report = lint::inspect_table(
        &engine,
        &root,
        0,
        &Config {
            content: true,
            warnings_as_errors: false,
            ..Config::default()
        },
    )
    .unwrap();
    // THEN: each descriptor keeps its own original witness while the object is read only once.
    assert_eq!(
        reads
            .lock()
            .unwrap()
            .iter()
            .filter(|url| url.path().ends_with("shared.dv"))
            .count(),
        1
    );
    assert_eq!(
        reads
            .lock()
            .unwrap()
            .iter()
            .filter(|url| url.path().ends_with("data.parquet"))
            .count(),
        1
    );
    assert_eq!(alive.load(Ordering::SeqCst), 0);
    let counts: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "content.dv.cardinality" && d.kind == DiagnosticKind::Violation)
        .collect();
    assert_eq!(counts.len(), 2, "{}", report.to_text());
    assert_ne!(counts[0].primary, counts[1].primary);
    let bounds = report
        .findings()
        .iter()
        .find(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Violation)
        .unwrap();
    assert!(
        bounds
            .related
            .iter()
            .any(|origin| origin.source.byte_offset == offset + 4)
    );
    for source in report
        .sources()
        .iter()
        .filter(|source| source.id.source.ends_with("shared.dv"))
    {
        let offset = source.id.byte_offset;
        assert_eq!(source.bytes, bytes[offset..offset + source.bytes.len()]);
    }
}

#[rstest]
#[case::typed_missing(Failure::Missing, false)]
#[case::permission(Failure::Permission, true)]
#[case::late_stream(Failure::Late, true)]
#[case::empty_stream(Failure::Empty, true)]
#[case::multiple_results(Failure::Extra, true)]
fn dv_io_failures_preserve_operational_outcomes_and_partial_findings(
    #[case] failure: Failure,
    #[case] operational: bool,
) {
    // GIVEN: an independent bad checksum can coexist with failures of the original object read.
    let data = payload(&[0, 1]);
    let table = table(inline(&[], 0), 100);
    let mut file = framed(&data);
    *file.last_mut().unwrap() ^= 1;
    fs::write(table.path().join("shared.dv"), file).unwrap();
    replace_descriptor(&table, external(&data, 1, 0, "memory:///table/shared.dv"));
    let (engine, root, reads, alive) = engine(&table, failure);
    // WHEN: the public table API drains every lazy result.
    let result = lint::inspect_table(
        &engine,
        &root,
        0,
        &Config {
            content: true,
            warnings_as_errors: false,
            ..Config::default()
        },
    );
    // THEN: typed absence is advice; operational errors preserve exit2 and partial evidence.
    assert_eq!(result.is_err(), operational);
    let report = match result {
        Ok(report) => report,
        Err(lint::InspectionFailure::Operational { errors, partial }) => {
            assert!(!errors.is_empty());
            assert_eq!(partial.exit_code(), 2);
            *partial
        }
    };
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.missing" && d.kind == DiagnosticKind::Advice),
        !operational
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.live" && d.kind == DiagnosticKind::Violation)
    );
    if matches!(failure, Failure::Late | Failure::Extra) {
        for rule in ["content.dv.bytes", "content.dv.cardinality"] {
            assert!(
                report
                    .findings()
                    .iter()
                    .any(|d| d.rule == rule && d.kind == DiagnosticKind::Violation),
                "{}",
                report.to_text()
            );
        }
    }
    assert_eq!(alive.load(Ordering::SeqCst), 0);
    assert_eq!(
        reads
            .lock()
            .unwrap()
            .iter()
            .filter(|url| url.path().ends_with("shared.dv"))
            .count(),
        1
    );
}

#[test]
fn metadata_only_selection_does_not_read_dv_bytes() {
    // GIVEN: the external DV would fail if requested.
    let data = payload(&[0]);
    let table = table(inline(&[], 0), 100);
    replace_descriptor(&table, external(&data, 1, 1, "memory:///table/shared.dv"));
    let (engine, root, reads, _) = engine(&table, Failure::Permission);
    // WHEN: the default metadata-only group inspects the table.
    let report = lint::inspect_table(&engine, &root, 0, &Config::default()).unwrap();
    // THEN: physical references add no I/O or unrequested DV findings.
    assert!(
        reads
            .lock()
            .unwrap()
            .iter()
            .all(|url| url.path().contains("/_delta_log/"))
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule.starts_with("content.dv."))
    );
}

#[rstest]
#[case::metadata_only(false)]
#[case::physical_content(true)]
fn cli_exposes_actual_dv_bounds_without_reading_data_rows(#[case] content: bool) {
    // GIVEN: matching declared cardinality conceals a known out-of-bounds bitmap index.
    let table = table(inline(&[0, 1000], 2), 100);
    // WHEN: the production CLI selects metadata alone or the physical content layer.
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_delta-integrity"));
    command.arg(table.path()).args([
        "--version",
        "0",
        "--no-warnings-as-errors",
        "--format",
        "json",
    ]);
    if content {
        command.arg("--content");
    }
    let output = command.output().unwrap();
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    // THEN: JSON and process outcome expose the definite bytes/row-count contradiction.
    let finding = report["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["rule"] == "content.dv.bounds" && d["kind"] == "violation");
    assert_eq!(finding.is_some(), content);
    if content {
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(finding.unwrap()["basis"], "consistency");
    }
}

#[rstest]
#[case::bad_z85("z85")]
#[case::truncated_bitmap("truncated")]
#[case::trailing_bytes("trailing")]
#[case::negative_bucket_key("negative-key")]
#[case::declared_too_long("long")]
#[case::declared_too_short("short")]
fn malformed_inline_payloads_do_not_certify_cardinality(#[case] mutation: &str) {
    // GIVEN: independent mutations damage byte syntax, portable format or the declared byte length.
    let mut bytes = if mutation == "negative-key" {
        payload(&[1_u64 << 63])
    } else {
        payload(&[0])
    };
    match mutation {
        "truncated" => bytes.truncate(13),
        "trailing" => bytes.push(1),
        _ => {}
    }
    let size = bytes.len();
    bytes.resize(size.next_multiple_of(4), 0);
    let mut descriptor = json!({"storageType":"i","pathOrInlineDv":z85::encode(bytes),
        "sizeInBytes":size,"cardinality":0});
    match mutation {
        "z85" => descriptor["pathOrInlineDv"] = json!("~~~~~"),
        "long" => descriptor["sizeInBytes"] = json!(size + 4),
        "short" => descriptor["sizeInBytes"] = json!(size - 4),
        _ => {}
    }
    let table = table(descriptor, 100);
    // WHEN: content checks examine the actual byte payload even though the descriptor says zero.
    let report = inspect(&table);
    // THEN: bytes are malformed and the unavailable decoded cardinality stays an explicit gap.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.cardinality" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::without_prefix("")]
#[case::random_prefix("ab")]
fn uuid_relative_objects_use_the_existing_pure_path_contract(#[case] prefix: &str) {
    // GIVEN: a real external range is named by a Z85 UUID and an optional random directory prefix.
    let table = table(inline(&[], 0), 100);
    let data = payload(&[0, 99]);
    let name = "deletion_vector_00000000-0000-0000-0000-000000000000.bin";
    let directory = table.path().join(prefix);
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join(name), framed(&data)).unwrap();
    replace_descriptor(
        &table,
        json!({"storageType":"u",
        "pathOrInlineDv":format!("{prefix}{}", z85::encode([0_u8; 16])),
        "offset":1,"sizeInBytes":data.len(),"cardinality":2}),
    );
    // WHEN: the public local seam resolves the path without any legacy storage handler.
    let report = inspect(&table);
    // THEN: all supported DV obligations finish without a corruption finding or capability gap.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule.starts_with("content.dv.")),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::forward(false)]
#[case::reversed(true)]
fn duplicate_offsets_remain_ambiguous_instead_of_becoming_default_zero(#[case] reversed: bool) {
    // GIVEN: duplicate offset occurrences make the selected file identity ambiguous.
    let table = table(inline(&[1000], 1), 100);
    let data = payload(&[0]);
    fs::write(table.path().join("shared.dv"), framed(&data)).unwrap();
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&path).unwrap();
    let mut action: Value = serde_json::from_str(original.lines().nth(2).unwrap()).unwrap();
    action["add"]["deletionVector"] = external(
        &data,
        1,
        1,
        url::Url::from_file_path(table.path().join("shared.dv"))
            .unwrap()
            .as_str(),
    );
    let offsets = if reversed {
        "\"offset\":1,\"offset\":0"
    } else {
        "\"offset\":0,\"offset\":1"
    };
    let second = action.to_string().replace("\"offset\":1", offsets);
    fs::write(path, format!("{original}{second}\n")).unwrap();
    // WHEN: original source qualification reaches the same shared replay and byte checks.
    let report = inspect(&table);
    // THEN: ambiguity proves neither default-zero framing corruption nor a closed file population.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.fields" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
}

#[test]
fn cached_dbr_empty_inline_sentinel_is_a_legal_representation() {
    // GIVEN: the exact short empty representation defined by DBR DeletionVectorDescriptor.EMPTY.
    let descriptor = json!({"storageType":"i","pathOrInlineDv":"","sizeInBytes":0,"cardinality":0});
    let table = table(descriptor, 100);
    // WHEN: public content inspection encounters the defined empty form.
    let report = inspect(&table);
    // THEN: the exact compatibility form is legal; nonempty zero claims still require decoding.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule.starts_with("content.dv.")),
        "{}",
        report.to_text()
    );
}

#[test]
fn ambiguous_empty_inline_cardinality_does_not_prove_corrupt_bytes() {
    // GIVEN: the short empty form has two original cardinality occurrences with the same value.
    let descriptor = json!({"storageType":"i","pathOrInlineDv":"","sizeInBytes":0,"cardinality":0});
    let table = table(descriptor, 100);
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&path).unwrap();
    let repeated = "\"cardinality\":0,\"cardinality\":0";
    fs::write(&path, original.replace("\"cardinality\":0", repeated)).unwrap();
    // WHEN: public inspection cannot establish every prerequisite of the compatibility form.
    let report = inspect(&table);
    // THEN: descriptor ambiguity leaves a local byte gap, not a corruption finding or zero default.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| { d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Violation }),
        "{}",
        report.to_text()
    );
    let finding = report
        .findings()
        .iter()
        .find(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Blocked)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    let origin = finding.primary.as_ref().unwrap();
    assert_eq!(
        origin.path.last(),
        Some(&lint::PathSegment::Key("cardinality".into()))
    );
    let source = report
        .sources()
        .iter()
        .find(|source| source.id == origin.source)
        .unwrap();
    assert!(
        source
            .bytes
            .windows(repeated.len())
            .any(|bytes| bytes == repeated.as_bytes())
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "content.dv.cardinality" && d.kind == DiagnosticKind::Blocked })
    );
}

#[rstest]
#[case::missing_cardinality("", true, false, true)]
#[case::null_cardinality(r#", "cardinality":null"#, true, false, true)]
#[case::unreadable_cardinality(r#", "cardinality":true"#, true, false, true)]
#[case::ambiguous_offset(
    r#", "cardinality":0, "offset":null, "offset":null"#,
    true,
    false,
    false
)]
#[case::nonzero_cardinality(r#", "cardinality":1"#, false, true, false)]
#[case::present_offset(r#", "cardinality":0, "offset":0"#, false, true, true)]
#[case::null_offset(r#", "cardinality":0, "offset":null"#, false, false, false)]
fn empty_inline_prerequisites_preserve_qualification(
    #[case] members: &str,
    #[case] blocked: bool,
    #[case] invalid: bool,
    #[case] invalid_field: bool,
) {
    // GIVEN: the same short payload has qualified or unresolved compatibility prerequisites.
    let descriptor = json!({"storageType":"i","pathOrInlineDv":"","sizeInBytes":0,"cardinality":0});
    let table = table(descriptor.clone(), 100);
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&path).unwrap();
    let replacement =
        format!(r#"{{"storageType":"i","pathOrInlineDv":"","sizeInBytes":0{members}}}"#);
    let modified = original.replace(&descriptor.to_string(), &replacement);
    assert_ne!(modified, original);
    fs::write(path, modified).unwrap();
    // WHEN: public inspection qualifies the EMPTY exception without substituting unknown values.
    let report = inspect(&table);
    // THEN: an unresolved prerequisite is a gap; definite violations remain independent.
    for (kind, expected) in [
        (DiagnosticKind::Blocked, blocked),
        (DiagnosticKind::Violation, invalid),
    ] {
        assert_eq!(
            report
                .findings()
                .iter()
                .any(|d| d.rule == "content.dv.bytes" && d.kind == kind),
            expected,
            "{}",
            report.to_text()
        );
    }
    assert_eq!(
        report.findings().iter().any(|d| {
            d.kind == DiagnosticKind::Violation
                && matches!(d.rule.as_str(), "content.dv.fields" | "LOG.STRUCTURE")
        }),
        invalid_field,
        "{}",
        report.to_text()
    );
}

#[test]
fn ambiguous_cardinality_does_not_hide_decodable_nonempty_inline_bytes() {
    // GIVEN: nonempty portable bytes remain independent of an ambiguous descriptor cardinality.
    let table = table(inline(&[0], 0), 100);
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let original = fs::read_to_string(&path).unwrap();
    let modified = original.replace("\"cardinality\":0", "\"cardinality\":0,\"cardinality\":0");
    assert_ne!(modified, original);
    fs::write(path, modified).unwrap();
    // WHEN: the ordinary byte decoder runs over the observed payload.
    let report = inspect(&table);
    // THEN: only the descriptor-dependent cardinality comparison is blocked.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes"),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| { d.rule == "content.dv.cardinality" && d.kind == DiagnosticKind::Blocked }),
        "{}",
        report.to_text()
    );
}

#[rstest]
#[case::negative_size("sizeInBytes", -1, "content.dv.fields")]
#[case::oversize_integer("sizeInBytes", 2147483648, "LOG.STRUCTURE")]
#[case::negative_cardinality("cardinality", -1, "content.dv.fields")]
#[case::inline_offset("offset", 1, "content.dv.fields")]
fn observed_descriptor_constraints_keep_their_original_fields(
    #[case] field: &str,
    #[case] value: i64,
    #[case] owner: &str,
) {
    // GIVEN: a usable typed descriptor has one independently malformed scalar field.
    let mut descriptor = inline(&[0], 1);
    descriptor[field] = json!(value);
    let table = table(descriptor, 100);
    // WHEN: the named descriptor callback runs before any byte-dependent comparisons.
    let report = inspect(&table);
    // THEN: the field violation keeps the original scalar witness instead of an invented location.
    let finding = report
        .findings()
        .iter()
        .find(|d| d.rule == owner && d.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    let origin = finding.primary.as_ref().unwrap();
    assert_eq!(
        origin.path.last(),
        Some(&lint::PathSegment::Key(field.into()))
    );
    let source = report
        .sources()
        .iter()
        .find(|source| source.id == origin.source)
        .unwrap();
    assert!(
        source
            .bytes
            .windows(field.len())
            .any(|b| b == field.as_bytes())
    );
}

#[test]
fn inline_cardinality_can_be_checked_when_physical_file_is_missing() {
    // GIVEN: inline bytes disprove a zero-cardinality claim while the physical object is absent.
    let table = table(inline(&[0], 0), 100);
    fs::remove_file(table.path().join("data.parquet")).unwrap();
    // WHEN: source and physical prerequisites are evaluated independently.
    let report = inspect(&table);
    // THEN: only the bounds comparison needs the missing footer; decoded cardinality still fails.
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.cardinality" && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Blocked),
        "{}",
        report.to_text()
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.bytes" && d.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn retained_tombstone_dv_is_checked_without_inventing_a_live_object_requirement() {
    // GIVEN: a retained removal contains bad inline indices and its older physical file survives.
    let table = table(inline(&[1000], 1), 100);
    let removal = json!({"remove":{"path":"data.parquet","dataChange":true,
        "deletionTimestamp":1,"deletionVector":inline(&[1000],1)}});
    fs::write(
        table.path().join("_delta_log/00000000000000000001.json"),
        format!("{removal}\n"),
    )
    .unwrap();
    // WHEN: the selected state retains the original tombstone reference in the same replay.
    let report = lint::inspect_local(
        table.path().to_str().unwrap(),
        1,
        &Config {
            content: true,
            warnings_as_errors: false,
            ..Config::default()
        },
    )
    .unwrap();
    // THEN: its bitmap is checked with the removal's original witness and observed physical rows.
    let finding = report
        .findings()
        .iter()
        .find(|d| d.rule == "content.dv.bounds" && d.kind == DiagnosticKind::Violation)
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(finding.target, 1);
    assert_eq!(finding.primary.as_ref().unwrap().source.version, 1);
}

#[rstest]
#[case::single_null(false)]
#[case::repeated_null(true)]
fn ambiguous_inline_null_offsets_cannot_prove_a_forbidden_offset(#[case] duplicate: bool) {
    // GIVEN: an inline descriptor carries a null offset, optionally with two original null members.
    let table = table(inline(&[0], 1), 100);
    let path = table.path().join("_delta_log/00000000000000000000.json");
    let text = fs::read_to_string(&path).unwrap();
    let field = if duplicate {
        "\"offset\":null,\"offset\":null,"
    } else {
        "\"offset\":null,"
    };
    let text = text.replace(
        "\"storageType\":\"i\"",
        &format!("{field}\"storageType\":\"i\""),
    );
    fs::write(path, text).unwrap();
    // WHEN: source-qualified field checks classify optional absence independently of ambiguity.
    let report = inspect(&table);
    // THEN: repeated nulls are ambiguous, not proof that a non-null inline offset was supplied.
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.fields" && d.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .any(|d| d.rule == "content.dv.fields" && d.kind == DiagnosticKind::Blocked),
        duplicate,
        "{}",
        report.to_text()
    );
}

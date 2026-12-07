use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use delta_integrity::lint::{self, Config, DiagnosticKind, InspectionFailure};
use delta_kernel::arrow::array::{Int64Array, RecordBatch};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, KernelError, KernelResult};
use parquet::arrow::ArrowWriter;
use percent_encoding::percent_decode_str;
use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

#[derive(Clone, Copy, Default)]
enum Behavior {
    #[default]
    Normal,
    Permission,
    Transport,
    MisleadingNotFound,
    ExecutorFailure,
    WrongShape,
    Empty,
    LateError,
    Extra,
    MissingThenError,
}

type Reads = Arc<Mutex<Vec<Url>>>;

struct Executor {
    objects: BTreeMap<Url, Bytes>,
    reads: Reads,
    behavior: Behavior,
    partial_listing: bool,
}

impl Executor {
    fn object(&self, url: &Url) -> Option<Bytes> {
        self.objects
            .iter()
            .find(|(key, _)| {
                key.scheme() == url.scheme()
                    && key.host_str() == url.host_str()
                    && percent_decode_str(key.path()).collect::<Vec<_>>()
                        == percent_decode_str(url.path()).collect::<Vec<_>>()
            })
            .map(|(_, bytes)| bytes.clone())
    }
}

impl PlanExecutor for Executor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, .. }) => {
                let mut files: Vec<_> = self
                    .objects
                    .iter()
                    .filter(|(key, _)| key.as_str().starts_with(url.as_str()))
                    .map(|(key, bytes)| Ok(FileMeta::new(key.clone(), 1, bytes.len() as u64)))
                    .collect();
                if self.partial_listing {
                    files.push(Err(KernelError::generic("listing interrupted")));
                }
                Ok(PlanResult::FileMeta(Box::new(files.into_iter())))
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                let mut results = Vec::new();
                for (url, range) in files {
                    assert!(
                        range.is_none(),
                        "whole object reads are the initial physical contract"
                    );
                    self.reads.lock().unwrap().push(url.clone());
                    let physical = url.path() == "/table/data.parquet";
                    match if physical {
                        self.behavior
                    } else {
                        Behavior::Normal
                    } {
                        Behavior::Normal => results.push(
                            self.object(&url)
                                .ok_or_else(|| KernelError::file_not_found(url.as_str())),
                        ),
                        Behavior::Permission => results.push(Err(std::io::Error::from(
                            std::io::ErrorKind::PermissionDenied,
                        )
                        .into())),
                        Behavior::Transport => {
                            results.push(Err(KernelError::generic("transport unavailable")))
                        }
                        Behavior::MisleadingNotFound => {
                            results.push(Err(KernelError::generic("not found in permission cache")))
                        }
                        Behavior::ExecutorFailure => {
                            return Err(KernelError::generic("executor failed"));
                        }
                        Behavior::WrongShape => {
                            return Ok(PlanResult::FileMeta(Box::new(std::iter::empty())));
                        }
                        Behavior::Empty => {}
                        Behavior::LateError => {
                            results.push(Ok(self.objects[&url].clone()));
                            results.push(Err(KernelError::generic("late transport failure")));
                        }
                        Behavior::Extra => {
                            results.push(Ok(self.objects[&url].clone()));
                            results.push(Ok(Bytes::from_static(b"extra")));
                        }
                        Behavior::MissingThenError => {
                            results.push(Err(KernelError::file_not_found(url.as_str())));
                            results.push(Err(KernelError::generic("late transport failure")));
                        }
                    }
                }
                Ok(PlanResult::Bytes(Box::new(results.into_iter())))
            }
            _ => panic!("physical inspection must use only listing/ReadBytes"),
        }
    }
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }
}

fn parquet() -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(bytes)
}

fn add(path: &str, size: u64) -> Value {
    json!({"add":{"path":path,"size":size,"modificationTime":1,
        "partitionValues":{},"dataChange":true}})
}

fn original(actions: Vec<Value>) -> Bytes {
    let mut commit = concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
        "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
        "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
        "\"configuration\":{},\"partitionColumns\":[]}}\n",
        "{\"commitInfo\":{}}\n",
    )
    .as_bytes()
    .to_vec();
    for action in actions {
        commit.extend_from_slice(format!("{action}\n").as_bytes());
    }
    Bytes::from(commit)
}

fn engine(
    actions: Vec<Value>,
    behavior: Behavior,
    partial_listing: bool,
) -> (PlanBasedEngine, Url, Reads) {
    let root = Url::parse("memory:///table/").unwrap();
    let bytes = parquet();
    let mut objects = BTreeMap::new();
    objects.insert(
        root.join("_delta_log/00000000000000000000.json").unwrap(),
        original(actions),
    );
    objects.insert(root.join("data.parquet").unwrap(), bytes.clone());
    objects.insert(root.join("other%20file.parquet").unwrap(), bytes);
    objects.insert(
        Url::parse("memory:///external/shared.dv").unwrap(),
        Bytes::from_static(b"external DV"),
    );
    let reads = Arc::new(Mutex::new(Vec::new()));
    let executor = Executor {
        objects,
        reads: reads.clone(),
        behavior,
        partial_listing,
    };
    (PlanBasedEngine::new(None, Arc::new(executor)), root, reads)
}

fn config() -> Config {
    Config {
        content: true,
        warnings_as_errors: false,
        ..Config::default()
    }
}

#[test]
fn metadata_only_retains_log_only_io_boundary() {
    // GIVEN: references exist but content is disabled.
    let (engine, root, reads) = engine(vec![add("data.parquet", 10)], Behavior::Permission, false);
    // WHEN: the default metadata group inspects the table.
    lint::inspect_table(&engine, &root, 0, &Config::default()).unwrap();
    // THEN: no file object or footer is read.
    assert!(
        reads
            .lock()
            .unwrap()
            .iter()
            .all(|url| url.path().contains("/_delta_log/"))
    );
}

#[rstest]
#[case::permission(Behavior::Permission)]
#[case::transport(Behavior::Transport)]
#[case::executor(Behavior::ExecutorFailure)]
#[case::wrong_shape(Behavior::WrongShape)]
#[case::generic_not_found(Behavior::MisleadingNotFound)]
#[case::empty(Behavior::Empty)]
#[case::late(Behavior::LateError)]
#[case::multiple(Behavior::Extra)]
#[case::missing_then_transport(Behavior::MissingThenError)]
fn object_failures_remain_operational_and_do_not_prove_absence(#[case] behavior: Behavior) {
    // GIVEN: a declarative object read fails immediately or after yielding original bytes.
    let (engine, root, _) = engine(vec![add("data.parquet", 1)], behavior, false);
    // WHEN: the public table API consumes every lazy result.
    let failure = lint::inspect_table(&engine, &root, 0, &config()).unwrap_err();
    // THEN: the partial report has exit2, and a transport failure is never missing-object advice.
    let InspectionFailure::Operational { errors, partial } = failure;
    assert!(!errors.is_empty());
    assert_eq!(partial.exit_code(), 2);
    assert!(
        !partial
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.missing")
    );
    if matches!(behavior, Behavior::LateError | Behavior::Extra) {
        assert!(
            partial
                .findings()
                .iter()
                .any(|d| d.rule == "content.file.physical"
                    && d.kind == DiagnosticKind::Violation
                    && d.observed.contains("length"))
        );
    }
}

#[test]
fn shared_external_dv_and_percent_encoded_paths_are_read_once_with_all_witnesses() {
    // GIVEN: two distinct live file identities share a valid external DV object.
    let mut first = add("data.parquet", parquet().len() as u64);
    let mut second = add("other%20file.parquet", parquet().len() as u64);
    for action in [&mut first, &mut second] {
        action["add"]["deletionVector"] = json!({"storageType":"p",
            "pathOrInlineDv":"memory:///external/shared.dv",
            "offset":1,"sizeInBytes":3,"cardinality":1});
    }
    let (engine, root, reads) = engine(vec![first, second], Behavior::Normal, false);
    // WHEN: the same table API observes all references using one object cache.
    let report = lint::inspect_table(&engine, &root, 0, &config()).unwrap();
    // THEN: the external shared object and both legal data paths are each read exactly once.
    let reads = reads.lock().unwrap();
    for name in [
        "memory:///external/shared.dv",
        "memory:///table/data.parquet",
        "memory:///table/other%20file.parquet",
    ] {
        assert_eq!(
            reads.iter().filter(|url| url.as_str() == name).count(),
            1,
            "{reads:?}"
        );
    }
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.missing")
    );
}

#[test]
fn inline_dv_requires_no_external_read() {
    // GIVEN: a file has an inline descriptor rather than an external object.
    let mut action = add("data.parquet", parquet().len() as u64);
    action["add"]["deletionVector"] = json!({"storageType":"i","pathOrInlineDv":"literal",
        "sizeInBytes":3,"cardinality":1});
    let (engine, root, reads) = engine(vec![action], Behavior::Normal, false);
    // WHEN: physical reference inspection runs.
    lint::inspect_table(&engine, &root, 0, &config()).unwrap();
    // THEN: only the log and actual data object were read.
    assert_eq!(reads.lock().unwrap().len(), 2);
}

#[test]
fn partial_listing_retains_observed_objects_and_never_proves_live_absence() {
    // GIVEN: storage returns known log objects and an independent lazy listing failure.
    let (engine, root, reads) = engine(
        vec![add("data.parquet", 1), add("missing.parquet", 1)],
        Behavior::Normal,
        true,
    );
    // WHEN: table inspection continues through available original references.
    let InspectionFailure::Operational { partial, .. } =
        lint::inspect_table(&engine, &root, 0, &config()).unwrap_err();
    // THEN: the independent real-length violation survives, while incomplete listing is no proof.
    assert_eq!(partial.exit_code(), 2);
    assert!(
        reads
            .lock()
            .unwrap()
            .iter()
            .any(|url| url.path().ends_with("data.parquet"))
    );
    assert!(
        partial
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical" && d.kind == DiagnosticKind::Violation)
    );
    assert!(
        !partial
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.live" && d.kind == DiagnosticKind::Violation)
    );
}

#[test]
fn later_objects_and_original_witnesses_survive_an_independent_read_failure() {
    // GIVEN: the first data object is unreadable and a different object has a length contradiction.
    let (engine, root, reads) = engine(
        vec![add("data.parquet", 1), add("other%20file.parquet", 1)],
        Behavior::Permission,
        false,
    );
    // WHEN: production inspection drains errors and continues through all referenced objects.
    let InspectionFailure::Operational { partial, .. } =
        lint::inspect_table(&engine, &root, 0, &config()).unwrap_err();
    // THEN: the later object is read once and independently diagnosed, without fabricated bytes.
    assert_eq!(
        reads
            .lock()
            .unwrap()
            .iter()
            .filter(|url| url.path().ends_with("other%20file.parquet"))
            .count(),
        1
    );
    assert!(
        partial
            .findings()
            .iter()
            .any(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Violation
                && d.observed.contains("other%20file.parquet"))
    );
}

#[test]
fn all_shared_missing_references_keep_their_independent_original_witnesses() {
    // GIVEN: two distinct active paths refer to the same missing external DV object.
    let mut actions = vec![
        add("data.parquet", parquet().len() as u64),
        add("other%20file.parquet", parquet().len() as u64),
    ];
    for action in &mut actions {
        action["add"]["deletionVector"] = json!({"storageType":"p",
            "pathOrInlineDv":"memory:///missing/shared.dv",
            "offset":1,"sizeInBytes":3,"cardinality":1});
    }
    let (engine, root, reads) = engine(actions, Behavior::Normal, false);
    // WHEN: the object is observed once for all references.
    let report = lint::inspect_table(&engine, &root, 0, &config()).unwrap();
    // THEN: one cache lookup retains both original path witnesses and separate advice findings.
    assert_eq!(
        reads
            .lock()
            .unwrap()
            .iter()
            .filter(|url| url.as_str() == "memory:///missing/shared.dv")
            .count(),
        1
    );
    let missing: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "content.file.missing")
        .collect();
    assert_eq!(missing.len(), 2);
    assert_ne!(missing[0].primary, missing[1].primary);
}

#[test]
fn percent_encoded_aliases_share_one_object_read_without_merging_log_witnesses() {
    // GIVEN: two URI spellings resolve to the same physical object, but make different size claims.
    let length = parquet().len() as u64;
    let (engine, root, reads) = engine(
        vec![
            add("data.parquet", length),
            add("%64ata.parquet", length + 1),
        ],
        Behavior::Normal,
        false,
    );
    // WHEN: references are grouped by decoded object key within their authority.
    let report = lint::inspect_table(&engine, &root, 0, &config()).unwrap();
    // THEN: one object read still produces the independently wrong original size finding.
    let reads = reads.lock().unwrap();
    assert_eq!(
        reads
            .iter()
            .filter(
                |url| percent_decode_str(url.path()).collect::<Vec<_>>() == b"/table/data.parquet"
            )
            .count(),
        1,
        "{reads:?}"
    );
    assert_eq!(
        report
            .findings()
            .iter()
            .filter(|d| d.rule == "content.file.physical"
                && d.kind == DiagnosticKind::Violation
                && d.observed.contains("length"))
            .count(),
        1
    );
}

struct OwnedBuffer {
    bytes: Vec<u8>,
    alive: Arc<AtomicUsize>,
}
impl AsRef<[u8]> for OwnedBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl Drop for OwnedBuffer {
    fn drop(&mut self) {
        self.alive.fetch_sub(1, Ordering::SeqCst);
    }
}

struct BufferExecutor {
    root: Url,
    original: Bytes,
    template: Bytes,
    alive: Arc<AtomicUsize>,
    read_count: Arc<AtomicUsize>,
}
impl PlanExecutor for BufferExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { .. }) => Ok(PlanResult::FileMeta(
                Box::new(std::iter::once(Ok(FileMeta::new(
                    self.root
                        .join("_delta_log/00000000000000000000.json")
                        .unwrap(),
                    1,
                    self.original.len() as u64,
                )))),
            )),
            Operation::IoOperation(IoOperation::ReadBytes { files }) => {
                let mut result = Vec::new();
                for (url, _) in files {
                    if url.path().contains("/_delta_log/") {
                        result.push(Ok(self.original.clone()));
                    } else {
                        assert_eq!(
                            self.alive.load(Ordering::SeqCst),
                            0,
                            "the preceding object's whole-file buffer must be released"
                        );
                        self.alive.fetch_add(1, Ordering::SeqCst);
                        self.read_count.fetch_add(1, Ordering::SeqCst);
                        result.push(Ok(Bytes::from_owner(OwnedBuffer {
                            bytes: self.template.to_vec(),
                            alive: self.alive.clone(),
                        })));
                    }
                }
                Ok(PlanResult::Bytes(Box::new(result.into_iter())))
            }
            _ => panic!("raw evidence operations only"),
        }
    }
    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }
}

#[test]
fn every_whole_file_buffer_is_released_before_the_next_object_read() {
    // GIVEN: three independent real Parquet objects are generated lazily at the engine boundary.
    let root = Url::parse("memory:///table/").unwrap();
    let template = parquet();
    let original = original(
        (0..3)
            .map(|n| add(&format!("{n}.parquet"), template.len() as u64))
            .collect(),
    );
    let alive = Arc::new(AtomicUsize::new(0));
    let count = Arc::new(AtomicUsize::new(0));
    let executor = BufferExecutor {
        root: root.clone(),
        original,
        template,
        alive: alive.clone(),
        read_count: count.clone(),
    };
    let engine = PlanBasedEngine::new(None, Arc::new(executor));
    // WHEN: the production table pipeline checks every reference and retains owned report evidence.
    let report = lint::inspect_table(&engine, &root, 0, &config()).unwrap();
    // THEN: input owners are gone while all three compact original footer fragments remain usable.
    assert_eq!(count.load(Ordering::SeqCst), 3);
    assert_eq!(alive.load(Ordering::SeqCst), 0);
    assert_eq!(
        report
            .sources()
            .iter()
            .filter(|source| source.id.source.ends_with(".parquet") && source.id.byte_offset > 0)
            .count(),
        3
    );
}

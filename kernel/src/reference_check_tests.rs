//! Tests that kernel passes references from table content to
//! [`StorageHandler::check_reference`] before opening them, and that entry points taking a
//! [`TableRoot`] use it as given.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use itertools::Itertools;
use rstest::rstest;
use url::Url;

use crate::engine::DelegatingEngine;
use crate::engine::sync::SyncEngine;
use crate::unit_test_utils::resolve_test_table_path;
use crate::{
    Engine, FileMeta, FileSlice, KernelError, KernelResult, KernelResultIterator, LogFile,
    ReferenceKind, Snapshot, StorageHandler, TableRoot,
};

type Recorded = Arc<Mutex<Vec<(ReferenceKind, String, Url)>>>;

/// A storage handler that records every reference check and refuses those of `refuse`.
struct CheckingStorage {
    inner: Arc<dyn StorageHandler>,
    recorded: Recorded,
    refuse: Option<ReferenceKind>,
}

impl StorageHandler for CheckingStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.inner.list_from(path, end)
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.inner.read_files(files)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.inner.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.inner.head(path)
    }

    fn check_reference(&self, kind: ReferenceKind, raw: &str, resolved: &Url) -> KernelResult<()> {
        self.recorded
            .lock()
            .unwrap()
            .push((kind, raw.to_string(), resolved.clone()));
        if Some(kind) == self.refuse {
            return Err(KernelError::generic(format!("refused {kind:?} {raw}")));
        }
        Ok(())
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

/// An engine whose storage handler records every reference check and refuses those of `refuse`.
fn checking_engine(refuse: Option<ReferenceKind>) -> (Arc<dyn Engine>, Recorded) {
    let recorded = Recorded::default();
    let inner = Arc::new(SyncEngine::new());
    let storage = CheckingStorage {
        inner: inner.storage_handler(),
        recorded: recorded.clone(),
        refuse,
    };
    let engine = DelegatingEngine::new(inner).with_storage_handler(Arc::new(storage));
    (Arc::new(engine), recorded)
}

fn table_root(table_name: &str) -> (TableRoot, Option<tempfile::TempDir>) {
    let (path, tempdir) = resolve_test_table_path(table_name).unwrap();
    let url = Url::from_directory_path(path).unwrap();
    (TableRoot::caller_validated(url).unwrap(), tempdir)
}

fn scan_all(engine: Arc<dyn Engine>, root: &TableRoot) -> crate::Result<usize> {
    let snapshot = Snapshot::builder_for_root(root.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    let mut rows = 0;
    for data in scan.execute(engine)? {
        rows += data?.len();
    }
    Ok(rows)
}

fn scan_metadata_all(engine: Arc<dyn Engine>, root: &TableRoot) -> crate::Result<()> {
    let snapshot = Snapshot::builder_for_root(root.clone()).build(engine.as_ref())?;
    let scan = snapshot.scan_builder().build()?;
    for metadata in scan.scan_metadata(engine.as_ref())? {
        metadata?;
    }
    Ok(())
}

#[test]
fn scan_checks_data_file_and_deletion_vector_references() {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let (engine, recorded) = checking_engine(None);
    scan_all(engine, &root).unwrap();

    let recorded = recorded.lock().unwrap();
    let data_files = recorded
        .iter()
        .filter(|(kind, ..)| *kind == ReferenceKind::DataFile)
        .collect_vec();
    assert!(!data_files.is_empty());
    for (_, raw, resolved) in &data_files {
        assert!(
            !raw.contains("://"),
            "raw path is as the log recorded it: {raw}"
        );
        assert_eq!(resolved, &root.as_url().join(raw).unwrap());
    }
    let dvs = recorded
        .iter()
        .filter(|(kind, ..)| *kind == ReferenceKind::DeletionVectorRelative)
        .collect_vec();
    assert_eq!(dvs.len(), 1);
    let (_, raw, resolved) = dvs[0];
    assert!(resolved.as_str().starts_with(root.as_url().as_str()));
    assert!(resolved.path().ends_with(".bin"), "{resolved}");
    assert!(
        !raw.ends_with(".bin"),
        "the raw text is the encoded descriptor path: {raw}"
    );
}

#[rstest]
#[case::data_file(ReferenceKind::DataFile)]
#[case::deletion_vector(ReferenceKind::DeletionVectorRelative)]
fn refused_reference_fails_the_scan(#[case] refuse: ReferenceKind) {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let (engine, _) = checking_engine(Some(refuse));
    let error = scan_all(engine, &root).unwrap_err();
    assert!(
        error.to_string().contains(&format!("refused {refuse:?}")),
        "{error}"
    );
}

#[rstest]
#[case::parquet("v2-checkpoints-parquet-with-sidecars")]
#[case::json("v2-checkpoints-json-with-sidecars")]
fn scan_metadata_checks_sidecar_references(#[case] table_name: &str) {
    let (root, _tempdir) = table_root(table_name);
    let (engine, recorded) = checking_engine(None);
    scan_metadata_all(engine, &root).unwrap();

    let sidecars_dir = root.log_root().unwrap().join("_sidecars/").unwrap();
    let recorded = recorded.lock().unwrap();
    let sidecars = recorded
        .iter()
        .filter(|(kind, ..)| *kind == ReferenceKind::Sidecar)
        .collect_vec();
    assert!(!sidecars.is_empty());
    for (_, raw, resolved) in sidecars {
        assert_eq!(resolved, &sidecars_dir.join(raw).unwrap());
    }

    let (engine, _) = checking_engine(Some(ReferenceKind::Sidecar));
    let error = scan_metadata_all(engine, &root).unwrap_err();
    assert!(error.to_string().contains("refused Sidecar"), "{error}");
}

#[test]
fn builder_for_root_matches_builder_for() {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let engine = SyncEngine::new();
    let by_root = Snapshot::builder_for_root(root.clone())
        .build(&engine)
        .unwrap();
    let by_string = Snapshot::builder_for(root.as_url().as_str())
        .build(&engine)
        .unwrap();
    assert_eq!(by_root.version(), by_string.version());
    assert_eq!(by_root.table_root(), by_string.table_root());
}

#[test]
fn builder_for_root_skips_local_resolution() {
    // A string root that names no directory fails in local resolution; the same location as a
    // `TableRoot` reaches the engine, whose listing finds no log.
    let missing = Url::parse("file:///no/such/kernel/table/").unwrap();
    let engine = SyncEngine::new();
    let by_string = Snapshot::builder_for(missing.as_str())
        .build(&engine)
        .unwrap_err();
    assert!(
        format!("{by_string:?}").contains("InvalidTableLocation"),
        "{by_string:?}"
    );
    let root = TableRoot::caller_validated(missing).unwrap();
    let by_root = Snapshot::builder_for_root(root).build(&engine).unwrap_err();
    assert!(
        !format!("{by_root:?}").contains("InvalidTableLocation"),
        "{by_root:?}"
    );
}

#[test]
fn commit_range_builder_for_root_matches_builder_for() {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let engine = SyncEngine::new();
    let by_root = crate::commit_range::CommitRange::builder_for_root(root.clone(), 0)
        .build(&engine)
        .unwrap();
    let by_string = crate::commit_range::CommitRange::builder_for(root.as_url().as_str(), 0)
        .build(&engine)
        .unwrap();
    assert_eq!(by_root.end_version(), by_string.end_version());
}

#[test]
fn read_json_log_files_default_reads_known_sizes_and_refuses_unknown() -> KernelResult<()> {
    let (root, _tempdir) = table_root("table-with-dv-small");
    let engine = SyncEngine::new();
    let commit_url = root.log_root()?.join("00000000000000000000.json")?;
    let size = std::fs::metadata(commit_url.to_file_path().unwrap())?.len();
    let schema = crate::actions::get_commit_schema().clone();

    let known = LogFile::try_new(commit_url.clone(), Some(size))?;
    let rows: usize = engine
        .json_handler()
        .read_json_log_files(&[known], schema.clone(), None)?
        .map_ok(|batch| batch.len())
        .sum::<KernelResult<usize>>()?;
    assert!(rows > 0);

    let unknown = LogFile::try_new(commit_url, None)?;
    let result = engine
        .json_handler()
        .read_json_log_files(&[unknown], schema, None);
    assert!(
        matches!(result, Err(KernelError::Unsupported(ref msg)) if msg.contains("unknown size")),
        "{:?}",
        result.err()
    );
    Ok(())
}

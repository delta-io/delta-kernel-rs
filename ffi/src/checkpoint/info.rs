//! Checkpoint metadata resolved through the engine's declarative executor.

use delta_kernel::KernelResult;
use delta_kernel::checkpoint::{CheckpointInfo, CheckpointKind};
#[cfg(feature = "declarative-plans")]
use delta_kernel::scan::ScanMetadataReplayBase;

use super::FfiSelectedCheckpointType;
use crate::delta_types::{CheckpointBacking, FfiLastCheckpoint};
use crate::{KernelStringSlice, NullableCvoid, kernel_string_slice};
#[cfg(feature = "declarative-plans")]
use crate::{
    OptionalValue, SharedExternEngine, SharedSnapshot,
    error::{ExternResult, IntoExternResult},
    handle::Handle,
    panic::catch_panic,
};

/// Complete borrowed checkpoint summary passed to [`CheckpointInfoVisitor`].
/// All nested storage expires when that visitor returns.
#[repr(C)]
pub struct FfiCheckpointInfo {
    /// Whether the selected checkpoint follows the V1 or V2 specification.
    pub checkpoint_type: FfiSelectedCheckpointType,
    /// Schema JSON for the files containing Add and Remove actions. For manifest checkpoints this
    /// is the sidecar schema; JSON leaves use the canonical action read schema.
    pub leaf_schema: KernelStringSlice,
    /// Sidecar count for a manifest, otherwise the number of checkpoint parts.
    pub leaf_file_count: usize,
    /// Total bytes of top-level checkpoint parts and referenced sidecars.
    pub size_in_bytes: u64,
    /// Metadata for the selected checkpoint. Unknown action count is -1; optional fields and
    /// bounded hint lists may be absent.
    pub last_checkpoint: FfiLastCheckpoint,
    /// Whether file actions are inline or stored in sidecars, independently of the file name.
    pub kind: FfiCheckpointKind,
}

/// Where a checkpoint stores its Add and Remove actions, independently of its naming scheme.
///
/// cbindgen:prefix-with-name=true
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum FfiCheckpointKind {
    /// File actions are stored in the checkpoint parts themselves.
    Inline = 0,
    /// File actions are stored in sidecars referenced by the checkpoint.
    Manifest = 1,
}

/// Metadata replay base selected by declarative metadata scan planning.
///
/// cbindgen:prefix-with-name=true
#[cfg(feature = "declarative-plans")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub enum FfiScanMetadataReplayBaseKind {
    /// Replay starts from retained CRC `allFiles`.
    CrcWithAllFiles = 0,
    /// Replay starts from the selected checkpoint.
    Checkpoint = 1,
    /// Replay starts from commit log actions only.
    LogOnly = 2,
}

/// Zero-I/O metadata replay-base signal for a snapshot.
#[cfg(feature = "declarative-plans")]
#[derive(Debug, PartialEq)]
#[repr(C)]
pub struct FfiScanMetadataReplayBase {
    pub kind: FfiScanMetadataReplayBaseKind,
    /// Set only when `kind` is `CrcWithAllFiles`.
    pub crc_version: OptionalValue<u64>,
    /// Set only when `kind` is `CrcWithAllFiles`.
    pub tail_commit_count: OptionalValue<u64>,
}

/// Receives one summary, or null if the snapshot has no selected checkpoint.
/// Copy every retained value before returning.
pub type CheckpointInfoVisitor =
    extern "C" fn(context: NullableCvoid, checkpoint: *const FfiCheckpointInfo);

impl From<CheckpointKind> for FfiCheckpointKind {
    fn from(kind: CheckpointKind) -> Self {
        match kind {
            CheckpointKind::Inline => Self::Inline,
            CheckpointKind::Manifest => Self::Manifest,
        }
    }
}

#[cfg(feature = "declarative-plans")]
impl From<ScanMetadataReplayBase> for FfiScanMetadataReplayBase {
    fn from(base: ScanMetadataReplayBase) -> Self {
        match base {
            ScanMetadataReplayBase::CrcWithAllFiles {
                version,
                tail_commit_count,
            } => Self {
                kind: FfiScanMetadataReplayBaseKind::CrcWithAllFiles,
                crc_version: OptionalValue::Some(version),
                tail_commit_count: OptionalValue::Some(tail_commit_count),
            },
            ScanMetadataReplayBase::Checkpoint => Self {
                kind: FfiScanMetadataReplayBaseKind::Checkpoint,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            },
            ScanMetadataReplayBase::LogOnly => Self {
                kind: FfiScanMetadataReplayBaseKind::LogOnly,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            },
        }
    }
}

/// Returns the replay base that declarative metadata scan planning selects for this snapshot.
///
/// This is a cheap, side-effect-free signal. It uses only state already retained by the snapshot
/// and never reads checkpoint metadata, checkpoint Parquet footers, checkpoint files, or CRC files.
/// When it returns `CrcWithAllFiles`, building the declarative metadata scan plan for the same
/// snapshot starts from CRC `allFiles` and does not open any checkpoint file for the replay base.
/// The engine handle is used only to allocate errors.
///
/// # Safety
/// The snapshot and engine handles are borrowed and must remain valid for this call.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_scan_metadata_replay_base(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<FfiScanMetadataReplayBase> {
    let result: KernelResult<FfiScanMetadataReplayBase> = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        Ok(FfiScanMetadataReplayBase::from(
            snapshot.reader().get_scan_metadata_replay_base(),
        ))
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Returns the selected checkpoint's V1 or V2 specification, or absent if none was selected.
///
/// Returns without I/O when the type is known. Otherwise, resolves checkpoint information through
/// the engine's declarative executor and shares the result with checkpoint-info getters and scan
/// planning. Failed discovery can be retried.
///
/// # Safety
/// The snapshot and engine handles are borrowed and must remain valid for this call.
/// During discovery, the executor must not request checkpoint information recursively on the
/// same snapshot: that call would wait for initialization already in progress.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_checkpoint_type(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
) -> ExternResult<OptionalValue<FfiSelectedCheckpointType>> {
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        let engine = unsafe { engine.as_ref() };
        snapshot
            .reader()
            .get_checkpoint_type(engine.engine().as_ref())
            .map(|checkpoint_type| checkpoint_type.map(Into::into).into())
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Resolves the selected checkpoint and invokes `visitor` once with its complete summary.
///
/// The first access may read checkpoint metadata and a Parquet footer. Successful resolution is
/// cached by the snapshot and reused by scan planning. Failures can be retried and do not invoke
/// the callback. Returns true after the callback, including when no checkpoint is selected.
/// `context` is passed unchanged and may be null.
///
/// # Safety
/// The snapshot and engine handles are borrowed and must remain valid for this call. The callback
/// must not consume either handle, retain borrowed pointers, or unwind across the FFI boundary.
/// The summary and all nested storage remain valid only until the callback returns.
/// The callback may re-enter with the same snapshot and engine handles: initialization has finished
/// and its lock is released before the callback runs.
/// During initialization, the plan executor must not call this function recursively on the same
/// snapshot: the recursive call would wait for the initialization already in progress.
#[cfg(feature = "declarative-plans")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn snapshot_checkpoint_info(
    snapshot: Handle<SharedSnapshot>,
    engine: Handle<SharedExternEngine>,
    context: NullableCvoid,
    visitor: CheckpointInfoVisitor,
) -> ExternResult<bool> {
    let result = catch_panic(|| {
        let snapshot = unsafe { snapshot.as_ref() };
        let engine = unsafe { engine.as_ref() };
        snapshot
            .reader()
            .get_checkpoint_info(engine.engine().as_ref())
            .and_then(|info| visit(info.as_deref(), |info| visitor(context, info)))
            .map(|()| true)
    });
    unsafe { result.into_extern_result(&engine.as_ref()) }
}

/// Invoke a callback while the checkpoint record and all nested backing storage are alive.
#[allow(dead_code, reason = "Used by discovery or tracing.")]
pub(crate) fn visit(
    info: Option<&CheckpointInfo>,
    visitor: impl FnOnce(*const FfiCheckpointInfo),
) -> KernelResult<()> {
    let Some(info) = info else {
        visitor(std::ptr::null());
        return Ok(());
    };
    let schema = serde_json::to_string(info.leaf_schema())?;
    let checkpoint = CheckpointBacking::try_new(info.last_checkpoint())?;
    let value = FfiCheckpointInfo {
        checkpoint_type: info.checkpoint_type().into(),
        leaf_schema: kernel_string_slice!(schema),
        leaf_file_count: info.leaf_file_count(),
        size_in_bytes: info.size_in_bytes(),
        last_checkpoint: checkpoint.as_ffi(),
        kind: info.kind().into(),
    };
    visitor(&value);
    Ok(())
}

#[cfg(all(test, feature = "declarative-plans"))]
pub(super) mod tests {
    use std::ptr::NonNull;
    use std::sync::Arc;

    use delta_kernel::arrow::array::{RecordBatch, StringArray};
    use delta_kernel::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
    };
    use delta_kernel::engine::CountingEngine;
    use delta_kernel::engine::sync::SyncEngine;
    use delta_kernel::last_checkpoint_hint::LastCheckpointHint;
    use delta_kernel::object_store::ObjectStoreExt as _;
    use delta_kernel::object_store::local::LocalFileSystem;
    use delta_kernel::object_store::memory::InMemory;
    use delta_kernel::object_store::path::Path;
    use delta_kernel::parquet::arrow::ArrowWriter;
    use delta_kernel::schema::schema_ref;
    use delta_kernel::snapshot::{
        PublicationWatermark, Snapshot, SnapshotHint, SnapshotHintFreshness,
    };
    use delta_kernel::{Engine, FileMeta, LogPath};
    use delta_kernel_default_engine::DefaultEngineBuilder;
    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::error::FFIKernelError;
    use crate::ffi_test_utils::{
        TEST_ERROR_ALLOCATORS, assert_extern_result_error_contains, ok_or_panic,
    };
    use crate::{OptionalValue, TryFromStringSlice, engine_to_handle, free_engine, free_snapshot};

    #[derive(Default)]
    struct Captured {
        visits: usize,
        info: Option<(
            String,
            usize,
            u64,
            LastCheckpointHint,
            FfiCheckpointKind,
            FfiSelectedCheckpointType,
        )>,
    }

    extern "C" fn capture(context: NullableCvoid, info: *const FfiCheckpointInfo) {
        let captured = unsafe { &mut *context.unwrap().as_ptr().cast::<Captured>() };
        captured.visits += 1;
        captured.info = unsafe { info.as_ref() }.map(|info| {
            (
                unsafe { String::try_from_slice(&info.leaf_schema) }.unwrap(),
                info.leaf_file_count,
                info.size_in_bytes,
                unsafe { info.last_checkpoint.try_to_kernel() }.unwrap(),
                info.kind,
                info.checkpoint_type,
            )
        });
    }

    #[rstest]
    #[case::no_checkpoint(None, false, false)]
    #[case::v1(Some(FfiSelectedCheckpointType::V1), false, false)]
    #[case::manifest(Some(FfiSelectedCheckpointType::V2), true, false)]
    #[case::leaf(Some(FfiSelectedCheckpointType::V2), false, false)]
    #[case::failed_resolution(Some(FfiSelectedCheckpointType::V2), true, true)]
    #[tokio::test]
    async fn callback_copies_metadata_and_borrows_handles(
        #[case] checkpoint: Option<FfiSelectedCheckpointType>,
        #[case] manifest: bool,
        #[case] invalid_size: bool,
    ) {
        // Given: borrowed handles for an absent, inline, manifest, or invalid checkpoint.
        let (snapshot, engine, root_size) =
            checkpoint_handles(checkpoint, manifest, invalid_size).await;
        let mut captured = Captured::default();
        for attempt in 1..=2 {
            // When: the same handles are used for repeated exports.
            let result = unsafe {
                snapshot_checkpoint_info(
                    snapshot.shallow_copy(),
                    engine.shallow_copy(),
                    Some(NonNull::from(&mut captured).cast()),
                    capture,
                )
            };

            // Then: success delivers one callback; a failure delivers none and can retry.
            if invalid_size {
                crate::ffi_test_utils::assert_extern_result_error_contains(
                    result,
                    crate::error::FFIKernelError::GenericError,
                    "size",
                );
                assert_eq!(captured.visits, 0);
            } else {
                assert!(ok_or_panic(result));
                assert_eq!(captured.visits, attempt);
            }
            assert_eq!(unsafe { snapshot.as_ref() }.version(), 0);
        }
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }

        // Then: copied schema and nested hint values remain usable after both handles are freed.
        if checkpoint.is_some() && !invalid_size {
            let (copied_schema, count, bytes, hint, kind, checkpoint_type) = captured.info.unwrap();
            assert_eq!(Some(checkpoint_type), checkpoint);
            assert_eq!(
                kind,
                if manifest {
                    FfiCheckpointKind::Manifest
                } else {
                    FfiCheckpointKind::Inline
                }
            );
            if manifest {
                assert_eq!(copied_schema, r#"{"type":"struct","fields":[]}"#);
            } else {
                let schema: delta_kernel::schema::StructType =
                    serde_json::from_str(&copied_schema).unwrap();
                assert!(schema.contains("add"));
            }
            assert_eq!(
                (count, bytes),
                (1, if manifest { root_size + 13 } else { root_size })
            );
            assert_eq!(hint.size(), 7);
            if checkpoint_type == FfiSelectedCheckpointType::V1 {
                assert!(hint.v2_checkpoint().is_none());
            } else {
                let sidecars = hint.v2_checkpoint().unwrap().sidecar_files().unwrap();
                if manifest {
                    assert_eq!(sidecars[0].path, "leaf.parquet");
                } else {
                    assert!(sidecars.is_empty());
                }
            }
        } else {
            assert!(captured.info.is_none());
        }
    }

    #[rstest]
    #[case::duplicate_metadata(false, FFIKernelError::InvalidCheckpoint, "at most one row")]
    #[case::missing_checkpoint(true, FFIKernelError::FileNotFoundError, "not found")]
    #[tokio::test]
    async fn checkpoint_failures_keep_ffi_error_classification(
        #[case] missing_checkpoint: bool,
        #[case] expected_error: FFIKernelError,
        #[case] message: &str,
    ) {
        // GIVEN: an in-memory checkpoint containing duplicate metadata actions.
        let store = Arc::new(InMemory::new());
        let root = Url::parse("memory:///checkpoint-error/").unwrap();
        test_utils::create_table(
            store.clone(),
            root.clone(),
            schema_ref! { nullable "id": LONG },
            &[],
            true,
            vec!["v2Checkpoint"],
            vec!["v2Checkpoint"],
        )
        .await
        .unwrap();
        let commit = Path::from("checkpoint-error/_delta_log/00000000000000000000.json");
        let mut contents = store
            .get(&commit)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .to_vec();
        contents.extend_from_slice(b"\n{\"checkpointMetadata\":{\"version\":0}}\n{\"checkpointMetadata\":{\"version\":0}}\n");
        let filename = "00000000000000000000.checkpoint.11111111-1111-1111-1111-111111111111.json";
        let path = Path::from(format!("checkpoint-error/_delta_log/{filename}"));
        store.put(&path, contents.into()).await.unwrap();
        store
            .put(
                &Path::from("checkpoint-error/_delta_log/_last_checkpoint"),
                serde_json::to_vec(&serde_json::json!({
                    "version": 0, "size": 4, "v2Checkpoint": { "path": filename }
                }))
                .unwrap()
                .into(),
            )
            .await
            .unwrap();
        let engine = Arc::new(SyncEngine::new_with_store(store.clone()));
        let snapshot = Snapshot::builder_for(root).build(engine.as_ref()).unwrap();
        if missing_checkpoint {
            store.delete(&path).await.unwrap();
        }
        let snapshot: Handle<SharedSnapshot> = snapshot.into();
        let engine = engine_to_handle(engine, TEST_ERROR_ALLOCATORS);
        let mut captured = Captured::default();

        // WHEN: discovery crosses the FFI boundary with malformed or unreadable metadata.
        let result = unsafe {
            snapshot_checkpoint_info(
                snapshot.shallow_copy(),
                engine.shallow_copy(),
                Some(NonNull::from(&mut captured).cast()),
                capture,
            )
        };

        // THEN: corruption and I/O keep distinct error codes and never invoke the visitor.
        assert_extern_result_error_contains(result, expected_error, message);
        assert_eq!(captured.visits, 0);
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    struct ReentrantContext {
        snapshot: Handle<SharedSnapshot>,
        engine: Handle<SharedExternEngine>,
        visits: usize,
    }

    extern "C" fn capture_null_context(context: NullableCvoid, info: *const FfiCheckpointInfo) {
        assert!(context.is_none());
        assert!(!info.is_null());
        assert_eq!(unsafe { (*info).size_in_bytes }, 17);
    }

    extern "C" fn reenter(context: NullableCvoid, info: *const FfiCheckpointInfo) {
        let state = unsafe { &mut *context.unwrap().as_ptr().cast::<ReentrantContext>() };
        state.visits += 1;
        assert!(!info.is_null());
        let result = unsafe {
            snapshot_checkpoint_info(
                state.snapshot.shallow_copy(),
                state.engine.shallow_copy(),
                None,
                capture_null_context,
            )
        };
        assert!(ok_or_panic(result));
        // Nested export must not invalidate the outer callback's borrowed summary.
        assert_eq!(unsafe { (*info).size_in_bytes }, 17);
    }

    #[tokio::test]
    async fn callback_can_reenter_same_snapshot_with_null_context() {
        // Given: a callback that recursively exports from the same borrowed handles.
        let (snapshot, engine, _) =
            checkpoint_handles(Some(FfiSelectedCheckpointType::V2), false, false).await;
        let mut state = ReentrantContext {
            snapshot,
            engine,
            visits: 0,
        };

        // When: the outer export invokes it.
        let result = unsafe {
            snapshot_checkpoint_info(
                state.snapshot.shallow_copy(),
                state.engine.shallow_copy(),
                Some(NonNull::from(&mut state).cast()),
                reenter,
            )
        };

        // Then: nested export accepts null context and leaves the outer summary and handles valid.
        assert!(ok_or_panic(result));
        assert_eq!(state.visits, 1);
        assert_eq!(unsafe { state.snapshot.as_ref() }.version(), 0);
        unsafe {
            free_snapshot(state.snapshot);
            free_engine(state.engine);
        }
    }

    #[tokio::test]
    async fn replay_base_signal_reports_each_kind_over_ffi() {
        let (snapshot, engine, _) = checkpoint_handles(None, false, false).await;
        assert_eq!(
            ok_or_panic(unsafe {
                snapshot_scan_metadata_replay_base(snapshot.shallow_copy(), engine.shallow_copy())
            }),
            FfiScanMetadataReplayBase {
                kind: FfiScanMetadataReplayBaseKind::LogOnly,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            }
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }

        let (snapshot, engine, _) =
            checkpoint_handles(Some(FfiSelectedCheckpointType::V2), false, false).await;
        assert_eq!(
            ok_or_panic(unsafe {
                snapshot_scan_metadata_replay_base(snapshot.shallow_copy(), engine.shallow_copy())
            }),
            FfiScanMetadataReplayBase {
                kind: FfiScanMetadataReplayBaseKind::Checkpoint,
                crc_version: OptionalValue::None,
                tail_commit_count: OptionalValue::None,
            }
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }

        let table_path = std::fs::canonicalize("../kernel/tests/data/crc-full/").unwrap();
        let table_root = Url::from_directory_path(&table_path).unwrap();
        let engine: Arc<dyn Engine> =
            Arc::new(DefaultEngineBuilder::new(Arc::new(LocalFileSystem::new())).build());
        let snapshot = Snapshot::builder_for(table_root)
            .build(engine.as_ref())
            .unwrap();
        let snapshot: Handle<SharedSnapshot> = snapshot.into();
        let engine = engine_to_handle(engine, TEST_ERROR_ALLOCATORS);
        assert_eq!(
            ok_or_panic(unsafe {
                snapshot_scan_metadata_replay_base(snapshot.shallow_copy(), engine.shallow_copy())
            }),
            FfiScanMetadataReplayBase {
                kind: FfiScanMetadataReplayBaseKind::CrcWithAllFiles,
                crc_version: OptionalValue::Some(0),
                tail_commit_count: OptionalValue::Some(0),
            }
        );
        unsafe {
            free_snapshot(snapshot);
            free_engine(engine);
        }
    }

    /// Builds handles from a snapshot hint, returning the checkpoint root's size. Every case runs
    /// without I/O except V1: discovery reads a classic-named checkpoint's footer, so that case
    /// writes a real checkpoint to in-memory storage. The no-I/O engine asserts on drop.
    pub(crate) async fn checkpoint_handles(
        checkpoint: Option<FfiSelectedCheckpointType>,
        manifest: bool,
        invalid_size: bool,
    ) -> (Handle<SharedSnapshot>, Handle<SharedExternEngine>, u64) {
        let store = Arc::new(InMemory::new());
        let schema = r#"{"type":"struct","fields":[]}"#;
        let filename = if checkpoint == Some(FfiSelectedCheckpointType::V1) {
            "00000000000000000000.checkpoint.parquet"
        } else {
            "00000000000000000000.checkpoint.11111111-1111-1111-1111-111111111111.json"
        };
        let last_checkpoint = checkpoint.map(|checkpoint_type| {
            let value = if checkpoint_type == FfiSelectedCheckpointType::V1 {
                serde_json::json!({
                    "version": 0, "size": 7,
                    "checkpointSchema": {
                        "type": "struct",
                        "fields": [{
                            "name": "add", "type": "string", "nullable": true, "metadata": {}
                        }]
                    }
                })
            } else {
                serde_json::json!({
                    "version": 0, "size": 7,
                    "v2Checkpoint": {
                        "path": filename,
                        "sidecarFiles": if manifest {
                            vec![serde_json::json!({
                                "path": "leaf.parquet",
                                "sizeInBytes": if invalid_size { -1 } else { 13 },
                                "modificationTime": 23
                            })]
                        } else {
                            vec![]
                        },
                        "nonFileActions": [{ "checkpointMetadata": {
                            "version": 0, "tags": { "sidecarFileSchema": schema }
                        } }]
                    }
                })
            };
            serde_json::from_value::<LastCheckpointHint>(value).unwrap()
        });
        let path = if checkpoint.is_some() {
            filename
        } else {
            "00000000000000000000.json"
        };
        let root_size = if checkpoint == Some(FfiSelectedCheckpointType::V1) {
            write_v1_checkpoint(&store, &format!("checkpoint-info/_delta_log/{path}")).await
        } else {
            17
        };
        let hint = SnapshotHint::try_new(
            "memory:///checkpoint-info/",
            0,
            PublicationWatermark::PublishedThrough(0),
            vec![
                LogPath::try_new(FileMeta {
                    location: Url::parse(&format!("memory:///checkpoint-info/_delta_log/{path}"))
                        .unwrap(),
                    last_modified: 11,
                    size: root_size,
                })
                .unwrap(),
            ],
            serde_json::from_value(
                serde_json::json!({ "minReaderVersion": 1, "minWriterVersion": 2 }),
            )
            .unwrap(),
            serde_json::from_value(serde_json::json!({
                "id": "checkpoint-info", "format": { "provider": "parquet", "options": {} },
                "schemaString": schema, "partitionColumns": [], "configuration": {}
            }))
            .unwrap(),
            last_checkpoint,
            None,
            SnapshotHintFreshness::Unverified,
            None,
        )
        .unwrap();
        let engine: Arc<dyn Engine> = if checkpoint == Some(FfiSelectedCheckpointType::V1) {
            Arc::new(SyncEngine::new_with_store(store))
        } else {
            Arc::new(CountingEngine::new_no_io(Arc::new(SyncEngine::in_memory())))
        };
        let snapshot = Snapshot::builder_for("memory:///checkpoint-info/")
            .with_snapshot_hint(hint)
            .build(engine.as_ref())
            .unwrap();
        let snapshot: Handle<SharedSnapshot> = snapshot.into();
        let engine = engine_to_handle(engine, TEST_ERROR_ALLOCATORS);
        (snapshot, engine, root_size)
    }

    /// Writes a V1 checkpoint whose only column is a string `add`, returning its size.
    async fn write_v1_checkpoint(store: &InMemory, path: &str) -> u64 {
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "add",
            ArrowDataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["{}"]))],
        )
        .unwrap();
        let mut buffer = vec![];
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = buffer.len() as u64;
        store.put(&Path::from(path), buffer.into()).await.unwrap();
        size
    }
}

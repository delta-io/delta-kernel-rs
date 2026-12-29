#include <stddef.h>
#include <stdint.h>

#include "kernel_helpers.h"

#define ASSERT_LAYOUT(type, expected_size, expected_alignment)            \
  _Static_assert(sizeof(type) == (expected_size), #type " size changed"); \
  _Static_assert(_Alignof(type) == (expected_alignment), #type " alignment changed")

#define ASSERT_OFFSET(type, field, expected_offset) \
  _Static_assert(offsetof(type, field) == (expected_offset), #type "." #field " moved")

#define ASSERT_ENUM_VALUE(value, expected_value) \
  _Static_assert((value) == (expected_value), #value " value changed")

#define ASSERT_SIGNATURE(function, signature) \
  _Static_assert(_Generic(&(function), signature: 1, default: 0), #function " signature changed")

#define ASSERT_TAG_FIELD(type)                                              \
  _Static_assert(sizeof(((type*)0)->tag) == 4, #type ".tag width changed"); \
  ASSERT_OFFSET(type, tag, 0)

#define ASSERT_EXTERN_RESULT(type, ok_tag, err_tag, expected_size) \
  ASSERT_LAYOUT(type, expected_size, 8);                           \
  ASSERT_TAG_FIELD(type);                                          \
  ASSERT_OFFSET(type, ok, 8);                                      \
  ASSERT_OFFSET(type, err, 8);                                     \
  _Static_assert((ok_tag) == 0, #ok_tag " value changed");         \
  _Static_assert((err_tag) == 1, #err_tag " value changed")

#define ASSERT_OPTIONAL_VALUE(type, some_tag, none_tag, expected_size) \
  ASSERT_LAYOUT(type, expected_size, 8);                               \
  ASSERT_TAG_FIELD(type);                                              \
  ASSERT_OFFSET(type, some, 8);                                        \
  _Static_assert((some_tag) == 0, #some_tag " value changed");         \
  _Static_assert((none_tag) == 1, #none_tag " value changed")

_Static_assert(sizeof(void*) == 8, "FFI requires 64-bit pointers");
_Static_assert(sizeof(uintptr_t) == 8, "FFI maps uintptr_t to 64 bits");
_Static_assert(sizeof(bool) == 1, "FFI maps C bool to one byte");

ASSERT_SIGNATURE(scan_snapshot, HandleSharedSnapshot (*)(HandleSharedScan));
ASSERT_SIGNATURE(update_table_txn_with_operation_metrics,
                 ExternResultHandleExclusiveUpdateTableTransaction (*)(
                     HandleExclusiveUpdateTableTransaction, const FfiNullableStringMap*,
                     HandleSharedExternEngine));
ASSERT_SIGNATURE(create_table_txn_with_operation_metrics,
                 ExternResultHandleExclusiveCreateTableTransaction (*)(
                     HandleExclusiveCreateTableTransaction, const FfiNullableStringMap*,
                     HandleSharedExternEngine));

ASSERT_SIGNATURE(snapshot_checkpoint_info,
                 ExternResultbool (*)(HandleSharedSnapshot, HandleSharedExternEngine, NullableCvoid,
                                      CheckpointInfoVisitor));
// The JNR binding reads checkpoint_type and 4 bytes of padding, last_checkpoint inline,
// then the kind and 4 bytes of tail padding.
ASSERT_OFFSET(FfiCheckpointInfo, checkpoint_type, 0);
ASSERT_OFFSET(FfiCheckpointInfo, leaf_schema, 8);
ASSERT_OFFSET(FfiCheckpointInfo, leaf_file_count, 24);
ASSERT_OFFSET(FfiCheckpointInfo, size_in_bytes, 32);
ASSERT_OFFSET(FfiCheckpointInfo, last_checkpoint, 40);
ASSERT_OFFSET(FfiCheckpointInfo, kind, 40 + sizeof(FfiLastCheckpoint));
ASSERT_LAYOUT(FfiCheckpointInfo, 40 + sizeof(FfiLastCheckpoint) + 8, 8);
ASSERT_ENUM_VALUE(FfiCheckpointKindInline, 0);
ASSERT_ENUM_VALUE(FfiCheckpointKindManifest, 1);
ASSERT_ENUM_VALUE(CheckpointWriteOutcomeWritten, 0);
ASSERT_ENUM_VALUE(CheckpointWriteOutcomeAlreadyExists, 1);
ASSERT_ENUM_VALUE(ChecksumWriteOutcomeWritten, 0);
ASSERT_ENUM_VALUE(ChecksumWriteOutcomeAlreadyExists, 1);
ASSERT_ENUM_VALUE(LastCheckpointReadOutcomeSuccess, 0);
ASSERT_ENUM_VALUE(LastCheckpointReadOutcomeNotFound, 1);
ASSERT_ENUM_VALUE(LastCheckpointReadOutcomeInvalid, 2);
ASSERT_ENUM_VALUE(LastCheckpointReadOutcomeError, 3);
ASSERT_ENUM_VALUE(LastCheckpointReadOutcomeUnknown, 4);

/* Metric IDs are UUID bytes, independent of native integer byte order. */
ASSERT_LAYOUT(MetricId, 16, 1);
ASSERT_OFFSET(MetricId, bytes, 0);
_Static_assert(_Generic((ScanMetadataCompletedFn)0,
                       void (*)(int32_t, uint64_t, uint64_t, uint64_t, uint64_t,
                                uint64_t, uint64_t, uint64_t, uint64_t, uint64_t,
                                uint64_t, uint64_t, uint64_t, const MetricId*, const char*,
                                uintptr_t): 1,
                       default: 0),
               "ScanMetadataCompletedFn signature changed");
/* Every identified metric event starts with this context; the metric callbacks read its
 * operation and correlation IDs. */
ASSERT_LAYOUT(MetricContext, 88, 8);
ASSERT_OFFSET(MetricContext, operation_id, 0);
ASSERT_OFFSET(MetricContext, correlation_id, 16);
ASSERT_OFFSET(MetricContext, table_id, 40);
ASSERT_OFFSET(MetricContext, table_path, 64);

ASSERT_LAYOUT(FfiLogSegment, 120, 8);
ASSERT_OFFSET(FfiLogSegment, log_root, 0);
ASSERT_OFFSET(FfiLogSegment, end_version, 16);
ASSERT_OFFSET(FfiLogSegment, checkpoint_version, 24);
ASSERT_OFFSET(FfiLogSegment, commit_files, 40);
ASSERT_OFFSET(FfiLogSegment, compaction_files, 56);
ASSERT_OFFSET(FfiLogSegment, checkpoint_files, 72);
ASSERT_OFFSET(FfiLogSegment, latest_commit_file, 88);
ASSERT_OFFSET(FfiLogSegment, latest_crc_file, 96);
ASSERT_OFFSET(FfiLogSegment, max_published_version, 104);
ASSERT_SIGNATURE(snapshot_log_segment,
                 void (*)(HandleSharedSnapshot, NullableCvoid, LogSegmentVisitor));

ASSERT_LAYOUT(FfiSnapshotHint, 288, 8);
ASSERT_OFFSET(FfiSnapshotHint, publication_watermark, 264);
ASSERT_LAYOUT(OptionalValueFfiSelectedCheckpointType, 8, 4);
ASSERT_OFFSET(FfiSnapshotHint, checkpoint_type, 280);
ASSERT_ENUM_VALUE(FfiSelectedCheckpointTypeV1, 1);
ASSERT_ENUM_VALUE(FfiSelectedCheckpointTypeV2, 2);
// The checkpoint-type shim normalizes these two result tags without changing their encoding.
ASSERT_ENUM_VALUE(OkOptionalValueFfiSelectedCheckpointType, 0);
ASSERT_ENUM_VALUE(ErrOptionalValueFfiSelectedCheckpointType, 1);
ASSERT_ENUM_VALUE(Okbool, 0);
ASSERT_ENUM_VALUE(Errbool, 1);
ASSERT_SIGNATURE(snapshot_checkpoint_type,
                 ExternResultOptionalValueFfiSelectedCheckpointType (*)(HandleSharedSnapshot,
                                                                        HandleSharedExternEngine));
ASSERT_LAYOUT(FfiPublicationWatermark, 16, 8);
ASSERT_TAG_FIELD(FfiPublicationWatermark);
ASSERT_OFFSET(FfiPublicationWatermark, published_through, 8);
ASSERT_ENUM_VALUE(FfiPublicationWatermarkInferFromLogPaths, 0);
ASSERT_ENUM_VALUE(FfiPublicationWatermarkNoPublishedCommits, 1);
ASSERT_ENUM_VALUE(FfiPublicationWatermarkPublishedThrough, 2);
ASSERT_SIGNATURE(snapshot_visit_metadata,
                 void (*)(HandleSharedSnapshot, NullableCvoid,
                          void (*)(NullableCvoid, const struct FfiMetadata*)));

ASSERT_LAYOUT(FfiIncrementalReplay, 16, 8);
ASSERT_OFFSET(FfiIncrementalReplay, tag, 0);
ASSERT_OFFSET(FfiIncrementalReplay, up_to_commits, 8);
ASSERT_ENUM_VALUE(FfiIncrementalReplayDisabled, 0);
ASSERT_ENUM_VALUE(FfiIncrementalReplayUpToCommits, 1);
ASSERT_ENUM_VALUE(FfiIncrementalReplayUnlimited, 2);
ASSERT_SIGNATURE(snapshot_builder_with_incremental_crc_replay,
                 HandleExclusiveSnapshotBuilder (*)(HandleExclusiveSnapshotBuilder,
                                                    struct FfiIncrementalReplay));
ASSERT_SIGNATURE(snapshot_builder_with_correlation_id,
                 ExternResultHandleExclusiveSnapshotBuilder (*)(HandleExclusiveSnapshotBuilder,
                                                                struct KernelStringSlice));
ASSERT_SIGNATURE(scan_builder_with_correlation_id,
                 ExternResultHandleExclusiveScanBuilder (*)(HandleExclusiveScanBuilder,
                                                            HandleSharedExternEngine,
                                                            struct KernelStringSlice));

ASSERT_LAYOUT(FfiAdd, 168, 8);
ASSERT_OFFSET(FfiAdd, partition_values, 16);
ASSERT_OFFSET(FfiAdd, size, 32);
ASSERT_OFFSET(FfiAdd, modification_time, 40);
ASSERT_OFFSET(FfiAdd, data_change, 48);
ASSERT_OFFSET(FfiAdd, stats, 56);
ASSERT_OFFSET(FfiAdd, tags, 80);
ASSERT_OFFSET(FfiAdd, deletion_vector, 104);
ASSERT_OFFSET(FfiAdd, base_row_id, 112);
ASSERT_OFFSET(FfiAdd, default_row_commit_version, 128);
ASSERT_OFFSET(FfiAdd, clustering_provider, 144);
ASSERT_LAYOUT(FfiDeletionVectorDescriptor, 48, 8);
ASSERT_OFFSET(FfiDeletionVectorDescriptor, path_or_inline_dv, 8);
ASSERT_OFFSET(FfiDeletionVectorDescriptor, offset, 24);
ASSERT_OFFSET(FfiDeletionVectorDescriptor, size_in_bytes, 32);
ASSERT_OFFSET(FfiDeletionVectorDescriptor, cardinality, 40);
ASSERT_LAYOUT(FfiNullableStringMapEntry, 40, 8);
ASSERT_OFFSET(FfiNullableStringMapEntry, value, 16);
ASSERT_LAYOUT(OptionalValuei32, 8, 4);
ASSERT_OFFSET(OptionalValuei32, some, 4);
ASSERT_OPTIONAL_VALUE(OptionalValueFfiNullableStringMap, SomeFfiNullableStringMap,
                      NoneFfiNullableStringMap, 24);

#if defined(DEFINE_DEFAULT_ENGINE_BASE)
ASSERT_SIGNATURE(get_plan_executor, HandleSharedPlanExecutor (*)(NullableCvoid, CExecuteOpFn,
                                                                 FfiPlanExecutorCapabilities));
_Static_assert(sizeof(FfiPlanExecutorCapabilities) == 4, "Capabilities enum width changed");
ASSERT_ENUM_VALUE(FfiPlanExecutorCapabilitiesFull, 0);
ASSERT_ENUM_VALUE(FfiPlanExecutorCapabilitiesIoOnly, 1);
ASSERT_SIGNATURE(builder_with_multithreaded_executor,
                 HandleExclusiveEngineBuilder (*)(HandleExclusiveEngineBuilder, uintptr_t,
                                                  uintptr_t));
#endif

_Static_assert(sizeof(FFIKernelError) == 4, "FFIKernelError width changed");
ASSERT_ENUM_VALUE(UnknownError, 0);
ASSERT_ENUM_VALUE(FFIError, 1);
ASSERT_ENUM_VALUE(ArrowError, 2);
ASSERT_ENUM_VALUE(EngineDataTypeError, 3);
ASSERT_ENUM_VALUE(ExtractError, 4);
ASSERT_ENUM_VALUE(GenericError, 5);
ASSERT_ENUM_VALUE(IOErrorError, 6);
ASSERT_ENUM_VALUE(ParquetError, 7);
ASSERT_ENUM_VALUE(ObjectStoreError, 8);
ASSERT_ENUM_VALUE(ObjectStorePathError, 9);
ASSERT_ENUM_VALUE(ReqwestError, 10);
ASSERT_ENUM_VALUE(FileNotFoundError, 11);
ASSERT_ENUM_VALUE(MissingColumnError, 12);
ASSERT_ENUM_VALUE(UnexpectedColumnTypeError, 13);
ASSERT_ENUM_VALUE(MissingDataError, 14);
ASSERT_ENUM_VALUE(MissingVersionError, 15);
ASSERT_ENUM_VALUE(DeletionVectorError, 16);
ASSERT_ENUM_VALUE(InvalidUrlError, 17);
ASSERT_ENUM_VALUE(MalformedJsonError, 18);
ASSERT_ENUM_VALUE(MissingMetadataError, 19);
ASSERT_ENUM_VALUE(MissingProtocolError, 20);
ASSERT_ENUM_VALUE(InvalidProtocolError, 21);
ASSERT_ENUM_VALUE(MissingMetadataAndProtocolError, 22);
ASSERT_ENUM_VALUE(ParseError, 23);
ASSERT_ENUM_VALUE(JoinFailureError, 24);
ASSERT_ENUM_VALUE(Utf8Error, 25);
ASSERT_ENUM_VALUE(ParseIntError, 26);
ASSERT_ENUM_VALUE(InvalidColumnMappingModeError, 27);
ASSERT_ENUM_VALUE(InvalidTableLocationError, 28);
ASSERT_ENUM_VALUE(InvalidDecimalError, 29);
ASSERT_ENUM_VALUE(InvalidStructDataError, 30);
ASSERT_ENUM_VALUE(InternalError, 31);
ASSERT_ENUM_VALUE(InvalidExpression, 32);
ASSERT_ENUM_VALUE(InvalidLogPath, 33);
ASSERT_ENUM_VALUE(FileAlreadyExists, 34);
ASSERT_ENUM_VALUE(UnsupportedError, 35);
ASSERT_ENUM_VALUE(ParseIntervalError, 36);
ASSERT_ENUM_VALUE(ChangeDataFeedUnsupported, 37);
ASSERT_ENUM_VALUE(ChangeDataFeedIncompatibleSchema, 38);
ASSERT_ENUM_VALUE(InvalidCheckpoint, 39);
ASSERT_ENUM_VALUE(CheckpointWriteError, 41);
ASSERT_ENUM_VALUE(SchemaError, 42);
ASSERT_ENUM_VALUE(LogHistoryError, 43);
ASSERT_ENUM_VALUE(RowTrackingChangeFeedUnsupported, 44);
ASSERT_ENUM_VALUE(CancelledError, 45);
ASSERT_ENUM_VALUE(InvalidTransactionStateError, 46);
ASSERT_ENUM_VALUE(InvalidLogSegment, 47);
ASSERT_ENUM_VALUE(UnpublishedVersionError, 48);
ASSERT_ENUM_VALUE(EmptyLogError, 49);
ASSERT_ENUM_VALUE(InvalidSnapshotHint, 50);
ASSERT_ENUM_VALUE(StartVersionNotFound, 51);
ASSERT_ENUM_VALUE(InvalidGeoParamsError, 52);
ASSERT_ENUM_VALUE(MaxCatalogVersionError, 53);
ASSERT_ENUM_VALUE(TableAlreadyExistsAtPath, 54);
ASSERT_ENUM_VALUE(CommitRangeError, 55);
ASSERT_ENUM_VALUE(InvalidIntervalError, 56);
ASSERT_ENUM_VALUE(UnsupportedFileUriError, 57);
ASSERT_ENUM_VALUE(UnsupportedReferencedFilePathError, 58);
ASSERT_ENUM_VALUE(OriginalCommitsUnavailable, 59);
ASSERT_ENUM_VALUE(StatsValidationError, 60);
ASSERT_ENUM_VALUE(CatalogError, 61);
ASSERT_ENUM_VALUE(CommitVersionGap, 62);
ASSERT_ENUM_VALUE(FfiTypeDescriptorDecimal, 12);
ASSERT_ENUM_VALUE(FfiTypeDescriptorNonPrimitive, 15);
ASSERT_SIGNATURE(commit_range_builder_into_commit_files,
                 ExternResultHandleSharedCommitFilesIterator (*)(HandleExclusiveCommitRangeBuilder));

_Static_assert(sizeof(DeltaAction) == 4, "DeltaAction width changed");
ASSERT_ENUM_VALUE(AddAction, 0);
ASSERT_ENUM_VALUE(RemoveAction, 1);
ASSERT_ENUM_VALUE(MetadataAction, 2);
ASSERT_ENUM_VALUE(ProtocolAction, 3);
ASSERT_ENUM_VALUE(CommitInfoAction, 4);
ASSERT_ENUM_VALUE(CdcAction, 5);
ASSERT_ENUM_VALUE(DomainMetadataAction, 6);
ASSERT_ENUM_VALUE(SetTxnAction, 7);
ASSERT_ENUM_VALUE(CheckpointMetadataAction, 8);
ASSERT_ENUM_VALUE(SidecarAction, 9);

ASSERT_LAYOUT(ErrorAllocators, 24, 8);
ASSERT_OFFSET(ErrorAllocators, context, 0);
ASSERT_OFFSET(ErrorAllocators, allocate_kernel_error, 8);
ASSERT_OFFSET(ErrorAllocators, allocate_delta_error, 16);
ASSERT_LAYOUT(KernelErrorInfo, 56, 8);
ASSERT_OFFSET(KernelErrorInfo, code, 0);
ASSERT_OFFSET(KernelErrorInfo, message, 8);
ASSERT_OFFSET(KernelErrorInfo, sources, 24);
ASSERT_OFFSET(KernelErrorInfo, parameters, 40);
ASSERT_LAYOUT(DeltaErrorInfo, 112, 8);
ASSERT_OFFSET(DeltaErrorInfo, condition, 0);
ASSERT_OFFSET(DeltaErrorInfo, sql_state, 16);
ASSERT_OFFSET(DeltaErrorInfo, parameters, 40);
ASSERT_OFFSET(DeltaErrorInfo, message, 56);
ASSERT_OFFSET(DeltaErrorInfo, backtrace, 72);
ASSERT_OFFSET(DeltaErrorInfo, sources, 96);
ASSERT_LAYOUT(FfiSliceKernelStringSlice, 16, 8);
ASSERT_OFFSET(FfiSliceKernelStringSlice, ptr, 0);
ASSERT_OFFSET(FfiSliceKernelStringSlice, len, 8);
ASSERT_ENUM_VALUE(InvalidIntervalError, 56);
ASSERT_ENUM_VALUE(UnsupportedFileUriError, 57);
ASSERT_LAYOUT(LogSegmentLoadFailure, 104, 8);
ASSERT_OFFSET(LogSegmentLoadFailure, ctx, 0);
ASSERT_OFFSET(LogSegmentLoadFailure, duration_ns, 96);
ASSERT_LAYOUT(ProtocolMetadataLoadFailure, 104, 8);
ASSERT_OFFSET(ProtocolMetadataLoadFailure, ctx, 0);
ASSERT_OFFSET(ProtocolMetadataLoadFailure, duration_ns, 96);
ASSERT_LAYOUT(SnapshotBuildFailure, 112, 8);
ASSERT_OFFSET(SnapshotBuildFailure, ctx, 0);
ASSERT_OFFSET(SnapshotBuildFailure, duration_ns, 96);
ASSERT_SIGNATURE(allocate_kernel_string,
                 ExternResultHandleExclusiveRustString (*)(KernelStringSlice,
                                                           const ErrorAllocators*));

ASSERT_LAYOUT(Event, 64, 8);
ASSERT_OFFSET(Event, message, 0);
ASSERT_OFFSET(Event, level, 16);
ASSERT_OFFSET(Event, target, 24);
ASSERT_OFFSET(Event, line, 40);
ASSERT_OFFSET(Event, file, 48);
ASSERT_ENUM_VALUE(ERROR, 0);
ASSERT_ENUM_VALUE(WARN, 1);
ASSERT_ENUM_VALUE(INFO, 2);
ASSERT_ENUM_VALUE(DEBUG, 3);
ASSERT_ENUM_VALUE(TRACE, 4);
ASSERT_SIGNATURE(enable_event_tracing, bool (*)(TracingEventFn, Level));

ASSERT_LAYOUT(KernelStringSlice, 16, 8);
ASSERT_LAYOUT(FfiColumnName, 16, 8);
ASSERT_OFFSET(FfiColumnName, path, 0);
ASSERT_LAYOUT(FfiStringArray, 16, 8);
ASSERT_OFFSET(FfiStringArray, ptr, 0);
ASSERT_OFFSET(FfiStringArray, len, 8);
ASSERT_LAYOUT(FfiColumnNameArray, 16, 8);
ASSERT_OFFSET(FfiColumnNameArray, ptr, 0);
ASSERT_OFFSET(FfiColumnNameArray, len, 8);
ASSERT_LAYOUT(FfiStatsOptions, 24, 8);
ASSERT_OFFSET(FfiStatsOptions, tag, 0);
ASSERT_OFFSET(FfiStatsOptions, struct_columns, 8);
ASSERT_OFFSET(FfiStatsOptions, all_struct_with_extra_indexed, 8);
ASSERT_SIGNATURE(scan_builder_with_stats,
                 ExternResultHandleExclusiveScanBuilder (*)(HandleExclusiveScanBuilder,
                                                            HandleSharedExternEngine,
                                                            const FfiStatsOptions*));
ASSERT_OFFSET(KernelStringSlice, ptr, 0);
ASSERT_OFFSET(KernelStringSlice, len, 8);
ASSERT_LAYOUT(KernelBytesSlice, 16, 8);
ASSERT_OFFSET(KernelBytesSlice, ptr, 0);
ASSERT_OFFSET(KernelBytesSlice, len, 8);
ASSERT_LAYOUT(KernelI64Slice, 16, 8);
ASSERT_OFFSET(KernelI64Slice, ptr, 0);
ASSERT_OFFSET(KernelI64Slice, len, 8);
ASSERT_LAYOUT(KernelOwnedBytes, 16, 8);
ASSERT_OFFSET(KernelOwnedBytes, ptr, 0);
ASSERT_OFFSET(KernelOwnedBytes, len, 8);
ASSERT_OPTIONAL_VALUE(OptionalValueKernelOwnedBytes, SomeKernelOwnedBytes, NoneKernelOwnedBytes,
                      24);
ASSERT_OPTIONAL_VALUE(OptionalValueKernelStringSlice, SomeKernelStringSlice, NoneKernelStringSlice,
                      24);

ASSERT_LAYOUT(FfiLogSegmentStats, 16, 8);
ASSERT_OFFSET(FfiLogSegmentStats, num_commit_files, 0);
ASSERT_OFFSET(FfiLogSegmentStats, total_commit_file_bytes, 8);
ASSERT_EXTERN_RESULT(ExternResultFfiLogSegmentStats, OkFfiLogSegmentStats, ErrFfiLogSegmentStats,
                     24);
ASSERT_SIGNATURE(snapshot_log_segment_stats,
                 ExternResultFfiLogSegmentStats (*)(HandleSharedSnapshot,
                                                    HandleSharedExternEngine));

ASSERT_LAYOUT(FfiFileStats, 16, 8);
ASSERT_OFFSET(FfiFileStats, num_files, 0);
ASSERT_OFFSET(FfiFileStats, table_size_bytes, 8);
ASSERT_OPTIONAL_VALUE(OptionalValueFfiFileStats, SomeFfiFileStats, NoneFfiFileStats, 24);
ASSERT_OPTIONAL_VALUE(OptionalValueVersion, SomeVersion, NoneVersion, 16);
ASSERT_OPTIONAL_VALUE(OptionalValuei64, Somei64, Nonei64, 16);
ASSERT_OPTIONAL_VALUE(OptionalValueusize, Someusize, Noneusize, 16);
ASSERT_OPTIONAL_VALUE(OptionalValueHandleSharedSnapshot, SomeHandleSharedSnapshot,
                      NoneHandleSharedSnapshot, 16);
ASSERT_SIGNATURE(committed_transaction_post_commit_snapshot,
                 OptionalValueHandleSharedSnapshot (*)(const HandleExclusiveCommittedTransaction*));
ASSERT_SIGNATURE(update_table_txn_with_root_manifest_file,
                 ExternResultHandleExclusiveUpdateTableTransaction (*)(
                     HandleExclusiveUpdateTableTransaction, const FileMeta*,
                     HandleSharedExternEngine));

ASSERT_LAYOUT(FfiCommitAt, 16, 8);
ASSERT_OFFSET(FfiCommitAt, version, 0);
ASSERT_OFFSET(FfiCommitAt, timestamp, 8);
ASSERT_LAYOUT(FfiLogPath, 32, 8);
ASSERT_OFFSET(FfiLogPath, location, 0);
ASSERT_OFFSET(FfiLogPath, last_modified, 16);
ASSERT_OFFSET(FfiLogPath, size, 24);
ASSERT_LAYOUT(FfiCommitFile, 40, 8);
ASSERT_OFFSET(FfiCommitFile, version, 0);
ASSERT_OFFSET(FfiCommitFile, file, 8);
ASSERT_LAYOUT(LogPathArray, 16, 8);
ASSERT_OFFSET(LogPathArray, ptr, 0);
ASSERT_OFFSET(LogPathArray, len, 8);
ASSERT_LAYOUT(FileMeta, 32, 8);
ASSERT_OFFSET(FileMeta, path, 0);
ASSERT_OFFSET(FileMeta, last_modified, 16);
ASSERT_OFFSET(FileMeta, size, 24);

ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveEngineBuilder, OkHandleExclusiveEngineBuilder,
                     ErrHandleExclusiveEngineBuilder, 16);
ASSERT_EXTERN_RESULT(ExternResultbool, Okbool, Errbool, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedExternEngine, OkHandleSharedExternEngine,
                     ErrHandleSharedExternEngine, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveSnapshotBuilder, OkHandleExclusiveSnapshotBuilder,
                     ErrHandleExclusiveSnapshotBuilder, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedSnapshot, OkHandleSharedSnapshot,
                     ErrHandleSharedSnapshot, 16);
ASSERT_EXTERN_RESULT(ExternResulti64, Oki64, Erri64, 16);
ASSERT_EXTERN_RESULT(ExternResultVersion, OkVersion, ErrVersion, 16);
ASSERT_EXTERN_RESULT(ExternResultFfiCommitAt, OkFfiCommitAt, ErrFfiCommitAt, 24);
ASSERT_EXTERN_RESULT(ExternResultusize, Okusize, Errusize, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveCommitRangeBuilder,
                     OkHandleExclusiveCommitRangeBuilder, ErrHandleExclusiveCommitRangeBuilder, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedCommitRange, OkHandleSharedCommitRange,
                     ErrHandleSharedCommitRange, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveFileReadResultIterator,
                     OkHandleExclusiveFileReadResultIterator,
                     ErrHandleExclusiveFileReadResultIterator, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedCommitActionsIterator,
                     OkHandleSharedCommitActionsIterator, ErrHandleSharedCommitActionsIterator, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedCommitFilesIterator, OkHandleSharedCommitFilesIterator,
                     ErrHandleSharedCommitFilesIterator, 16);
ASSERT_EXTERN_RESULT(ExternResultNullableCvoid, OkNullableCvoid, ErrNullableCvoid, 16);
ASSERT_EXTERN_RESULT(ExternResultArrowFFIData, OkArrowFFIData, ErrArrowFFIData, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveEngineData, OkHandleExclusiveEngineData,
                     ErrHandleExclusiveEngineData, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveRustString, OkHandleExclusiveRustString,
                     ErrHandleExclusiveRustString, 16);
ASSERT_EXTERN_RESULT(ExternResultScanMetadataArrowResult, OkScanMetadataArrowResult,
                     ErrScanMetadataArrowResult, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedScan, OkHandleSharedScan, ErrHandleSharedScan, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveScanBuilder, OkHandleExclusiveScanBuilder,
                     ErrHandleExclusiveScanBuilder, 16);
ASSERT_EXTERN_RESULT(ExternResultOptionalValueKernelOwnedBytes, OkOptionalValueKernelOwnedBytes,
                     ErrOptionalValueKernelOwnedBytes, 32);
ASSERT_EXTERN_RESULT(ExternResultHandleSharedScanMetadataIterator,
                     OkHandleSharedScanMetadataIterator, ErrHandleSharedScanMetadataIterator, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveUpdateTableTransaction,
                     OkHandleExclusiveUpdateTableTransaction,
                     ErrHandleExclusiveUpdateTableTransaction, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveUpdateTableTransactionBuilder,
                     OkHandleExclusiveUpdateTableTransactionBuilder,
                     ErrHandleExclusiveUpdateTableTransactionBuilder, 16);
ASSERT_SIGNATURE(new_update_table_txn_builder,
                 ExternResultHandleExclusiveUpdateTableTransactionBuilder (*)(
                     HandleSharedSnapshot, KernelUpdateTableOperation, KernelStringSlice, bool,
                     HandleSharedExternEngine));
ASSERT_SIGNATURE(new_update_table_txn_builder_with_custom_operation,
                 ExternResultHandleExclusiveUpdateTableTransactionBuilder (*)(
                     HandleSharedSnapshot, KernelStringSlice, KernelStringSlice, bool,
                     HandleSharedExternEngine));
_Static_assert(sizeof(KernelUpdateTableOperation) == 4, "KernelUpdateTableOperation width changed");
ASSERT_ENUM_VALUE(KernelUpdateTableOperationWrite, 0);
ASSERT_ENUM_VALUE(KernelUpdateTableOperationStreamingUpdate, 1);
ASSERT_ENUM_VALUE(KernelUpdateTableOperationAlterTable, 2);
ASSERT_ENUM_VALUE(KernelUpdateTableOperationDelete, 3);
ASSERT_ENUM_VALUE(KernelUpdateTableOperationUpdate, 4);
ASSERT_ENUM_VALUE(KernelUpdateTableOperationMerge, 5);
ASSERT_ENUM_VALUE(KernelUpdateTableOperationOptimize, 6);
ASSERT_SIGNATURE(update_table_txn_builder_build,
                 ExternResultHandleExclusiveUpdateTableTransaction (*)(
                     HandleExclusiveUpdateTableTransactionBuilder, HandleSharedExternEngine));
ASSERT_SIGNATURE(update_table_txn_builder_build_with_committer,
                 ExternResultHandleExclusiveUpdateTableTransaction (*)(
                     HandleExclusiveUpdateTableTransactionBuilder, HandleSharedExternEngine,
                     HandleMutableCommitter));
ASSERT_SIGNATURE(new_create_table_txn_builder,
                 ExternResultHandleExclusiveCreateTableTransactionBuilder (*)(
                     KernelStringSlice, const struct EngineSchema*, KernelStringSlice, bool,
                     HandleSharedExternEngine));
ASSERT_SIGNATURE(create_table_txn_builder_with_partition_columns,
                 ExternResultHandleExclusiveCreateTableTransactionBuilder (*)(
                     HandleExclusiveCreateTableTransactionBuilder, const struct KernelStringSlice*,
                     uintptr_t, HandleSharedExternEngine));
ASSERT_SIGNATURE(create_table_txn_builder_with_clustering_columns,
                 ExternResultHandleExclusiveCreateTableTransactionBuilder (*)(
                     HandleExclusiveCreateTableTransactionBuilder, FfiColumnNameArray,
                     HandleSharedExternEngine));
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveCommittedTransaction,
                     OkHandleExclusiveCommittedTransaction, ErrHandleExclusiveCommittedTransaction,
                     16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveCreateTableTransaction,
                     OkHandleExclusiveCreateTableTransaction,
                     ErrHandleExclusiveCreateTableTransaction, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveCreateTableTransactionBuilder,
                     OkHandleExclusiveCreateTableTransactionBuilder,
                     ErrHandleExclusiveCreateTableTransactionBuilder, 16);
ASSERT_EXTERN_RESULT(ExternResultHandleExclusiveDvDescriptor, OkHandleExclusiveDvDescriptor,
                     ErrHandleExclusiveDvDescriptor, 16);
ASSERT_EXTERN_RESULT(ExternResultOptionalValuei64, OkOptionalValuei64, ErrOptionalValuei64, 24);
ASSERT_EXTERN_RESULT(ExternResultOptionalValueusize, OkOptionalValueusize, ErrOptionalValueusize,
                     24);
ASSERT_EXTERN_RESULT(ExternResultHandleMutableCommitter, OkHandleMutableCommitter,
                     ErrHandleMutableCommitter, 16);

ASSERT_LAYOUT(FFI_ArrowArray, 80, 8);
ASSERT_OFFSET(FFI_ArrowArray, length, 0);
ASSERT_OFFSET(FFI_ArrowArray, null_count, 8);
ASSERT_OFFSET(FFI_ArrowArray, offset, 16);
ASSERT_OFFSET(FFI_ArrowArray, n_buffers, 24);
ASSERT_OFFSET(FFI_ArrowArray, n_children, 32);
ASSERT_OFFSET(FFI_ArrowArray, buffers, 40);
ASSERT_OFFSET(FFI_ArrowArray, children, 48);
ASSERT_OFFSET(FFI_ArrowArray, dictionary, 56);
ASSERT_OFFSET(FFI_ArrowArray, release, 64);
ASSERT_OFFSET(FFI_ArrowArray, private_data, 72);
ASSERT_LAYOUT(FFI_ArrowSchema, 72, 8);
ASSERT_OFFSET(FFI_ArrowSchema, format, 0);
ASSERT_OFFSET(FFI_ArrowSchema, name, 8);
ASSERT_OFFSET(FFI_ArrowSchema, metadata, 16);
ASSERT_OFFSET(FFI_ArrowSchema, flags, 24);
ASSERT_OFFSET(FFI_ArrowSchema, n_children, 32);
ASSERT_OFFSET(FFI_ArrowSchema, children, 40);
ASSERT_OFFSET(FFI_ArrowSchema, dictionary, 48);
ASSERT_OFFSET(FFI_ArrowSchema, release, 56);
ASSERT_OFFSET(FFI_ArrowSchema, private_data, 64);
ASSERT_LAYOUT(ArrowFFIData, 152, 8);
ASSERT_OFFSET(ArrowFFIData, array, 0);
ASSERT_OFFSET(ArrowFFIData, schema, 80);

ASSERT_LAYOUT(EngineExecError, 16, 8);
ASSERT_OFFSET(EngineExecError, etype, 0);
ASSERT_OFFSET(EngineExecError, message, 8);
ASSERT_LAYOUT(CEngineDataIterator, 24, 8);
ASSERT_OFFSET(CEngineDataIterator, state, 0);
ASSERT_OFFSET(CEngineDataIterator, next, 8);
ASSERT_OFFSET(CEngineDataIterator, free, 16);
ASSERT_LAYOUT(CFileMetaIterator, 24, 8);
ASSERT_OFFSET(CFileMetaIterator, state, 0);
ASSERT_OFFSET(CFileMetaIterator, next, 8);
ASSERT_OFFSET(CFileMetaIterator, free, 16);
ASSERT_LAYOUT(CBytesIterator, 24, 8);
ASSERT_OFFSET(CBytesIterator, state, 0);
ASSERT_OFFSET(CBytesIterator, next, 8);
ASSERT_OFFSET(CBytesIterator, free, 16);
ASSERT_LAYOUT(CParquetFooter, 8, 8);
ASSERT_OFFSET(CParquetFooter, schema_proto, 0);
ASSERT_LAYOUT(CPlanResult, 32, 8);
ASSERT_TAG_FIELD(CPlanResult);
ASSERT_OFFSET(CPlanResult, data, 8);
ASSERT_OFFSET(CPlanResult, file_meta, 8);
ASSERT_OFFSET(CPlanResult, bytes, 8);
ASSERT_OFFSET(CPlanResult, parquet_footer, 8);
ASSERT_LAYOUT(EngineExecResultCPlanResult, 40, 8);
ASSERT_TAG_FIELD(EngineExecResultCPlanResult);
ASSERT_OFFSET(EngineExecResultCPlanResult, success, 8);
ASSERT_OFFSET(EngineExecResultCPlanResult, failure, 8);
// The JNR binding passes capabilities as a 32-bit int discriminant.
ASSERT_SIGNATURE(get_plan_executor, HandleSharedPlanExecutor (*)(NullableCvoid, CExecuteOpFn,
                                                                 FfiPlanExecutorCapabilities));
_Static_assert(sizeof(FfiPlanExecutorCapabilities) == 4,
               "FfiPlanExecutorCapabilities size changed");
ASSERT_ENUM_VALUE(FfiPlanExecutorCapabilitiesFull, 0);
ASSERT_ENUM_VALUE(FfiPlanExecutorCapabilitiesIoOnly, 1);
ASSERT_LAYOUT(EngineExecResultHandleExclusiveEngineData, 24, 8);
ASSERT_TAG_FIELD(EngineExecResultHandleExclusiveEngineData);
ASSERT_OFFSET(EngineExecResultHandleExclusiveEngineData, success, 8);
ASSERT_OFFSET(EngineExecResultHandleExclusiveEngineData, failure, 8);
ASSERT_OPTIONAL_VALUE(OptionalValueEngineExecResultHandleExclusiveEngineData,
                      SomeEngineExecResultHandleExclusiveEngineData,
                      NoneEngineExecResultHandleExclusiveEngineData, 32);
ASSERT_LAYOUT(EngineExecResultFFI_ArrowArray, 88, 8);
ASSERT_TAG_FIELD(EngineExecResultFFI_ArrowArray);
ASSERT_OFFSET(EngineExecResultFFI_ArrowArray, success, 8);
ASSERT_OFFSET(EngineExecResultFFI_ArrowArray, failure, 8);
ASSERT_OPTIONAL_VALUE(OptionalValueEngineExecResultFFI_ArrowArray,
                      SomeEngineExecResultFFI_ArrowArray, NoneEngineExecResultFFI_ArrowArray, 96);
ASSERT_OPTIONAL_VALUE(OptionalValueHandleSharedExternEngine, SomeHandleSharedExternEngine,
                      NoneHandleSharedExternEngine, 16);

ASSERT_LAYOUT(EngineIterator, 16, 8);
ASSERT_OFFSET(EngineIterator, data, 0);
ASSERT_OFFSET(EngineIterator, get_next, 8);

ASSERT_LAYOUT(COpaqueEvalCallbacks, 32, 8);
ASSERT_OFFSET(COpaqueEvalCallbacks, engine_state, 0);
ASSERT_OFFSET(COpaqueEvalCallbacks, eval_pred_rows, 8);
ASSERT_OFFSET(COpaqueEvalCallbacks, eval_pred_stats, 16);
ASSERT_OFFSET(COpaqueEvalCallbacks, free_state, 24);

ASSERT_LAYOUT(EngineSchema, 16, 8);
ASSERT_OFFSET(EngineSchema, schema, 0);
ASSERT_OFFSET(EngineSchema, visitor, 8);
ASSERT_LAYOUT(EnginePredicate, 16, 8);
ASSERT_OFFSET(EnginePredicate, predicate, 0);
ASSERT_OFFSET(EnginePredicate, visitor, 8);
ASSERT_LAYOUT(EngineSchemaVisitor, 200, 8);
ASSERT_OFFSET(EngineSchemaVisitor, data, 0);
ASSERT_OFFSET(EngineSchemaVisitor, make_field_list, 8);
ASSERT_OFFSET(EngineSchemaVisitor, visit_struct, 16);
ASSERT_OFFSET(EngineSchemaVisitor, visit_array, 24);
ASSERT_OFFSET(EngineSchemaVisitor, visit_map, 32);
ASSERT_OFFSET(EngineSchemaVisitor, visit_decimal, 40);
ASSERT_OFFSET(EngineSchemaVisitor, visit_string, 48);
ASSERT_OFFSET(EngineSchemaVisitor, visit_long, 56);
ASSERT_OFFSET(EngineSchemaVisitor, visit_integer, 64);
ASSERT_OFFSET(EngineSchemaVisitor, visit_short, 72);
ASSERT_OFFSET(EngineSchemaVisitor, visit_byte, 80);
ASSERT_OFFSET(EngineSchemaVisitor, visit_float, 88);
ASSERT_OFFSET(EngineSchemaVisitor, visit_double, 96);
ASSERT_OFFSET(EngineSchemaVisitor, visit_boolean, 104);
ASSERT_OFFSET(EngineSchemaVisitor, visit_binary, 112);
ASSERT_OFFSET(EngineSchemaVisitor, visit_date, 120);
ASSERT_OFFSET(EngineSchemaVisitor, visit_timestamp, 128);
ASSERT_OFFSET(EngineSchemaVisitor, visit_timestamp_ntz, 136);
ASSERT_OFFSET(EngineSchemaVisitor, visit_interval_year_month, 144);
ASSERT_OFFSET(EngineSchemaVisitor, visit_interval_day_time, 152);
ASSERT_OFFSET(EngineSchemaVisitor, visit_void, 160);
ASSERT_OFFSET(EngineSchemaVisitor, visit_variant, 168);
ASSERT_OFFSET(EngineSchemaVisitor, visit_geometry, 176);
ASSERT_OFFSET(EngineSchemaVisitor, visit_geography, 184);
ASSERT_OFFSET(EngineSchemaVisitor, visit_user_defined, 192);

ASSERT_LAYOUT(CRestEndpointConfig, 208, 8);
ASSERT_OFFSET(CRestEndpointConfig, files_prefix, 0);
ASSERT_OFFSET(CRestEndpointConfig, directories_prefix, 16);
ASSERT_OFFSET(CRestEndpointConfig, page_token_param, 32);
ASSERT_OFFSET(CRestEndpointConfig, start_from_param, 48);
ASSERT_OFFSET(CRestEndpointConfig, recursive_param, 64);
ASSERT_OFFSET(CRestEndpointConfig, overwrite_param, 80);
ASSERT_OFFSET(CRestEndpointConfig, contents_field, 96);
ASSERT_OFFSET(CRestEndpointConfig, next_page_token_field, 112);
ASSERT_OFFSET(CRestEndpointConfig, entry_path_field, 128);
ASSERT_OFFSET(CRestEndpointConfig, entry_size_field, 144);
ASSERT_OFFSET(CRestEndpointConfig, entry_is_directory_field, 160);
ASSERT_OFFSET(CRestEndpointConfig, entry_last_modified_field, 176);
ASSERT_OFFSET(CRestEndpointConfig, entry_strip_prefix, 192);

ASSERT_LAYOUT(CommitRequest, 136, 8);
ASSERT_OFFSET(CommitRequest, table_id, 0);
ASSERT_OFFSET(CommitRequest, commit_info, 16);
ASSERT_OFFSET(CommitRequest, latest_backfilled_version, 72);
ASSERT_OFFSET(CommitRequest, metadata, 88);
ASSERT_OFFSET(CommitRequest, protocol, 112);

ASSERT_LAYOUT(Commit, 48, 8);
ASSERT_OFFSET(Commit, version, 0);
ASSERT_OFFSET(Commit, timestamp, 8);
ASSERT_OFFSET(Commit, file_name, 16);
ASSERT_OFFSET(Commit, file_size, 32);
ASSERT_OFFSET(Commit, file_modification_timestamp, 40);
ASSERT_OPTIONAL_VALUE(OptionalValueCommit, SomeCommit, NoneCommit, 56);
ASSERT_OPTIONAL_VALUE(OptionalValueHandleExclusiveRustString, SomeHandleExclusiveRustString,
                      NoneHandleExclusiveRustString, 16);

ASSERT_ENUM_VALUE(CPlanResultUnit, 0);
ASSERT_ENUM_VALUE(CPlanResultData, 1);
ASSERT_ENUM_VALUE(CPlanResultFileMeta, 2);
ASSERT_ENUM_VALUE(CPlanResultBytes, 3);
ASSERT_ENUM_VALUE(CPlanResultParquetFooter, 4);
ASSERT_ENUM_VALUE(SuccessCPlanResult, 0);
ASSERT_ENUM_VALUE(FailureCPlanResult, 1);
ASSERT_ENUM_VALUE(UninitCPlanResult, 2);
ASSERT_ENUM_VALUE(SuccessHandleExclusiveEngineData, 0);
ASSERT_ENUM_VALUE(FailureHandleExclusiveEngineData, 1);
ASSERT_ENUM_VALUE(UninitHandleExclusiveEngineData, 2);
ASSERT_ENUM_VALUE(SuccessFFI_ArrowArray, 0);
ASSERT_ENUM_VALUE(FailureFFI_ArrowArray, 1);
ASSERT_ENUM_VALUE(UninitFFI_ArrowArray, 2);

_Static_assert(sizeof(FfiHistoryCommitType) == 4, "FfiHistoryCommitType width changed");
ASSERT_ENUM_VALUE(Published, 0);
ASSERT_ENUM_VALUE(Recreatable, 1);
_Static_assert(sizeof(FfiStatsOptions_Tag) == 4, "FfiStatsOptions tag width changed");
ASSERT_LAYOUT(FfiStatsOptions, 24, 8);
ASSERT_TAG_FIELD(FfiStatsOptions);
ASSERT_OFFSET(FfiStatsOptions, struct_columns, 8);
ASSERT_OFFSET(FfiStatsOptions, all_struct_with_extra_indexed, 8);
ASSERT_SIGNATURE(scan_builder_with_stats,
                 ExternResultHandleExclusiveScanBuilder (*)(HandleExclusiveScanBuilder,
                                                            HandleSharedExternEngine,
                                                            const FfiStatsOptions*));
ASSERT_ENUM_VALUE(FfiStatsOptionsJsonOnly, 0);
ASSERT_ENUM_VALUE(FfiStatsOptionsAllStruct, 1);
ASSERT_ENUM_VALUE(FfiStatsOptionsAll, 2);
ASSERT_ENUM_VALUE(FfiStatsOptionsNone, 3);
ASSERT_ENUM_VALUE(FfiStatsOptionsStructColumns, 4);
ASSERT_ENUM_VALUE(FfiStatsOptionsAllStructWithExtraIndexed, 5);
_Static_assert(sizeof(FfiPartitionValuesOptions) == 4, "FfiPartitionValuesOptions width changed");
ASSERT_ENUM_VALUE(FfiPartitionValuesOptionsStringMapOnly, 0);
ASSERT_ENUM_VALUE(FfiPartitionValuesOptionsWithStruct, 1);

void kernel_abi_checks_link_anchor(void) {}

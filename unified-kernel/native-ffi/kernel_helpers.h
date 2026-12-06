#ifndef DELTA_KERNEL_HELPERS_H
#define DELTA_KERNEL_HELPERS_H

#include <stdbool.h>
#include <stdint.h>

#include "delta_kernel_ffi.h"

/* Borrowed UTF-8 slices remain valid only until the callback returns. */
typedef void (*FlattenedLogEventFn)(int32_t level, const char* message, uintptr_t message_len,
                                    const char* target, uintptr_t target_len, uint32_t line,
                                    const char* file, uintptr_t file_len);

/* Install one process-wide sink at max_level; Java retains the callback for its lifetime. */
bool kernel_enable_event_tracing(FlattenedLogEventFn callback, int32_t max_level);

/* Frame names are borrowed until the callback returns; close events carry no name. */
typedef void (*FlattenedFrameEventFn)(int32_t event_type, uint64_t span_id, const char* name_ptr,
                                      uintptr_t name_len);
bool kernel_enable_frame_reporting(FlattenedFrameEventFn callback);

/* Borrow the ID; consume the builder on success and error. */
void kernel_snapshot_builder_with_correlation_id(HandleExclusiveSnapshotBuilder builder,
                                                 const char* id_ptr, uintptr_t id_len,
                                                 ExternResultHandleExclusiveSnapshotBuilder* out);

/* Borrow the ID and engine; consume the builder on success and error. */
void kernel_scan_builder_with_correlation_id(HandleExclusiveScanBuilder builder,
                                             HandleSharedExternEngine engine, const char* id_ptr,
                                             uintptr_t id_len,
                                             ExternResultHandleExclusiveScanBuilder* out);

/* Borrows all inputs for a watermark read with caller attribution. */
void kernel_snapshot_row_tracking_high_water_mark_with_correlation_id(
    HandleSharedSnapshot snapshot, HandleSharedExternEngine engine, const char* correlation_id,
    uintptr_t correlation_id_len, ExternResulti64* out, int32_t* has_value);

typedef bool (*MetadataPushVisitorFn)(void*, CMetadataMap*);

/* Borrow all inputs; invalid kinds are reported through the supplied error allocator. */
void kernel_visit_metadata_value(CMetadataMap* state, const char* key_ptr, uintptr_t key_len,
                                 int32_t kind, const char* value_ptr, uintptr_t value_len,
                                 const ErrorAllocators* alloc_err, ExternResultbool* out);
void kernel_visit_field_primitive(struct KernelSchemaVisitorState* state, int32_t kind,
                                  const char* name_ptr, uintptr_t name_len, bool nullable,
                                  MetadataPushVisitorFn metadata_visitor, void* metadata_context,
                                  const ErrorAllocators* alloc_err, ExternResultusize* out);

/* Flatten by-value metric payloads. operation_id points to 16 UUID bytes; correlation_id is a
 * non-NUL-terminated UTF-8 slice of correlation_id_len bytes, unread when the length is 0.
 * Both are borrowed until callback return. */
typedef void (*LogSegmentLoadSuccessFn)(int32_t table_type, int32_t load_type, uint64_t duration_ns,
                                        uint64_t num_commit_files, uint64_t num_checkpoint_files,
                                        uint64_t num_compaction_files, int32_t has_crc,
                                        uint64_t crc_versions_behind, const MetricId* operation_id,
                                        const char* correlation_id, uintptr_t correlation_id_len);
typedef void (*LogSegmentLoadFailureFn)(int32_t table_type, int32_t load_type, uint64_t duration_ns,
                                        const MetricId* operation_id, const char* correlation_id,
                                        uintptr_t correlation_id_len);
typedef void (*ProtocolMetadataLoadSuccessFn)(int32_t table_type, int32_t load_type, int32_t source,
                                              uint64_t duration_ns, const MetricId* operation_id,
                                              const char* correlation_id,
                                              uintptr_t correlation_id_len);
typedef void (*ProtocolMetadataLoadFailureFn)(int32_t table_type, int32_t load_type,
                                              uint64_t duration_ns, const MetricId* operation_id,
                                              const char* correlation_id,
                                              uintptr_t correlation_id_len);
typedef void (*SnapshotBuildSuccessFn)(int32_t table_type, int32_t load_type, uint64_t duration_ns,
                                       uint64_t version, const MetricId* operation_id,
                                       const char* correlation_id, uintptr_t correlation_id_len);
typedef void (*SnapshotBuildFailureFn)(int32_t table_type, int32_t load_type, uint64_t duration_ns,
                                       const MetricId* operation_id, const char* correlation_id,
                                       uintptr_t correlation_id_len);
typedef void (*TransactionCommitSuccessFn)(int32_t table_type, uint64_t num_add_files,
                                           uint64_t num_remove_files, uint64_t num_dv_updates,
                                           uint64_t add_files_bytes, uint64_t remove_files_bytes,
                                           uint64_t prepare_duration_ns,
                                           uint64_t committer_duration_ns,
                                           uint64_t total_duration_ns);
typedef void (*TransactionCommitFailureFn)(int32_t table_type, int32_t reason);
typedef void (*DomainMetadataLoadSuccessFn)(int32_t from_cache, uint64_t num_domains_returned,
                                            uint64_t duration_ns, const MetricId* operation_id,
                                            const char* correlation_id,
                                            uintptr_t correlation_id_len);
typedef void (*DomainMetadataLoadFailureFn)(const MetricId* operation_id,
                                            const char* correlation_id,
                                            uintptr_t correlation_id_len);
typedef void (*SetTransactionLoadSuccessFn)(int32_t from_cache, int32_t found,
                                            uint64_t duration_ns);
typedef void (*SetTransactionLoadFailureFn)(void);
typedef void (*CrcReadSuccessFn)(uint64_t bytes_read, uint64_t duration_ns,
                                 const MetricId* operation_id, const char* correlation_id,
                                 uintptr_t correlation_id_len);
typedef void (*CrcReadFailureFn)(const MetricId* operation_id, const char* correlation_id,
                                 uintptr_t correlation_id_len);
typedef void (*JsonReadCompletedFn)(uint64_t num_files, uint64_t bytes_read);
typedef void (*ParquetReadCompletedFn)(uint64_t num_files, uint64_t bytes_read);
typedef void (*ScanMetadataCompletedFn)(
    int32_t table_type, int32_t scan_type, uint64_t duration_ns, uint64_t num_add_files_seen,
    uint64_t num_add_files_seen_from_delta_files, uint64_t num_selected_add_files,
    uint64_t selected_add_files_bytes, uint64_t num_remove_files_seen_from_delta_files,
    uint64_t num_non_file_actions, uint64_t num_predicate_filtered, uint64_t peak_hash_set_size,
    uint64_t dedup_visitor_time_ns, uint64_t action_transform_time_ns,
    uint64_t predicate_eval_time_ns, const MetricId* operation_id, const char* correlation_id,
    uintptr_t correlation_id_len);
typedef void (*StorageListCompletedFn)(uint64_t duration_ns, uint64_t num_files);
typedef void (*StorageReadCompletedFn)(uint64_t duration_ns, uint64_t num_files,
                                       uint64_t bytes_read);
typedef void (*StorageCopyCompletedFn)(uint64_t duration_ns);

typedef void (*CheckpointWriteSuccessFn)(int32_t outcome, int32_t mode, uint64_t bytes_written,
                                         uint64_t num_add_files, uint64_t num_remove_files,
                                         uint64_t num_actions, uint64_t num_sidecars,
                                         uint64_t duration_ns);
typedef void (*CheckpointWriteFailureFn)(int32_t mode, uint64_t duration_ns);
typedef void (*ChecksumWriteSuccessFn)(int32_t outcome, int32_t resolution_mode,
                                       uint64_t bytes_written, uint64_t duration_ns);
typedef void (*ChecksumWriteFailureFn)(int32_t resolution_mode, uint64_t duration_ns);
typedef void (*LastCheckpointReadCompletedFn)(int32_t outcome, uint64_t duration_ns,
                                              const MetricId* operation_id,
                                              const char* correlation_id,
                                              uintptr_t correlation_id_len);

typedef void (*ScanPlanGenerationCompletedFn)(int32_t outcome, uint64_t duration_ns,
                                              uint64_t num_plan_nodes, uint64_t total_json_bytes,
                                              uint64_t total_parquet_bytes,
                                              const MetricId* operation_id,
                                              const char* correlation_id,
                                              uintptr_t correlation_id_len);

bool kernel_enable_metrics_reporting(
    LogSegmentLoadSuccessFn log_segment_load_success,
    LogSegmentLoadFailureFn log_segment_load_failure,
    ProtocolMetadataLoadSuccessFn protocol_metadata_load_success,
    ProtocolMetadataLoadFailureFn protocol_metadata_load_failure,
    SnapshotBuildSuccessFn snapshot_build_success, SnapshotBuildFailureFn snapshot_build_failure,
    TransactionCommitSuccessFn transaction_commit_success,
    TransactionCommitFailureFn transaction_commit_failure,
    DomainMetadataLoadSuccessFn domain_metadata_load_success,
    DomainMetadataLoadFailureFn domain_metadata_load_failure,
    SetTransactionLoadSuccessFn set_transaction_load_success,
    SetTransactionLoadFailureFn set_transaction_load_failure, CrcReadSuccessFn crc_read_success,
    CrcReadFailureFn crc_read_failure, JsonReadCompletedFn json_read_completed,
    ParquetReadCompletedFn parquet_read_completed, ScanMetadataCompletedFn scan_metadata_completed,
    StorageListCompletedFn storage_list_completed, StorageReadCompletedFn storage_read_completed,
    StorageCopyCompletedFn storage_copy_completed,
    CheckpointWriteSuccessFn checkpoint_write_success,
    CheckpointWriteFailureFn checkpoint_write_failure,
    ChecksumWriteSuccessFn checksum_write_success, ChecksumWriteFailureFn checksum_write_failure,
    LastCheckpointReadCompletedFn last_checkpoint_read_completed,
    ScanPlanGenerationCompletedFn scan_plan_generation_completed);

/* Borrows both handles; value is initialized only when out reports success. */
void kernel_snapshot_checkpoint_type(HandleSharedSnapshot snapshot, HandleSharedExternEngine engine,
                                     OptionalValueFfiSelectedCheckpointType* value,
                                     ExternResultbool* out);

#endif

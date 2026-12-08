// Keep this test's assertions active in release builds.
#undef NDEBUG
#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "delta_kernel_ffi.h"
#include "kernel_helpers.h"

void kernel_abi_checks_link_anchor(void);

static TracingEventFn rust_callback;
static bool tracing_registration_succeeds;
static Level tracing_expected_max_level;
static int traces_received;
static FrameEventFn frame_callback;
static bool frame_registration_succeeds;
static int frames_received;

struct ExpectedKernelError {
  FFIKernelError code;
  const char* message;
  int calls;
};

static void* capture_kernel_error(void* context, const KernelErrorInfo* info) {
  struct ExpectedKernelError* expected = context;
  assert(info->code == expected->code);
  assert(info->message.len == strlen(expected->message));
  assert(memcmp(info->message.ptr, expected->message, info->message.len) == 0);
  expected->calls++;
  return context;
}

static void test_shim_created_errors(void) {
  struct ExpectedKernelError expected = {UnknownError, "kernel_visit_field_primitive: unknown kind",
                                         0};
  ErrorAllocators allocators = {.context = &expected,
                                .allocate_kernel_error = capture_kernel_error};
  ExternResultusize field;
  kernel_visit_field_primitive(NULL, -1, NULL, 0, true, NULL, NULL, &allocators, &field);
  assert(field.tag == Errusize && field.err == &expected && expected.calls == 1);

  expected.code = SchemaError;
  expected.message = "Invalid metadata value kind";
  ExternResultbool metadata;
  kernel_visit_metadata_value(NULL, NULL, 0, -1, NULL, 0, &allocators, &metadata);
  assert(metadata.tag == Errbool && metadata.err == &expected && expected.calls == 2);
}

bool enable_frame_reporting(FrameEventFn callback) {
  frame_callback = callback;
  return frame_registration_succeeds;
}

static void receive_frame(int32_t event_type, uint64_t span_id, const char* name,
                          uintptr_t name_len) {
  assert(span_id == 7);
  if (event_type == 0) {
    assert(name_len == 5 && memcmp(name, "frame", 5) == 0);
  } else {
    assert(event_type == 1 && name == NULL && name_len == 0);
  }
  frames_received++;
}

/* Only the kernel registration boundary is stubbed; the production C adapter is linked. */
bool enable_event_tracing(TracingEventFn callback, Level max_level) {
  assert(max_level == tracing_expected_max_level);
  rust_callback = callback;
  return tracing_registration_succeeds;
}

static void receive(int32_t level, const char* message, uintptr_t message_len, const char* target,
                    uintptr_t target_len, uint32_t line, const char* file, uintptr_t file_len) {
  assert(level >= ERROR && level <= TRACE);
  assert(message_len == 7 && memcmp(message, "warning", 7) == 0);
  assert(target_len == 6 && memcmp(target, "kernel", 6) == 0);
  assert(line == 42);
  assert(file_len == 0);
  (void)file;
  traces_received++;
}

static MetricsEventFn metric_callback;
static int metric_events_received;
static int32_t expected_outcome;
static uint64_t expected_failure_duration;

bool enable_metrics_reporting(MetricsEventFn callback) {
  metric_callback = callback;
  return true;
}

static const MetricId expected_metric_id = {{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}};

static void check_metric_context(const MetricId* operation_id, const char* correlation_id,
                                 uintptr_t correlation_id_len) {
  assert(operation_id != NULL);
  assert(memcmp(operation_id, &expected_metric_id, sizeof(expected_metric_id)) == 0);
  assert(correlation_id_len == 7 && memcmp(correlation_id, "request", 7) == 0);
  metric_events_received++;
}

static void receive_log_segment_load_failure(int32_t table_type, int32_t load_type,
                                             uint64_t duration_ns, const MetricId* operation_id,
                                             const char* correlation_id,
                                             uintptr_t correlation_id_len) {
  assert(table_type == TableTypePathBased && load_type == LogSegmentLoadTypeUnknown);
  assert(duration_ns == expected_failure_duration);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_protocol_metadata_load_failure(int32_t table_type, int32_t load_type,
                                                   uint64_t duration_ns,
                                                   const MetricId* operation_id,
                                                   const char* correlation_id,
                                                   uintptr_t correlation_id_len) {
  assert(table_type == TableTypeCatalogManaged && load_type == LogSegmentLoadTypeUnknown);
  assert(duration_ns == expected_failure_duration);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_snapshot_build_failure(int32_t table_type, int32_t load_type,
                                           uint64_t duration_ns, const MetricId* operation_id,
                                           const char* correlation_id,
                                           uintptr_t correlation_id_len) {
  assert(table_type == TableTypeCatalogManaged && load_type == SnapshotLoadTypeUnknown);
  assert(duration_ns == expected_failure_duration);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_log_segment_load_success(
    int32_t table_type, int32_t load_type, uint64_t duration_ns, uint64_t num_commit_files,
    uint64_t num_checkpoint_files, uint64_t num_compaction_files, int32_t has_crc,
    uint64_t crc_versions_behind, const MetricId* operation_id, const char* correlation_id,
    uintptr_t correlation_id_len) {
  assert(table_type == 0 && load_type == 0 && duration_ns == 1);
  assert(num_commit_files == 2 && num_checkpoint_files == 3 && num_compaction_files == 4);
  assert(has_crc == 1 && crc_versions_behind == 5);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void unexpected_log_segment_load_failure(int32_t table_type, int32_t load_type) {
  (void)table_type;
  (void)load_type;
  assert(!"unexpected metric callback");
}

static void receive_protocol_metadata_load_success(int32_t table_type, int32_t load_type,
                                                   int32_t source, uint64_t duration_ns,
                                                   const MetricId* operation_id,
                                                   const char* correlation_id,
                                                   uintptr_t correlation_id_len) {
  assert(table_type == 0 && load_type == 0 && source == 3 && duration_ns == 1);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_snapshot_build_success(int32_t table_type, int32_t load_type,
                                           uint64_t duration_ns, uint64_t version,
                                           const MetricId* operation_id, const char* correlation_id,
                                           uintptr_t correlation_id_len) {
  assert(table_type == 0 && load_type == 0 && duration_ns == 1 && version == 42);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void unexpected_snapshot_build_success(int32_t table_type, int32_t load_type,
                                              uint64_t duration_ns) {
  (void)table_type;
  (void)load_type;
  (void)duration_ns;
  assert(!"unexpected metric callback");
}

static void unexpected_transaction_commit_success(
    int32_t table_type, uint64_t num_add_files, uint64_t num_remove_files, uint64_t num_dv_updates,
    uint64_t add_files_bytes, uint64_t remove_files_bytes, uint64_t prepare_duration_ns,
    uint64_t committer_duration_ns, uint64_t total_duration_ns) {
  (void)table_type;
  (void)num_add_files;
  (void)num_remove_files;
  (void)num_dv_updates;
  (void)add_files_bytes;
  (void)remove_files_bytes;
  (void)prepare_duration_ns;
  (void)committer_duration_ns;
  (void)total_duration_ns;
  assert(!"unexpected metric callback");
}

static void unexpected_domain_metadata_load_failure(void) { assert(!"unexpected metric callback"); }

static void unexpected_crc_read_success(uint64_t bytes_read, uint64_t duration_ns) {
  (void)bytes_read;
  (void)duration_ns;
  assert(!"unexpected metric callback");
}

static void receive_scan_metadata_completed(
    int32_t table_type, int32_t scan_type, uint64_t duration_ns, uint64_t num_add_files_seen,
    uint64_t num_add_files_seen_from_delta_files, uint64_t num_selected_add_files,
    uint64_t selected_add_files_bytes, uint64_t num_remove_files_seen_from_delta_files,
    uint64_t num_non_file_actions, uint64_t num_predicate_filtered, uint64_t peak_hash_set_size,
    uint64_t dedup_visitor_time_ns, uint64_t action_transform_time_ns,
    uint64_t predicate_eval_time_ns, const MetricId* operation_id, const char* correlation_id,
    uintptr_t correlation_id_len) {
  assert(table_type == 0 && scan_type == 0 && duration_ns == 1);
  assert(num_add_files_seen == 2 && num_add_files_seen_from_delta_files == 3);
  assert(num_selected_add_files == 4 && selected_add_files_bytes == 5);
  assert(num_remove_files_seen_from_delta_files == 6 && num_non_file_actions == 7);
  assert(num_predicate_filtered == 8 && peak_hash_set_size == 9);
  assert(dedup_visitor_time_ns == 10 && action_transform_time_ns == 13);
  assert(predicate_eval_time_ns == 11);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void unexpected_storage_read_completed(uint64_t duration_ns, uint64_t num_files,
                                              uint64_t bytes_read) {
  (void)duration_ns;
  (void)num_files;
  (void)bytes_read;
  assert(!"unexpected metric callback");
}

static void unexpected_storage_copy_completed(uint64_t duration_ns) {
  (void)duration_ns;
  assert(!"unexpected metric callback");
}

static void receive_checkpoint_write(int32_t outcome, int32_t mode, uint64_t bytes, uint64_t adds,
                                     uint64_t removes, uint64_t actions, uint64_t sidecars,
                                     uint64_t duration) {
  assert(outcome == expected_outcome && mode == CheckpointWriteModeV2WithSidecars &&
         duration == UINT64_MAX);
  assert(bytes == (outcome == CheckpointWriteOutcomeWritten ? UINT64_MAX : 0));
  assert(adds == (outcome == CheckpointWriteOutcomeWritten ? 2 : 0));
  assert(removes == (outcome == CheckpointWriteOutcomeWritten ? 3 : 0));
  assert(actions == (outcome == CheckpointWriteOutcomeWritten ? 4 : 0));
  assert(sidecars == (outcome == CheckpointWriteOutcomeWritten ? 5 : 0));
  metric_events_received++;
}

static void receive_checkpoint_failure(int32_t mode, uint64_t duration) {
  assert(mode == CheckpointWriteModeV1 && duration == UINT64_MAX);
  metric_events_received++;
}

static void receive_checksum_write(int32_t outcome, int32_t mode, uint64_t bytes,
                                   uint64_t duration) {
  assert(outcome == expected_outcome && mode == ChecksumWriteResolutionModeFull &&
         duration == UINT64_MAX);
  assert(bytes == (outcome == ChecksumWriteOutcomeWritten ? UINT64_MAX : 0));
  metric_events_received++;
}

static void receive_checksum_failure(int32_t mode, uint64_t duration) {
  assert(mode == ChecksumWriteResolutionModeNotAttempted && duration == UINT64_MAX);
  metric_events_received++;
}

static void receive_last_checkpoint_read(int32_t outcome, uint64_t duration,
                                         const MetricId* operation_id, const char* correlation_id,
                                         uintptr_t correlation_id_len) {
  assert(outcome == expected_outcome && duration == UINT64_MAX);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_contextual_failure(const MetricId* operation_id, const char* correlation_id,
                                       uintptr_t correlation_id_len) {
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_contextual_crc(uint64_t bytes_read, uint64_t duration_ns,
                                   const MetricId* operation_id, const char* correlation_id,
                                   uintptr_t correlation_id_len) {
  assert(bytes_read == 11 && duration_ns == 13);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_contextual_domain(int32_t from_cache, uint64_t num_domains,
                                      uint64_t duration_ns, const MetricId* operation_id,
                                      const char* correlation_id, uintptr_t correlation_id_len) {
  assert(from_cache == 1 && num_domains == 17 && duration_ns == 19);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void receive_scan_plan_generation(int32_t outcome, uint64_t duration_ns,
                                         uint64_t num_plan_nodes, uint64_t total_json_bytes,
                                         uint64_t total_parquet_bytes, const MetricId* operation_id,
                                         const char* correlation_id, uintptr_t correlation_id_len) {
  assert(outcome == expected_outcome && duration_ns == UINT64_MAX);
  assert(num_plan_nodes == 3 && total_json_bytes == 5 && total_parquet_bytes == 7);
  check_metric_context(operation_id, correlation_id, correlation_id_len);
}

static void test_metric_payloads(void) {
  assert(kernel_enable_metrics_reporting(
      receive_log_segment_load_success, receive_log_segment_load_failure,
      receive_protocol_metadata_load_success, receive_protocol_metadata_load_failure,
      receive_snapshot_build_success, receive_snapshot_build_failure,
      unexpected_transaction_commit_success, unexpected_log_segment_load_failure,
      receive_contextual_domain, receive_contextual_failure, unexpected_snapshot_build_success,
      unexpected_domain_metadata_load_failure, receive_contextual_crc, receive_contextual_failure,
      unexpected_crc_read_success, unexpected_crc_read_success, receive_scan_metadata_completed,
      unexpected_crc_read_success, unexpected_storage_read_completed,
      unexpected_storage_copy_completed, receive_checkpoint_write, receive_checkpoint_failure,
      receive_checksum_write, receive_checksum_failure, receive_last_checkpoint_read,
      receive_scan_plan_generation));
  MetricEvent reads[] = {
      {.tag = MetricEventLogSegmentLoadSuccess,
       .log_segment_load_success = {.operation_id = expected_metric_id,
                                    .correlation_id = {"request", 7},
                                    .table_type = 0,
                                    .load_type = 0,
                                    .duration_ns = 1,
                                    .num_commit_files = 2,
                                    .num_checkpoint_files = 3,
                                    .num_compaction_files = 4,
                                    .has_crc = true,
                                    .crc_versions_behind = 5}},
      {.tag = MetricEventLogSegmentLoadFailure,
       .log_segment_load_failure = {.operation_id = expected_metric_id,
                                    .correlation_id = {"request", 7},
                                    .table_type = TableTypePathBased,
                                    .load_type = LogSegmentLoadTypeUnknown}},
      {.tag = MetricEventProtocolMetadataLoadSuccess,
       .protocol_metadata_load_success = {.operation_id = expected_metric_id,
                                          .correlation_id = {"request", 7},
                                          .table_type = 0,
                                          .load_type = 0,
                                          .source = 3,
                                          .duration_ns = 1}},
      {.tag = MetricEventProtocolMetadataLoadFailure,
       .protocol_metadata_load_failure = {.operation_id = expected_metric_id,
                                          .correlation_id = {"request", 7},
                                          .table_type = TableTypeCatalogManaged,
                                          .load_type = LogSegmentLoadTypeUnknown}},
      {.tag = MetricEventSnapshotBuildSuccess,
       .snapshot_build_success = {.operation_id = expected_metric_id,
                                  .correlation_id = {"request", 7},
                                  .version = 42,
                                  .table_type = 0,
                                  .load_type = 0,
                                  .duration_ns = 1}},
      {.tag = MetricEventSnapshotBuildFailure,
       .snapshot_build_failure = {.operation_id = expected_metric_id,
                                  .correlation_id = {"request", 7},
                                  .table_type = TableTypeCatalogManaged,
                                  .load_type = SnapshotLoadTypeUnknown}},
      {.tag = MetricEventDomainMetadataLoadSuccess,
       .domain_metadata_load_success = {.operation_id = expected_metric_id,
                                        .correlation_id = {"request", 7},
                                        .from_cache = true,
                                        .num_domains_returned = 17,
                                        .duration_ns = 19}},
      {.tag = MetricEventDomainMetadataLoadFailure,
       .domain_metadata_load_failure = {.operation_id = expected_metric_id,
                                        .correlation_id = {"request", 7}}},
      {.tag = MetricEventCrcReadSuccess,
       .crc_read_success = {.operation_id = expected_metric_id,
                            .correlation_id = {"request", 7},
                            .bytes_read = 11,
                            .duration_ns = 13}},
      {.tag = MetricEventCrcReadFailure,
       .crc_read_failure = {.operation_id = expected_metric_id, .correlation_id = {"request", 7}}},
      {.tag = MetricEventScanMetadataCompleted,
       .scan_metadata_completed = {.operation_id = expected_metric_id,
                                   .correlation_id = {"request", 7},
                                   .table_type = 0,
                                   .scan_type = 0,
                                   .duration_ns = 1,
                                   .num_add_files_seen = 2,
                                   .num_add_files_seen_from_delta_files = 3,
                                   .num_selected_add_files = 4,
                                   .selected_add_files_bytes = 5,
                                   .num_remove_files_seen_from_delta_files = 6,
                                   .num_non_file_actions = 7,
                                   .num_predicate_filtered = 8,
                                   .peak_hash_set_size = 9,
                                   .dedup_visitor_time_ns = 10,
                                   .action_transform_time_ns = 13,
                                   .predicate_eval_time_ns = 11}}};
  for (size_t i = 0; i < sizeof(reads) / sizeof(reads[0]); i++) {
    metric_callback(reads[i]);
  }
  for (expected_outcome = ScanPlanOutcomePlan; expected_outcome <= ScanPlanOutcomeError;
       expected_outcome++) {
    int before = metric_events_received;
    metric_callback(
        (MetricEvent){.tag = MetricEventScanPlanGenerationCompleted,
                      .scan_plan_generation_completed = {.operation_id = expected_metric_id,
                                                         .correlation_id = {"request", 7},
                                                         .outcome = expected_outcome,
                                                         .duration_ns = UINT64_MAX,
                                                         .num_plan_nodes = 3,
                                                         .total_json_bytes = 5,
                                                         .total_parquet_bytes = 7}});
    assert(metric_events_received == before + 1);
  }
  for (expected_outcome = 0; expected_outcome < 2; expected_outcome++) {
    MetricEvent checkpoint;
    memset(&checkpoint, 0xff, sizeof(checkpoint));
    checkpoint.tag = MetricEventCheckpointWriteSuccess;
    checkpoint.checkpoint_write_success.outcome.tag = expected_outcome;
    checkpoint.checkpoint_write_success.outcome.written.stats =
        (CheckpointWriteStats){.size_in_bytes = UINT64_MAX,
                               .num_add_files = 2,
                               .num_remove_files = 3,
                               .num_actions = 4,
                               .num_sidecars = 5};
    checkpoint.checkpoint_write_success.mode = CheckpointWriteModeV2WithSidecars;
    checkpoint.checkpoint_write_success.duration_ns = UINT64_MAX;
    metric_callback(checkpoint);
    MetricEvent checksum;
    memset(&checksum, 0xff, sizeof(checksum));
    checksum.tag = MetricEventChecksumWriteSuccess;
    checksum.checksum_write_success.outcome.tag = expected_outcome;
    checksum.checksum_write_success.outcome.written.bytes_written = UINT64_MAX;
    checksum.checksum_write_success.resolution_mode = ChecksumWriteResolutionModeFull;
    checksum.checksum_write_success.duration_ns = UINT64_MAX;
    metric_callback(checksum);
  }
  MetricEvent checkpoint_failure = {
      .tag = MetricEventCheckpointWriteFailure,
      .checkpoint_write_failure = {.mode = CheckpointWriteModeV1, .duration_ns = UINT64_MAX}};
  metric_callback(checkpoint_failure);
  MetricEvent checksum_failure = {
      .tag = MetricEventChecksumWriteFailure,
      .checksum_write_failure = {.resolution_mode = ChecksumWriteResolutionModeNotAttempted,
                                 .duration_ns = UINT64_MAX}};
  metric_callback(checksum_failure);
  for (expected_outcome = LastCheckpointReadOutcomeSuccess;
       expected_outcome <= LastCheckpointReadOutcomeUnknown; expected_outcome++) {
    MetricEvent read = {.tag = MetricEventLastCheckpointReadCompleted,
                        .last_checkpoint_read_completed = {.operation_id = expected_metric_id,
                                                           .correlation_id = {"request", 7},
                                                           .outcome = expected_outcome,
                                                           .duration_ns = UINT64_MAX}};
    metric_callback(read);
  }
  const uint64_t durations[] = {0, 53, UINT64_MAX};
  for (size_t index = 0; index < sizeof(durations) / sizeof(durations[0]); index++) {
    expected_failure_duration = durations[index];
    reads[1].log_segment_load_failure.duration_ns = expected_failure_duration;
    metric_callback(reads[1]);
    reads[3].protocol_metadata_load_failure.duration_ns = expected_failure_duration;
    metric_callback(reads[3]);
    reads[5].snapshot_build_failure.duration_ns = expected_failure_duration;
    metric_callback(reads[5]);
  }
  assert(metric_events_received == 34);
}

static int checkpoint_type_case;

/* Stub native results to cover every optional/error representation at the ABI boundary. */
ExternResultOptionalValueFfiSelectedCheckpointType snapshot_checkpoint_type(
    HandleSharedSnapshot snapshot, HandleSharedExternEngine engine) {
  assert(snapshot == (void*)1 && engine == (void*)2);
  if (checkpoint_type_case == 3) {
    return (ExternResultOptionalValueFfiSelectedCheckpointType){.tag = 1, .err = (void*)3};
  }
  OptionalValueFfiSelectedCheckpointType type = {.tag = 1};
  if (checkpoint_type_case < 2) {
    type.tag = 0;
    type.some =
        checkpoint_type_case == 0 ? FfiSelectedCheckpointTypeV1 : FfiSelectedCheckpointTypeV2;
  }
  return (ExternResultOptionalValueFfiSelectedCheckpointType){.tag = 0, .ok = type};
}

static void test_checkpoint_type_result(void) {
  for (checkpoint_type_case = 0; checkpoint_type_case < 4; checkpoint_type_case++) {
    OptionalValueFfiSelectedCheckpointType type = {.tag = 99};
    ExternResultbool result;
    kernel_snapshot_checkpoint_type((void*)1, (void*)2, &type, &result);
    if (checkpoint_type_case == 3) {
      assert(result.tag == 1 && result.err == (void*)3);
      assert(type.tag == 99);
    } else {
      assert(result.tag == 0 && result.ok);
      assert(type.tag == (checkpoint_type_case == 2 ? 1 : 0));
      if (checkpoint_type_case < 2) {
        assert(type.some == (checkpoint_type_case == 0 ? FfiSelectedCheckpointTypeV1
                                                       : FfiSelectedCheckpointTypeV2));
      }
    }
  }
}

int main(void) {
  test_checkpoint_type_result();
  test_metric_payloads();
  kernel_abi_checks_link_anchor();
  test_shim_created_errors();
  assert(!kernel_enable_event_tracing(NULL, WARN));
  assert(!kernel_enable_event_tracing(receive, -1));
  assert(!kernel_enable_event_tracing(receive, TRACE + 1));
  assert(rust_callback == NULL);
  for (int32_t level = ERROR; level <= TRACE; level++) {
    tracing_expected_max_level = (Level)level;
    assert(!kernel_enable_event_tracing(receive, level));
  }
  tracing_registration_succeeds = true;
  assert(kernel_enable_event_tracing(receive, TRACE));
  assert(!kernel_enable_event_tracing(receive, WARN));
  Event event = {.message = {"warning", 7},
                 .level = WARN,
                 .target = {"kernel", 6},
                 .line = 42,
                 .file = {"", 0}};
  for (int32_t level = ERROR; level <= TRACE; level++) {
    event.level = (Level)level;
    rust_callback(event);
  }
  assert(traces_received == 5);
  assert(!kernel_enable_frame_reporting(NULL));
  assert(!kernel_enable_frame_reporting(receive_frame));
  frame_registration_succeeds = true;
  assert(kernel_enable_frame_reporting(receive_frame));
  assert(!kernel_enable_frame_reporting(receive_frame));
  FrameEvent open = {.tag = FrameEventOPEN, .open = {.span_id = 7, .name = {"frame", 5}}};
  FrameEvent close = {.tag = FrameEventCLOSE, .close = {.span_id = 7}};
  frame_callback(open);
  frame_callback(close);
  assert(frames_received == 2);
  return 0;
}

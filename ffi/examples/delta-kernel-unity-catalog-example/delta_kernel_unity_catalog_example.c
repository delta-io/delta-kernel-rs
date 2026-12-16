#include <delta_kernel_ffi.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "kernel_utils.h"

// strlen("_delta_log/_staged_commits/") + 1 for the trailing NUL, the fixed prefix joined onto
// the table URI and staged file name when building the staged commit path.
#define STAGED_COMMITS_PREFIX_LEN 28

// Context struct to hold any state needed by our client
// This can hold connection info, auth tokens, etc.
typedef struct UCContext {
    int call_count;
    const char* base_url;
    // Table root (with trailing slash) the committer was created for. The UC API does not carry a
    // table URI in the commit request, so the callback uses this to locate the staged commit file.
    const char* table_root;
} UCContext;


// Check that a staging file matches what the commit info says, then remove it
void validate_and_clean_staging_file(const char* table_uri, char* file_name, Commit *commit_info) {
  const char* uri = table_uri;

  // strip 'file://' if it's present
  if(strncmp(table_uri, "file://", 7) == 0) {
    uri = uri + 7;
  }

  int path_len = strlen(uri) + strlen(file_name) + STAGED_COMMITS_PREFIX_LEN;
  char path[path_len];
  snprintf(path, path_len, "%s_delta_log/_staged_commits/%s", uri, file_name);
  printf("Checking that staging file at %s is valid\n", path);
  struct stat buf;
  if (stat(path, &buf)) {
    // stat returned an error
    perror("Could not stat the staging file!");
    exit(-1);
  } else {
    if (buf.st_size != commit_info->file_size) {
      printf("staged has size: %9jd, but commit_info says something else\n", (intmax_t)buf.st_size);
      exit(-1);
    }
#if defined(__APPLE__)
    time_t mt = buf.st_mtimespec.tv_sec;
#else
    time_t mt = buf.st_mtim.tv_sec;
#endif
    time_t expected_mt = commit_info->file_modification_timestamp / 1000;
    if (mt != expected_mt) {
      printf("staged has modification time: %ld, but commit_info has %ld\n", mt, expected_mt);
      exit(-1);
    }
    printf("Staged file looks good\n");
    if (unlink(path)) {
      perror("Couldn't removed staged file");
    } else {
      printf("Removed staged file\n\n");
    }
  }
}

// our implementation of `commit`
OptionalValueHandleExclusiveRustString commit_callback(
    NullableCvoid context_ptr,
    CommitRequest request)
{
    UCContext* context = NULL;
    if (context_ptr != NULL) {
        context = (UCContext*)context_ptr;
        context->call_count++;
        printf("commit called (call #%d)\n", context->call_count);
        printf("committing to catalog at: %s\n", context->base_url);
    } else {
        printf("commit called\n");
    }

    // Extract request information
    char table_id[256];
    snprintf(table_id, sizeof(table_id), "%.*s", (int)request.table_id.len, request.table_id.ptr);

    printf("Committing to table ID: %s\n", table_id);

    if (request.commit_info.tag == SomeCommit) {
        Commit commit_info = request.commit_info.some;
        char* file_name = allocate_string(commit_info.file_name);
        if (file_name == NULL) {
            perror("Failed to allocate file name");
            exit(-1);
        }

        printf("Commit info:\n");
        printf("  Version: %" PRId64 "\n", commit_info.version);
        printf("  Timestamp: %" PRId64 "\n", commit_info.timestamp);
        printf("  File name: %s\n", file_name);
        printf("  File size: %" PRId64 "\n", commit_info.file_size);
        printf("  File mod time: %" PRId64 "\n\n", commit_info.file_modification_timestamp);

        // The UC API commit request carries no table URI, so use the table root the committer
        // was created for (stored in the context).
        const char* staging_root =
            (context != NULL && context->table_root != NULL) ? context->table_root : "";
        validate_and_clean_staging_file(staging_root, file_name, &commit_info);
        free(file_name);
    }

    if (request.latest_backfilled_version.tag == Somei64) {
        printf("Latest backfilled version: %" PRId64 "\n",
               request.latest_backfilled_version.some);
    }

    // A real client sends these updates to UC in the same update_table request as the commit.
    if (request.table_updates.tag == SomeKernelStringSlice) {
        printf("Table updates: %.*s\n",
               (int)request.table_updates.some.len,
               request.table_updates.some.ptr);
    }

    // Return None to indicate success
    OptionalValueHandleExclusiveRustString result;
    result.tag = NoneHandleExclusiveRustString;
    return result;
}

int main(int argc, char* argv[])
{
    if (argc != 2) {
        printf("Usage: %s <table_path>\n", argv[0]);
        return -1;
    }

    char* table_path = argv[1];

    // Table root with a trailing slash, used by the commit callback to locate the staged commit
    // file (the UC API does not echo the table URI back in the commit request).
    char table_root[1200];
    snprintf(table_root, sizeof(table_root), "%s/", table_path);

    // Initialize our UC context
    UCContext uc_context = {
        .call_count = 0,
        .base_url = "https://uc-catalog.example.com/api/v1",
        .table_root = table_root
    };

    // Create a UC commit client
    NullableCvoid context = (void*)&uc_context;
    HandleSharedFfiUCCommitClient uc_client = get_uc_commit_client(context, commit_callback);

    // Create a UC committer for a specific table, identified by its UUID and
    // catalog/schema/table name.
    const char* table_id = "64dcd182-b3b4-4ee0-88e0-63c159a4121c";
    KernelStringSlice table_id_slice = { .ptr = table_id, .len = strlen(table_id) };
    const char* catalog = "my_catalog";
    KernelStringSlice catalog_slice = { .ptr = catalog, .len = strlen(catalog) };
    const char* schema = "my_schema";
    KernelStringSlice schema_slice = { .ptr = schema, .len = strlen(schema) };
    const char* table_name = "my_table";
    KernelStringSlice table_name_slice = { .ptr = table_name, .len = strlen(table_name) };

    ExternResultHandleMutableCommitter committer_res = get_uc_committer(
        uc_client, table_id_slice, catalog_slice, schema_slice, table_name_slice, &error_allocators);

    if (committer_res.tag != OkHandleMutableCommitter) {
        print_error("Failed to create UC committer", (Error*)committer_res.err);
        free_error((Error*)committer_res.err);
        free_uc_commit_client(uc_client);
        return -1;
    }

    HandleMutableCommitter uc_committer = committer_res.ok;

    // Get the default engine
    KernelStringSlice table_path_slice = { .ptr = table_path, .len = strlen(table_path) };
    ExternResultHandleExclusiveEngineBuilder engine_builder_res =
        get_engine_builder(table_path_slice, &error_allocators);

    if (engine_builder_res.tag != OkHandleExclusiveEngineBuilder) {
        print_error("Could not get engine builder", (Error*)engine_builder_res.err);
        free_error((Error*)engine_builder_res.err);
        free_uc_committer(uc_committer);
        free_uc_commit_client(uc_client);
        return -1;
    }

    HandleExclusiveEngineBuilder engine_builder = engine_builder_res.ok;
    ExternResultHandleSharedExternEngine engine_res = builder_build(engine_builder);

    if (engine_res.tag != OkHandleSharedExternEngine) {
        print_error("Failed to build engine", (Error*)engine_res.err);
        free_error((Error*)engine_res.err);
        free_uc_committer(uc_committer);
        free_uc_commit_client(uc_client);
        return -1;
    }

    SharedExternEngine* engine = engine_res.ok;

    ExternResultHandleExclusiveSnapshotBuilder snapshot_builder_res = get_snapshot_builder(table_path_slice, engine);
    if (snapshot_builder_res.tag != OkHandleExclusiveSnapshotBuilder) {
      print_error("Failed to get snapshot builder.", (Error*)snapshot_builder_res.err);
      free_error((Error*)snapshot_builder_res.err);
      free_engine(engine);
      free_uc_committer(uc_committer);
      free_uc_commit_client(uc_client);
      return -1;
    }
    // The test table is catalog-managed, so we must set the max catalog version.
    // Version 0 is the only commit on disk (staged commits are not loaded here).
    snapshot_builder_res.ok =
        snapshot_builder_with_max_catalog_version(snapshot_builder_res.ok, 0);
    ExternResultHandleSharedSnapshot snapshot_res = snapshot_builder_build(snapshot_builder_res.ok);
    if (snapshot_res.tag != OkHandleSharedSnapshot) {
      print_error("Failed to create snapshot.", (Error*)snapshot_res.err);
      free_error((Error*)snapshot_res.err);
      free_engine(engine);
      free_uc_committer(uc_committer);
      free_uc_commit_client(uc_client);
      return -1;
    }

    SharedSnapshot* snapshot = snapshot_res.ok;

    const char* engine_info = "uc_example_engine";
    KernelStringSlice engine_info_slice = { .ptr = engine_info, .len = strlen(engine_info) };
    ExternResultHandleExclusiveUpdateTableTransactionBuilder builder_res =
        new_update_table_txn_builder(
            snapshot, KernelUpdateTableOperationWrite, engine_info_slice,
            /* data_change */ false, engine);
    if (builder_res.tag != OkHandleExclusiveUpdateTableTransactionBuilder) {
        print_error("Failed to create transaction builder", (Error*)builder_res.err);
        free_error((Error*)builder_res.err);
        free_engine(engine);
        free_uc_committer(uc_committer);
        free_uc_commit_client(uc_client);
        free_snapshot(snapshot);
        return -1;
    }
    ExternResultHandleExclusiveUpdateTableTransaction txn_res =
      update_table_txn_builder_build_with_committer(
          builder_res.ok, engine, uc_committer);

    if (txn_res.tag != OkHandleExclusiveUpdateTableTransaction) {
        print_error("Failed to create transaction with UC committer", (Error*)txn_res.err);
        free_error((Error*)txn_res.err);
        free_engine(engine);
        free_uc_commit_client(uc_client);
        free_snapshot(snapshot);
        return -1;
    }

    HandleExclusiveUpdateTableTransaction txn_with_info = txn_res.ok;

    // This example commits no files. To append new records with update_table_txn_add_files(),
    // construct the builder with data_change=true.
    // calling commit here will end up calling our callback
    ExternResultHandleExclusiveCommittedTransaction commit_res = update_table_txn_commit(txn_with_info, engine);

    if (commit_res.tag != OkHandleExclusiveCommittedTransaction) {
        print_error("Commit failed", (Error*)commit_res.err);
        free_error((Error*)commit_res.err);
        free_engine(engine);
        free_uc_commit_client(uc_client);
        free_snapshot(snapshot);
        return -1;
    }

    HandleExclusiveCommittedTransaction committed = commit_res.ok;
    printf("\nCommitted version: %lu\n",
           (unsigned long)committed_transaction_version(&committed));
    free_committed_transaction(committed);

    // Cleanup
    // Note: txn_with_info was consumed by update_table_txn_commit(), so we don't free it
    free_engine(engine);
    free_uc_commit_client(uc_client);
    free_snapshot(snapshot);

    printf("Total UC API calls: %d\n", uc_context.call_count);

    return 0;
}

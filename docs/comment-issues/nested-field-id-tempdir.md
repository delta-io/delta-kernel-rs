# Keep ownership of nested-field-ID test directories

Status: local, unfiled draft. Publication is deferred at the user's request.

`write_via_default_engine` in `kernel/tests/integration/write/nested_field_ids.rs` calls
`TempDir::keep` and returns a file path. This relinquishes automatic cleanup; the OS does not
delete that directory when the test process exits. Repeated runs leave Parquet files in the
temporary directory.

Acceptance criteria:

- Return or retain the `TempDir` owner until the caller has inspected the footer, or accept a
  caller-owned output directory.
- Preserve the on-disk file lifetime through footer assertions and allow cleanup on scope exit.
- Run the nested-field-ID tests and verify that their temporary directories are removed.

Issue search: `tempdir`; no dedicated issue for this helper was found.

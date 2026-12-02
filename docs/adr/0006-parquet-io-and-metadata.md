# Preserve Parquet metadata semantics across reader and writer paths

Add-action partition values use protocol serialization, where empty strings and null partition
values are represented as null entries. `DataFileMetadata::as_record_batch` defensively preserves
that convention. Statistics determine the nested stats field's shape. A missing size from a
Remove action can arrive as zero, so the reader cannot always use `FileMeta.size` as a known size.

Readers load a footer once and reuse the resulting metadata when building the reader. Regression
tests compare footer GET counts against a direct metadata load rather than a fixed request count,
which depends on the Parquet version. Their counting store delegates column-chunk range reads
without charging them to the footer counter. Presigned-URL tests use an HTTP mock to exercise the
same routing branch as HTTPS while avoiding a local TLS service.

The trait writer finishes the Parquet writer before reporting `bytes_written`, because finishing
writes the footer. The engine retains a concrete Parquet handler alongside its metered trait
handler to reach the write-context helper absent from the trait surface. The public
`DefaultEngine::write_parquet` applies logical-to-physical transformation before that helper.

Parquet field IDs enter through Arrow's `PARQUET:field_id` strings and are converted into kernel's
canonical numeric metadata. Tests use different physical and logical names with identical IDs
to verify matching by identity rather than accidentally succeeding by name.

Source: [`parquet.rs`](../../default-engine/src/parquet.rs), `DataFileMetadata::as_record_batch`,
`open_parquet_file`, `GetOptsCountingStore`, and `DefaultParquetHandler`'s trait writer;
[`lib.rs`](../../default-engine/src/lib.rs), `DefaultEngine::write_parquet`.

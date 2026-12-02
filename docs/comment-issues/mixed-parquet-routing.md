Validate or handle mixed presigned and object-store Parquet batches

`default-engine/src/parquet.rs::read_parquet_files_impl` chooses the path for every file from
`files[0].location.is_presigned()`. A removed comment requires homogeneous schemes, but that
assumption is not validated at the boundary. The actual distinction is presigned direct-HTTP
routing versus object-store routing, which is more specific than URL scheme alone.

Route each file through its appropriate opener while preserving input order, or reject mixed
routing classes with a clear error and document the caller contract. Avoid silently sending
presigned files through the configured store or ordinary object-store files through direct HTTP.

Acceptance: test mixed inputs in both orders, HTTP(S) URLs with and without presigned query keys,
and a correctly homogeneous batch. Preserve cancellation, predicates, batch sizing, and the
existing footer-reuse behavior.

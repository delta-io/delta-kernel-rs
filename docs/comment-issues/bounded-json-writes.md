Bound memory while writing JSON files

`default-engine/src/json.rs::write_json_file_impl` consumes every input batch into one encoded
buffer before issuing a PUT. Large inputs therefore require memory proportional to the whole
output, in addition to the input batches. Both removed comments described this limitation.

Investigate a bounded-memory write path while preserving JSON record order, filtered-row
semantics, file size reporting, empty-output behavior, and create-versus-overwrite behavior.
Any multipart or temporary-object approach must retain the atomic publication guarantees
required for commit files; bounded buffering alone is insufficient.

Acceptance: a multi-batch large write has measured bounded encoder memory, read-back data and
reported size match the input, and create conflicts, empty writes, and interrupted writes have
explicit regression coverage.

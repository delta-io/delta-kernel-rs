# Decode file-backed JSON columns before restoring synthesized metadata

The JSON reader builds its Arrow schema from file-backed columns and restores synthesized columns,
such as file paths, at their requested positions afterward. Metadata columns cannot be populated
from the JSON file itself. Reorder indices are computed once and reused across batches.

The file-backed Arrow reader is stopped after its first error because it can otherwise repeat
the same error indefinitely. The streaming decoder can consume only part of its current buffer
when it reaches a batch boundary; remaining bytes must be fed into the next decode rather than
discarded. Commit-info parsing enables primitive-to-string coercion because Delta logs can encode
operation parameters as JSON booleans or numbers even though the target map contains strings.

Source: [`json.rs`](../../default-engine/src/json.rs), `read_json_files_impl`, `open_json_file`,
and `test_parse_json_coerce_operation_parameters`.

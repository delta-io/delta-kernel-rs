# Source import

At import, the native ABI baseline for these bindings was `delta-io/delta-kernel-rs` commit
`fe9e0c557f5db7d36e85916181315ee8a8642f09`.

The module's sources were imported with their original relative paths. The repository
[NOTICE](../NOTICE) preserves their copyright attributions. The import also includes two
shared test fixtures under `src/test/resources/`.

- `workload-struct-stats/`
- `adaptive_metadata/delta/_delta_log/00000000000000000000.json`

The [source manifest](source-manifest.json) records the SHA-256 digest of each imported file's
original contents, keyed by its path relative to `unified-kernel/`. For symlinks, the digest
covers the link target text. The hashes describe the files at import time.

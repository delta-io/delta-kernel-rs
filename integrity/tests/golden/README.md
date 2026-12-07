# Golden table bundles

The native registrations in `../golden_tables.rs` are the authoritative fixture and case inventory.
Each `<fixture>.tar.zst` contains one `<fixture>/` directory:

```text
delta/                         original table files, including malformed evidence
manifest.json                  provenance, table hashes, required filesystem mtimes
cases/<case>.json              inspection configuration and expected exit
expected/<case>.report.json    semantic report, completeness, coverage counts
expected/<case>.stdout         exact standard output, including final newlines
expected/<case>.stderr         exact standard error; an empty file requires silence
```

Tests never update expectations. Use Python 3 and the installed `zstd` executable to maintain
bundles offline. The script uses only Python's standard library. Run commands below from the
repository root.

## Inspect and update expectations

```bash
python3 integrity/tests/golden/manage.py check integrity/tests/golden/writer-basic.tar.zst
python3 integrity/tests/golden/manage.py provenance integrity/tests/golden/writer-basic.tar.zst
mkdir -p /tmp/golden-work
python3 integrity/tests/golden/manage.py unpack \
  integrity/tests/golden/writer-basic.tar.zst /tmp/golden-work/writer-basic
```

Generate proposed expectations explicitly with the ignored proposal test:

```bash
GOLDEN_PROPOSALS=/tmp/unpacked CARGO_HOME=/tmp/delta-integrity-cargo \
  CARGO_TARGET_DIR=/tmp/delta-integrity-target CARGO_BUILD_JOBS=8 \
  cargo test --locked -p delta_integrity --test golden_tables \
  golden::tests::propose_expectations -- --ignored --exact
```

Bundle directories must already exist beneath `/tmp/unpacked`, populated by unpacking or seeding.
The proposal reads reviewed case settings from those directories and original table evidence
from the archives.
The proposal test writes expectation files there and asserts each independently configured
`expected_exit`. It does not update archives. Review the generated semantic and stream changes
before accepting them.

The current renderer writes reports to stdout with no ANSI color or width-dependent wrapping.
Preserve that text routing and the explicit empty stderr expectations. Compare both streams
byte-for-byte, including whitespace, order, duplicates, and final newlines.

Edit reviewed configurations and expectations in the unpacked bundle. Retain both stream files even
when empty. Report expectations contain `report`, `complete`, and `coverage_counts`.
Each case contains `version`, `config`, `format`, `expected_exit`, `input`, and `cli`.
`config` contains only the booleans `metadata`, `content`, and `warnings_as_errors`.
`format` is `text` or `json`; `input` is `path` or `url`; `expected_exit` is 0, 1, or 2;
`cli` is boolean.

```bash
python3 integrity/tests/golden/manage.py repack \
  /tmp/golden-work/writer-basic integrity/tests/golden/writer-basic.tar.zst
```

This prints readable JSON and stream diffs and the proposed archive SHA-256. It exits unsuccessfully
without writing until the same command includes `--accept`. Review the diffs first, then repeat it
with `--accept`. JSON diffs show semantic content; formatting-only changes are identified
explicitly.
Stream diffs retain whitespace and indicate missing final newlines. Repacking an existing archive
rejects any changes to table bytes, names, required mtimes, or provenance, even with `--accept`.
Create a separately named fixture with an explicit mutation recipe for changes to table evidence.

Extraction checks the entire tar entry list before writing. Absolute paths, traversal, backslashes,
duplicates, links, special files, and extended headers are rejected. Files are copied as opaque
bytes; Delta JSON is never parsed or rewritten during unpacking or repacking. Required nanosecond
mtimes are restored from the manifest and asserted after extraction. The destination must not
exist, its parent must exist, and its basename must equal the fixture name.

Packing uses sorted USTAR entries, uid/gid zero, empty owner names, modes 0755/0644, explicit header
mtimes, and single-threaded `zstd -19`. Table header mtimes use the recorded whole seconds; the
manifest retains exact nanoseconds. Other header mtimes use 1700000000 seconds. Repeated packing of
the same bundle with the same installed compressor produces identical bytes. Any archive digest
belongs outside the archive; the tool prints it without writing it into the manifest.

## Seed a writer fixture

```bash
python3 integrity/tests/golden/manage.py seed writer-basic /tmp/golden-work/writer-basic \
  --source kernel/tests/data/basic_partitioned \
  --source-revision f0296004b5ddf4d41421c7e1f18d7f6d4fecf133
```

Use the revision that supplies the source table. This copies the complete existing
`basic_partitioned` table byte-for-byte, retaining names. Its `commitInfo` records Apache Spark
3.3.1 and Delta Lake 2.1.1; the writer build is not recorded and DBR compatibility is explicitly
unverified.
It includes physical files, whose contents are not independently verified by this fixture tooling.
The manifest identifies this evidence depth. Filesystem mtimes are set to 1700000000000000000 ns as
synthetic controls, not claimed writer timestamps.

Use `--kind writer-no-provenance` to remove only complete JSONL records containing top-level
`commitInfo`, or `--kind writer-bad-protocol` to replace the sole version-0 `"minReaderVersion":1`
token with `"minReaderVersion":0`. These mutations retain the other source bytes and record their
recipe. Both require the documented source table. Seed creation leaves `cases/` and `expected/`
empty; add reviewed configurations and all three expectation files before checking or repacking.
Register every new `(fixture, case)` in the native registry as part of the same change.

Use `--kind raw-fidelity` to generate the standalone synthetic log-only seed. Its generator writes
the explicit CRLF, escaped-string, duplicate-member, and malformed-record bytes in `manage.py`.
It records its Python runtime/build, the supplied ticket-base revision, the generator source path,
and its lack of physical data. Its parent tree is explicitly the empty-tree digest. Unpacking and
repacking preserve those bytes without parsing the malformed evidence.

The manifest has two fields: `provenance` and `files`. Provenance records `source_revision`,
`source_path`, `writer`, `runtime`, `build`, `generation_commands`, `mutation_recipe`,
`parent_tree_sha256`, `table_tree_sha256`, `dbr_evidence`, and `evidence_depth`. `files` maps each
`delta/`-prefixed relative file path to its SHA-256 and required `mtime_ns`. Each tree digest hashes
the concatenation of entries sorted by path: UTF-8 path, NUL, lowercase hexadecimal file SHA-256,
then a newline. The parent digest describes the copied source before mutations; the table digest
describes the resulting evidence. Neither digest includes mtimes, which are checked separately.
Synthetic or log-only sources must explicitly record their evidence depth and generation recipe.

## Check the maintenance tool

```bash
python3 integrity/tests/golden/manage.py self-test
```

This uses disposable synthetic bundles to check deterministic packing, malformed-byte preservation,
nanosecond mtime restoration, explicit acceptance, table mutation rejection, and unsafe/duplicate
archive rejection. It does not inspect Delta semantics or replace the native golden tests.

Unpacked work under `/tmp` is disposable and does not survive Arclet stop/start. Repack accepted
changes into this checkout before relying on their persistence.

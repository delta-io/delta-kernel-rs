# Stats JSON parser microbenchmark

This document records the bounded comparison of `serde_json` and `simd-json` for typed scan
stats parsing and deletion-vector (DV) stats parsing and mutation. The borrowed-DOM DV candidate
uses `simd_json::BorrowedValue`, parsed through simd-json's serde deserializer with reusable
buffers and a mutable copy of each input. It returns the original input bytes when `tightBounds` is
already false and uses the simd-json serializer when it inserts `tightBounds:false`. The benchmark
enables simd-json's `big-int-as-float` feature so oversized JSON integers follow serde_json's
floating-point representation.

The benchmark changes are isolated to `benchmarks/benches/simd_json_stats_bench.rs`; they do not
change the production parser.

## Environment and workload setup

- Apple M5 Max, arm64, macOS 26.7.3 (build 25G342; `sw_vers`).
- Run date: 2026-12-03.
- `rustc 1.98.1 (48a229cea 2026-09-01)` and `cargo 1.98.1 (797e8a9bc 2026-08-05)`.
- Criterion 0.5, 30 samples per benchmark, 2 seconds warm-up and 4 seconds target measurement.
- The typed scan batch parses the first 1,024 stats strings from
  `10kAdds0CommitsSinceChkpt1Chkpt` and all 400 from `wideStats200ColsJsonStats`.
- Each DV batch processes the first 64 stats strings from either table. Its exact input byte
  count depends on the condition, as shown below.

The benchmark crate's `build.rs` downloads and extracts its pinned DAT benchmark workload archive
to `benchmarks/workloads/` on the first build. The benchmark expects the tables under
`benchmarks/workloads/benchmarks/`. To use a separately extracted workload tree, set
`SIMD_JSON_STATS_WORKLOAD_ROOT` to that `benchmarks` directory. The default path is used by the
commands below.

```bash
cargo bench -p delta_kernel_benchmarks --bench simd_json_stats_bench -- scan_stats_typed --warm-up-time 2 --measurement-time 4 --sample-size 30
cargo bench -p delta_kernel_benchmarks --bench simd_json_stats_bench -- dv_stats_parse_mutate --warm-up-time 2 --measurement-time 4 --sample-size 30
```

The full run recorded here includes both groups because `big-int-as-float` changes number parsing
for typed and dynamic values. It used this shell pipeline to save its console output:

```bash
set -o pipefail; cargo bench -p delta_kernel_benchmarks --bench simd_json_stats_bench -- --warm-up-time 2 --measurement-time 4 --sample-size 30 2>&1 | tee target/criterion/simd_json_big_int_borrowed_run.log
```

## Results

Entries show Criterion's `slope.point_estimate` and its 95% confidence interval, per full batch.
Times are not per individual JSON string. The byte counts are the batch input sizes recorded in
Criterion's `benchmark.json` files. Percentages compare the borrowed candidate's point estimate to
the `serde_json` point estimate; the intervals are individual benchmark estimates, not intervals
for the percentage ratio.

### DV parse and update

| Table and condition | Rows / input bytes | `serde_json` | owned `simd-json` | borrowed `simd-json` | Borrowed vs serde |
|---|---:|---:|---:|---:|---:|
| Narrow, already false | 64 / 12,416 B | 38.006 µs [37.797, 38.321] | 37.977 µs [37.813, 38.153] | 20.618 µs [20.523, 20.738] | 45.8% lower |
| Narrow, rewrite missing | 64 / 11,136 B | 49.062 µs [48.849, 49.298] | 49.118 µs [48.777, 49.571] | 32.317 µs [32.142, 32.498] | 34.1% lower |
| Wide, already false | 64 / 1,478,742 B | 7.832 ms [7.804, 7.861] | 7.479 ms [7.451, 7.512] | 3.358 ms [3.346, 3.372] | 57.1% lower |
| Wide, rewrite missing | 64 / 1,477,462 B | 9.144 ms [9.094, 9.205] | 8.799 ms [8.751, 8.855] | 4.858 ms [4.835, 4.880] | 46.9% lower |

The owned variant parses into `serde_json::Value` through simd-json's serde adapter. Both simd-json
variants retain a copy for the exact-byte return path.
The borrowed DOM reduces measured batch time in these four cases; these remain microbench results,
not end-to-end connector gains.

### Typed scan stats

These measurements use the same `big-int-as-float` feature set as the DV measurements. The feature
changes simd-json's number parsing behavior, so the typed group was remeasured.

| Table | Rows / input bytes | `serde_json` | `simd_json_move` | `simd_json_preserve_error_text` |
|---|---:|---:|---:|---:|
| Narrow | 1,024 / 178,688 B | 191.336 µs [189.783, 193.153] | 165.874 µs [165.430, 166.365] | 180.532 µs [180.044, 180.974] |
| Wide | 400 / 9,233,932 B | 11.929 ms [11.844, 12.036] | 10.443 ms [10.389, 10.505] | 10.485 ms [10.450, 10.525] |

## Compatibility findings

Compatibility assertions run before Criterion times the cases. They cover the real workload strings,
escaped strings and nested data, signed and unsigned values at supported integer boundaries,
decimal and exponent-form floats, duplicate keys, malformed typed stats, and invalid `numRecords`.

- For ordinary workload stats, the returned record counts and parsed JSON outputs agree. The
  already-false branch returns the original bytes exactly.
- The borrowed candidate now parses `BorrowedValue` through
  `simd_json::serde::from_slice_with_buffers`. The serde map visitor retains the last duplicate
  key, matching the owned adapter and serde_json. In
  `{"numRecords":2,"numRecords":7,"unknown":1,"unknown":2}`, all three paths return 7 and
  rewritten JSON has the same last-value meaning.
- The benchmark enables `simd-json/big-int-as-float`. Oversized integers parse as `f64`, matching
  serde_json for unknown stats fields. The typed `Stats` fixture accepts oversized integers in
  ignored fields, and both typed parsers reject an out-of-range `numRecords` value. Dynamic paths
  parse that value but `as_u64` rejects it, as required by the caller contract. Converting oversized
  integers to `f64` has the same precision limits as serde_json.
- Values at `u64::MAX`, `i64::MIN`, integers beyond those limits, escaped strings, `0.125`, and
  `1.25e+100` pass the compatibility fixtures. Negative and floating-point `numRecords` values are
  rejected by the unsigned-integer access check in both dynamic paths.

No mismatch was observed in the exercised compatibility fixtures with this feature configuration.

## Archived default-feature measurements

The first borrowed-DOM experiment used `to_borrowed_value_with_buffers` directly and simd-json's
default number parsing features. It showed the duplicate-key and oversized-integer differences
described above; the implementation was replaced with the serde deserializer route and
`big-int-as-float`. Its focused DV console log remains at
`target/criterion/dv_stats_borrowed_run.log`.

The archived focused run used:

```bash
set -o pipefail; cargo bench -p delta_kernel_benchmarks --bench simd_json_stats_bench -- dv_stats_parse_mutate --warm-up-time 2 --measurement-time 4 --sample-size 30 2>&1 | tee target/criterion/dv_stats_borrowed_run.log
```

| Table and condition | `serde_json` | owned `simd-json` | direct borrowed DOM |
|---|---:|---:|---:|
| Narrow, already false | 37.771 µs [37.637, 37.896] | 37.623 µs [37.309, 37.981] | 18.762 µs [18.667, 18.838] |
| Narrow, rewrite missing | 49.679 µs [49.358, 50.105] | 49.075 µs [48.903, 49.261] | 31.552 µs [31.249, 31.919] |
| Wide, already false | 7.769 ms [7.724, 7.815] | 7.420 ms [7.387, 7.453] | 3.085 ms [3.074, 3.097] |
| Wide, rewrite missing | 9.131 ms [9.104, 9.164] | 8.652 ms [8.627, 8.681] | 4.609 ms [4.587, 4.633] |

The typed group was not rerun during that direct-DOM run. These initial default-feature typed
measurements are retained for comparison; the full `big-int-as-float` run above replaces them as
the current typed result:

| Table | `serde_json` | `simd_json_move` | `simd_json_preserve_error_text` |
|---|---:|---:|---:|
| Narrow, 1,024 rows / 178,688 B | 199.100 µs [197.812, 200.741] | 167.823 µs [167.190, 168.631] | 180.952 µs [180.512, 181.521] |
| Wide, 400 rows / 9,233,932 B | 12.227 ms [12.199, 12.258] | 10.535 ms [10.510, 10.562] | 10.748 ms [10.672, 10.817] |

## Limitations and saved output

Validation passed: nightly formatting, benchmark compilation and compatibility assertions
(`cargo bench -p delta_kernel_benchmarks --bench simd_json_stats_bench -- --test`), workspace
Clippy (`cargo clippy --workspace --benches --tests --all-features -- -D warnings`), workspace
rustdoc with warnings denied, workspace doctests, and `git diff --check`.

`cargo nextest run --workspace --all-features` passed except for
`delta_kernel_ffi::handle::tests::invalid_handle_code`. Its unchanged trybuild snapshots
(`moved-from-handle.stderr`, `not-send.stderr`, and `shared-not-sync.stderr`) differ from Rust
1.98.1's diagnostic wording and highlighted spans. An isolated rerun reproduced the mismatch;
the diagnostics reject the same invalid code. The failure output is saved locally at
`target/criterion/ffi_invalid_handle_code_failure.log`. No snapshots were updated. The separate
`integration-tests` workspace was not run; production code is unchanged.

This is a microbenchmark of JSON parsing, `numRecords` extraction, optional `tightBounds` mutation,
and serialization. It excludes Delta scan execution, engine callbacks, file I/O, and end-to-end
connector costs. The narrow and wide inputs are real table stats, but only a fixed subset is parsed
per batch. Timing alone cannot establish a connector-level gain.

The current full-run console log is `target/criterion/simd_json_big_int_borrowed_run.log`. The
previous direct-DOM run's console log remains at `target/criterion/dv_stats_borrowed_run.log`.
Criterion samples, metadata, and estimates are under `target/criterion/dv_stats_parse_mutate/` and
`target/criterion/scan_stats_typed/`. These paths are local build artifacts and may be removed by
cleaning `target/`. The tables themselves are build-downloaded ignored data, not checked into the
repository.

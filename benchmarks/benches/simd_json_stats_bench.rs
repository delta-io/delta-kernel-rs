//! Compare serde_json with simd-json for the two stats JSON paths in Kernel.
//!
//! Run with `SIMD_JSON_STATS_WORKLOAD_ROOT=/path/to/benchmarks/workloads/benchmarks cargo bench
//! -p delta_kernel_benchmarks --bench simd_json_stats_bench`.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use serde::Deserialize;
use serde_json::Value;
use simd_json::prelude::*;

const NARROW_TABLE: &str = "10kAdds0CommitsSinceChkpt1Chkpt";
const WIDE_TABLE: &str = "wideStats200ColsJsonStats";
const MAX_NARROW_SAMPLES: usize = 1_024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stats {
    num_records: u64,
}

struct Fixture {
    name: &'static str,
    stats: Vec<String>,
}

fn workload_root() -> PathBuf {
    std::env::var_os("SIMD_JSON_STATS_WORKLOAD_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("workloads")
                .join("benchmarks")
        })
}

fn load_stats(root: &Path, table: &'static str, limit: usize) -> Fixture {
    let path = root
        .join(table)
        .join("delta/_delta_log/00000000000000000000.json");
    let file = File::open(&path).unwrap_or_else(|error| {
        panic!("failed to open stats workload {}: {error}", path.display())
    });
    let stats = BufReader::new(file)
        .lines()
        .map(|line| line.expect("read commit JSON line"))
        .filter_map(|line| {
            let action: Value = serde_json::from_str(&line).expect("parse commit JSON line");
            action
                .get("add")
                .and_then(|add| add.get("stats"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .take(limit)
        .collect::<Vec<_>>();
    assert!(
        !stats.is_empty(),
        "no Add stats found in {}",
        path.display()
    );
    Fixture { name: table, stats }
}

fn load_fixtures() -> Vec<Fixture> {
    let root = workload_root();
    vec![
        load_stats(&root, NARROW_TABLE, MAX_NARROW_SAMPLES),
        load_stats(&root, WIDE_TABLE, usize::MAX),
    ]
}

fn total_bytes(stats: &[String]) -> u64 {
    stats.iter().map(|stats| stats.len() as u64).sum()
}

fn simd_buffers(stats: &[String]) -> simd_json::Buffers {
    simd_json::Buffers::new(stats.iter().map(String::len).max().unwrap_or_default())
}

fn parse_borrowed_value<'input>(
    bytes: &'input mut [u8],
    buffers: &mut simd_json::Buffers,
) -> simd_json::Result<simd_json::BorrowedValue<'input>> {
    simd_json::serde::from_slice_with_buffers(bytes, buffers)
}

fn parse_stats_serde_json(input: &str) -> Stats {
    let owned_input = input.to_owned();
    serde_json::from_str(&owned_input).expect("valid stats JSON")
}

fn parse_stats_simd_json_move(input: &str, buffers: &mut simd_json::Buffers) -> Stats {
    let owned_input = input.to_owned();
    let mut bytes = owned_input.into_bytes();
    simd_json::serde::from_slice_with_buffers(&mut bytes, buffers).expect("valid stats JSON")
}

fn parse_stats_simd_json_preserving_diagnostics(
    input: &str,
    buffers: &mut simd_json::Buffers,
) -> Stats {
    let owned_input = input.to_owned();
    // The production warning includes the original JSON on parse failure. simd-json rewrites its
    // mutable byte input, so retain a copy to preserve that diagnostic.
    let original_input = owned_input.clone();
    let mut bytes = owned_input.into_bytes();
    match simd_json::serde::from_slice_with_buffers(&mut bytes, buffers) {
        Ok(stats) => {
            std::hint::black_box(original_input);
            stats
        }
        Err(error) => panic!("invalid stats JSON {original_input}: {error}"),
    }
}

fn update_dv_stats_serde_json(input: &str) -> (u64, String) {
    let original_input = input.to_owned();
    let mut parsed: Value = serde_json::from_str(&original_input).expect("valid stats JSON");
    let stats = parsed.as_object_mut().expect("stats must be an object");
    let num_records = stats
        .get("numRecords")
        .and_then(Value::as_u64)
        .expect("numRecords must be a non-negative integer");
    let already_wide = stats.get("tightBounds").and_then(Value::as_bool) == Some(false);
    let updated = if already_wide {
        original_input
    } else {
        stats.insert("tightBounds".to_owned(), Value::Bool(false));
        serde_json::to_string(&parsed).expect("stats must serialize")
    };
    (num_records, updated)
}

fn update_dv_stats_simd_json(input: &str, buffers: &mut simd_json::Buffers) -> (u64, String) {
    let original_input = input.to_owned();
    // The false branch returns the exact original string. Since tightBounds is only known after
    // parsing and simd-json rewrites input, retain the original while parsing a mutable copy.
    let mut bytes = original_input.as_bytes().to_vec();
    let mut parsed: Value =
        simd_json::serde::from_slice_with_buffers(&mut bytes, buffers).expect("valid stats JSON");
    let stats = parsed.as_object_mut().expect("stats must be an object");
    let num_records = stats
        .get("numRecords")
        .and_then(Value::as_u64)
        .expect("numRecords must be a non-negative integer");
    let already_wide = stats.get("tightBounds").and_then(Value::as_bool) == Some(false);
    let updated = if already_wide {
        original_input
    } else {
        stats.insert("tightBounds".to_owned(), Value::Bool(false));
        serde_json::to_string(&parsed).expect("stats must serialize")
    };
    (num_records, updated)
}

fn update_dv_stats_simd_json_borrowed(
    input: &str,
    buffers: &mut simd_json::Buffers,
) -> (u64, String) {
    let original_input = input.to_owned();
    // Borrowed strings and keys point into this mutable input, so preserve the original separately
    // for the byte-identical tightBounds:false path.
    let mut bytes = input.as_bytes().to_vec();
    let mut parsed = parse_borrowed_value(&mut bytes, buffers).expect("valid stats JSON");
    let stats = parsed.as_object_mut().expect("stats must be an object");
    let num_records = stats
        .get("numRecords")
        .and_then(ValueAsScalar::as_u64)
        .expect("numRecords must be a non-negative integer");
    let already_wide = stats.get("tightBounds").and_then(ValueAsScalar::as_bool) == Some(false);
    let updated = if already_wide {
        original_input
    } else {
        stats.insert(
            "tightBounds".into(),
            simd_json::BorrowedValue::Static(simd_json::StaticNode::Bool(false)),
        );
        simd_json::serde::to_string(&parsed).expect("stats must serialize")
    };
    (num_records, updated)
}

fn set_tight_bounds(stats: &str, value: Option<bool>) -> String {
    let mut parsed: Value = serde_json::from_str(stats).expect("real stats JSON is valid");
    let object = parsed.as_object_mut().expect("stats must be an object");
    match value {
        Some(value) => {
            object.insert("tightBounds".to_owned(), Value::Bool(value));
        }
        None => {
            object.remove("tightBounds");
        }
    }
    serde_json::to_string(&parsed).expect("stats must serialize")
}

fn assert_parser_compatibility(fixtures: &[Fixture]) {
    // GIVEN: real narrow and wide stats and escaped strings.
    // WHEN: each parser decodes the same input before timing starts.
    // THEN: typed extraction and the dynamic stats object agree on supported inputs.
    let mut buffers = simd_buffers(&fixtures[1].stats);
    for input in fixtures
        .iter()
        .flat_map(|fixture| fixture.stats.iter())
        .map(String::as_str)
    {
        let serde_stats = parse_stats_serde_json(input);
        let simd_stats = parse_stats_simd_json_move(input, &mut buffers);
        assert_eq!(serde_stats.num_records, simd_stats.num_records);

        let serde_value: Value = serde_json::from_str(input).expect("valid stats JSON");
        let mut bytes = input.as_bytes().to_vec();
        let simd_value: Value = simd_json::serde::from_slice_with_buffers(&mut bytes, &mut buffers)
            .expect("valid stats JSON");
        assert_eq!(serde_value, simd_value);
    }

    let escaped = r#"{"numRecords":5,"unknown":"quote \" slash \\ snowman \u2603","nested":{"x":[true,null,3.25]}}"#;
    let serde_stats = parse_stats_serde_json(escaped);
    let simd_stats = parse_stats_simd_json_move(escaped, &mut buffers);
    assert_eq!(serde_stats.num_records, simd_stats.num_records);
    let serde_value: Value = serde_json::from_str(escaped).unwrap();
    let mut bytes = escaped.as_bytes().to_vec();
    let simd_value: Value =
        simd_json::serde::from_slice_with_buffers(&mut bytes, &mut buffers).unwrap();
    assert_eq!(serde_value, simd_value);

    let large_unknown =
        r#"{"numRecords":5,"unknown":18446744073709551616,"negative":-9223372036854775809}"#;
    let serde_stats: Stats = serde_json::from_str(large_unknown).unwrap();
    let mut bytes = large_unknown.as_bytes().to_vec();
    let simd_stats: Stats =
        simd_json::serde::from_slice_with_buffers(&mut bytes, &mut buffers).unwrap();
    assert_eq!(serde_stats.num_records, simd_stats.num_records);

    // GIVEN: an object with duplicate numRecords names.
    // WHEN: both typed deserializers read it.
    // THEN: both reject the duplicate field; the dynamic Value adapters agree on last-key-wins.
    let duplicate = r#"{"numRecords":2,"numRecords":7}"#;
    assert!(serde_json::from_str::<Stats>(duplicate).is_err());
    let mut bytes = duplicate.as_bytes().to_vec();
    assert!(simd_json::serde::from_slice_with_buffers::<Stats>(&mut bytes, &mut buffers).is_err());
    let serde_value: Value = serde_json::from_str(duplicate).unwrap();
    let mut bytes = duplicate.as_bytes().to_vec();
    let simd_value: Value =
        simd_json::serde::from_slice_with_buffers(&mut bytes, &mut buffers).unwrap();
    assert_eq!(serde_value, simd_value);

    // GIVEN: malformed stats and a non-integer numRecords.
    // WHEN: both implementations parse them.
    // THEN: both reject them, matching the callers' success/error contract.
    for input in [
        r#"{"numRecords":-1}"#,
        r#"{"numRecords":1.5}"#,
        r#"{"numRecords":18446744073709551616}"#,
        "{bad json",
    ] {
        assert!(serde_json::from_str::<Stats>(input).is_err());
        let mut bytes = input.as_bytes().to_vec();
        assert!(
            simd_json::serde::from_slice_with_buffers::<Stats>(&mut bytes, &mut buffers).is_err()
        );
    }
}

fn benchmark_scan_stats(c: &mut Criterion, fixtures: &[Fixture]) {
    let mut group = c.benchmark_group("scan_stats_typed");
    for fixture in fixtures {
        group.throughput(Throughput::Bytes(total_bytes(&fixture.stats)));
        let mut move_buffers = simd_buffers(&fixture.stats);
        group.bench_function(BenchmarkId::new("serde_json", fixture.name), |b| {
            b.iter(|| {
                let total = fixture
                    .stats
                    .iter()
                    .map(|input| parse_stats_serde_json(input).num_records)
                    .sum::<u64>();
                std::hint::black_box(total)
            })
        });
        group.bench_function(BenchmarkId::new("simd_json_move", fixture.name), |b| {
            b.iter(|| {
                let total = fixture
                    .stats
                    .iter()
                    .map(|input| parse_stats_simd_json_move(input, &mut move_buffers).num_records)
                    .sum::<u64>();
                std::hint::black_box(total)
            })
        });
        let mut preserve_buffers = simd_buffers(&fixture.stats);
        group.bench_function(
            BenchmarkId::new("simd_json_preserve_error_text", fixture.name),
            |b| {
                b.iter(|| {
                    let total = fixture
                        .stats
                        .iter()
                        .map(|input| {
                            parse_stats_simd_json_preserving_diagnostics(
                                input,
                                &mut preserve_buffers,
                            )
                            .num_records
                        })
                        .sum::<u64>();
                    std::hint::black_box(total)
                })
            },
        );
    }
    group.finish();
}

fn benchmark_dv_stats(c: &mut Criterion, fixtures: &[Fixture]) {
    let mut group = c.benchmark_group("dv_stats_parse_mutate");
    for fixture in fixtures {
        let base_stats = fixture.stats.iter().take(64).collect::<Vec<_>>();
        for (condition, values) in [
            (
                "already_false",
                base_stats
                    .iter()
                    .map(|stats| set_tight_bounds(stats, Some(false)))
                    .collect::<Vec<_>>(),
            ),
            (
                "rewrite_missing",
                base_stats
                    .iter()
                    .map(|stats| set_tight_bounds(stats, None))
                    .collect::<Vec<_>>(),
            ),
        ] {
            assert_dv_compatibility(&values);
            group.throughput(Throughput::Bytes(total_bytes(&values)));
            group.bench_function(
                BenchmarkId::new(format!("serde_json/{condition}"), fixture.name),
                |b| {
                    b.iter(|| {
                        let mut checksum = 0u64;
                        for input in &values {
                            let (num_records, output) = update_dv_stats_serde_json(input);
                            checksum = checksum
                                .wrapping_add(num_records)
                                .wrapping_add(output.len() as u64);
                        }
                        std::hint::black_box(checksum)
                    })
                },
            );
            let mut buffers = simd_buffers(&values);
            group.bench_function(
                BenchmarkId::new(format!("simd_json_preserve/{condition}"), fixture.name),
                |b| {
                    b.iter(|| {
                        let mut checksum = 0u64;
                        for input in &values {
                            let (num_records, output) =
                                update_dv_stats_simd_json(input, &mut buffers);
                            checksum = checksum
                                .wrapping_add(num_records)
                                .wrapping_add(output.len() as u64);
                        }
                        std::hint::black_box(checksum)
                    })
                },
            );
            let mut borrowed_buffers = simd_buffers(&values);
            group.bench_function(
                BenchmarkId::new(format!("simd_json_borrowed/{condition}"), fixture.name),
                |b| {
                    b.iter(|| {
                        let mut checksum = 0u64;
                        for input in &values {
                            let (num_records, output) =
                                update_dv_stats_simd_json_borrowed(input, &mut borrowed_buffers);
                            checksum = checksum
                                .wrapping_add(num_records)
                                .wrapping_add(output.len() as u64);
                        }
                        std::hint::black_box(checksum)
                    })
                },
            );
        }
    }
    group.finish();
}

fn assert_dv_compatibility(inputs: &[String]) {
    // GIVEN: real stats with tightBounds already false or absent.
    // WHEN: the existing and candidate paths validate and update them.
    // THEN: the record count and JSON meaning match; the already-false path preserves bytes.
    let mut buffers = simd_buffers(inputs);
    let mut borrowed_buffers = simd_buffers(inputs);
    for input in inputs {
        let serde = update_dv_stats_serde_json(input);
        let simd = update_dv_stats_simd_json(input, &mut buffers);
        let borrowed = update_dv_stats_simd_json_borrowed(input, &mut borrowed_buffers);
        assert_eq!(serde.0, simd.0);
        assert_eq!(serde.0, borrowed.0);
        if serde.1 == *input {
            assert_eq!(simd.1, *input);
            assert_eq!(borrowed.1, *input);
        } else {
            let serde_value: Value = serde_json::from_str(&serde.1).unwrap();
            let simd_value: Value = serde_json::from_str(&simd.1).unwrap();
            let borrowed_value: Value = serde_json::from_str(&borrowed.1).unwrap();
            assert_eq!(serde_value, simd_value);
            assert_eq!(serde_value, borrowed_value);
        }
    }
}

fn assert_dv_edge_case_compatibility() {
    let mut owned_buffers = simd_json::Buffers::new(256);
    let mut borrowed_buffers = simd_json::Buffers::new(256);
    let compatibility_fixtures = [
        (
            "escaped strings, nested values, and supported large numeric values",
            r#"{"numRecords":18446744073709551615,"unknown":"quote \" slash \\ snowman \u2603","nested":{"largePositive":18446744073709551615,"largeNegative":-9223372036854775808,"overflowPositive":18446744073709551616,"overflowNegative":-9223372036854775809,"ratio":0.125,"exponent":1.25e+100}}"#,
            true,
            true,
            true,
        ),
        (
            "duplicate keys expose record-count lookup differences",
            r#"{"numRecords":2,"numRecords":7,"unknown":1,"unknown":2}"#,
            true,
            true,
            true,
        ),
    ];
    for (
        name,
        input,
        expected_compatible,
        expected_owned_count_compatible,
        expected_borrowed_count_compatible,
    ) in compatibility_fixtures
    {
        let serde = update_dv_stats_serde_json(input);
        let simd = update_dv_stats_simd_json(input, &mut owned_buffers);
        let borrowed = update_dv_stats_simd_json_borrowed(input, &mut borrowed_buffers);
        assert_eq!(serde.0 == simd.0, expected_owned_count_compatible, "{name}");
        assert_eq!(
            serde.0 == borrowed.0,
            expected_borrowed_count_compatible,
            "{name}"
        );
        let serde_value: Value = serde_json::from_str(&serde.1).unwrap();
        let simd_value: Value = serde_json::from_str(&simd.1).unwrap();
        let borrowed_value: Value = serde_json::from_str(&borrowed.1).unwrap();
        let simd_compatible = serde_value == simd_value;
        let borrowed_compatible = serde_value == borrowed_value;
        assert_eq!(simd_compatible, expected_compatible, "{name}");
        assert_eq!(borrowed_compatible, expected_compatible, "{name}");
        if !simd_compatible || !borrowed_compatible || serde.0 != simd.0 || serde.0 != borrowed.0 {
            eprintln!(
                "known simd-json dynamic-value compatibility difference ({name}): serde_json_count={} simd_owned_count={} simd_borrowed_count={} serde_json={} simd_owned={} simd_borrowed={}",
                serde.0, simd.0, borrowed.0, serde.1, simd.1, borrowed.1
            );
        }
    }

    // big-int-as-float makes oversized integers compatible with serde_json's f64 representation.
    let out_of_range_integer = r#"{"numRecords":5,"large":18446744073709551616,"fraction":0.1}"#;
    let serde = update_dv_stats_serde_json(out_of_range_integer);
    let simd = update_dv_stats_simd_json(out_of_range_integer, &mut owned_buffers);
    let borrowed = update_dv_stats_simd_json_borrowed(out_of_range_integer, &mut borrowed_buffers);
    assert_eq!(serde.0, simd.0);
    assert_eq!(serde.0, borrowed.0);
    let serde_value: Value = serde_json::from_str(&serde.1).unwrap();
    let simd_value: Value = serde_json::from_str(&simd.1).unwrap();
    let borrowed_value: Value = serde_json::from_str(&borrowed.1).unwrap();
    assert_eq!(serde_value, simd_value);
    assert_eq!(serde_value, borrowed_value);
    let mut bytes = out_of_range_integer.as_bytes().to_vec();
    let parsed: Value = simd_json::serde::from_slice_with_buffers(&mut bytes, &mut owned_buffers)
        .expect("big-int-as-float parses oversized integers");
    assert!(parsed["large"].as_u64().is_none());

    // Dynamic parsing accepts these values, but the caller's unsigned-integer contract rejects
    // them.
    for input in [
        r#"{"numRecords":-1}"#,
        r#"{"numRecords":1.5}"#,
        r#"{"numRecords":18446744073709551616}"#,
    ] {
        let serde: Value = serde_json::from_str(input).unwrap();
        let mut bytes = input.as_bytes().to_vec();
        let borrowed = parse_borrowed_value(&mut bytes, &mut borrowed_buffers).unwrap();
        assert!(serde["numRecords"].as_u64().is_none());
        assert!(borrowed["numRecords"].as_u64().is_none());
    }
}

fn simd_json_stats_benchmarks(c: &mut Criterion) {
    let fixtures = load_fixtures();
    assert_parser_compatibility(&fixtures);
    assert_dv_edge_case_compatibility();
    benchmark_scan_stats(c, &fixtures);
    benchmark_dv_stats(c, &fixtures);
}

criterion_group!(benches, simd_json_stats_benchmarks);
criterion_main!(benches);

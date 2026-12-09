//! Query-planning benchmark comparing classic Delta tables with Adaptive Metadata Tree (AMT)
//! tables that hold the same logical data.
//!
//! The bench never generates data. Fixtures come from the ignored generator test in
//! `kernel/src/unit_test_utils/amt_planning.rs`. Each fixture directory holds a `fixture.json`
//! plus `classic/` and `amt/` table roots. Fixtures are discovered recursively under the bench
//! root, so nested ids such as `store_sales/10000/w23/leaf256/tail0` work.
//!
//! Before timing, every fixture is checked: both formats must load at the version `fixture.json`
//! names, or the fixture is dropped. Then every query is checked: selected files must match
//! `expected_paths` and agree between the two formats. A query that fails is skipped for both
//! formats. Every failure is listed in a summary at the end of the run.
//!
//! Benchmark ids: `tpcds/<fixture id>/<classic|amt>/snapshot` and
//! `tpcds/<fixture id>/<classic|amt>/<scan_warm|scan_fresh>/<query>`.
//!
//! Environment knobs:
//! - `AMT_BENCH_ROOT`: fixture root (default `<workspace>/target/amt-planning`).
//! - `AMT_BENCH_ONLY`: substring filter on fixture directory paths relative to the bench root (the
//!   generator's directory names), so a filtered or profiled run only pays setup (gate) cost for
//!   the fixtures it actually benchmarks.
//! - `AMT_BENCH_PHASES`: comma list of `snapshot`, `scan_warm`, `scan_fresh` (default: all).
//! - `AMT_BENCH_SAMPLES`: Criterion sample size, at least 10 (default 20).
//! - `AMT_BENCH_MEASUREMENT_SECS`: Criterion measurement time per benchmark (default 5).
//! - `AMT_BENCH_STATS`: `all` (default) or `predicate`. `predicate` requests struct stats output
//!   for only the query's predicate columns (`StatsOptions::struct_columns`), separating
//!   stats-output cost from planning cost. The correctness gate always runs with `all`. The mode is
//!   part of the criterion group name (`tpcds` vs `tpcds-predicate-stats`), so results of the two
//!   modes do not overwrite each other. Diagnostics honor the knob too, but the CSV has no mode
//!   column: keep per-mode copies under distinct names.
//! - `AMT_BENCH_DIAG=1`: run the diagnostic pass instead of timing. It writes
//!   `<root>/report/diagnostics.csv` and prints a summary table. Timed benchmarks are skipped
//!   because the diagnostic pass installs a process-wide tracing subscriber, which would skew
//!   timings.
//!
//! ```bash
//! # all cases
//! cargo bench -p delta_kernel --features adaptive-metadata-in-dev --bench amt_planning
//! # only AMT scans of the date_range query
//! cargo bench -p delta_kernel --features adaptive-metadata-in-dev --bench amt_planning -- \
//!   'tpcds/.*/amt/scan_warm/date_range'
//! # diagnostics (one pass, median of 5 runs per row)
//! AMT_BENCH_DIAG=1 cargo bench -p delta_kernel --features adaptive-metadata-in-dev \
//!   --bench amt_planning
//! ```
//!
//! Fixture generation, profiling, and the report tooling are documented in
//! `benchmarks/amt_planning/README.md`.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::Write as _;
use std::fs;
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use criterion::{BatchSize, Criterion};
use delta_kernel::expressions::{ColumnName, Expression, Predicate, PredicateRef, lit};
use delta_kernel::metrics::{MetricEvent, MetricsReporter, WithMetricsReporterLayer};
use delta_kernel::scan::state::ScanFile;
use delta_kernel::scan::{Scan, StatsOptions};
use delta_kernel::snapshot::{Snapshot, SnapshotRef};
use serde::Deserialize;
use serde_json::Value;
use test_utils::delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use test_utils::delta_kernel_default_engine::storage::store_from_url;
use test_utils::delta_kernel_default_engine::{DefaultEngine, DefaultEngineBuilder};
use url::Url;
use walkdir::WalkDir;

type BenchEngine = DefaultEngine<TokioMultiThreadExecutor>;

/// Runs per diagnostic row; the CSV reports the median of each metric.
const DIAG_RUNS: usize = 5;

// ============================================================
// Fixture contract (see the module docs)
// ============================================================

#[derive(Debug, Deserialize)]
struct FixtureFile {
    id: String,
    #[serde(default = "default_classic_path")]
    classic_path: String,
    #[serde(default = "default_amt_path")]
    amt_path: String,
    /// Table version both formats must load; `None` skips that half of the version gate.
    #[serde(default)]
    version: Option<u64>,
    #[serde(default)]
    columns: Vec<ColumnSpec>,
    #[serde(default)]
    queries: Vec<QuerySpec>,
}

fn default_classic_path() -> String {
    "classic/".to_string()
}

fn default_amt_path() -> String {
    "amt/".to_string()
}

#[derive(Debug, Deserialize)]
struct ColumnSpec {
    logical: String,
    #[serde(rename = "type")]
    data_type: String,
}

#[derive(Debug, Deserialize)]
struct QuerySpec {
    name: String,
    #[serde(default)]
    predicate: Vec<ClauseSpec>,
    expected_paths: Option<Vec<String>>,
}

/// One conjunct. Single-value ops read `value` (falling back to `lo`/`hi`), `between` reads
/// `lo` and `hi` inclusive.
#[derive(Debug, Deserialize)]
struct ClauseSpec {
    column: String,
    op: String,
    value: Option<Value>,
    lo: Option<Value>,
    hi: Option<Value>,
}

// ============================================================
// Loaded fixtures
// ============================================================

struct Fixture {
    id: String,
    /// Index 0 is classic, index 1 is AMT.
    tables: [Table; 2],
    queries: Vec<PreparedQuery>,
}

struct Table {
    label: &'static str,
    url: Url,
    engine: Arc<BenchEngine>,
}

struct PreparedQuery {
    name: String,
    predicate: Option<PredicateRef>,
    /// Logical column names the predicate references, for `AMT_BENCH_STATS=predicate`.
    columns: Vec<ColumnName>,
    /// Sorted expected file paths, if the fixture provides them.
    expected: Option<Vec<String>>,
    /// Cleared when the correctness gate fails; disabled queries are not benchmarked.
    enabled: bool,
}

impl Fixture {
    /// Loads one `fixture.json`, opens both tables, and runs the correctness gate. Fails when the
    /// snapshots fail to load or disagree on the version; failed queries are disabled and
    /// described in `failures`.
    fn load(
        json_path: &Path,
        executor: &Arc<TokioMultiThreadExecutor>,
        failures: &mut Vec<String>,
    ) -> Result<Self, Box<dyn Error>> {
        let dir = json_path
            .parent()
            .ok_or("fixture.json has no parent directory")?;
        let spec: FixtureFile = serde_json::from_slice(&fs::read(json_path)?)?;
        let tables = [
            Table::open("classic", &dir.join(&spec.classic_path), executor)?,
            Table::open("amt", &dir.join(&spec.amt_path), executor)?,
        ];

        let column_types: BTreeMap<&str, &str> = spec
            .columns
            .iter()
            .map(|c| (c.logical.as_str(), c.data_type.as_str()))
            .collect();
        let mut queries = Vec::with_capacity(spec.queries.len());
        for query in &spec.queries {
            match build_predicate(&query.predicate, &column_types) {
                Ok((predicate, columns)) => queries.push(PreparedQuery {
                    name: query.name.clone(),
                    predicate,
                    columns,
                    expected: query.expected_paths.clone().map(sorted),
                    enabled: true,
                }),
                Err(e) => failures.push(format!("{}/{}: {e}", spec.id, query.name)),
            }
        }

        let mut fixture = Fixture {
            id: spec.id,
            tables,
            queries,
        };
        fixture.gate(spec.version, failures)?;
        Ok(fixture)
    }

    /// Checks loaded versions across formats and against `fixture.json`, failing on a snapshot
    /// load failure or version mismatch, then checks every enabled query against
    /// `expected_paths` and across formats. A query mismatch disables that query for both
    /// formats.
    fn gate(
        &mut self,
        expected_version: Option<u64>,
        failures: &mut Vec<String>,
    ) -> Result<(), String> {
        let snapshots = self
            .tables
            .iter()
            .map(Table::snapshot)
            .collect::<Result<Vec<SnapshotRef>, _>>()
            .map_err(|e| format!("{}: snapshot load failed: {e}", self.id))?;
        let versions = (snapshots[0].version(), snapshots[1].version());
        let version_problem = if versions.0 != versions.1 {
            Some(format!(
                "formats loaded different versions: classic at {}, amt at {}",
                versions.0, versions.1
            ))
        } else if expected_version.is_some_and(|expected| versions.0 != expected) {
            Some(format!(
                "both formats at version {}, fixture.json expects {}",
                versions.0,
                expected_version.unwrap()
            ))
        } else {
            None
        };
        if let Some(problem) = version_problem {
            return Err(format!("{}: {problem}", self.id));
        }
        for query in self.queries.iter_mut().filter(|q| q.enabled) {
            if let Err(problem) = check_query(&self.tables, &snapshots, query) {
                query.enabled = false;
                failures.push(format!("{}/{}: {problem}", self.id, query.name));
            }
        }
        Ok(())
    }
}

impl Table {
    fn open(
        label: &'static str,
        dir: &Path,
        executor: &Arc<TokioMultiThreadExecutor>,
    ) -> Result<Self, Box<dyn Error>> {
        let dir = fs::canonicalize(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let url = Url::from_directory_path(&dir)
            .map_err(|()| format!("cannot build a table URL from {}", dir.display()))?;
        let store = store_from_url(&url)?;
        let engine = DefaultEngineBuilder::new(store)
            .with_task_executor(Arc::clone(executor))
            .build();
        Ok(Self {
            label,
            url,
            engine: Arc::new(engine),
        })
    }

    fn snapshot(&self) -> Result<SnapshotRef, Box<dyn Error>> {
        Ok(Snapshot::builder_for(self.url.as_str()).build(self.engine.as_ref())?)
    }
}

fn sorted(mut paths: Vec<String>) -> Vec<String> {
    paths.sort();
    paths
}

fn build_predicate(
    clauses: &[ClauseSpec],
    column_types: &BTreeMap<&str, &str>,
) -> Result<(Option<PredicateRef>, Vec<ColumnName>), String> {
    let columns: Vec<ColumnName> = clauses
        .iter()
        .map(|c| ColumnName::new([c.column.as_str()]))
        .collect();
    if clauses.is_empty() {
        return Ok((None, columns));
    }
    let predicates = clauses
        .iter()
        .map(|c| clause_predicate(c, column_types))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((Some(Arc::new(Predicate::and_from(predicates))), columns))
}

fn clause_predicate(
    clause: &ClauseSpec,
    column_types: &BTreeMap<&str, &str>,
) -> Result<Predicate, String> {
    let data_type = column_types
        .get(clause.column.as_str())
        .ok_or_else(|| format!("predicate references unknown column {}", clause.column))?;
    let column = || Expression::column([clause.column.as_str()]);
    let single = || {
        let value = clause
            .value
            .as_ref()
            .or(clause.lo.as_ref())
            .or(clause.hi.as_ref());
        literal(data_type, value)
    };
    match clause.op.as_str() {
        "eq" => Ok(column().eq(single()?)),
        "lt" => Ok(column().lt(single()?)),
        "le" => Ok(column().le(single()?)),
        "gt" => Ok(column().gt(single()?)),
        "ge" => Ok(column().ge(single()?)),
        "between" => {
            let lo = literal(data_type, clause.lo.as_ref())?;
            let hi = literal(data_type, clause.hi.as_ref())?;
            Ok(Predicate::and(column().ge(lo), column().le(hi)))
        }
        other => Err(format!("unsupported op {other} on {}", clause.column)),
    }
}

/// Builds a typed literal. Integer literals are range-checked against the column type.
fn literal(data_type: &str, value: Option<&Value>) -> Result<Expression, String> {
    let value = value.ok_or("predicate is missing a value")?;
    let as_integer = || {
        value
            .as_i64()
            .ok_or_else(|| format!("expected an integer literal, got {value}"))
    };
    match data_type {
        "int" | "integer" => {
            let v = i32::try_from(as_integer()?).map_err(|e| e.to_string())?;
            Ok(lit(v))
        }
        "long" => Ok(lit(as_integer()?)),
        "double" => value
            .as_f64()
            .map(lit)
            .ok_or_else(|| format!("expected a numeric literal, got {value}")),
        other => Err(format!("unsupported column type {other}")),
    }
}

// ============================================================
// Scans and the correctness gate
// ============================================================

fn build_scan(
    snapshot: &SnapshotRef,
    predicate: Option<PredicateRef>,
    stats: &StatsOptions,
) -> Result<Scan, Box<dyn Error>> {
    Ok(snapshot
        .clone()
        .scan_builder()
        .with_predicate(predicate)
        .with_stats(stats.clone())
        .build()?)
}

/// Consumes the whole metadata iterator and returns the number of batches.
fn consume_scan(scan: &Scan, table: &Table) -> Result<usize, Box<dyn Error>> {
    let mut batches = 0;
    for metadata in scan.scan_metadata(table.engine.as_ref())? {
        black_box(metadata?);
        batches += 1;
    }
    Ok(batches)
}

fn scan_once(
    table: &Table,
    snapshot: &SnapshotRef,
    predicate: Option<PredicateRef>,
    stats: &StatsOptions,
) -> Result<usize, Box<dyn Error>> {
    let scan = build_scan(snapshot, predicate, stats)?;
    consume_scan(&scan, table)
}

fn scan_paths(
    table: &Table,
    snapshot: &SnapshotRef,
    predicate: Option<PredicateRef>,
    stats: &StatsOptions,
) -> Result<Vec<String>, Box<dyn Error>> {
    let scan = build_scan(snapshot, predicate, stats)?;
    let mut paths: Vec<String> = Vec::new();
    for metadata in scan.scan_metadata(table.engine.as_ref())? {
        paths = metadata?.visit_scan_files(paths, |acc: &mut Vec<String>, file: ScanFile| {
            acc.push(file.path)
        })?;
    }
    Ok(sorted(paths))
}

fn check_query(
    tables: &[Table; 2],
    snapshots: &[SnapshotRef],
    query: &PreparedQuery,
) -> Result<(), String> {
    let run = |table: &Table, snapshot: &SnapshotRef| {
        // The gate always checks file selection with full stats output: the selected paths must
        // not depend on the requested stats columns.
        let gate_stats = StatsOptions::all_struct();
        scan_paths(table, snapshot, query.predicate.clone(), &gate_stats)
            .map_err(|e| format!("{} scan failed: {e}", table.label))
    };
    let classic = run(&tables[0], &snapshots[0])?;
    let amt = run(&tables[1], &snapshots[1])?;

    let mut problems = Vec::new();
    if let Some(expected) = &query.expected {
        for (label, paths) in [("classic", &classic), ("amt", &amt)] {
            if paths != expected {
                problems.push(diff_summary("expected", expected, label, paths));
            }
        }
    }
    if classic != amt {
        problems.push(diff_summary("classic", &classic, "amt", &amt));
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

fn diff_summary(left_label: &str, left: &[String], right_label: &str, right: &[String]) -> String {
    let left_set: BTreeSet<&str> = left.iter().map(String::as_str).collect();
    let right_set: BTreeSet<&str> = right.iter().map(String::as_str).collect();
    let only_left: Vec<&str> = left_set.difference(&right_set).copied().collect();
    let only_right: Vec<&str> = right_set.difference(&left_set).copied().collect();
    format!(
        "{left_label} has {} files, {right_label} has {}; only in {left_label}: {} (e.g. {:?}); \
         only in {right_label}: {} (e.g. {:?})",
        left.len(),
        right.len(),
        only_left.len(),
        only_left.iter().take(3).collect::<Vec<_>>(),
        only_right.len(),
        only_right.iter().take(3).collect::<Vec<_>>(),
    )
}

// ============================================================
// Criterion benchmarks
// ============================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Snapshot built from scratch each iteration.
    Snapshot,
    /// Prebuilt snapshot and one untimed prewarm scan; each iteration builds and consumes a scan.
    ScanWarm,
    /// Fresh snapshot built in setup (untimed); the timed body is the first scan.
    ScanFresh,
}

impl Phase {
    const ALL: [Phase; 3] = [Phase::Snapshot, Phase::ScanWarm, Phase::ScanFresh];

    fn name(self) -> &'static str {
        match self {
            Phase::Snapshot => "snapshot",
            Phase::ScanWarm => "scan_warm",
            Phase::ScanFresh => "scan_fresh",
        }
    }
}

/// Which struct stats columns a scan requests; see `AMT_BENCH_STATS` in the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StatsMode {
    All,
    Predicate,
}

fn stats_mode() -> StatsMode {
    match std::env::var("AMT_BENCH_STATS").as_deref() {
        Ok("predicate") => StatsMode::Predicate,
        Ok("all") | Ok("") | Err(_) => StatsMode::All,
        Ok(other) => panic!("unknown AMT_BENCH_STATS {other:?} (expected all|predicate)"),
    }
}

impl StatsMode {
    /// Criterion group holding this mode's results, so the modes never overwrite each other.
    fn group_name(self) -> &'static str {
        match self {
            StatsMode::All => "tpcds",
            StatsMode::Predicate => "tpcds-predicate-stats",
        }
    }

    /// The scan stats options for `query`: all indexed columns, or only the predicate's columns.
    fn options(self, query: &PreparedQuery) -> StatsOptions {
        match self {
            StatsMode::All => StatsOptions::all_struct(),
            StatsMode::Predicate => StatsOptions::struct_columns(query.columns.clone()),
        }
    }
}

fn bench_planning(
    criterion: &mut Criterion,
    fixtures: &[Fixture],
    phases: &[Phase],
    mode: StatsMode,
) {
    let mut group = criterion.benchmark_group(mode.group_name());
    for (fixture_idx, fixture) in fixtures.iter().enumerate() {
        // Alternate which format is timed first per fixture, so drift over the run (thermal,
        // cache state) does not systematically favor one format.
        let order = if fixture_idx % 2 == 0 { [0, 1] } else { [1, 0] };
        let enabled = || fixture.queries.iter().filter(|q| q.enabled);
        for &phase in phases {
            match phase {
                Phase::Snapshot => {
                    for t in order {
                        let table = &fixture.tables[t];
                        let id = format!("{}/{}/snapshot", fixture.id, table.label);
                        group.bench_function(id, |b| {
                            b.iter(|| black_box(table.snapshot().expect("snapshot build")))
                        });
                    }
                }
                Phase::ScanWarm => {
                    for query in enabled() {
                        for t in order {
                            let table = &fixture.tables[t];
                            let id =
                                format!("{}/{}/scan_warm/{}", fixture.id, table.label, query.name);
                            // Snapshot and prewarm run once per case, outside the timed
                            // routine: criterion calls the `bench_function` closure exactly
                            // once per matching benchmark.
                            let snapshot = table.snapshot().expect("snapshot build");
                            let stats = mode.options(query);
                            scan_once(table, &snapshot, query.predicate.clone(), &stats)
                                .expect("prewarm scan");
                            group.bench_function(id, |b| {
                                b.iter(|| {
                                    black_box(
                                        scan_once(
                                            table,
                                            &snapshot,
                                            query.predicate.clone(),
                                            &stats,
                                        )
                                        .expect("scan"),
                                    )
                                });
                            });
                        }
                    }
                }
                Phase::ScanFresh => {
                    for query in enabled() {
                        for t in order {
                            let table = &fixture.tables[t];
                            let id =
                                format!("{}/{}/scan_fresh/{}", fixture.id, table.label, query.name);
                            let stats = mode.options(query);
                            group.bench_function(id, |b| {
                                b.iter_batched(
                                    || table.snapshot().expect("snapshot build"),
                                    |snapshot| {
                                        black_box(
                                            scan_once(
                                                table,
                                                &snapshot,
                                                query.predicate.clone(),
                                                &stats,
                                            )
                                            .expect("scan"),
                                        )
                                    },
                                    BatchSize::PerIteration,
                                )
                            });
                        }
                    }
                }
            }
        }
    }
    group.finish();
}

fn criterion_from_env() -> Criterion {
    let samples = env_usize("AMT_BENCH_SAMPLES", 20).max(10);
    let measurement_secs = env_usize("AMT_BENCH_MEASUREMENT_SECS", 5);
    Criterion::default()
        .sample_size(samples)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(measurement_secs as u64))
        .configure_from_args()
}

// ============================================================
// Diagnostics (AMT_BENCH_DIAG=1)
// ============================================================

/// Collects every metric event emitted while the diagnostic pass runs. Operations call `take`
/// before and after each measurement so events are attributed to the operation that caused them.
#[derive(Debug, Default)]
struct DiagReporter {
    events: Mutex<Vec<MetricEvent>>,
}

impl MetricsReporter for DiagReporter {
    fn report(&self, event: MetricEvent) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(event);
    }
}

impl DiagReporter {
    fn take(&self) -> Vec<MetricEvent> {
        std::mem::take(&mut *self.events.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// Installs the reporter process-wide. Kernel's worker threads (the default engine's tokio
/// runtime) emit metrics too, so a thread-local subscriber would miss them.
fn install_diag_reporter() -> Arc<DiagReporter> {
    let reporter = Arc::new(DiagReporter::default());
    let subscriber = tracing_subscriber::registry().with_metrics_reporter_layer(reporter.clone());
    tracing::subscriber::set_global_default(subscriber)
        .expect("diagnostic pass installs the global subscriber once");
    reporter
}

type Sample = BTreeMap<String, f64>;

fn add(sample: &mut Sample, key: &str, value: f64) {
    *sample.entry(key.to_string()).or_default() += value;
}

fn ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1e3
}

fn aggregate(events: Vec<MetricEvent>, prefix: &str, sample: &mut Sample) {
    let mut put = |key: &str, value: f64| add(sample, &format!("{prefix}{key}"), value);
    for event in events {
        match event {
            MetricEvent::LogSegmentLoadSuccess(e) => {
                put("log_segment.duration_ms", ms(e.duration));
                put("log_segment.commit_files", e.num_commit_files as f64);
                put(
                    "log_segment.checkpoint_files",
                    e.num_checkpoint_files as f64,
                );
                put(
                    "log_segment.compaction_files",
                    e.num_compaction_files as f64,
                );
            }
            MetricEvent::ProtocolMetadataLoadSuccess(e) => {
                put("protocol_metadata.duration_ms", ms(e.duration));
            }
            MetricEvent::SnapshotBuildSuccess(e) => {
                put("snapshot_build.duration_ms", ms(e.duration));
            }
            MetricEvent::ScanMetadataCompleted(e) => {
                put("scan.duration_ms", ms(e.duration));
                put("scan.add_files_seen", e.num_add_files_seen as f64);
                put(
                    "scan.add_files_seen_delta",
                    e.num_add_files_seen_from_delta_files as f64,
                );
                put("scan.selected_files", e.num_selected_add_files as f64);
                put("scan.selected_bytes", e.selected_add_files_bytes as f64);
                put(
                    "scan.remove_files_seen_delta",
                    e.num_remove_files_seen_from_delta_files as f64,
                );
                put("scan.non_file_actions", e.num_non_file_actions as f64);
                put("scan.predicate_filtered", e.num_predicate_filtered as f64);
                put("scan.peak_hash_set_size", e.peak_hash_set_size as f64);
                put("scan.dedup_ms", ms(e.dedup_visitor_time));
                put("scan.action_transform_ms", ms(e.action_transform_time));
                put("scan.predicate_eval_ms", ms(e.predicate_eval_time));
            }
            MetricEvent::JsonReadCompleted(e) => {
                put("json.calls", 1.0);
                put("json.files", e.num_files as f64);
                put("json.bytes", e.bytes_read as f64);
            }
            MetricEvent::ParquetReadCompleted(e) => {
                put("parquet.calls", 1.0);
                put("parquet.files", e.num_files as f64);
                put("parquet.bytes", e.bytes_read as f64);
            }
            MetricEvent::StorageListCompleted(e) => {
                put("storage.list.calls", 1.0);
                put("storage.list.ms", ms(e.duration));
                put("storage.list.files", e.num_files as f64);
            }
            MetricEvent::StorageReadCompleted(e) => {
                put("storage.read.calls", 1.0);
                put("storage.read.ms", ms(e.duration));
                put("storage.read.files", e.num_files as f64);
                put("storage.read.bytes", e.bytes_read as f64);
            }
            _ => {}
        }
    }
}

fn diag_snapshot_run(table: &Table, reporter: &DiagReporter) -> Result<Sample, Box<dyn Error>> {
    reporter.take();
    let start = Instant::now();
    let snapshot = table.snapshot()?;
    let wall = start.elapsed();
    drop(snapshot);
    let mut sample = Sample::new();
    add(&mut sample, "wall.snapshot_build_ms", ms(wall));
    aggregate(reporter.take(), "", &mut sample);
    Ok(sample)
}

/// One scan measured at the caller boundaries. The `ScanMetadataCompleted` event excludes eager
/// AMT root work done inside `scan_metadata`, so the wall-clock split is the source of truth.
fn diag_scan_run(
    table: &Table,
    snapshot: &SnapshotRef,
    predicate: Option<PredicateRef>,
    stats: &StatsOptions,
    reporter: &DiagReporter,
) -> Result<Sample, Box<dyn Error>> {
    reporter.take();
    let start = Instant::now();
    let scan = build_scan(snapshot, predicate, stats)?;
    let builder_wall = start.elapsed();

    let start = Instant::now();
    let mut iter = scan.scan_metadata(table.engine.as_ref())?;
    let call_wall = start.elapsed();

    // Batches drop inside the timed loop, like `consume_scan`.
    let mut iter_wall = Duration::ZERO;
    loop {
        let start = Instant::now();
        let Some(metadata) = iter.next() else {
            iter_wall += start.elapsed();
            break;
        };
        drop(black_box(metadata?));
        iter_wall += start.elapsed();
    }

    let start = Instant::now();
    drop(iter);
    drop(scan);
    let drop_wall = start.elapsed();

    let mut sample = Sample::new();
    add(&mut sample, "wall.scan_builder_ms", ms(builder_wall));
    add(&mut sample, "wall.scan_metadata_call_ms", ms(call_wall));
    add(&mut sample, "wall.scan_iter_ms", ms(iter_wall));
    add(&mut sample, "wall.scan_drop_ms", ms(drop_wall));
    add(
        &mut sample,
        "wall.scan_total_ms",
        ms(builder_wall + call_wall + iter_wall + drop_wall),
    );
    aggregate(reporter.take(), "", &mut sample);
    Ok(sample)
}

fn diag_fresh_scan_run(
    table: &Table,
    predicate: Option<PredicateRef>,
    stats: &StatsOptions,
    reporter: &DiagReporter,
) -> Result<Sample, Box<dyn Error>> {
    reporter.take();
    let start = Instant::now();
    let snapshot = table.snapshot()?;
    let mut sample = Sample::new();
    add(
        &mut sample,
        "setup.wall.snapshot_build_ms",
        ms(start.elapsed()),
    );
    aggregate(reporter.take(), "setup.", &mut sample);
    sample.extend(diag_scan_run(table, &snapshot, predicate, stats, reporter)?);
    Ok(sample)
}

fn repeat(
    mut run: impl FnMut() -> Result<Sample, Box<dyn Error>>,
) -> Result<Vec<Sample>, Box<dyn Error>> {
    (0..DIAG_RUNS).map(|_| run()).collect()
}

fn median_sample(runs: &[Sample]) -> Sample {
    let keys: BTreeSet<&String> = runs.iter().flat_map(|r| r.keys()).collect();
    keys.into_iter()
        .map(|key| {
            let mut values: Vec<f64> = runs
                .iter()
                .map(|r| r.get(key).copied().unwrap_or(0.0))
                .collect();
            values.sort_by(f64::total_cmp);
            let mid = values.len() / 2;
            let median = if values.len().is_multiple_of(2) {
                (values[mid - 1] + values[mid]) / 2.0
            } else {
                values[mid]
            };
            (key.clone(), median)
        })
        .collect()
}

struct DiagRow {
    fixture: String,
    format: &'static str,
    phase: &'static str,
    query: String,
    sample: Sample,
}

fn push_row(
    rows: &mut Vec<DiagRow>,
    fixture: &Fixture,
    table: &Table,
    phase: Phase,
    query: &str,
    runs: Result<Vec<Sample>, Box<dyn Error>>,
) {
    match runs {
        Ok(runs) => rows.push(DiagRow {
            fixture: fixture.id.clone(),
            format: table.label,
            phase: phase.name(),
            query: query.to_string(),
            sample: median_sample(&runs),
        }),
        Err(e) => eprintln!(
            "diagnostics failed for {}/{}/{}/{}: {e}",
            fixture.id,
            table.label,
            phase.name(),
            query
        ),
    }
}

fn run_diagnostics(
    fixtures: &[Fixture],
    phases: &[Phase],
    mode: StatsMode,
    reporter: &DiagReporter,
) -> Vec<DiagRow> {
    let mut rows = Vec::new();
    for fixture in fixtures {
        for table in &fixture.tables {
            for &phase in phases {
                match phase {
                    Phase::Snapshot => {
                        let runs = repeat(|| diag_snapshot_run(table, reporter));
                        push_row(&mut rows, fixture, table, phase, "-", runs);
                    }
                    Phase::ScanWarm => {
                        for query in fixture.queries.iter().filter(|q| q.enabled) {
                            let stats = mode.options(query);
                            // Untimed snapshot build and prewarm; the prewarm events are discarded
                            // by the first `take` in `diag_scan_run`.
                            let runs = table.snapshot().and_then(|snapshot| {
                                scan_once(table, &snapshot, query.predicate.clone(), &stats)?;
                                repeat(|| {
                                    diag_scan_run(
                                        table,
                                        &snapshot,
                                        query.predicate.clone(),
                                        &stats,
                                        reporter,
                                    )
                                })
                            });
                            push_row(&mut rows, fixture, table, phase, &query.name, runs);
                        }
                    }
                    Phase::ScanFresh => {
                        for query in fixture.queries.iter().filter(|q| q.enabled) {
                            let stats = mode.options(query);
                            let runs = repeat(|| {
                                diag_fresh_scan_run(
                                    table,
                                    query.predicate.clone(),
                                    &stats,
                                    reporter,
                                )
                            });
                            push_row(&mut rows, fixture, table, phase, &query.name, runs);
                        }
                    }
                }
            }
        }
    }
    rows
}

fn write_csv(path: &Path, rows: &[DiagRow]) -> std::io::Result<()> {
    let columns: BTreeSet<&str> = rows
        .iter()
        .flat_map(|r| r.sample.keys().map(String::as_str))
        .collect();
    let mut out = String::from("fixture_id,format,phase,query");
    for column in &columns {
        out.push(',');
        out.push_str(column);
    }
    out.push('\n');
    for row in rows {
        write!(
            out,
            "{},{},{},{}",
            row.fixture, row.format, row.phase, row.query
        )
        .expect("writing to a String cannot fail");
        for column in &columns {
            out.push(',');
            if let Some(value) = row.sample.get(*column) {
                write!(out, "{value:.3}").expect("writing to a String cannot fail");
            }
        }
        out.push('\n');
    }
    fs::write(path, out)
}

fn print_diag_table(rows: &[DiagRow]) {
    println!(
        "{:<36} {:<8} {:<10} {:<12} {:>10} {:>10} {:>8} {:>8} {:>8} {:>8} {:>10}",
        "fixture",
        "format",
        "phase",
        "query",
        "wall_ms",
        "scan_ms",
        "json",
        "json_f",
        "pq_f",
        "st_read",
        "selected"
    );
    for row in rows {
        let value = |key: &str| row.sample.get(key).copied().unwrap_or(0.0);
        let wall = if row.phase == "snapshot" {
            value("wall.snapshot_build_ms")
        } else {
            value("wall.scan_total_ms")
        };
        println!(
            "{:<36} {:<8} {:<10} {:<12} {:>10.2} {:>10.2} {:>8.0} {:>8.0} {:>8.0} {:>8.0} {:>10.0}",
            row.fixture,
            row.format,
            row.phase,
            row.query,
            wall,
            value("scan.duration_ms"),
            value("json.calls"),
            value("json.files"),
            value("parquet.files"),
            value("storage.read.calls"),
            value("scan.selected_files"),
        );
    }
}

// ============================================================
// Setup and entry point
// ============================================================

fn bench_root() -> PathBuf {
    let root = std::env::var_os("AMT_BENCH_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../target/amt-planning"));
    fs::canonicalize(&root).unwrap_or(root)
}

/// Finds every `fixture.json` under `root`, skipping the table directories themselves.
fn discover_fixture_files(root: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = WalkDir::new(root)
        .max_depth(8)
        .into_iter()
        .filter_entry(|e| {
            e.depth() == 0
                || !matches!(
                    e.file_name().to_str(),
                    Some("classic" | "amt" | "_delta_log" | "report")
                )
        })
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_file() && e.file_name() == "fixture.json")
        .map(walkdir::DirEntry::into_path)
        .collect();
    found.sort();
    found
}

fn selected_phases() -> Vec<Phase> {
    match std::env::var("AMT_BENCH_PHASES") {
        Ok(list) => list
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| {
                Phase::ALL
                    .into_iter()
                    .find(|p| p.name() == name)
                    .unwrap_or_else(|| panic!("unknown AMT_BENCH_PHASES entry {name:?}"))
            })
            .collect(),
        Err(_) => Phase::ALL.to_vec(),
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_flag(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

fn main() {
    let root = bench_root();
    let diag = env_flag("AMT_BENCH_DIAG");
    let reporter = diag.then(install_diag_reporter);

    let fixture_files = discover_fixture_files(&root);
    let fixture_files = match std::env::var("AMT_BENCH_ONLY") {
        Ok(only) if !only.is_empty() => {
            let before = fixture_files.len();
            let filtered: Vec<PathBuf> = fixture_files
                .into_iter()
                .filter(|path| {
                    path.parent()
                        .and_then(|dir| dir.strip_prefix(&root).ok())
                        .is_some_and(|dir| dir.to_string_lossy().contains(&only))
                })
                .collect();
            println!(
                "amt_planning: AMT_BENCH_ONLY={only:?} kept {} of {before} fixtures",
                filtered.len()
            );
            filtered
        }
        _ => fixture_files,
    };
    if fixture_files.is_empty() {
        eprintln!(
            "amt_planning: no fixture.json found under {}",
            root.display()
        );
        eprintln!(
            "amt_planning: run the generator first (ignored test in \
             kernel/src/unit_test_utils/amt_planning.rs), or set AMT_BENCH_ROOT"
        );
        return;
    }

    let phases = selected_phases();
    let mode = stats_mode();
    let executor = Arc::new(
        TokioMultiThreadExecutor::new_owned_runtime(None, None).expect("create tokio runtime"),
    );
    let mut failures = Vec::new();
    let mut fixtures = Vec::new();
    for path in &fixture_files {
        match Fixture::load(path, &executor, &mut failures) {
            Ok(fixture) => fixtures.push(fixture),
            Err(e) => failures.push(format!("{}: {e}", path.display())),
        }
    }
    let enabled: usize = fixtures
        .iter()
        .map(|f| f.queries.iter().filter(|q| q.enabled).count())
        .sum();
    println!(
        "amt_planning: {} fixtures, {enabled} enabled query cases, phases {:?}, stats mode {:?}",
        fixtures.len(),
        phases.iter().map(|p| p.name()).collect::<Vec<_>>(),
        mode
    );

    if let Some(reporter) = &reporter {
        let rows = run_diagnostics(&fixtures, &phases, mode, reporter);
        let report_dir = root.join("report");
        fs::create_dir_all(&report_dir).expect("create report directory");
        let csv = report_dir.join("diagnostics.csv");
        write_csv(&csv, &rows).expect("write diagnostics.csv");
        print_diag_table(&rows);
        println!("amt_planning: wrote {}", csv.display());
        println!("amt_planning: AMT_BENCH_DIAG set, timed benchmarks skipped");
    } else {
        let mut criterion = criterion_from_env();
        bench_planning(&mut criterion, &fixtures, &phases, mode);
        criterion.final_summary();
    }

    if !failures.is_empty() {
        eprintln!(
            "\n!!! amt_planning: {} fixture/query case(s) FAILED the correctness gate and were \
             skipped for BOTH formats:",
            failures.len()
        );
        for failure in &failures {
            eprintln!("!!!   {failure}");
        }
    }
}

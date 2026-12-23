//! Run this example on a temporary table with
//! `cargo run -p delta_kernel --all-features --example connector_checkpoint`.
//! The fixture writes only to a temporary table. A connector supplies its own engine and snapshot.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;

use delta_kernel::arrow::array::Int32Array;
use delta_kernel::checkpoint::{
    CheckpointIneligibility, CheckpointMode, CheckpointOutcome, CheckpointSpec, SidecarOptions,
    V2CheckpointNaming, V2CheckpointOptions,
};
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::metrics::{
    CheckpointWriteOutcome, MetricEvent, MetricsReporter, WithMetricsReporterLayer,
};
use delta_kernel::schema::schema_ref;
use delta_kernel::transaction::Imperative;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::{Engine, Snapshot, SnapshotRef};
use test_utils::{insert_data, insert_data_and_load, test_table_setup_mt};
use tracing_subscriber::prelude::*;

#[derive(Debug, Default)]
struct Counters {
    reused: AtomicU64,
    written: AtomicU64,
    fallbacks: AtomicU64,
    already_exists: AtomicU64,
    skipped: AtomicU64,
    failures: AtomicU64,
    bytes_written: AtomicU64,
}

impl MetricsReporter for Counters {
    fn report(&self, event: MetricEvent) {
        let output = match event {
            MetricEvent::CheckpointWriteSuccess(e) => {
                match e.outcome {
                    CheckpointWriteOutcome::Written { stats } => {
                        self.reused.fetch_add(stats.num_reused_sidecars, Relaxed);
                        if e.fallback.is_some() {
                            self.fallbacks.fetch_add(1, Relaxed);
                        }
                    }
                    CheckpointWriteOutcome::Skipped(_) => {
                        self.skipped.fetch_add(1, Relaxed);
                    }
                    CheckpointWriteOutcome::AlreadyExists => {
                        self.already_exists.fetch_add(1, Relaxed);
                    }
                }
                e.output_stats
            }
            MetricEvent::CheckpointWriteFailure(e) => {
                self.failures.fetch_add(1, Relaxed);
                e.output_stats
            }
            _ => return,
        };
        // Work can occur even on failed calls. Count it once, from the event.
        self.written.fetch_add(output.num_sidecars_written, Relaxed);
        self.bytes_written.fetch_add(output.bytes_written, Relaxed);
    }
}

fn checkpoint(snapshot: &SnapshotRef, engine: &dyn Engine) -> delta_kernel::Result<SnapshotRef> {
    let sidecar_options = SidecarOptions::default();
    let checkpoint_summary = snapshot.reader().get_checkpoint_summary(engine)?;
    let mode = CheckpointMode::recommend(checkpoint_summary.as_deref(), &sidecar_options);
    let spec = CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
        sidecars: Some(sidecar_options),
        naming: V2CheckpointNaming::Classic,
        mode,
    });
    let result = snapshot.checkpoint(engine, &spec)?;
    if let Some(stats) = result.report.completed {
        println!(
            "{:?} at v{} with {} reused, {} new, {} bytes written, fallback {:?}",
            result.report.completed_mode(),
            result.snapshot.version(),
            stats.num_reused_sidecars,
            result.report.output.num_sidecars_written,
            result.report.output.bytes_written,
            result.report.fallback
        );
    } else {
        assert_eq!(result.outcome, CheckpointOutcome::AlreadyExists);
        println!(
            "Checkpoint already exists at v{}",
            result.snapshot.version()
        );
    }
    Ok(result.snapshot)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install once before building snapshots. If the app has a subscriber, add the layer there.
    let reporter = Arc::new(Counters::default());
    tracing_subscriber::registry()
        .with_metrics_reporter_layer(reporter.clone())
        .try_init()?;

    let (_dir, path, engine) = test_table_setup_mt()?;
    let table = create_table(
        &path,
        schema_ref! { nullable "id": INTEGER },
        "example",
        true,
    )
    .with_table_properties([
        ("delta.feature.v2Checkpoint", "supported"),
        ("delta.checkpointPolicy", "v2"),
        ("delta.enableRowTracking", "true"),
    ])
    .build(engine.as_ref())?
    .commit(engine.as_ref(), &FileSystemCommitter::new())?
    .unwrap_post_commit_snapshot();

    // The helper starts with Full, reuses one sidecar, then consolidates the two small ones.
    let mut snapshot = table;
    for id in 1..=3 {
        let (commit, _) = insert_data(
            &Imperative::default(),
            snapshot,
            &engine,
            vec![Arc::new(Int32Array::from(vec![id]))],
        )
        .await?;
        commit.unwrap_committed();
        let latest = Snapshot::builder_for(&path).build(engine.as_ref())?;
        snapshot = checkpoint(&latest, engine.as_ref())?;
    }
    let same = checkpoint(&snapshot, engine.as_ref())?;
    assert_eq!(reporter.fallbacks.load(Relaxed), 0);
    assert_eq!(reporter.reused.load(Relaxed), 1);
    assert_eq!(reporter.written.load(Relaxed), 3);
    assert_eq!(reporter.already_exists.load(Relaxed), 1);

    // A separate maintenance request at a newer version on this V2-capable table.
    let next = insert_data_and_load(
        &Imperative::default(),
        same,
        &engine,
        vec![Arc::new(Int32Array::from(vec![4]))],
    )
    .await?;
    let options = V2CheckpointOptions::with_sidecars(None);
    let full = next.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(options.clone()),
    )?;
    assert_eq!(full.outcome, CheckpointOutcome::Written);
    let updated = full.snapshot;
    assert_eq!(updated.version(), next.version());
    assert_eq!(reporter.written.load(Relaxed), 4);
    assert_eq!(reporter.reused.load(Relaxed), 1);
    assert_eq!(reporter.failures.load(Relaxed), 0);
    println!(
        "After full maintenance at v{}: {reporter:?}",
        updated.version()
    );
    // A job with a fixed resource budget can decline a full rewrite. Request an inline
    // layout here to demonstrate a deterministic skip, then retry with sidecars enabled.
    let (commit, _) = insert_data(
        &Imperative::default(),
        updated,
        &engine,
        vec![Arc::new(Int32Array::from(vec![5]))],
    )
    .await?;
    commit.unwrap_committed();
    let latest = Snapshot::builder_for(&path).build(engine.as_ref())?;
    let skipped = latest.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
            mode: CheckpointMode::IncrementalOnly,
            ..Default::default()
        }),
    )?;
    assert_eq!(
        skipped.outcome,
        CheckpointOutcome::Skipped(CheckpointIneligibility::SidecarsDisabled)
    );
    assert_eq!(reporter.skipped.load(Relaxed), 1);
    assert_eq!(reporter.written.load(Relaxed), 4);
    let result = latest.checkpoint(
        engine.as_ref(),
        &CheckpointSpec::UseCheckpointPolicy(V2CheckpointOptions {
            mode: CheckpointMode::IncrementalOnly,
            ..options
        }),
    )?;
    assert_eq!(result.outcome, CheckpointOutcome::Written);
    assert_eq!(result.report.completed.unwrap().num_reused_sidecars, 1);
    assert_eq!(reporter.failures.load(Relaxed), 0);
    println!("After strict reuse at v5, {reporter:?}");
    Ok(())
}

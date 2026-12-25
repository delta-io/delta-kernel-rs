//! Publish completion reports through the public snapshot API and real metrics tracing layer.

use std::sync::Arc;

use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::metrics::{MetricEvent, PublishOutcome, PublishPhaseOutcome, TableType};
use delta_kernel::{
    Engine, FilteredEngineData, KernelError, KernelResult, KernelResultIterator, LogPath, Snapshot,
};
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::{
    CapturingReporter, TestCatalogCommitter, TransactionTestHelper, add_staged_commit,
    engine_store_setup, install_thread_local_metrics_reporter, test_all_txn_modes,
};

use super::table_type::create_simple_table;

struct PublishingCommitter;

impl Committer for PublishingCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        TestCatalogCommitter.commit(engine, actions, metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        true
    }

    fn publish(&self, engine: &dyn Engine, metadata: PublishMetadata) -> KernelResult<()> {
        let storage = engine.storage_handler();
        for commit in metadata.commits_to_publish() {
            storage.copy_atomic(commit.location(), commit.published_location())?;
        }
        Ok(())
    }
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn publish_reports_success_and_repeated_call_no_op(
    helper: impl TransactionTestHelper,
) -> delta_kernel::Result<()> {
    // GIVEN: a catalog-managed table with a ratified staged commit at version 1.
    let (store, engine, table_url) = engine_store_setup("publish_metrics", None);
    create_simple_table(&helper, &engine, table_url.as_str(), true)?;
    let staged = add_staged_commit(
        table_url.as_str(),
        store.as_ref(),
        1,
        r#"{"commitInfo":{"timestamp":1,"inCommitTimestamp":1,"operation":"WRITE"}}"#.into(),
    )
    .await?;
    let staged_location = table_url
        .join("/")
        .and_then(|root| root.join(staged.as_ref()))
        .map_err(KernelError::from)?;
    let staged = LogPath::try_new(engine.storage_handler().head(&staged_location)?)?;
    let reporter = Arc::new(CapturingReporter::default());
    let _guard = install_thread_local_metrics_reporter(reporter.clone());
    let snapshot = Snapshot::builder_for(&table_url)
        .with_log_tail(vec![staged])
        .with_max_catalog_version(1)
        .build(&engine)?;

    // WHEN: publish the staged commit, then publish the returned snapshot again.
    let published = snapshot.publish(&engine, &PublishingCommitter)?;
    let repeated = published.publish(&engine, &PublishingCommitter)?;

    // THEN: report independent API calls with the batch and actual metadata lookup counts.
    assert_eq!(published.version(), 1);
    assert!(Arc::ptr_eq(&published, &repeated));
    let reports: Vec<_> = reporter
        .events()
        .into_iter()
        .filter_map(|event| match event {
            MetricEvent::PublishCompleted(event) => Some(event),
            _ => None,
        })
        .collect();
    let [success, no_op] = reports.as_slice() else {
        panic!("expected two publish reports: {reports:?}");
    };
    for report in [success, no_op] {
        report.ctx.assert_table_identity(&snapshot);
    }
    assert_eq!(success.outcome, PublishOutcome::Success);
    assert_eq!(success.table_type, TableType::CatalogManaged);
    assert_eq!(success.num_commits_submitted, 1);
    assert_eq!(success.num_metadata_lookups, 1);
    assert_eq!(
        success.committer_phase_metrics.unwrap().outcome,
        PublishPhaseOutcome::Success
    );
    assert_eq!(
        success
            .snapshot_reference_update_phase_metrics
            .unwrap()
            .outcome,
        PublishPhaseOutcome::Success
    );
    assert_eq!(no_op.outcome, PublishOutcome::NoOp);
    assert_eq!(no_op.num_commits_submitted, 0);
    assert_eq!(no_op.num_metadata_lookups, 0);
    assert_eq!(no_op.committer_phase_metrics, None);
    assert_eq!(
        no_op
            .snapshot_reference_update_phase_metrics
            .unwrap()
            .outcome,
        PublishPhaseOutcome::Success
    );
    assert_ne!(success.ctx.operation_id, no_op.ctx.operation_id);
    Ok(())
}

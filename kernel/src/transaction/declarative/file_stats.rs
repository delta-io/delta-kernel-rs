//! Collects file statistics from the rows written to a commit.

use delta_kernel_derive::{ToSchema, TryFromStructData};
use url::Url;

use crate::crc::{FileSizeHistogram, FileStatsDelta, checked_sum, size_to_u64};
use crate::expressions::struct_rows::{TryFromStructRows, push_batch};
use crate::expressions::{Expression, UnaryExpressionOp, col, column_name};
use crate::plans::ir::nodes::{Agg, StatsAgg};
use crate::plans::{PlanBuilder, RelationRef, ScopedPlanExecutor};
use crate::schema::{ToSchema as _, schema_ref};
use crate::{EngineData, FileMeta, KernelError, KernelResult, KernelResultIterator};

#[derive(Clone, Copy, Default)]
pub(super) struct FileTotals {
    pub(super) count: u64,
    pub(super) bytes: u64,
}

impl FileTotals {
    fn excluding(self, other: Self) -> KernelResult<Self> {
        let totals = self
            .count
            .checked_sub(other.count)
            .zip(self.bytes.checked_sub(other.bytes));
        totals
            .map(|(count, bytes)| Self { count, bytes })
            .ok_or_else(|| {
                KernelError::invalid_struct_data(
                    "Commit file statistics are smaller than the matched DV updates",
                )
            })
    }
}

#[derive(ToSchema, TryFromStructData)]
struct Histograms {
    adds: String,
    removes: String,
}

/// Writes the actions and gathers file counts and bytes in the read snapshot's histogram bins.
pub(super) fn write_commit(
    executor: &dyn ScopedPlanExecutor,
    actions: Vec<RelationRef>,
    path: &Url,
    boundaries: &[i64],
    dv_updates: FileTotals,
) -> KernelResult<(FileMeta, Option<FileStatsDelta>)> {
    let stats = [
        ("adds", column_name!("add.size")),
        ("removes", column_name!("remove.size")),
    ]
    .map(|(name, size)| {
        StatsAgg::new(
            name,
            Agg::FileSizeHistogram {
                size,
                boundaries: boundaries.to_vec(),
            },
        )
    });
    let plan = PlanBuilder::write_json_with_stats(
        actions.into_iter().map(PlanBuilder::relation_source),
        path.clone(),
        false,
        true,
        stats,
    )?
    .project(
        Expression::struct_from([
            col!("location"),
            col!("size"),
            col!("last_modified"),
            // EngineData list getters support string elements. Encode the histogram's LONG
            // arrays in the result row for transport to kernel.
            Expression::unary(UnaryExpressionOp::TO_JSON, col!("adds")),
            Expression::unary(UnaryExpressionOp::TO_JSON, col!("removes")),
        ]),
        schema_ref! { ..(FileMeta::schema_ref().fields()), ..(Histograms::schema_ref().fields()) },
    )?
    .build()?;
    read_write_result(
        executor.execute_plan(plan)?.into_data()?,
        boundaries,
        dv_updates,
    )
}

fn read_write_result(
    batches: impl KernelResultIterator<Box<dyn EngineData>>,
    boundaries: &[i64],
    dv_updates: FileTotals,
) -> KernelResult<(FileMeta, Option<FileStatsDelta>)> {
    let mut file = FileMeta::new_state();
    let mut histograms = Ok(Histograms::new_state());
    for batch in batches {
        let batch = batch?;
        push_batch::<FileMeta>(&mut file, batch.as_ref())?;
        histograms = histograms.and_then(|mut state| {
            push_batch::<Histograms>(&mut state, batch.as_ref())?;
            Ok(state)
        });
    }
    let file = FileMeta::finish(file)?;
    // The file already exists. A malformed statistics payload must not turn a successful
    // atomic write into a retry or prevent the catalog from ratifying the file.
    let stats = histograms
        .and_then(Histograms::finish)
        .and_then(|histograms| histogram_delta(histograms, boundaries, dv_updates))
        .inspect_err(|err| tracing::warn!(%err, "Ignoring invalid commit file statistics"))
        .ok();
    Ok((file, stats))
}

fn histogram_delta(
    result: Histograms,
    boundaries: &[i64],
    dv_updates: FileTotals,
) -> KernelResult<FileStatsDelta> {
    let (mut adds, added) = histogram_totals(&result.adds, boundaries)?;
    let (removes, removed) = histogram_totals(&result.removes, boundaries)?;
    // A DV replacement emits an add and remove for the same bytes. It has its own metric and
    // cancels in the net histogram.
    let added = added.excluding(dv_updates)?;
    let removed = removed.excluding(dv_updates)?;
    for (added, removed) in adds.file_counts.iter_mut().zip(removes.file_counts) {
        *added -= removed;
    }
    for (added, removed) in adds.total_bytes.iter_mut().zip(removes.total_bytes) {
        *added -= removed;
    }
    Ok(FileStatsDelta {
        gross_add_files: added.count,
        gross_remove_files: removed.count,
        gross_add_bytes: added.bytes,
        gross_remove_bytes: removed.bytes,
        net_histogram: Some(adds),
    })
}

fn histogram_totals(json: &str, expected: &[i64]) -> KernelResult<(FileSizeHistogram, FileTotals)> {
    let histogram: FileSizeHistogram = serde_json::from_str(json).map_err(|err| {
        KernelError::invalid_struct_data(format!("Invalid commit file size histogram: {err}"))
    })?;
    if histogram.sorted_bin_boundaries != expected
        || histogram.file_counts.len() != expected.len()
        || histogram.total_bytes.len() != expected.len()
    {
        return Err(KernelError::invalid_struct_data(
            "Commit file size histogram has unexpected bins",
        ));
    }
    let histogram = histogram.check_non_negative()?;
    let files = size_to_u64(checked_sum(
        "commit file count",
        histogram.file_counts.iter().copied(),
    )?)?;
    let bytes = size_to_u64(checked_sum(
        "commit file size",
        histogram.total_bytes.iter().copied(),
    )?)?;
    Ok((
        histogram,
        FileTotals {
            count: files,
            bytes,
        },
    ))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::*;
    use crate::Result;
    use crate::engine::sync::plan::SyncPlanExecutor;
    use crate::plans::PlanExecutor as _;
    use crate::schema::schema_ref;
    use crate::transaction::declarative::test_utils::stage_rows;

    #[test]
    fn histogram_overflow_fails_before_creating_the_commit_file() -> Result<()> {
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let file = tempdir.path().join("commit.json");
        let path = Url::from_file_path(&file).unwrap();
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = stage_rows(
            &executor,
            schema_ref! {
                nullable "add": { nullable "size": LONG },
                nullable "remove": { nullable "size": LONG },
            },
            [json!({"add":{"size":i64::MAX}}), json!({"add":{"size":8}})],
        )?;
        let error =
            write_commit(&executor, vec![rows], &path, &[0, 8], FileTotals::default()).unwrap_err();
        assert!(
            error.to_string().contains("byte total exceeds LONG"),
            "{error}"
        );
        assert!(!file.exists());
        Ok(())
    }

    const ONE_EIGHT_BYTE_FILE: &str =
        r#"{"sortedBinBoundaries":[0,8],"fileCounts":[0,1],"totalBytes":[0,8]}"#;

    #[rstest]
    #[case::malformed("malformed", FileTotals::default())]
    #[case::overflow_across_bins(
        r#"{"sortedBinBoundaries":[0,8],"fileCounts":[1,1],"totalBytes":[1,9223372036854775807]}"#,
        FileTotals::default()
    )]
    #[case::wrong_boundaries(
        r#"{"sortedBinBoundaries":[0,16],"fileCounts":[1,0],"totalBytes":[4,0]}"#,
        FileTotals::default()
    )]
    #[case::dv_count_exceeds_adds(ONE_EIGHT_BYTE_FILE, FileTotals { count: 2, bytes: 6 })]
    #[case::dv_bytes_exceed_removes(ONE_EIGHT_BYTE_FILE, FileTotals { count: 1, bytes: 8 })]
    fn invalid_histograms_preserve_the_written_file_metadata(
        #[case] adds: &str,
        #[case] dv_updates: FileTotals,
    ) -> KernelResult<()> {
        let executor = SyncPlanExecutor::default().get_scoped();
        let plan = PlanBuilder::values(
            schema_ref! { ..(FileMeta::schema_ref().fields()), ..(Histograms::schema_ref().fields()) },
            vec![vec![
                "memory:///commit.json".into(), 42i64.into(), 7i64.into(), adds.into(),
                r#"{"sortedBinBoundaries":[0,8],"fileCounts":[2,0],"totalBytes":[6,0]}"#.into(),
            ]],
        )?.build()?;
        let (file, stats) = read_write_result(
            executor.execute_plan(plan)?.into_data()?,
            &[0, 8],
            dv_updates,
        )?;
        assert_eq!(
            file,
            FileMeta::new(Url::parse("memory:///commit.json")?, 7, 42)
        );
        assert!(stats.is_none());
        Ok(())
    }

    #[test]
    fn commit_write_uses_existing_bins_and_subtracts_tombstones() -> Result<()> {
        // GIVEN: Adds and removes in different bins of a table's custom histogram.
        let tempdir = tempfile::tempdir().map_err(KernelError::from)?;
        let path = Url::from_file_path(tempdir.path().join("commit.json")).unwrap();
        let executor = SyncPlanExecutor::default().get_scoped();
        let rows = stage_rows(
            &executor,
            schema_ref! {
                nullable "add": { nullable "size": LONG },
                nullable "remove": { nullable "size": LONG },
            },
            [
                json!({"add":{"size":7}}),
                json!({"add":{"size":8}}),
                json!({"remove":{"size":8}}),
                json!({"remove":{"size":33}}),
            ],
        )?;

        // WHEN: The write evaluates both histograms over the actions it persists.
        let (file, stats) = write_commit(
            &executor,
            vec![rows],
            &path,
            &[0, 8, 32],
            FileTotals::default(),
        )?;

        // THEN: Gross counters include every action, and bins with only removes have negative
        // deltas.
        assert_eq!(file.location, path);
        let stats = stats.unwrap();
        assert_eq!(stats.gross_add_files, 2);
        assert_eq!(stats.gross_remove_files, 2);
        assert_eq!(stats.gross_add_bytes, 15);
        assert_eq!(stats.gross_remove_bytes, 41);
        let histogram = stats.net_histogram.unwrap();
        assert_eq!(histogram.sorted_bin_boundaries(), &[0, 8, 32]);
        assert_eq!(histogram.file_counts(), &[1, 0, -1]);
        assert_eq!(histogram.total_bytes(), &[7, 0, -33]);
        Ok(())
    }
}

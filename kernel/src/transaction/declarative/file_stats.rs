//! Collects file statistics from the rows written to a commit.

use delta_kernel_derive::{ToSchema, TryFromStructData};
use url::Url;

use crate::crc::{FileSizeHistogram, FileStatsDelta};
use crate::expressions::struct_rows::{TryFromStructRows, push_batch};
use crate::expressions::{Expression, UnaryExpressionOp, col, column_name};
use crate::plans::ir::nodes::{Agg, StatsAgg};
use crate::plans::{PlanBuilder, RelationRef, ScopedPlanExecutor};
use crate::schema::{ToSchema as _, schema_ref};
use crate::{EngineData, FileMeta, KernelError, KernelResult, KernelResultIterator};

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
    read_write_result(executor.execute_plan(plan)?.into_data()?, boundaries)
}

fn read_write_result(
    batches: impl KernelResultIterator<Box<dyn EngineData>>,
    boundaries: &[i64],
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
        .and_then(|histograms| histogram_delta(histograms, boundaries))
        .inspect_err(|err| tracing::warn!(%err, "Ignoring invalid commit file statistics"))
        .ok();
    Ok((file, stats))
}

fn histogram_delta(result: Histograms, boundaries: &[i64]) -> KernelResult<FileStatsDelta> {
    let (mut adds, gross_add_files, gross_add_bytes) = histogram_totals(&result.adds, boundaries)?;
    let (removes, gross_remove_files, gross_remove_bytes) =
        histogram_totals(&result.removes, boundaries)?;
    for (added, removed) in adds.file_counts.iter_mut().zip(removes.file_counts) {
        *added -= removed;
    }
    for (added, removed) in adds.total_bytes.iter_mut().zip(removes.total_bytes) {
        *added -= removed;
    }
    Ok(FileStatsDelta {
        gross_add_files,
        gross_remove_files,
        gross_add_bytes,
        gross_remove_bytes,
        net_histogram: Some(adds),
    })
}

fn histogram_totals(json: &str, expected: &[i64]) -> KernelResult<(FileSizeHistogram, u64, u64)> {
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
    let total = |bins: &[i64]| {
        bins.iter().try_fold(0u64, |total, &value| {
            total
                .checked_add(u64::try_from(value).map_err(|_| {
                    KernelError::invalid_struct_data("Negative commit file size histogram bin")
                })?)
                .ok_or_else(|| {
                    KernelError::invalid_struct_data("Commit file size histogram total overflow")
                })
        })
    };
    let files = total(&histogram.file_counts)?;
    let bytes = total(&histogram.total_bytes)?;
    Ok((histogram, files, bytes))
}

#[cfg(test)]
mod tests {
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
        let error = write_commit(&executor, vec![rows], &path, &[0, 8]).unwrap_err();
        assert!(
            error.to_string().contains("byte total exceeds LONG"),
            "{error}"
        );
        assert!(!file.exists());
        Ok(())
    }

    #[test]
    fn invalid_histograms_preserve_the_written_file_metadata() -> KernelResult<()> {
        let executor = SyncPlanExecutor::default().get_scoped();
        let plan = PlanBuilder::values(
            schema_ref! { ..(FileMeta::schema_ref().fields()), ..(Histograms::schema_ref().fields()) },
            vec![vec!["memory:///commit.json".into(), 42i64.into(), 7i64.into(), "malformed".into(), "{}".into()]],
        )?.build()?;
        let (file, stats) = read_write_result(executor.execute_plan(plan)?.into_data()?, &[0, 8])?;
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
        let (file, stats) = write_commit(&executor, vec![rows], &path, &[0, 8, 32])?;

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

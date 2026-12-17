//! Conflicts of a commit with a concurrent writer.
//!
//! When a commit conflicts, kernel lists the winning commits and returns them in a
//! [`ConflictView`]. Kernel checks only for its own landed attempt. The connector reads the
//! winners and decides whether to start a next attempt.

use std::slice;
use std::sync::LazyLock;

use crate::actions::COMMIT_INFO_NAME;
use crate::committer::WinningCommits;
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::path::ParsedLogPath;
use crate::schema::{ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use crate::utils::require;
use crate::{Engine, FileMeta, KernelError, KernelResult};

#[cfg(feature = "declarative-plans")]
mod file_changes;
mod view;
mod winner_facts;

#[cfg(test)]
mod tests;

#[cfg(feature = "declarative-plans")]
pub use file_changes::winner_file_columns;
pub use view::ConflictView;
pub use winner_facts::{DomainChange, MetadataChange, ProtocolChange, WinnerFacts};

/// Returns the commit file of the first winner if its `commitInfo.txnId` is `txn_id`.
///
/// Attempts that share a read snapshot target the same version, so only the first winner can be
/// a landed attempt. This assumes that committers honour `CommitMetadata::version`. Kernel reads
/// only `commitInfo.txnId` from the winner's JSON. A winner that holds `txn_id` and another
/// `txnId` is an error, because it may not be an attempt of the transaction.
pub(super) fn find_landed_winner(
    engine: &dyn Engine,
    winners: &WinningCommits,
    txn_id: &str,
) -> KernelResult<Option<FileMeta>> {
    let Some(winner) = winners.commits().first() else {
        return Ok(None);
    };
    let winner_path: ParsedLogPath = winner.log_path.clone().into();
    let files = slice::from_ref(&winner_path.location);
    let mut txn_ids = TxnIdVisitor::default();
    for actions in engine
        .json_handler()
        .read_json_files(files, TXN_ID_SCHEMA.clone(), None)?
    {
        txn_ids.visit_rows_of(actions?.as_ref())?;
    }
    if !txn_ids.0.iter().any(|id| id == txn_id) {
        return Ok(None);
    }
    require!(
        txn_ids.0.iter().all(|id| id == txn_id),
        KernelError::invalid_transaction_state(format!(
            "The winning commit at version {} holds this txnId and another txnId",
            winner.version
        ))
    );
    Ok(Some(winner_path.location))
}

static TXN_ID_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable COMMIT_INFO_NAME: {
        nullable "txnId": STRING,
    },
};

/// Collects the `commitInfo.txnId` values of the visited actions.
#[derive(Default)]
struct TxnIdVisitor(Vec<String>);

impl RowVisitor for TxnIdVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| TXN_ID_SCHEMA.leaves(None));
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            self.0.extend(getters[0].get_opt(row, "commitInfo.txnId")?);
        }
        Ok(())
    }
}

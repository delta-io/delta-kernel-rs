//! What a transaction read, as the engine declares it for conflict detection.

use delta_kernel_derive::internal_api;

use crate::{KernelError, KernelResult};

/// The reads of a transaction: the part of the table it read, and the app IDs whose `txn` version
/// it read. Set them with [`Transaction::set_reads`](super::Transaction::set_reads).
///
/// The default is [`ReadScope::WholeTable`], with no app IDs. A transaction that doesn't declare
/// its reads therefore fails closed: any winner change can conflict with it. A blind append
/// defaults to [`ReadScope::Nothing`] instead. Its
/// [`set_reads`](super::Transaction::set_reads) call returns an error for any other scope.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reads {
    /// The part of the table that the transaction read.
    scope: ReadScope,
    /// The app IDs whose `txn` version the transaction read.
    app_ids: Vec<String>,
}

impl Reads {
    /// Declares a read of `scope`, with no app IDs.
    pub fn new(scope: ReadScope) -> Self {
        Self {
            scope,
            app_ids: Vec::new(),
        }
    }

    /// The reads of a transaction that declares none. A blind append reads nothing, and any other
    /// transaction reads the whole table.
    pub(crate) fn undeclared(is_blind_append: bool) -> Self {
        Self::new(if is_blind_append {
            ReadScope::Nothing
        } else {
            ReadScope::WholeTable
        })
    }

    /// Adds the app IDs whose `txn` version the transaction read.
    pub fn with_app_ids(mut self, app_ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.app_ids.extend(app_ids.into_iter().map(Into::into));
        self
    }

    /// The part of the table that the transaction read.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn scope(&self) -> &ReadScope {
        &self.scope
    }

    /// The app IDs whose `txn` version the transaction read.
    #[internal_api]
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    pub(crate) fn app_ids(&self) -> &[String] {
        &self.app_ids
    }

    /// Fails unless a blind append declares `ReadScope::Nothing`.
    pub(crate) fn validate_declaration(&self, is_blind_append: bool) -> KernelResult<()> {
        if is_blind_append && self.scope != ReadScope::Nothing {
            return Err(KernelError::invalid_transaction_state(
                "A blind append reads nothing, so its read scope must be ReadScope::Nothing",
            ));
        }
        Ok(())
    }
}

/// The part of the table that a transaction read.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ReadScope {
    /// The transaction read the whole table. Any winner add or remove can conflict with it. See
    /// [`Reads`] for the default.
    #[default]
    WholeTable,
    /// The transaction read no files, for example a blind append. Its app IDs still apply.
    Nothing,
}

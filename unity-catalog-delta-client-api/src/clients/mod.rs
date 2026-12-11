use std::future::Future;

use crate::error::Result;
use crate::models::{LoadTableResponse, TableIdentifier, UpdateTableRequest};

#[cfg(any(test, feature = "test-utils"))]
mod in_memory;

#[cfg(any(test, feature = "test-utils"))]
pub use in_memory::{InMemoryUpdateTableClient, TableData};

/// Trait for committing new versions to a UC-managed Delta table via the
/// `update_table` endpoint.
///
/// Implementations are responsible for any retry logic on transient failures.
#[allow(async_fn_in_trait)]
pub trait UpdateTableClient: Send + Sync {
    /// Apply the typed `requirements + updates` payload atomically against `target`.
    ///
    /// An identical staged-commit replay may succeed or return
    /// [`crate::Error::CommitVersionAlreadyExists`], depending on the implementation. Callers must
    /// handle either outcome.
    async fn update_table(
        &self,
        target: &TableIdentifier,
        request: UpdateTableRequest,
    ) -> Result<()>;
}

/// A client for loading table metadata and commits tracked by UC.
///
/// Implementations are responsible for retries on transient failures.
pub trait LoadTableClient: Send + Sync {
    /// Loads table metadata and commits tracked by UC.
    ///
    /// The returned future is [`Send`] so it can be used in tasks that move between threads.
    ///
    /// The response contains the table's actual UUID. Callers loading a previously opened table
    /// must compare it with the opened UUID and reject a replacement before using its metadata or
    /// commits.
    ///
    /// For example, a caller opens `catalog.schema.orders` with UUID A. If the table is dropped
    /// and recreated with UUID B, a load by name returns B. The caller must reject that response
    /// because it describes a different table.
    fn load_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> impl Future<Output = Result<LoadTableResponse>> + Send;
}

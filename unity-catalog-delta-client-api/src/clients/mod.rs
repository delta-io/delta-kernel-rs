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
    /// `target` selects the table by name. `expected_table_uuid` is the identity the caller
    /// opened. Implementations must return the actual identity in the response metadata rather
    /// than substitute the expected UUID. Callers must compare the UUIDs and reject a replaced
    /// table before using its metadata or commits.
    ///
    /// For example, a caller opens `catalog.schema.orders` with UUID A. If the table is dropped
    /// and recreated with UUID B, a load by name returns B. The caller must reject that response
    /// because it describes a different table.
    fn load_table(
        &self,
        target: &TableIdentifier,
        expected_table_uuid: &str,
    ) -> impl Future<Output = Result<LoadTableResponse>> + Send;
}

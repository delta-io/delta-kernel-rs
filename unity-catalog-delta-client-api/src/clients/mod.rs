use crate::error::Result;
use crate::models::{LoadTableResponse, TableIdentifier, UpdateTableRequest};

#[cfg(any(test, feature = "test-utils"))]
mod in_memory;

#[cfg(any(test, feature = "test-utils"))]
pub use in_memory::{InMemoryUpdateTableClient, TableData};

/// A client for committing new versions to UC-managed Delta tables.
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

/// A client for loading UC table metadata and catalog-retained commits.
///
/// Implementations are responsible for retries on transient failures.
#[allow(async_fn_in_trait)]
pub trait LoadTableClient: Send + Sync {
    /// Loads the table metadata and catalog-retained commits.
    ///
    /// Catalog clients resolve `target` by name. `expected_table_uuid` is the identity the caller
    /// opened. Return the actual identity in the response metadata; callers must compare it with
    /// the expected UUID and reject a replaced table before using its commits.
    /// This method must not infer ratification by listing staged files.
    async fn load_table(
        &self,
        target: &TableIdentifier,
        expected_table_uuid: &str,
    ) -> Result<LoadTableResponse>;
}

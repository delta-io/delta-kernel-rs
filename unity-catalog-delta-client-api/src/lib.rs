//! Unity Catalog client API traits and wire models.
//!
//! [`LoadTableClient::load_table`] returns [`LoadTableResponse`] containing table metadata and
//! catalog-retained commits for callers to consume. [`UpdateTableClient`] submits commits.
//! The traits are independent; a `delta-kernel-unity-catalog` `UCCommitter` client implements both
//! and submits commits through [`UpdateTableClient::update_table`].
//!
//! Wire models also cover credentials, `/config`, table and staging-table creation, and metrics.
//! Concrete HTTP implementations live in `unity-catalog-delta-rest-client`.

pub mod clients;
pub mod credentials;
pub mod error;
pub mod models;

#[cfg(any(test, feature = "test-utils"))]
pub use clients::{InMemoryUpdateTableClient, TableData};
pub use clients::{LoadTableClient, UpdateTableClient};
pub use credentials::{CredentialsResponse, Operation, StorageCredential};
pub use error::{Error, Result};
pub use models::{
    CatalogConfig, Commit, CommitReport, CreateStagingTableRequest, CreateStagingTableResponse,
    CreateTableRequest, DeltaTableRequirement, DeltaTableUpdate, FileSizeHistogram,
    LoadTableResponse, MetricsReport, Protocol, ReportMetricsRequest, TableIdentifier,
    TableMetadata, UpdateTableRequest,
};

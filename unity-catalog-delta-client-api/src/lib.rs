//! Unity Catalog client API traits and wire models for the UC API
//! surface.
//!
//! This crate defines transport-agnostic [`LoadTableClient`] and [`UpdateTableClient`] traits,
//! plus serde-friendly wire models for the UC endpoints. Concrete HTTP implementations live in
//! `unity-catalog-delta-rest-client`. `delta-kernel-unity-catalog`'s `UCCommitter` dispatches
//! through [`UpdateTableClient`].
//!
//! Table loading is available through [`LoadTableClient`] or concrete REST methods.
//! Credential-vending and other table operations remain connector-driven: connectors call
//! concrete REST methods (or bring their own HTTP plumbing) and hand the responses to
//! `delta-kernel-unity-catalog` helpers.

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

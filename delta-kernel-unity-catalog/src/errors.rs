//! Error classification and diagnostics for UC operations.

use delta_kernel::{Error, KernelError as DeltaError, Result, Version};
use unity_catalog_delta_client_api::Error as ClientError;

#[derive(Debug, thiserror::Error)]
pub(crate) enum CatalogReadError {
    #[error("UC commit-history read failed: {0}")]
    Request(#[from] ClientError),
    #[error(
        "Catalog commit-history response identifies a different table: expected \
         '{expected_table_id}' but found '{actual_table_id}'"
    )]
    TableIdMismatch {
        expected_table_id: String,
        actual_table_id: String,
    },
    #[error("Catalog table-load response omitted latest-table-version")]
    MissingLatestVersion,
}

impl From<CatalogReadError> for Error {
    fn from(error: CatalogReadError) -> Self {
        match error {
            CatalogReadError::Request(ClientError::UnsupportedOperation(message)) => {
                DeltaError::unsupported(message).into()
            }
            error => DeltaError::CatalogReadError {
                source: Box::new(error),
            }
            .into(),
        }
    }
}

pub(crate) fn first_missing_version(error: Error, start_version: Version) -> Result<Version> {
    match &error {
        Error::Kernel(source) => match source.without_backtrace() {
            DeltaError::MissingVersion(version) => Ok(*version),
            DeltaError::EmptyLog | DeltaError::StartVersionNotFound { .. } => Ok(start_version),
            _ => Err(error),
        },
        _ => Err(error),
    }
}

pub(crate) fn missing_feature(feature: &str) -> DeltaError {
    DeltaError::generic(format!(
        "UC catalog-managed table requires the '{feature}' table feature"
    ))
}

pub(crate) fn missing_metadata_configuration() -> DeltaError {
    DeltaError::generic("UC catalog-managed table requires metadata configuration")
}

pub(crate) fn missing_property(key: &str) -> DeltaError {
    DeltaError::generic(format!(
        "UC catalog-managed table requires '{key}' in metadata configuration"
    ))
}

pub(crate) fn table_id_mismatch(expected: &str, actual: &str) -> DeltaError {
    DeltaError::generic(format!(
        "UC table ID mismatch: expected '{expected}' but found '{actual}'"
    ))
}

pub(crate) fn ict_not_enabled() -> DeltaError {
    DeltaError::generic("UC catalog-managed table requires 'delta.enableInCommitTimestamps=true'")
}

pub(crate) fn upgrade_downgrade_unsupported(direction: &str) -> DeltaError {
    DeltaError::generic(format!(
        "Table {direction} is not yet supported by the UCCommitter"
    ))
}

pub(crate) fn alter_table_unsupported(what: &str) -> DeltaError {
    DeltaError::generic(format!(
        "UCCommitter does not support commits that change the table {what}. \
         ALTER TABLE is not supported for catalog-managed tables."
    ))
}

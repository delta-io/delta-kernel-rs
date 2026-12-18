use thiserror::Error;

/// Errors for Unity Catalog client API traits.
///
/// This error type contains no HTTP-specific variants, allowing any backend
/// (REST, gRPC, in-memory, etc.) to implement the traits without pulling in
/// implementation-specific dependencies.
#[derive(Error, Debug)]
pub enum Error {
    /// The requested table was not found.
    #[error("Table not found: {0}")]
    TableNotFound(String),

    /// The catalog rejected a ratification request because the commit version was already ratified.
    #[error("Commit version {version} already exists")]
    CommitVersionConflict {
        /// The commit version submitted in the rejected request.
        version: i64,
    },

    /// The unpublished commit limit has been reached.
    /// The caller must publish pending commits before retrying.
    /// The payload is the maximum allowed when the backend supplies it.
    #[error(
        "Max unpublished commits exceeded{}",
        .0.map(|max| format!(" (max: {max})")).unwrap_or_default()
    )]
    MaxUnpublishedCommitsExceeded(Option<u16>),

    /// The requested operation is not supported.
    #[error("Operation not supported: {0}")]
    UnsupportedOperation(String),

    /// Authentication with Unity Catalog failed.
    #[error("Authentication failed")]
    AuthenticationFailed,

    /// The catalog service is temporarily unavailable.
    #[error("Service unavailable: {0}")]
    ServiceUnavailable(String),

    /// The request is malformed and must be corrected before submission.
    #[error("Invalid request: {0}")]
    InvalidRequest(String),

    /// A generic error with a descriptive message.
    #[error("{0}")]
    Generic(String),
}

/// A type alias for [`Result`] using [`enum@Error`].
///
/// [`Result`]: std::result::Result
pub type Result<T> = std::result::Result<T, Error>;

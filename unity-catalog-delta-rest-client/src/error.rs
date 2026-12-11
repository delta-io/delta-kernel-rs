use std::result;

use reqwest::Error as ReqwestError;
use reqwest::header::InvalidHeaderValue;
use serde_json::Error as JsonError;
use thiserror::Error;
use unity_catalog_delta_client_api::Error as CatalogError;
use url::ParseError;

/// REST-specific errors for the Unity Catalog client.
///
/// API-level errors (table not found, auth failures, etc.) are wrapped in the
/// [`Api`](Error::Api) variant, keeping them in sync with `unity_catalog_delta_client_api::Error`
/// without duplicating variants.
#[derive(Error, Debug)]
pub enum Error {
    /// A transport-agnostic API error.
    #[error(transparent)]
    Api(#[from] CatalogError),

    /// An HTTP request failed.
    #[error("HTTP request failed: {0}")]
    Http(#[from] ReqwestError),

    /// An invalid HTTP header value was provided.
    #[error("Invalid header value: {0}")]
    InvalidHeaderValue(#[from] InvalidHeaderValue),

    /// A URL could not be parsed.
    #[error("URL parse error: {0}")]
    UrlParse(#[from] ParseError),

    /// JSON serialization or deserialization failed.
    #[error("Serialization error: {0}")]
    Serialization(#[from] JsonError),

    /// The server returned a non-success HTTP status code.
    #[error("HTTP error (status {status}): {message}")]
    HttpStatusError { status: u16, message: String },

    /// The client configuration is invalid.
    #[error("Invalid configuration: {0}")]
    InvalidConfiguration(String),

    /// All retry attempts have been exhausted.
    #[error("Max retries exceeded")]
    MaxRetriesExceeded,
}

/// A type alias for [`Result`] using [`enum@Error`].
///
/// [`Result`]: std::result::Result
pub type Result<T> = result::Result<T, Error>;

impl From<Error> for CatalogError {
    fn from(e: Error) -> Self {
        match e {
            Error::Api(api_err) => api_err,
            e => CatalogError::Generic(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use unity_catalog_delta_client_api::Error as CatalogError;

    use super::*;

    #[test]
    fn from_error_unwraps_api_variant() {
        let api_err = CatalogError::TableNotFound("t1".into());
        let rest_err = Error::Api(api_err);
        assert!(matches!(
            CatalogError::from(rest_err),
            CatalogError::TableNotFound(msg) if msg == "t1"
        ));

        let rest_err = Error::Api(CatalogError::AuthenticationFailed);
        assert!(matches!(
            CatalogError::from(rest_err),
            CatalogError::AuthenticationFailed
        ));
    }

    #[rstest]
    #[case(Some(5), "Max unpublished commits exceeded (max: 5)")]
    #[case(None, "Max unpublished commits exceeded")]
    fn from_error_preserves_unpublished_commit_limit(
        #[case] limit: Option<u16>,
        #[case] message: &str,
    ) {
        let rest_err = Error::Api(CatalogError::MaxUnpublishedCommitsExceeded(limit));
        let api_err = CatalogError::from(rest_err);
        assert_eq!(api_err.to_string(), message);
        assert!(matches!(
            api_err,
            CatalogError::MaxUnpublishedCommitsExceeded(actual)
                if actual == limit
        ));
    }

    #[test]
    fn from_error_maps_rest_only_variants_to_generic() {
        let api_err = CatalogError::from(Error::MaxRetriesExceeded);
        assert!(
            matches!(api_err, CatalogError::Generic(ref msg) if msg == "Max retries exceeded"),
            "unexpected: {api_err:?}"
        );

        let api_err = CatalogError::from(Error::InvalidConfiguration("bad".into()));
        assert!(
            matches!(api_err, CatalogError::Generic(ref msg) if msg == "Invalid configuration: bad"),
            "unexpected: {api_err:?}"
        );
    }
}

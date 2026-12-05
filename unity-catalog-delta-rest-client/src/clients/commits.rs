use reqwest::StatusCode;
use serde::Deserialize;
use tracing::instrument;
use unity_catalog_delta_client_api::{
    DeltaTableUpdate, TableIdentifier, UpdateTableClient, UpdateTableRequest,
};
use url::Url;

use crate::config::ClientConfig;
use crate::error::Error;
use crate::http::{build_http_client, handle_empty_response};

/// REST implementation of [`UpdateTableClient`].
#[derive(Debug)]
pub struct UCUpdateTableRestClient {
    http_client: reqwest::Client,
    base_url: Url,
}

impl UCUpdateTableRestClient {
    /// Create from config.
    pub fn new(config: ClientConfig) -> crate::error::Result<Self> {
        Ok(Self {
            http_client: build_http_client(&config)?,
            base_url: config.workspace_url.clone(),
        })
    }

    /// Create from an existing reqwest client and config.
    pub fn with_http_client(http_client: reqwest::Client, config: ClientConfig) -> Self {
        Self {
            base_url: config.workspace_url.clone(),
            http_client,
        }
    }
}

impl UpdateTableClient for UCUpdateTableRestClient {
    #[instrument(skip(self))]
    async fn update_table(
        &self,
        target: &TableIdentifier,
        request: UpdateTableRequest,
    ) -> unity_catalog_delta_client_api::Result<()> {
        let mut submitted_versions = request.updates.iter().filter_map(|update| match update {
            DeltaTableUpdate::AddCommit { commit } => Some(commit.version),
            _ => None,
        });
        let submitted_version = match (submitted_versions.next(), submitted_versions.next()) {
            (Some(version), None) => Some(version),
            _ => None,
        };
        let result: crate::error::Result<()> = async {
            let path = format!(
                "delta/v1/catalogs/{}/schemas/{}/tables/{}",
                target.catalog, target.schema, target.table
            );
            let url = self.base_url.join(&path)?;

            // Single attempt. A lost response can hide acceptance. Leave resubmission to the
            // transaction layer.
            let response = self.http_client.post(url).json(&request).send().await?;
            handle_empty_response(response).await
        }
        .await;
        result.map_err(|error| match (&error, submitted_version) {
            // Check object shape separately; typed parsing also rejects duplicate error/type keys.
            (Error::HttpStatusError { status, message }, Some(version))
                if *status == StatusCode::CONFLICT.as_u16()
                    && serde_json::from_str::<serde_json::Value>(message).is_ok_and(|body| {
                        body.get("error").is_some_and(serde_json::Value::is_object)
                    })
                    && serde_json::from_str::<DeltaErrorResponse>(message).is_ok_and(|body| {
                        body.error.error_type == "CommitVersionConflictException"
                    }) =>
            {
                unity_catalog_delta_client_api::Error::CommitVersionAlreadyExists { version }
            }
            // The update-table API uses HTTP 429 ResourceExhaustedException for a full
            // unpublished-commit queue; ordinary throttling uses TooManyRequestsException.
            // https://github.com/unitycatalog/unitycatalog/blob/main/api/delta.yaml
            (Error::HttpStatusError { status, message }, _)
                if *status == StatusCode::TOO_MANY_REQUESTS.as_u16()
                    && serde_json::from_str::<DeltaErrorResponse>(message).is_ok_and(|body| {
                        body.error.error_type == "ResourceExhaustedException"
                    }) =>
            {
                unity_catalog_delta_client_api::Error::MaxUnpublishedCommitsExceeded(None)
            }
            _ => error.into(),
        })
    }
}

#[derive(Deserialize)]
struct DeltaErrorResponse {
    error: DeltaError,
}

#[derive(Deserialize)]
struct DeltaError {
    #[serde(rename = "type")]
    error_type: String,
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use unity_catalog_delta_client_api::{Commit, DeltaTableUpdate, Error};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    #[tokio::test]
    async fn update_table_reports_full_commit_queue() {
        let error = update_table_error(
            429,
            r#"{"error":{"type":"ResourceExhaustedException","code":429,"message":"Full"}}"#,
        )
        .await;

        assert!(matches!(error, Error::MaxUnpublishedCommitsExceeded(None)));
    }

    #[rstest]
    #[case::rate_limit(
        429,
        r#"{"error":{"type":"TooManyRequestsException","code":429,"message":"Slow down"}}"#
    )]
    #[case::unknown_type(429, r#"{"error":{"type":"UnknownException"}}"#)]
    #[case::missing_type(429, r#"{"error":{"message":"ResourceExhaustedException"}}"#)]
    #[case::invalid_type(429, r#"{"error":{"type":429}}"#)]
    #[case::non_json(429, "Too many requests")]
    #[case::malformed_json(429, "{\"error\":")]
    #[case::wrong_status(400, r#"{"error":{"type":"ResourceExhaustedException"}}"#)]
    #[case::requirement_conflict(409, r#"{"error":{"type":"UpdateRequirementConflictException"}}"#)]
    #[case::generic_conflict(409, r#"{"error":{"type":"AlreadyExistsException"}}"#)]
    #[case::wrong_conflict_status(
        400,
        r#"{"error":{"type":"CommitVersionConflictException","code":409}}"#
    )]
    #[case::missing_conflict_type(409, r#"{"error":{"message":"CommitVersionConflictException"}}"#)]
    #[case::invalid_conflict_type(409, r#"{"error":{"type":409}}"#)]
    #[case::malformed_conflict(409, "not JSON")]
    #[case::positional_inner(409, r#"{"error":["CommitVersionConflictException"]}"#)]
    #[case::positional_outer(409, r#"[{"type":"CommitVersionConflictException"}]"#)]
    #[case::positional_both(409, r#"[["CommitVersionConflictException"]]"#)]
    #[case::duplicate_error(
        409,
        r#"{"error":{"type":"Other"},"error":{"type":"CommitVersionConflictException"}}"#
    )]
    #[case::duplicate_type(
        409,
        r#"{"error":{"type":"Other","type":"CommitVersionConflictException"}}"#
    )]
    #[tokio::test]
    async fn update_table_preserves_unrecognized_error(#[case] status: u16, #[case] body: &str) {
        let error = update_table_error(status, body).await;

        assert!(matches!(
            error,
            Error::Generic(message) if message == format!("HTTP error (status {status}): {body}")
        ));
    }

    async fn update_table_error(status: u16, body: &str) -> Error {
        update_table_error_with_versions(status, body, &[1]).await
    }

    #[tokio::test]
    async fn version_conflict_uses_submitted_version_without_reading_history() {
        let error = update_table_error_with_versions(
            409,
            r#"{"error":{"type":"CommitVersionConflictException","message":"opaque"}}"#,
            &[7],
        )
        .await;
        assert!(matches!(
            error,
            Error::CommitVersionAlreadyExists { version: 7 }
        ));
    }

    #[rstest]
    #[case::no_commit(vec![])]
    #[case::ambiguous_commits(vec![1, 2])]
    #[tokio::test]
    async fn conflict_without_one_submitted_version_remains_unclassified(
        #[case] versions: Vec<i64>,
    ) {
        let error = update_table_error_with_versions(
            409,
            r#"{"error":{"type":"CommitVersionConflictException"}}"#,
            &versions,
        )
        .await;
        assert!(matches!(error, Error::Generic(_)));
    }

    async fn update_table_error_with_versions(status: u16, body: &str, versions: &[i64]) -> Error {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/default/tables/table",
            ))
            .respond_with(ResponseTemplate::new(status).set_body_string(body))
            .expect(1)
            .mount(&server)
            .await;

        let config = ClientConfig::build(server.uri(), "test-token")
            .build()
            .unwrap();
        let client = UCUpdateTableRestClient::new(config).unwrap();
        let request = UpdateTableRequest {
            requirements: vec![],
            updates: versions
                .iter()
                .map(|version| DeltaTableUpdate::AddCommit {
                    commit: Commit::new(*version, 100, "commit.json", 10, 100),
                })
                .collect(),
        };

        client
            .update_table(&TableIdentifier::new("main", "default", "table"), request)
            .await
            .unwrap_err()
    }
}

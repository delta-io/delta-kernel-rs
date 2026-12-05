use unity_catalog_delta_client_api::{
    LoadTableClient, LoadTableResponse, Result, TableIdentifier, UpdateTableClient,
    UpdateTableRequest,
};

use super::{UCDeltaTableClient, UCUpdateTableRestClient};

/// Combines separate REST clients for use by a UC committer.
///
/// Table loads use the read client's configured retries. Commit submissions make one request.
#[derive(Debug)]
pub struct UCClientAdapter {
    load_table_client: UCDeltaTableClient,
    update_table_client: UCUpdateTableRestClient,
}

impl UCClientAdapter {
    /// Combines the table loader and commit client, preserving their configurations.
    ///
    /// Configure the loader with `ClientConfigBuilder::with_max_retries(0)` to leave read retries
    /// to the caller. Both clients must address the same catalog with the intended credentials.
    pub fn new(
        load_table_client: UCDeltaTableClient,
        update_table_client: UCUpdateTableRestClient,
    ) -> Self {
        Self {
            load_table_client,
            update_table_client,
        }
    }
}

impl LoadTableClient for UCClientAdapter {
    async fn load_table(
        &self,
        target: &TableIdentifier,
        expected_table_uuid: &str,
    ) -> Result<LoadTableResponse> {
        LoadTableClient::load_table(&self.load_table_client, target, expected_table_uuid).await
    }
}

impl UpdateTableClient for UCClientAdapter {
    async fn update_table(
        &self,
        target: &TableIdentifier,
        request: UpdateTableRequest,
    ) -> Result<()> {
        self.update_table_client.update_table(target, request).await
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use unity_catalog_delta_client_api::{Commit, DeltaTableUpdate, Error};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::config::ClientConfig;

    #[rstest]
    #[case::complete(Some(7))]
    #[case::missing_bound(None)]
    #[tokio::test]
    async fn combined_client_delegates_loads_and_updates(
        #[case] latest_version: Option<i64>,
        #[values("expected-uuid", "replacement-uuid")] actual_table_uuid: &str,
    ) {
        // GIVEN: catalog names need URL encoding and the catalog may identify a replacement table.
        let server = MockServer::start().await;
        let commits = vec![Commit::new(
            7,
            7000,
            "00000000000000000007.uuid.json",
            123,
            7001,
        )];
        let mut response = serde_json::json!({
            "metadata": {
                "etag": "e1", "table-type": "MANAGED", "table-uuid": actual_table_uuid,
                "location": "memory:///table/", "created-time": 1, "updated-time": 2,
                "columns": {"type": "struct", "fields": []}, "properties": {},
                "last-commit-version": 5
            },
            "commits": commits,
        });
        if let Some(version) = latest_version {
            response["latest-table-version"] = version.into();
        }
        Mock::given(method("GET"))
            .and(path(concat!(
                "/api/2.1/unity-catalog/delta/v1/catalogs/catalog%2Fa/",
                "schemas/schema%20b/tables/table%3Fc"
            )))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .expect(1)
            .mount(&server)
            .await;
        let config = ClientConfig::build(server.uri(), "test-token")
            .with_max_retries(0)
            .build()
            .unwrap();
        let client = UCClientAdapter::new(
            UCDeltaTableClient::new(config.clone()).unwrap(),
            UCUpdateTableRestClient::new(config).unwrap(),
        );

        Mock::given(method("POST"))
            .and(path(
                "/api/2.1/unity-catalog/delta/v1/catalogs/catalog/schemas/schema/tables/table",
            ))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let request = UpdateTableRequest::new(
            vec![],
            vec![DeltaTableUpdate::AddCommit {
                commit: Commit::new(8, 8000, "00000000000000000008.uuid.json", 123, 8001),
            }],
        )
        .unwrap();

        // WHEN: the adapter submits a commit and resolves the table by name.
        client
            .update_table(&TableIdentifier::new("catalog", "schema", "table"), request)
            .await
            .unwrap();
        let result = client
            .load_table(
                &TableIdentifier::new("catalog/a", "schema b", "table?c"),
                "expected-uuid",
            )
            .await;

        // THEN: return the full response, including the actual identity and optional version.
        let loaded = result.unwrap();
        assert_eq!(loaded.metadata.table_uuid, actual_table_uuid);
        assert_eq!(loaded.latest_table_version, latest_version);
        assert_eq!(loaded.commits, commits);
    }

    #[rstest]
    #[case::server_error(503, "Unavailable")]
    #[case::malformed_success(200, "not JSON")]
    #[case::missing_table(404, "Table missing")]
    #[tokio::test]
    async fn load_table_errors_are_returned_without_retry(#[case] status: u16, #[case] body: &str) {
        // GIVEN: a table endpoint returns a server error, malformed JSON, or a missing table.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(status).set_body_string(body))
            .expect(1)
            .mount(&server)
            .await;
        let config = ClientConfig::build(server.uri(), "test-token")
            .with_max_retries(0)
            .build()
            .unwrap();
        let client = UCClientAdapter::new(
            UCDeltaTableClient::new(config.clone()).unwrap(),
            UCUpdateTableRestClient::new(config).unwrap(),
        );

        // WHEN: the commit client loads the table.
        let result = client
            .load_table(
                &TableIdentifier::new("catalog", "schema", "table"),
                "expected-uuid",
            )
            .await;

        // THEN: one request returns the corresponding error without a retry.
        if status == 404 {
            assert!(
                matches!(result, Err(Error::TableNotFound(name)) if name == "catalog.schema.table")
            );
        } else if status == 503 {
            assert!(matches!(
                result,
                Err(Error::Generic(message))
                    if message == "HTTP error (status 503): Server error"
            ));
        } else {
            assert!(matches!(
                result,
                Err(Error::Generic(message)) if message.starts_with("HTTP request failed: ")
            ));
        }
    }
}

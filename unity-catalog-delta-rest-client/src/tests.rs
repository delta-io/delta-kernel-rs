use std::time::Duration;

use rstest::rstest;
use unity_catalog_delta_client_api::{
    Commit, CreateStagingTableRequest, DeltaTableUpdate, LoadTableClient, Operation,
    TableIdentifier, UpdateTableClient, UpdateTableRequest,
};
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::{ClientConfig, Error, UCDeltaTableClient};

#[test]
fn test_operation_display() {
    assert_eq!(Operation::Read.to_string(), "READ");
    assert_eq!(Operation::ReadWrite.to_string(), "READ_WRITE");
}

#[rstest]
#[case::ok(200)]
#[case::no_content(204)]
#[tokio::test]
async fn table_client_loads_with_retries_and_ratifies_with_shared_configuration(
    #[case] update_status: u16,
) {
    // GIVEN: one client has authenticated loads with a transient failure and a ratification
    // endpoint.
    let server = MockServer::start().await;
    let endpoint = "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/default/tables/table";
    let response = serde_json::json!({
        "metadata": {
            "etag": "e1", "table-type": "MANAGED", "table-uuid": "table-uuid",
            "location": "memory:///table/", "created-time": 1, "updated-time": 2,
            "columns": {"type": "struct", "fields": []}, "properties": {},
            "last-commit-version": 1
        },
        "commits": [],
        "latest-table-version": 1
    });
    Mock::given(method("GET"))
        .and(path(endpoint))
        .and(header("authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .with_priority(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(endpoint))
        .and(header("authorization", "Bearer test-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .expect(1)
        .mount(&server)
        .await;
    let request = UpdateTableRequest::new(
        vec![],
        vec![DeltaTableUpdate::AddCommit {
            commit: Commit::new(2, 200, "commit.json", 10, 201),
        }],
    )
    .unwrap();
    Mock::given(method("POST"))
        .and(path(endpoint))
        .and(header("authorization", "Bearer test-token"))
        .and(body_json(&request))
        .respond_with(ResponseTemplate::new(update_status))
        .expect(1)
        .mount(&server)
        .await;
    let config = ClientConfig::build(server.uri(), "test-token")
        .with_max_retries(1)
        .with_retry_delays(Duration::ZERO, Duration::ZERO)
        .build()
        .unwrap();
    let client = UCDeltaTableClient::new(config).unwrap();
    let target = TableIdentifier::new("main", "default", "table");

    // WHEN: both capabilities use the same client.
    let loaded = LoadTableClient::load_table(&client, &target, "table-uuid")
        .await
        .unwrap();
    client.update_table(&target, request).await.unwrap();

    // THEN: the load succeeds after retrying and the ratification payload is sent once.
    assert_eq!(loaded.metadata.table_uuid, "table-uuid");
    assert_eq!(loaded.latest_table_version, Some(1));
    assert!(loaded.commits.is_empty());
}

#[tokio::test]
async fn create_staging_table_preserves_resource_exhaustion_error() {
    let server = MockServer::start().await;
    let body = r#"{"error":{"type":"ResourceExhaustedException","code":429,"message":"Full"}}"#;
    Mock::given(method("POST"))
        .and(path(
            "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/default/staging-tables",
        ))
        .respond_with(ResponseTemplate::new(429).set_body_string(body))
        .expect(1)
        .mount(&server)
        .await;

    let config = ClientConfig::build(server.uri(), "test-token")
        .build()
        .unwrap();
    let client = UCDeltaTableClient::new(config).unwrap();
    let error = client
        .create_staging_table(
            "main",
            "default",
            CreateStagingTableRequest {
                name: "table".to_string(),
            },
        )
        .await
        .unwrap_err();

    assert!(matches!(
        error,
        Error::HttpStatusError { status: 429, message } if message == body
    ));
}

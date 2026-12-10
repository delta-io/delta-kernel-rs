use std::time::Duration;

use rstest::rstest;
use unity_catalog_delta_client_api::{
    Commit, CreateStagingTableRequest, DeltaTableUpdate, Error as ApiError, Operation,
    TableIdentifier, UpdateTableClient, UpdateTableRequest,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::{ClientConfig, Error, LoadTableClient, UCDeltaTableClient};

#[test]
fn test_operation_display() {
    assert_eq!(Operation::Read.to_string(), "READ");
    assert_eq!(Operation::ReadWrite.to_string(), "READ_WRITE");
}

#[rstest]
#[case::matching_uuid("server-table-uuid")]
#[case::mismatched_uuid("opened-table-uuid")]
#[tokio::test]
async fn load_table_trait_forwards_identifier_and_preserves_response(
    #[case] expected_table_uuid: &str,
) {
    // GIVEN: a table name requiring path encoding and a complete server response.
    let server = MockServer::start().await;
    let target = TableIdentifier::new("catalog/name", "schema name", "table.name");
    let actual_table_uuid = "server-table-uuid";
    let body = serde_json::json!({
        "metadata": {
            "etag": "server-etag",
            "table-type": "MANAGED",
            "table-uuid": actual_table_uuid,
            "location": "s3://bucket/table",
            "created-time": 100,
            "updated-time": 200,
            "columns": {"type": "struct", "fields": []},
            "partition-columns": [],
            "properties": {"delta.enableInCommitTimestamps": "true"},
            "last-commit-version": 1,
            "last-commit-timestamp-ms": 200
        },
        "commits": [Commit::new(2, 300, "commit.json", 10, 300)],
        "uniform": {"format": "iceberg"},
        "latest-table-version": 2
    });
    Mock::given(method("GET"))
        .and(path(concat!(
            "/api/2.1/unity-catalog/delta/v1/catalogs/catalog%2Fname/",
            "schemas/schema%20name/tables/table%2Ename"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(&body))
        .expect(1)
        .mount(&server)
        .await;
    let config = ClientConfig::build(server.uri(), "test-token")
        .build()
        .unwrap();
    let client = UCDeltaTableClient::new(config).unwrap();

    // WHEN: loading through the trait with the caller's opened table identity.
    let response = LoadTableClient::load_table(&client, &target, expected_table_uuid)
        .await
        .unwrap();

    // THEN: the actual UUID and all server metadata survive, even when the UUIDs differ.
    assert_eq!(response.metadata.table_uuid, actual_table_uuid);
    assert_eq!(serde_json::to_value(response).unwrap(), body);
}

#[rstest]
#[tokio::test]
async fn load_table_trait_uses_configured_get_retries(#[values(0, 2)] max_retries: u32) {
    // GIVEN: every GET fails, with an explicit retry budget.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/default/tables/table",
        ))
        .respond_with(ResponseTemplate::new(503))
        .expect(u64::from(max_retries) + 1)
        .mount(&server)
        .await;
    let config = ClientConfig::build(server.uri(), "test-token")
        .with_max_retries(max_retries)
        .with_retry_delays(Duration::ZERO, Duration::ZERO)
        .build()
        .unwrap();
    let client = UCDeltaTableClient::new(config).unwrap();

    // WHEN: the trait delegates a table load to the REST client.
    let error = LoadTableClient::load_table(
        &client,
        &TableIdentifier::new("main", "default", "table"),
        "opened-table-uuid",
    )
    .await
    .unwrap_err();

    // THEN: the configured attempts are exhausted and the failure crosses the API boundary.
    assert!(matches!(
        error,
        ApiError::Generic(message) if message == "HTTP error (status 503): Server error"
    ));
}

#[tokio::test]
async fn load_table_trait_preserves_table_not_found_without_retrying() {
    // GIVEN: a missing table and a nonzero retry budget.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(
            "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/default/tables/table",
        ))
        .respond_with(ResponseTemplate::new(404))
        .expect(1)
        .mount(&server)
        .await;
    let config = ClientConfig::build(server.uri(), "test-token")
        .with_max_retries(2)
        .with_retry_delays(Duration::ZERO, Duration::ZERO)
        .build()
        .unwrap();
    let client = UCDeltaTableClient::new(config).unwrap();

    // WHEN: loading the missing table through the trait.
    let error = LoadTableClient::load_table(
        &client,
        &TableIdentifier::new("main", "default", "table"),
        "opened-table-uuid",
    )
    .await
    .unwrap_err();

    // THEN: the table-not-found error retains the name and only one GET is attempted.
    assert!(matches!(
        error,
        ApiError::TableNotFound(name) if name == "main.default.table"
    ));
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

#[tokio::test]
async fn update_table_reports_full_commit_queue() {
    let error = update_table_error(
        429,
        r#"{"error":{"type":"ResourceExhaustedException","code":429,"message":"Full"}}"#,
    )
    .await;

    assert!(matches!(
        error,
        ApiError::MaxUnpublishedCommitsExceeded(None)
    ));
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
        ApiError::Generic(message) if message == format!("HTTP error (status {status}): {body}")
    ));
}

async fn update_table_error(status: u16, body: &str) -> ApiError {
    update_table_with_updates(
        status,
        body,
        vec![DeltaTableUpdate::AddCommit {
            commit: Commit::new(1, 100, "commit.json", 10, 100),
        }],
    )
    .await
    .unwrap_err()
}

#[rstest]
#[tokio::test]
async fn version_conflict_uses_submitted_version_without_reading_history(
    #[values(false, true)] include_backfill: bool,
) {
    // GIVEN: a ratification request may also report published commits.
    let mut updates = vec![DeltaTableUpdate::AddCommit {
        commit: Commit::new(7, 100, "commit.json", 10, 100),
    }];
    if include_backfill {
        updates.push(DeltaTableUpdate::SetLatestBackfilledVersion {
            latest_published_version: 5,
        });
    }

    // WHEN: UC rejects the requested version with a version conflict.
    let error = update_table_with_updates(
        409,
        r#"{"error":{"type":"CommitVersionConflictException","message":"opaque"}}"#,
        updates,
    )
    .await
    .unwrap_err();

    // THEN: the backfill update does not affect which version conflicted.
    assert!(matches!(
        error,
        ApiError::CommitVersionAlreadyExists { version: 7 }
    ));
}

#[tokio::test]
async fn conflict_without_a_submitted_commit_remains_unclassified() {
    let error = update_table_with_updates(
        409,
        r#"{"error":{"type":"CommitVersionConflictException"}}"#,
        vec![],
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ApiError::Generic(_)));
}

#[tokio::test]
async fn backfill_only_request_succeeds() {
    update_table_with_updates(
        200,
        "",
        vec![DeltaTableUpdate::SetLatestBackfilledVersion {
            latest_published_version: 5,
        }],
    )
    .await
    .unwrap();
}

#[rstest]
#[tokio::test]
async fn multiple_add_commits_are_rejected_before_http_request(
    #[values(1, 2)] second_version: i64,
) {
    // GIVEN: a malformed request bypasses the constructor's singleton checks.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let config = ClientConfig::build(server.uri(), "test-token")
        .build()
        .unwrap();
    let client = UCDeltaTableClient::new(config).unwrap();
    let request = UpdateTableRequest {
        requirements: vec![],
        updates: vec![
            DeltaTableUpdate::AddCommit {
                commit: Commit::new(1, 100, "first.json", 10, 100),
            },
            DeltaTableUpdate::SetLatestBackfilledVersion {
                latest_published_version: 1,
            },
            DeltaTableUpdate::AddCommit {
                commit: Commit::new(second_version, 100, "second.json", 10, 100),
            },
        ],
    };

    // WHEN: the client receives multiple commits, even if their versions match.
    let result = client
        .update_table(&TableIdentifier::new("main", "default", "table"), request)
        .await;

    // THEN: it rejects the request locally without sending it to UC.
    assert!(matches!(
        result,
        Err(ApiError::InvalidRequest(message))
            if message == "update_table request must not contain more than one AddCommit update"
    ));
}

async fn update_table_with_updates(
    status: u16,
    body: &str,
    updates: Vec<DeltaTableUpdate>,
) -> unity_catalog_delta_client_api::Result<()> {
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
    let client = UCDeltaTableClient::new(config).unwrap();
    let request = UpdateTableRequest {
        requirements: vec![],
        updates,
    };

    client
        .update_table(&TableIdentifier::new("main", "default", "table"), request)
        .await
}

#[rstest]
#[tokio::test]
async fn table_loads_retry_but_ratification_requests_do_not(
    #[values(false, true)] use_existing_http_client: bool,
) {
    let server = MockServer::start().await;
    let table_path = "/api/2.1/unity-catalog/delta/v1/catalogs/main/schemas/default/tables/table";
    Mock::given(method("GET"))
        .and(path(table_path))
        .respond_with(ResponseTemplate::new(503))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(table_path))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;

    let config = ClientConfig::build(server.uri(), "test-token")
        .with_max_retries(1)
        .with_retry_delays(Duration::ZERO, Duration::ZERO)
        .build()
        .unwrap();
    let client = if use_existing_http_client {
        UCDeltaTableClient::with_http_client(reqwest::Client::new(), config)
    } else {
        UCDeltaTableClient::new(config).unwrap()
    };

    let load_error = client
        .load_table("main", "default", "table")
        .await
        .unwrap_err();
    assert!(matches!(
        load_error,
        Error::HttpStatusError { status: 503, .. }
    ));

    let request = UpdateTableRequest::new(
        vec![],
        vec![DeltaTableUpdate::AddCommit {
            commit: Commit::new(1, 100, "commit.json", 10, 100),
        }],
    )
    .unwrap();
    let update_error = client
        .update_table(&TableIdentifier::new("main", "default", "table"), request)
        .await
        .unwrap_err();
    assert!(matches!(
        update_error,
        ApiError::Generic(message) if message == "HTTP error (status 503): "
    ));
}

use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::StatusCode;
use serde::Deserialize;
use tracing::instrument;
use unity_catalog_delta_client_api::{
    CatalogConfig, CommitReport, CreateStagingTableRequest, CreateStagingTableResponse,
    CreateTableRequest, CredentialsResponse, DeltaTableUpdate, LoadTableClient, LoadTableResponse, MetricsReport,
    Operation, ReportMetricsRequest, TableIdentifier, UpdateTableClient, UpdateTableRequest,
};
use url::Url;

use crate::config::ClientConfig;
use crate::error::{Error, Result};
use crate::http::{
    build_http_client, execute_with_retry, execute_without_retry, handle_empty_response,
    handle_response,
};

/// Percent-encodes a name for use as a single URL path segment.
fn encode_segment(name: &str) -> impl std::fmt::Display + '_ {
    utf8_percent_encode(name, NON_ALPHANUMERIC)
}

/// Builds the Delta-Tables per-table resource path
/// (`delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}`) that the `load_table` and
/// credential-vending endpoints share.
fn table_path(catalog: &str, schema: &str, table: &str) -> String {
    format!(
        "delta/v1/catalogs/{}/schemas/{}/tables/{}",
        encode_segment(catalog),
        encode_segment(schema),
        encode_segment(table)
    )
}

/// Connector-facing HTTP client for the Unity Catalog Delta-Tables API.
///
/// Loads and creates tables, vends storage credentials, and implements [`LoadTableClient`] and
/// [`UpdateTableClient`] for table loads and ratification requests. Clones share the underlying
/// HTTP connection pool.
#[derive(Debug, Clone)]
pub struct UCDeltaTableClient {
    http_client: reqwest::Client,
    config: ClientConfig,
    base_url: Url,
}

impl UCDeltaTableClient {
    /// Create a new client from [ClientConfig].
    pub fn new(config: ClientConfig) -> Result<Self> {
        Ok(Self {
            http_client: build_http_client(&config)?,
            base_url: config.workspace_url.clone(),
            config,
        })
    }

    /// Create from existing reqwest Client.
    pub fn with_http_client(http_client: reqwest::Client, config: ClientConfig) -> Self {
        Self {
            base_url: config.workspace_url.clone(),
            http_client,
            config,
        }
    }

    /// `GET /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}`:
    /// fetch the table's metadata plus inline unpublished commits.
    #[instrument(skip_all, fields(catalog = catalog.as_ref(), schema = schema.as_ref(), table = table.as_ref()))]
    pub async fn load_table(
        &self,
        catalog: impl AsRef<str>,
        schema: impl AsRef<str>,
        table: impl AsRef<str>,
    ) -> Result<LoadTableResponse> {
        let (catalog, schema, table) = (catalog.as_ref(), schema.as_ref(), table.as_ref());
        let url = self.base_url.join(&table_path(catalog, schema, table))?;

        let response =
            execute_with_retry(&self.config, || self.http_client.get(url.clone()).send()).await?;
        match response.status() {
            StatusCode::NOT_FOUND => Err(unity_catalog_delta_client_api::Error::TableNotFound(
                format!("{catalog}.{schema}.{table}"),
            )
            .into()),
            _ => handle_response(response).await,
        }
    }

    /// Vend temporary cloud-storage credentials for the table via the Delta-Tables
    /// `GET .../catalogs/{catalog}/schemas/{schema}/tables/{table}/credentials?operation=...`
    /// endpoint.
    #[instrument(skip_all, fields(catalog = catalog.as_ref(), schema = schema.as_ref(), table = table.as_ref(), operation = ?operation))]
    pub async fn get_table_credentials(
        &self,
        catalog: impl AsRef<str>,
        schema: impl AsRef<str>,
        table: impl AsRef<str>,
        operation: Operation,
    ) -> Result<CredentialsResponse> {
        let (catalog, schema, table) = (catalog.as_ref(), schema.as_ref(), table.as_ref());
        let path = format!("{}/credentials", table_path(catalog, schema, table));
        let mut url = self.base_url.join(&path)?;
        url.query_pairs_mut()
            .append_pair("operation", &operation.to_string());

        let response =
            execute_with_retry(&self.config, || self.http_client.get(url.clone()).send()).await?;
        handle_response(response).await
    }

    /// `GET /delta/v1/config?catalog={catalog}&protocol-versions={csv}`: session-start handshake.
    /// `protocol_versions` is a list of version strings such as `["1.1", "2.3"]` indicating the
    /// highest version per major version the client supports.
    #[instrument(skip_all, fields(catalog = catalog.as_ref(), protocol_versions = ?protocol_versions))]
    pub async fn get_config(
        &self,
        catalog: impl AsRef<str>,
        protocol_versions: &[&str],
    ) -> Result<CatalogConfig> {
        let mut url = self.base_url.join("delta/v1/config")?;
        url.query_pairs_mut()
            .append_pair("catalog", catalog.as_ref());
        url.query_pairs_mut()
            .append_pair("protocol-versions", &protocol_versions.join(","));

        let response =
            execute_with_retry(&self.config, || self.http_client.get(url.clone()).send()).await?;
        handle_response(response).await
    }

    /// `POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}/metrics`: report
    /// best-effort commit telemetry to the catalog after a commit succeeds.
    ///
    /// Supply the row counts and histogram that only the write engine knows.
    #[instrument(skip_all, fields(catalog = catalog.as_ref(), schema = schema.as_ref(), table = table.as_ref(), table_id = table_id.as_ref()))]
    pub async fn report_metrics(
        &self,
        catalog: impl AsRef<str>,
        schema: impl AsRef<str>,
        table: impl AsRef<str>,
        table_id: impl AsRef<str>,
        report: CommitReport,
    ) -> Result<()> {
        let (catalog, schema, table) = (catalog.as_ref(), schema.as_ref(), table.as_ref());
        let path = format!("{}/metrics", table_path(catalog, schema, table));
        let url = self.base_url.join(&path)?;
        let body = ReportMetricsRequest {
            table_id: table_id.as_ref().to_string(),
            report: Some(MetricsReport {
                commit_report: Some(report),
            }),
        };

        let response = execute_with_retry(&self.config, || {
            self.http_client.post(url.clone()).json(&body).send()
        })
        .await?;
        handle_empty_response(response).await
    }

    /// `POST /delta/v1/catalogs/{catalog}/schemas/{schema}/staging-tables`: reserve a staging
    /// table, allocating its UUID and storage location and returning temporary credentials for
    /// the version 0 commit.
    #[instrument(skip_all, fields(catalog = catalog.as_ref(), schema = schema.as_ref()))]
    pub async fn create_staging_table(
        &self,
        catalog: impl AsRef<str>,
        schema: impl AsRef<str>,
        request: CreateStagingTableRequest,
    ) -> Result<CreateStagingTableResponse> {
        let path = format!(
            "delta/v1/catalogs/{}/schemas/{}/staging-tables",
            encode_segment(catalog.as_ref()),
            encode_segment(schema.as_ref())
        );
        let url = self.base_url.join(&path)?;
        let response =
            execute_without_retry(|| self.http_client.post(url.clone()).json(&request).send())
                .await?;
        handle_response(response).await
    }

    /// `POST /delta/v1/catalogs/{catalog}/schemas/{schema}/tables`: register a table with the
    /// catalog after its version 0 commit, promoting the staging table. Returns the registered
    /// table as a `LoadTableResponse`.
    #[instrument(skip_all, fields(catalog = catalog.as_ref(), schema = schema.as_ref()))]
    pub async fn create_table(
        &self,
        catalog: impl AsRef<str>,
        schema: impl AsRef<str>,
        request: CreateTableRequest,
    ) -> Result<LoadTableResponse> {
        let path = format!(
            "delta/v1/catalogs/{}/schemas/{}/tables",
            encode_segment(catalog.as_ref()),
            encode_segment(schema.as_ref())
        );
        let url = self.base_url.join(&path)?;
        let response =
            execute_without_retry(|| self.http_client.post(url.clone()).json(&request).send())
                .await?;
        handle_response(response).await
    }
}

impl LoadTableClient for UCDeltaTableClient {
    async fn load_table(
        &self,
        target: &TableIdentifier,
        _expected_table_uuid: &str,
    ) -> unity_catalog_delta_client_api::Result<LoadTableResponse> {
        self.load_table(&target.catalog, &target.schema, &target.table)
            .await
            .map_err(Into::into)
    }
}

impl UpdateTableClient for UCDeltaTableClient {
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

            // Single attempt. UC rejects a resubmit of an already-ratified version with a version
            // conflict. Retries belong in the transaction layer.
            let response = self.http_client.post(url).json(&request).send().await?;
            handle_empty_response(response).await
        }
        .await;
        result.map_err(|error| match (&error, submitted_version) {
            // UC defines version conflicts in DeltaErrorType:
            // https://github.com/unitycatalog/unitycatalog/blob/main/api/delta.yaml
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


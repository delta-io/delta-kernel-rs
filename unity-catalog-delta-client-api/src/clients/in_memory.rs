//! In-memory implementation of [`LoadTableClient`] and [`UpdateTableClient`] for testing.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::RwLock;

use super::{LoadTableClient, UpdateTableClient};
use crate::error::{Error, Result};
use crate::models::{
    Commit, LoadTableResponse, TableIdentifier, TableMetadata, UpdateTableRequest,
};

// ============================================================================
// TableData
// ============================================================================

/// In-memory representation of a UC-managed Delta table's commit state.
pub struct TableData {
    /// The highest version that has been ratified (committed) to this table.
    pub max_ratified_version: i64,
    /// Commits that have been registered with UC but not yet published.
    pub catalog_commits: Vec<Commit>,
}

impl TableData {
    pub const MAX_UNPUBLISHED_COMMITS: usize = 20;

    /// Creates a new `TableData` representing a UC Delta table that has just been created.
    /// The table starts with no commits and version 0.
    fn new_post_table_create() -> Self {
        Self {
            max_ratified_version: 0,
            catalog_commits: vec![],
        }
    }

    /// Apply the typed `add-commit` and (optional) `set-latest-backfilled-version`
    /// updates from an `UpdateTableRequest` against this table's state.
    fn update_table(&mut self, request: &UpdateTableRequest) -> Result<()> {
        let backfilled = request.latest_backfilled_version();

        let commit = request.staged_commit().cloned().ok_or_else(|| {
            Error::UnsupportedOperation("add-commit update is required".to_string())
        })?;

        let expected_version = self.max_ratified_version + 1;
        if commit.version != expected_version {
            return Err(Error::UnsupportedOperation(format!(
                "Expected commit version {expected_version} but got {}",
                commit.version
            )));
        }
        if self.catalog_commits.len() >= Self::MAX_UNPUBLISHED_COMMITS {
            return Err(Error::MaxUnpublishedCommitsExceeded(Some(
                Self::MAX_UNPUBLISHED_COMMITS as u16,
            )));
        }
        if let Some(v) = backfilled {
            self.cleanup_published_commits(v);
        }

        self.catalog_commits.push(commit);
        self.max_ratified_version = expected_version;

        Ok(())
    }

    /// Removes commits that have been published (backfilled) to the Delta log.
    fn cleanup_published_commits(&mut self, max_published_version: i64) {
        self.catalog_commits
            .retain(|commit| max_published_version < commit.version);
    }
}

// ============================================================================
// InMemoryUpdateTableClient
// ============================================================================

/// An in-memory implementation of [`LoadTableClient`] and [`UpdateTableClient`] for testing.
///
/// Register names with [`Self::register_table_name`] before loading tables by name.
pub struct InMemoryUpdateTableClient {
    // table id -> table data
    tables: RwLock<HashMap<String, TableData>>,
    table_ids_by_name: RwLock<HashMap<TableIdentifier, String>>,
}

impl InMemoryUpdateTableClient {
    pub fn new() -> Self {
        Self {
            tables: RwLock::new(HashMap::new()),
            table_ids_by_name: RwLock::new(HashMap::new()),
        }
    }

    pub fn create_table(&self, table_id: impl Into<String>) -> Result<()> {
        let mut tables = self.tables.write().unwrap();
        match tables.entry(table_id.into()) {
            Entry::Vacant(e) => {
                e.insert(TableData::new_post_table_create());
                Ok(())
            }
            Entry::Occupied(e) => Err(Error::UnsupportedOperation(format!(
                "Table {} already exists",
                e.key()
            ))),
        }
    }

    /// Inserts a table with pre-existing state. Useful for testing.
    pub fn insert_table(&self, table_id: impl Into<String>, table_data: TableData) {
        self.tables
            .write()
            .unwrap()
            .insert(table_id.into(), table_data);
    }

    /// Maps a table name to an existing UUID. Register a different UUID to model table replacement.
    pub fn register_table_name(
        &self,
        target: TableIdentifier,
        table_id: impl Into<String>,
    ) -> Result<()> {
        let table_id = table_id.into();
        if !self.tables.read().unwrap().contains_key(&table_id) {
            return Err(Error::TableNotFound(table_id));
        }
        self.table_ids_by_name
            .write()
            .unwrap()
            .insert(target, table_id);
        Ok(())
    }

    /// Build a `LoadTableResponse` for the given table id. Lets tests stand in
    /// for the connector's `load_table` HTTP call.
    pub fn load_table_response(
        &self,
        table_id: &str,
        storage_location: impl Into<String>,
    ) -> Result<LoadTableResponse> {
        let tables = self.tables.read().unwrap();
        let table = tables
            .get(table_id)
            .ok_or_else(|| Error::TableNotFound(table_id.to_string()))?;
        let metadata = TableMetadata {
            etag: String::new(),
            table_type: "MANAGED".to_string(),
            table_uuid: table_id.to_string(),
            location: storage_location.into(),
            created_time: 0,
            updated_time: 0,
            columns: serde_json::json!({ "type": "struct", "fields": [] }),
            partition_columns: vec![],
            properties: std::collections::HashMap::new(),
            last_commit_version: Some(table.max_ratified_version),
            last_commit_timestamp_ms: Some(0),
        };
        Ok(LoadTableResponse {
            metadata,
            commits: table.catalog_commits.clone(),
            uniform: None,
            latest_table_version: Some(table.max_ratified_version),
        })
    }
}

impl Default for InMemoryUpdateTableClient {
    fn default() -> Self {
        Self::new()
    }
}

impl LoadTableClient for InMemoryUpdateTableClient {
    async fn load_table(
        &self,
        target: &TableIdentifier,
        _expected_table_uuid: &str,
    ) -> Result<LoadTableResponse> {
        let table_id = self
            .table_ids_by_name
            .read()
            .unwrap()
            .get(target)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(target.to_string()))?;
        self.load_table_response(&table_id, "memory:///")
    }
}

impl UpdateTableClient for InMemoryUpdateTableClient {
    async fn update_table(
        &self,
        _target: &TableIdentifier,
        request: UpdateTableRequest,
    ) -> Result<()> {
        // Identify the target table from the assert-table-uuid requirement.
        let table_id = request
            .table_uuid()
            .ok_or_else(|| {
                Error::UnsupportedOperation(
                    "InMemoryUpdateTableClient requires an assert-table-uuid requirement"
                        .to_string(),
                )
            })?
            .to_string();

        let mut tables = self.tables.write().unwrap();
        let table = tables
            .get_mut(&table_id)
            .ok_or_else(|| Error::TableNotFound(table_id.clone()))?;
        table.update_table(&request)
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::models::{DeltaTableRequirement, DeltaTableUpdate};

    const TABLE_ID: &str = "test-table-id";

    #[rstest]
    #[case::empty(0, vec![])]
    #[case::unpublished(3, vec![1, 2, 3])]
    #[case::published_prefix(3, vec![3])]
    #[tokio::test]
    async fn history_preserves_ratified_bound_and_retained_commits(
        #[case] latest_version: i64,
        #[case] retained_versions: Vec<i64>,
    ) {
        let client = InMemoryUpdateTableClient::new();
        let retained_commits: Vec<_> = retained_versions.into_iter().map(make_commit).collect();
        client.insert_table(
            TABLE_ID,
            TableData {
                max_ratified_version: latest_version,
                catalog_commits: retained_commits.clone(),
            },
        );
        client.register_table_name(target(), TABLE_ID).unwrap();

        let history = client.load_table(&target(), TABLE_ID).await.unwrap();

        assert_eq!(history.metadata.table_uuid, TABLE_ID);
        assert_eq!(history.latest_table_version, Some(latest_version));
        assert_eq!(history.commits, retained_commits);
    }

    #[tokio::test]
    async fn unregistered_name_does_not_resolve_by_expected_uuid() {
        // GIVEN: the expected UUID exists, but the requested name is not registered.
        let client = InMemoryUpdateTableClient::new();
        client.create_table(TABLE_ID).unwrap();

        // WHEN: the caller tries loading the name with that UUID as its expectation.
        let result = client.load_table(&target(), TABLE_ID).await;

        // THEN: the UUID cannot select a table in place of the requested name.
        assert!(matches!(
            result,
            Err(Error::TableNotFound(name)) if name == target().to_string()
        ));
    }

    #[tokio::test]
    async fn replaced_name_returns_actual_uuid_and_history() {
        // GIVEN: a name resolves to the table the caller originally opened.
        let client = InMemoryUpdateTableClient::new();
        client.create_table(TABLE_ID).unwrap();
        client.register_table_name(target(), TABLE_ID).unwrap();
        let original = client.load_table(&target(), TABLE_ID).await.unwrap();
        assert_eq!(original.metadata.table_uuid, TABLE_ID);

        // WHEN: a replacement table takes the same name and the caller keeps its old UUID.
        let replacement_id = "replacement-table-id";
        let replacement_commits = vec![make_commit(7)];
        client.insert_table(
            replacement_id,
            TableData {
                max_ratified_version: 7,
                catalog_commits: replacement_commits.clone(),
            },
        );
        client
            .register_table_name(target(), replacement_id)
            .unwrap();
        let replacement = client.load_table(&target(), TABLE_ID).await.unwrap();

        // THEN: the response identifies the replacement and contains only its history.
        assert_eq!(replacement.metadata.table_uuid, replacement_id);
        assert_eq!(replacement.latest_table_version, Some(7));
        assert_eq!(replacement.commits, replacement_commits);
    }

    fn make_commit(version: i64) -> Commit {
        Commit::new(
            version,
            version * 1000,
            format!("{version:020}.json"),
            100,
            version * 1000,
        )
    }

    fn target() -> TableIdentifier {
        TableIdentifier::new("test_catalog", "test_schema", "test_table")
    }

    fn commit_request(version: i64, latest_backfilled_version: Option<i64>) -> UpdateTableRequest {
        let mut updates = vec![DeltaTableUpdate::AddCommit {
            commit: make_commit(version),
        }];
        if let Some(v) = latest_backfilled_version {
            updates.push(DeltaTableUpdate::SetLatestBackfilledVersion {
                latest_published_version: v,
            });
        }
        UpdateTableRequest::new(
            vec![DeltaTableRequirement::AssertTableUuid {
                uuid: TABLE_ID.to_string(),
            }],
            updates,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_commit_and_load_table_response() {
        let client = InMemoryUpdateTableClient::new();
        client.create_table(TABLE_ID).unwrap();

        for v in 1..=10 {
            client
                .update_table(&target(), commit_request(v, None))
                .await
                .unwrap();
        }

        let resp = client
            .load_table_response(TABLE_ID, "memory:///tbl/")
            .unwrap();
        assert_eq!(resp.latest_table_version, Some(10));
        assert_eq!(resp.commits.len(), 10);

        // Backfill cleanup: commit 11 with backfilled=5 keeps versions 6..=11
        client
            .update_table(&target(), commit_request(11, Some(5)))
            .await
            .unwrap();
        let resp = client
            .load_table_response(TABLE_ID, "memory:///tbl/")
            .unwrap();
        let versions: Vec<i64> = resp.commits.iter().map(|c| c.version).collect();
        assert_eq!(versions, vec![6, 7, 8, 9, 10, 11]);
        assert_eq!(resp.latest_table_version, Some(11));
    }

    #[test]
    fn test_create_table_duplicate_throws() {
        let client = InMemoryUpdateTableClient::new();
        client.create_table(TABLE_ID).unwrap();
        assert!(matches!(
            client.create_table(TABLE_ID),
            Err(Error::UnsupportedOperation(_))
        ));
    }

    #[tokio::test]
    async fn test_commit_table_not_found() {
        assert!(matches!(
            InMemoryUpdateTableClient::new()
                .update_table(&target(), commit_request(1, None))
                .await,
            Err(Error::TableNotFound(_))
        ));
    }

    #[tokio::test]
    async fn test_commit_wrong_version() {
        let client = InMemoryUpdateTableClient::new();
        client.create_table(TABLE_ID).unwrap();
        assert!(matches!(
            client
                .update_table(&target(), commit_request(5, None))
                .await,
            Err(Error::UnsupportedOperation(_))
        ));
    }

    #[tokio::test]
    async fn test_commit_max_unpublished_commits_exceeded() {
        let client = InMemoryUpdateTableClient::new();
        client.create_table(TABLE_ID).unwrap();
        for v in 1..=TableData::MAX_UNPUBLISHED_COMMITS as i64 {
            client
                .update_table(&target(), commit_request(v, None))
                .await
                .unwrap();
        }
        let next_version = TableData::MAX_UNPUBLISHED_COMMITS as i64 + 1;
        assert!(matches!(
            client
                .update_table(&target(), commit_request(next_version, None))
                .await,
            Err(Error::MaxUnpublishedCommitsExceeded(Some(max)))
                if usize::from(max) == TableData::MAX_UNPUBLISHED_COMMITS
        ));
    }
}

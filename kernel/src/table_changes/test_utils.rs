//! Shared fixtures for table-change unit tests.

use std::collections::HashMap;
use std::sync::Arc;

use url::Url;

use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::actions::{Metadata, Protocol};
use crate::path::ParsedLogPath;
use crate::schema::SchemaRef;
use crate::table_changes::log_replay::{TableChangesScanMetadata, table_changes_action_iter};
use crate::table_changes::{CdfMode, TableChangesReadConfiguration};
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::table_properties::{
    ENABLE_ROW_TRACKING, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
    MATERIALIZED_ROW_ID_COLUMN_NAME,
};
use crate::unit_test_utils::{Action, MockTableConfigurationBuilder};
use crate::{Engine, PredicateRef, Result, ResultIterator};

pub(crate) const TEST_MATERIALIZED_ROW_ID_COLUMN_NAME: &str = "_row_id";
pub(crate) const TEST_MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME: &str = "_row_commit_version";

pub(crate) fn row_tracking_properties() -> HashMap<String, String> {
    HashMap::from([
        (ENABLE_ROW_TRACKING.to_string(), "true".to_string()),
        (
            MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
            TEST_MATERIALIZED_ROW_ID_COLUMN_NAME.to_string(),
        ),
        (
            MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME.to_string(),
            TEST_MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME.to_string(),
        ),
    ])
}

pub(crate) fn row_tracking_metadata(schema: SchemaRef) -> Metadata {
    Metadata::try_new(None, None, schema, vec![], 0, row_tracking_properties()).unwrap()
}

pub(crate) fn row_tracking_protocol() -> Protocol {
    Protocol::try_new_modern(
        TableFeature::EMPTY_LIST,
        [TableFeature::RowTracking, TableFeature::DomainMetadata],
    )
    .unwrap()
}

pub(crate) fn row_tracking_setup_actions(schema: SchemaRef) -> [Action; 2] {
    [
        Action::Protocol(row_tracking_protocol()),
        Action::Metadata(row_tracking_metadata(schema)),
    ]
}

pub(crate) fn row_tracking_table_config(table_root: Url, schema: SchemaRef) -> TableConfiguration {
    MockTableConfigurationBuilder::new()
        .with_schema(schema)
        .with_properties(row_tracking_properties())
        .with_protocol(row_tracking_protocol())
        .with_table_root(table_root)
        .build()
}

/// Replays commits with a read configuration fixed to mapping mode `None` and no partition
/// columns. Tests for per-commit mapping or partition-layout validation must construct a real
/// `TableChangesReadConfiguration` instead.
pub(crate) fn replay_unmapped_unpartitioned_table_changes<I>(
    engine: Arc<dyn Engine>,
    start_table_configuration: &TableConfiguration,
    commit_files: I,
    read_schema: SchemaRef,
    physical_predicate: Option<(PredicateRef, SchemaRef)>,
    mode: CdfMode,
) -> Result<impl ResultIterator<TableChangesScanMetadata> + use<I>>
where
    I: IntoIterator<Item = ParsedLogPath>,
{
    let commits: Vec<_> = commit_files.into_iter().collect();
    let end = commits
        .last()
        .map_or(start_table_configuration.version(), |c| c.version);
    let read_configuration =
        TableChangesReadConfiguration::new_unmapped_unpartitioned_for_test(read_schema);
    table_changes_action_iter(
        engine,
        start_table_configuration,
        &read_configuration,
        commits,
        physical_predicate,
        start_table_configuration.version()..=end,
        mode,
    )
}

pub(crate) fn test_deletion_vector(
    path: impl Into<String>,
    cardinality: i64,
) -> DeletionVectorDescriptor {
    DeletionVectorDescriptor {
        storage_type: DeletionVectorStorageType::PersistedRelative,
        path_or_inline_dv: path.into(),
        offset: Some(1),
        size_in_bytes: 36,
        cardinality,
    }
}

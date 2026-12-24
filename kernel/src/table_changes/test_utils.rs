//! Shared fixtures for table-change unit tests.

use std::collections::HashMap;

use url::Url;

use crate::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use crate::actions::{Add, Metadata, Protocol};
use crate::schema::SchemaRef;
use crate::table_configuration::TableConfiguration;
use crate::table_features::TableFeature;
use crate::table_properties::{
    ENABLE_ROW_TRACKING, MATERIALIZED_ROW_COMMIT_VERSION_COLUMN_NAME,
    MATERIALIZED_ROW_ID_COLUMN_NAME,
};
use crate::unit_test_utils::{Action, MockTableConfigurationBuilder};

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

/// An `add` of a 100-byte file without partition values that records its row tracking fields.
pub(crate) fn row_tracking_add(
    path: &str,
    deletion_vector: Option<DeletionVectorDescriptor>,
    data_change: bool,
    base_row_id: i64,
    default_row_commit_version: i64,
) -> Add {
    Add {
        path: path.into(),
        deletion_vector,
        partition_values: HashMap::new(),
        data_change,
        size: 100,
        base_row_id: Some(base_row_id),
        default_row_commit_version: Some(default_row_commit_version),
        ..Default::default()
    }
}

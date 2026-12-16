//! Conversions from kernel table state to the table state Unity Catalog stores.
//!
//! Table creation sends the full state in a `CreateTableRequest`. A later commit sends only the
//! parts it changes, as typed `update_table` updates in the same request as its `AddCommit`.

use std::collections::HashMap;

use delta_kernel::actions::{DomainMetadata, Metadata, Protocol};
use delta_kernel::committer::CommitMetadata;
use delta_kernel::{KernelError, KernelResult};
use unity_catalog_delta_client_api::{DeltaTableUpdate, Protocol as WireProtocol};

use crate::constants::{CLUSTERING_DOMAIN_NAME, ROW_TRACKING_DOMAIN_NAME};

/// The domain metadata domains UC stores. Kernel does not send other domains to UC. They stay
/// only in the Delta log.
pub(crate) const UC_DOMAINS: [&str; 2] = [CLUSTERING_DOMAIN_NAME, ROW_TRACKING_DOMAIN_NAME];

/// Returns the `update_table` updates that change the catalog's table state to match this commit,
/// in the order UC applies them: metadata, protocol, then domain metadata.
///
/// A commit that writes no new metadata, protocol, or UC domain metadata returns no updates.
pub(crate) fn table_state_updates(
    commit_metadata: &CommitMetadata,
) -> KernelResult<Vec<DeltaTableUpdate>> {
    let protocol_metadata = commit_metadata.protocol_metadata();
    let metadata_change = protocol_metadata
        .read_metadata()
        .zip(protocol_metadata.new_metadata());
    updates_for_changes(
        metadata_change,
        protocol_metadata.new_protocol(),
        commit_metadata.domain_metadata_changes(),
    )
}

/// Convert a kernel `Protocol` into the api crate's wire `Protocol`. The api crate is kernel-free,
/// so it defines its own serializable transport type rather than reusing `delta_kernel::Protocol`.
pub(crate) fn to_wire_protocol(protocol: &Protocol) -> WireProtocol {
    WireProtocol {
        min_reader_version: protocol.min_reader_version(),
        min_writer_version: protocol.min_writer_version(),
        reader_features: protocol
            .reader_features()
            .into_iter()
            .flatten()
            .map(|f| f.as_ref().to_string())
            .collect(),
        writer_features: protocol
            .writer_features()
            .into_iter()
            .flatten()
            .map(|f| f.as_ref().to_string())
            .collect(),
    }
}

/// Converts a Delta schema string into UC's column format. UC uses the Delta `StructType` JSON,
/// including field metadata, but names the keys of nested types in kebab-case (`element-type`,
/// `contains-null`, `key-type`, `value-type`, `value-contains-null`).
pub(crate) fn to_wire_columns(schema_string: &str) -> KernelResult<serde_json::Value> {
    let schema = serde_json::from_str(schema_string).map_err(KernelError::from)?;
    Ok(to_wire_data_type(schema))
}

/// Parses a UC domain's configuration, which the Delta log stores as a JSON string.
pub(crate) fn domain_configuration(
    domain: &str,
    configuration: &str,
) -> KernelResult<serde_json::Value> {
    serde_json::from_str(configuration)
        .map_err(|e| KernelError::generic(format!("malformed {domain} domain metadata: {e}")))
}

fn updates_for_changes(
    metadata_change: Option<(&Metadata, &Metadata)>,
    new_protocol: Option<&Protocol>,
    domain_changes: &[DomainMetadata],
) -> KernelResult<Vec<DeltaTableUpdate>> {
    let mut updates = match metadata_change {
        Some((read, new)) => metadata_updates(read, new)?,
        None => Vec::new(),
    };
    if let Some(protocol) = new_protocol {
        updates.push(DeltaTableUpdate::SetProtocol {
            protocol: to_wire_protocol(protocol),
        });
    }
    updates.extend(domain_metadata_updates(domain_changes)?);
    Ok(updates)
}

/// Compares the read and new metadata field by field. Each changed part becomes one update that
/// replaces it, except properties, which UC updates by key.
fn metadata_updates(read: &Metadata, new: &Metadata) -> KernelResult<Vec<DeltaTableUpdate>> {
    let mut updates = Vec::new();
    if read.schema_string() != new.schema_string() {
        updates.push(DeltaTableUpdate::SetColumns {
            columns: to_wire_columns(new.schema_string())?,
        });
    }
    if read.partition_columns() != new.partition_columns() {
        updates.push(DeltaTableUpdate::SetPartitionColumns {
            partition_columns: new.partition_columns().to_vec(),
        });
    }
    if read.description() != new.description() {
        // UC has no update that clears the comment, so a removal cannot be sent.
        let comment = new.description().ok_or_else(|| {
            KernelError::unsupported("UCCommitter cannot remove the table comment")
        })?;
        updates.push(DeltaTableUpdate::SetTableComment {
            comment: comment.to_string(),
        });
    }
    let (read_config, new_config) = (read.configuration(), new.configuration());
    let set: HashMap<String, String> = new_config
        .iter()
        .filter(|(key, value)| read_config.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if !set.is_empty() {
        updates.push(DeltaTableUpdate::SetProperties { updates: set });
    }
    let mut removals: Vec<String> = read_config
        .keys()
        .filter(|key| !new_config.contains_key(*key))
        .cloned()
        .collect();
    if !removals.is_empty() {
        removals.sort();
        updates.push(DeltaTableUpdate::RemoveProperties { removals });
    }
    Ok(updates)
}

/// Splits this commit's changes to UC domains into one set and one remove update.
fn domain_metadata_updates(changes: &[DomainMetadata]) -> KernelResult<Vec<DeltaTableUpdate>> {
    let mut set = HashMap::new();
    let mut removed = Vec::new();
    for change in changes
        .iter()
        .filter(|change| UC_DOMAINS.contains(&change.domain()))
    {
        if change.is_removed() {
            removed.push(change.domain().to_string());
        } else {
            set.insert(
                change.domain().to_string(),
                domain_configuration(change.domain(), change.configuration())?,
            );
        }
    }
    let mut updates = Vec::new();
    if !set.is_empty() {
        updates.push(DeltaTableUpdate::SetDomainMetadata { updates: set });
    }
    if !removed.is_empty() {
        removed.sort();
        updates.push(DeltaTableUpdate::RemoveDomainMetadata { domains: removed });
    }
    Ok(updates)
}

/// Renames the camelCase keys of a Delta data type to UC's kebab-case keys, recursing into nested
/// types. Primitive types are strings and do not change. Field metadata does not change.
fn to_wire_data_type(data_type: serde_json::Value) -> serde_json::Value {
    let serde_json::Value::Object(mut object) = data_type else {
        return data_type;
    };
    let renames: &[(&str, &str)] = match object.get("type").and_then(|t| t.as_str()) {
        Some("array") => &[
            ("elementType", "element-type"),
            ("containsNull", "contains-null"),
        ],
        Some("map") => &[
            ("keyType", "key-type"),
            ("valueType", "value-type"),
            ("valueContainsNull", "value-contains-null"),
        ],
        Some("struct") => {
            if let Some(serde_json::Value::Array(fields)) = object.get_mut("fields") {
                for field in fields.iter_mut().filter_map(|f| f.as_object_mut()) {
                    if let Some(field_type) = field.remove("type") {
                        field.insert("type".to_string(), to_wire_data_type(field_type));
                    }
                }
            }
            &[]
        }
        _ => &[],
    };
    for (delta_key, uc_key) in renames {
        if let Some(value) = object.remove(*delta_key) {
            object.insert(uc_key.to_string(), to_wire_data_type(value));
        }
    }
    serde_json::Value::Object(object)
}

#[cfg(test)]
mod tests {
    use delta_kernel::schema::{
        DataType, MetadataValue, SchemaRef, StructField, schema, schema_ref,
    };
    use rstest::rstest;

    use super::*;

    fn metadata(
        schema: SchemaRef,
        partition_columns: &[&str],
        comment: Option<&str>,
        properties: &[(&str, &str)],
    ) -> Metadata {
        Metadata::try_new(
            None,
            comment.map(str::to_string),
            schema,
            partition_columns.iter().map(|c| c.to_string()).collect(),
            0,
            properties
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
        .unwrap()
    }

    fn base_schema() -> SchemaRef {
        schema_ref! { nullable "id": INTEGER, nullable "p": STRING }
    }

    fn base() -> Metadata {
        metadata(
            base_schema(),
            &["p"],
            Some("c"),
            &[("keep", "1"), ("change", "1"), ("drop", "1")],
        )
    }

    #[rstest]
    #[case::unchanged(base(), vec![])]
    #[case::schema(
        metadata(
            schema_ref! { nullable "id": INTEGER, nullable "p": STRING, nullable "x": LONG },
            &["p"],
            Some("c"),
            &[("keep", "1"), ("change", "1"), ("drop", "1")],
        ),
        vec![DeltaTableUpdate::SetColumns {
            columns: serde_json::to_value(schema_ref! {
                nullable "id": INTEGER, nullable "p": STRING, nullable "x": LONG
            }.as_ref())
            .unwrap(),
        }]
    )]
    #[case::partition_columns(
        metadata(base_schema(), &[], Some("c"), &[("keep", "1"), ("change", "1"), ("drop", "1")]),
        vec![DeltaTableUpdate::SetPartitionColumns { partition_columns: vec![] }]
    )]
    #[case::comment(
        metadata(base_schema(), &["p"], Some("d"), &[("keep", "1"), ("change", "1"), ("drop", "1")]),
        vec![DeltaTableUpdate::SetTableComment { comment: "d".to_string() }]
    )]
    #[case::properties(
        metadata(base_schema(), &["p"], Some("c"), &[("keep", "1"), ("change", "2"), ("add", "3")]),
        vec![
            DeltaTableUpdate::SetProperties {
                updates: HashMap::from([
                    ("change".to_string(), "2".to_string()),
                    ("add".to_string(), "3".to_string()),
                ]),
            },
            DeltaTableUpdate::RemoveProperties { removals: vec!["drop".to_string()] },
        ]
    )]
    fn metadata_updates_send_only_changed_parts(
        #[case] new: Metadata,
        #[case] expected: Vec<DeltaTableUpdate>,
    ) {
        assert_eq!(metadata_updates(&base(), &new).unwrap(), expected);
    }

    #[test]
    fn to_wire_columns_uses_kebab_case_keys_for_nested_types() {
        let commented = StructField::nullable("c", DataType::STRING)
            .with_metadata([("comment", MetadataValue::String("c".to_string()))]);
        let schema = schema! {
            nullable "a": [nullable { nullable "m": {STRING => nullable [not_null INTEGER]} }],
            (commented),
        };
        let schema_string = serde_json::to_string(&schema).unwrap();
        assert_eq!(
            to_wire_columns(&schema_string).unwrap(),
            serde_json::json!({"type": "struct", "fields": [{
                "name": "a",
                "type": {
                    "type": "array",
                    "element-type": {"type": "struct", "fields": [{
                        "name": "m",
                        "type": {
                            "type": "map",
                            "key-type": "string",
                            "value-type": {
                                "type": "array",
                                "element-type": "integer",
                                "contains-null": false,
                            },
                            "value-contains-null": true,
                        },
                        "nullable": true,
                        "metadata": {},
                    }]},
                    "contains-null": true,
                },
                "nullable": true,
                "metadata": {},
            }, {
                "name": "c",
                "type": "string",
                "nullable": true,
                "metadata": {"comment": "c"},
            }]})
        );
    }

    #[test]
    fn metadata_updates_reject_removing_the_comment() {
        let new = metadata(
            base_schema(),
            &["p"],
            None,
            &[("keep", "1"), ("change", "1"), ("drop", "1")],
        );
        let err = metadata_updates(&base(), &new).unwrap_err();
        assert!(err.to_string().contains("cannot remove the table comment"));
    }

    #[test]
    fn updates_for_changes_orders_metadata_protocol_then_domains() {
        let new = metadata(
            base_schema(),
            &["p"],
            Some("d"),
            &[("keep", "1"), ("change", "1"), ("drop", "1")],
        );
        let protocol =
            Protocol::try_new(3, 7, Some(["catalogManaged"]), Some(["catalogManaged"])).unwrap();
        let clustering = DomainMetadata::new(
            CLUSTERING_DOMAIN_NAME.to_string(),
            r#"{"clusteringColumns":[["id"]]}"#.to_string(),
        );
        let updates =
            updates_for_changes(Some((&base(), &new)), Some(&protocol), &[clustering]).unwrap();
        assert_eq!(
            updates,
            vec![
                DeltaTableUpdate::SetTableComment {
                    comment: "d".to_string()
                },
                DeltaTableUpdate::SetProtocol {
                    protocol: to_wire_protocol(&protocol)
                },
                DeltaTableUpdate::SetDomainMetadata {
                    updates: HashMap::from([(
                        CLUSTERING_DOMAIN_NAME.to_string(),
                        serde_json::json!({"clusteringColumns": [["id"]]}),
                    )]),
                },
            ]
        );
    }

    #[test]
    fn domain_metadata_updates_send_only_uc_domains() {
        let changes = vec![
            DomainMetadata::new(
                ROW_TRACKING_DOMAIN_NAME.to_string(),
                r#"{"rowIdHighWaterMark":7}"#.to_string(),
            ),
            DomainMetadata::remove(CLUSTERING_DOMAIN_NAME.to_string(), "{}".to_string()),
            DomainMetadata::new("app.other".to_string(), "{}".to_string()),
            DomainMetadata::remove("app.removed".to_string(), "{}".to_string()),
        ];
        assert_eq!(
            domain_metadata_updates(&changes).unwrap(),
            vec![
                DeltaTableUpdate::SetDomainMetadata {
                    updates: HashMap::from([(
                        ROW_TRACKING_DOMAIN_NAME.to_string(),
                        serde_json::json!({"rowIdHighWaterMark": 7}),
                    )]),
                },
                DeltaTableUpdate::RemoveDomainMetadata {
                    domains: vec![CLUSTERING_DOMAIN_NAME.to_string()],
                },
            ]
        );
    }
}

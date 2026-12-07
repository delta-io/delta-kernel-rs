//! Metadata relationships that require recursive compatibility or historical observations.

use std::collections::{BTreeMap, BTreeSet};

use self::mapping::{allocations, mapping_mode};
use self::schema::metadata_operation;

use super::{Kind, Node, enabled, property};
use crate::lint::Fact;

pub(in crate::lint) mod history;
mod identity;
mod mapping;
mod protocol;
pub(in crate::lint::metadata) mod schema;

/// Carried scalar witnesses prepared by the shared cursor before evaluating a commit.
#[derive(Clone)]
pub(in crate::lint) struct History {
    pub(in crate::lint::metadata) event_version: Option<u64>,
    pub(in crate::lint::metadata) before_metadata: Option<Node>,
    pub(in crate::lint::metadata) before_protocol: Option<Node>,
    event_metadata: Option<Node>,
    event_protocol: Option<Node>,
    event_info: Option<Node>,
    event_clock: Option<Node>,
    prior_clock: Option<Node>,
    prior_info: Option<Node>,
    event_closed: bool,
    event_raw_info: Vec<super::source::Node>,
    event_info_first: Option<bool>,
    catalog_ids: BTreeMap<String, Vec<Node>>,
    catalog_closed: bool,
    event_inventory: std::sync::OnceLock<std::sync::Arc<Inventory>>,
    before_inventory: std::sync::OnceLock<std::sync::Arc<Inventory>>,
    event_domains: Vec<Node>,
    before_domains: BTreeMap<String, Node>,
    before_domains_closed: bool,
    domain_predecessors: BTreeMap<String, Vec<crate::lint::Location>>,
    domain_predecessors_closed: bool,
    next_version: u64,
    closed: bool,
    uses: BTreeMap<&'static str, Node>,
    unknown_use: BTreeSet<&'static str>,
    allocations: BTreeMap<i64, BTreeMap<Vec<String>, Node>>,
    paths: BTreeMap<Vec<String>, BTreeMap<i64, Node>>,
    mapping_closed: bool,
    maximum: Option<(i64, Node)>,
    enabled: Option<bool>,
    boundary: Option<TimestampBoundary>,
    last_metadata: Option<(crate::lint::Subject, crate::lint::Subject)>,
    table_ids: BTreeMap<u64, Option<String>>,
    schema_known: BTreeMap<u64, bool>,
    present_columns: BTreeMap<ColumnLocator, ColumnIdentity>,
    logical_presence: BTreeMap<ColumnLocator, Vec<ColumnInterval>>,
    identity_presence: BTreeMap<ColumnIdentity, Vec<ColumnInterval>>,
    identity_parameters: BTreeMap<ColumnIdentity, Vec<ParameterEvent>>,
    last_knowledge_gap: Option<u64>,
    current_types: BTreeMap<LeafIdentity, Node>,
    type_events: BTreeMap<LeafIdentity, Vec<Node>>,
    type_edges: BTreeMap<LeafIdentity, BTreeMap<(String, String), Vec<u64>>>,
    first_records: BTreeMap<(LeafIdentity, String, String), Node>,
    unknown_records: BTreeMap<ColumnIdentity, u64>,
    possible_rewrites: BTreeSet<u64>,
}

impl Default for History {
    fn default() -> Self {
        Self {
            event_version: None,
            before_metadata: None,
            before_protocol: None,
            event_metadata: None,
            event_protocol: None,
            event_info: None,
            event_clock: None,
            prior_clock: None,
            prior_info: None,
            event_closed: false,
            event_raw_info: Vec::new(),
            event_info_first: None,
            catalog_ids: BTreeMap::new(),
            catalog_closed: true,
            event_inventory: std::sync::OnceLock::new(),
            before_inventory: std::sync::OnceLock::new(),
            event_domains: Vec::new(),
            before_domains: BTreeMap::new(),
            before_domains_closed: true,
            domain_predecessors: BTreeMap::new(),
            domain_predecessors_closed: true,
            next_version: 0,
            closed: true,
            uses: BTreeMap::new(),
            unknown_use: BTreeSet::new(),
            allocations: BTreeMap::new(),
            paths: BTreeMap::new(),
            mapping_closed: true,
            maximum: None,
            enabled: None,
            boundary: None,
            last_metadata: None,
            table_ids: BTreeMap::new(),
            schema_known: BTreeMap::new(),
            present_columns: BTreeMap::new(),
            logical_presence: BTreeMap::new(),
            identity_presence: BTreeMap::new(),
            identity_parameters: BTreeMap::new(),
            last_knowledge_gap: None,
            current_types: BTreeMap::new(),
            type_events: BTreeMap::new(),
            type_edges: BTreeMap::new(),
            first_records: BTreeMap::new(),
            unknown_records: BTreeMap::new(),
            possible_rewrites: BTreeSet::new(),
        }
    }
}

impl History {
    pub(super) fn observe(
        &mut self,
        version: u64,
        _protocol: &Node,
        metadata: &Node,
        schema: &Node,
        commit_info: &Node,
        closed: bool,
    ) {
        let adjacent = self.next_version == version;
        self.closed &= adjacent && closed;
        self.mapping_closed &= adjacent && closed;
        if !adjacent {
            self.mark_schema_unknown(self.next_version);
        }
        if !closed {
            self.mark_schema_unknown(version);
        }
        let observation = (closed && metadata.kind(Kind::Object) && schema.kind(Kind::Object))
            .then(|| (metadata.subject.clone(), schema.subject.clone()));
        if version > 0 && !metadata_operation(commit_info.field("operation").string()) {
            self.possible_rewrites.insert(version);
        }
        // Qualified source observations are immutable; inherited schemas need no repeated walk.
        if !adjacent || observation.is_none() || self.last_metadata != observation {
            let inventory = Inventory::new(schema);
            self.observe_columns(version, metadata, &inventory, commit_info);
            self.observe_types(version, metadata, &inventory, commit_info);
            self.observe_use(metadata, &inventory);
            match mapping_mode(metadata) {
                Some(true) => {
                    self.mapping_closed &= inventory.gaps.is_empty();
                    let mut complete = true;
                    for (id, path, witness) in allocations(&inventory, &mut complete) {
                        self.allocations
                            .entry(id)
                            .or_default()
                            .entry(path.clone())
                            .or_insert_with(|| witness.clone());
                        self.paths
                            .entry(path)
                            .or_default()
                            .entry(id)
                            .or_insert(witness);
                    }
                    self.mapping_closed &= complete;
                    let maximum = property(metadata, "delta.columnMapping.maxColumnId");
                    if let Some(value) = integer_property(&maximum) {
                        if self.maximum.as_ref().is_none_or(|(old, _)| value > *old) {
                            self.maximum = Some((value, maximum));
                        }
                    } else {
                        self.mapping_closed = false;
                    }
                }
                Some(false) => {}
                None => self.mapping_closed = false,
            }
        }
        self.last_metadata = observation;
        let active = enabled_value(metadata, "delta.enableInCommitTimestamps");
        match active {
            Some(true) if adjacent && (self.enabled == Some(false) || version == 0) => {
                self.boundary = Some(TimestampBoundary {
                    version,
                    clock: Some(commit_info.field("inCommitTimestamp")),
                    required: version != 0,
                    witness: metadata.clone(),
                });
            }
            Some(true) if adjacent && self.enabled == Some(true) => {}
            _ => self.boundary = None,
        }
        self.enabled = active;
        self.next_version = version.saturating_add(1);
    }
}

#[derive(Clone)]
struct TimestampBoundary {
    version: u64,
    clock: Option<Node>,
    required: bool,
    witness: Node,
}

#[derive(Clone)]
struct Column {
    field: Node,
    type_changes: Vec<schema::TypeChange>,
    logical: Option<Vec<String>>,
    physical: Option<Vec<String>>,
}

#[derive(Default)]
pub(super) struct Inventory {
    columns: Vec<Column>,
    types: Vec<Node>,
    gaps: Vec<Node>,
    unknown_names: Vec<Vec<String>>,
}

impl Inventory {
    pub(super) fn new(schema: &Node) -> Self {
        let mut inventory = Self::default();
        if !schema.kind(Kind::Object) || type_tag(schema).string() != Some("struct") {
            inventory.gaps.push(schema.clone());
            inventory.unknown_names.push(Vec::new());
        }
        inventory.walk(schema, Some(Vec::new()), Some(Vec::new()));
        inventory
    }

    fn walk(&mut self, node: &Node, logical: Option<Vec<String>>, physical: Option<Vec<String>>) {
        let tag = type_tag(node);
        let Some(name) = tag.string() else {
            self.unknown_names.push(logical.clone().unwrap_or_default());
            self.gaps.push(tag);
            return;
        };
        self.types.push(tag.clone());
        match name {
            "struct" => {
                let fields = node.field("fields");
                if !fields.kind(Kind::Array) {
                    self.unknown_names.push(logical.clone().unwrap_or_default());
                    self.gaps.push(fields);
                    return;
                }
                for field in fields.elements() {
                    if !field.kind(Kind::Object) {
                        self.unknown_names.push(logical.clone().unwrap_or_default());
                        self.gaps.push(field);
                        continue;
                    }
                    let name = field.field("name");
                    if name.string().is_none() {
                        self.unknown_names.push(logical.clone().unwrap_or_default());
                    }
                    let path = append(logical.as_deref(), name.string());
                    let physical = append(
                        physical.as_deref(),
                        field
                            .field("metadata")
                            .field("delta.columnMapping.physicalName")
                            .string(),
                    );
                    let changes = field.field("metadata").field("delta.typeChanges");
                    let type_changes = changes
                        .elements()
                        .into_iter()
                        .map(|record| schema::TypeChange::new(record, &field.field("type")))
                        .collect();
                    self.columns.push(Column {
                        field: field.clone(),
                        type_changes,
                        logical: path.clone(),
                        physical: physical.clone(),
                    });
                    self.walk(&field.field("type"), path, physical);
                }
            }
            "array" => self.walk(
                &node.field("elementType"),
                append(logical.as_deref(), Some("element")),
                append(physical.as_deref(), Some("element")),
            ),
            "map" => {
                for (field, segment) in [("keyType", "key"), ("valueType", "value")] {
                    self.walk(
                        &node.field(field),
                        append(logical.as_deref(), Some(segment)),
                        append(physical.as_deref(), Some(segment)),
                    );
                }
            }
            _ => {}
        }
    }
}

fn type_tag(node: &Node) -> Node {
    if node.kind(Kind::String) {
        node.clone()
    } else {
        node.field("type")
    }
}

fn append(prefix: Option<&[String]>, name: Option<&str>) -> Option<Vec<String>> {
    let mut path = prefix?.to_vec();
    path.push(name?.into());
    Some(path)
}

fn string_array_typed(
    node: &Node,
    d: &mut crate::lint::visit::typed::Diagnostics<'_, '_>,
) -> Option<Vec<String>> {
    if !d.source_usable(node, Kind::Array) {
        return None;
    }
    let mut values = Vec::new();
    let mut complete = true;
    for value in node.elements() {
        if let Some(text) = value.string() {
            values.push(text.into());
        } else {
            d.source_block(&value, "array member requires a qualified string");
            complete = false;
        }
    }
    complete.then_some(values)
}

pub(in crate::lint::metadata) fn is_replace(operation: &str) -> bool {
    matches!(
        operation,
        "REPLACE TABLE"
            | "CREATE OR REPLACE TABLE"
            | "REPLACE TABLE AS SELECT"
            | "CREATE OR REPLACE TABLE AS SELECT"
    )
}

fn enabled_value(metadata: &Node, key: &str) -> Option<bool> {
    match enabled(metadata, key) {
        Fact::Usable { value, .. } => Some(value),
        _ => None,
    }
}

fn integer_property(node: &Node) -> Option<i64> {
    node.string()?.parse().ok()
}

fn resolve_column<'a>(
    column: &Column,
    before: &'a Inventory,
    mapped: Option<bool>,
) -> Result<Option<&'a Column>, &'static str> {
    let Some(mapped) = mapped else {
        return Err("column lineage requires a qualified mapping regime");
    };
    if mapped {
        let id = column
            .field
            .field("metadata")
            .field("delta.columnMapping.id")
            .integer();
        let Some(id) = id else {
            return Err("mapped column lineage requires its identifier");
        };
        let mut candidates = Vec::new();
        let mut closed = before.gaps.is_empty();
        for previous in &before.columns {
            match previous
                .field
                .field("metadata")
                .field("delta.columnMapping.id")
                .integer()
            {
                Some(old) if old == id => candidates.push(previous),
                Some(_) => {}
                None => closed = false,
            }
        }
        if !closed || candidates.len() > 1 {
            return Err("preceding mapped identity cannot be resolved uniquely");
        }
        if let Some(previous) = candidates.first().copied() {
            if previous.physical.is_none() || previous.physical != column.physical {
                return Err("mapped identity requires a stable qualified physical path");
            }
            return Ok(Some(previous));
        }
        return Ok(None);
    }
    let Some(path) = &column.logical else {
        return Err("column lineage requires its qualified logical path");
    };
    let path: Vec<_> = path.iter().map(|name| name.to_lowercase()).collect();
    let unknown = before.unknown_names.iter().any(|prefix| {
        prefix.len() < path.len()
            && prefix
                .iter()
                .zip(&path)
                .all(|(a, b)| a.to_lowercase() == *b)
    });
    let candidates: Vec<_> = before
        .columns
        .iter()
        .filter(|old| {
            old.logical.as_ref().is_some_and(|old| {
                old.len() == path.len()
                    && old.iter().zip(&path).all(|(a, b)| a.to_lowercase() == *b)
            })
        })
        .collect();
    if unknown || candidates.len() > 1 {
        Err("preceding column identity cannot be resolved unambiguously")
    } else {
        Ok(candidates.first().copied())
    }
}

type ColumnLocator = (String, Vec<String>);

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ColumnIdentity {
    Mapped(i64, Vec<String>),
    Logical(String, Vec<String>, u64),
}

#[derive(Clone)]
struct ColumnInterval {
    start: u64,
    end: Option<u64>,
    identity: ColumnIdentity,
}

#[derive(Clone)]
struct ParameterEvent {
    version: u64,
    parameters: Fact<Node>,
}

type LeafIdentity = (ColumnIdentity, Vec<String>);

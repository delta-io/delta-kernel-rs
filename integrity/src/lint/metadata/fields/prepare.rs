//! Construction and source recovery for the shared canonical field inventory.

use std::collections::BTreeMap;
use std::sync::Arc;

use delta_kernel::schema::{DataType, StructField};
use sqlparser::ast::{Expr, UnaryOperator, Value as SqlValue};

use super::super as metadata;
use super::{
    Fact, Fields, MetadataFacts, Node, SchemaFields, canonical_field, canonical_schema,
    canonical_type, expression_key, qualified, source, source_anchor,
};
use crate::lint::{Location, RawValue};
use metadata::expressions::parse_sql;

impl Fields {
    pub(in crate::lint::metadata) fn new(facts: &MetadataFacts<'_>) -> Self {
        let typed_inputs = facts.schema_inputs();
        let source_inputs = facts.source.schema_inputs();
        let mut schemas: Vec<SchemaFields> = source_inputs
            .iter()
            .enumerate()
            .map(|(index, source)| {
                prepared_schema(facts, source)
                    .or_else(|| {
                        (typed_inputs.len() == source_inputs.len())
                            .then(|| typed_inputs[index].clone())
                    })
                    .unwrap_or_else(|| source_anchor(source))
            })
            .map(|root| {
                let mut fields = Vec::new();
                let mut types = Vec::new();
                if let Some(schema) = canonical_schema(&root) {
                    let mut field_nodes = BTreeMap::new();
                    let mut type_nodes = BTreeMap::new();
                    node_inventory(&root, &mut Vec::new(), &mut field_nodes, &mut type_nodes);
                    crate::lint::visit::schema::walk_all(
                        schema,
                        &mut (&mut fields, &mut types),
                        |path, _, local| {
                            local.0.push((
                                path.to_vec(),
                                field_nodes
                                    .get(path)
                                    .cloned()
                                    .unwrap_or_else(|| root.clone()),
                            ))
                        },
                        |path, _, local| {
                            local.1.push((
                                path.to_vec(),
                                type_nodes
                                    .get(path)
                                    .cloned()
                                    .unwrap_or_else(|| root.clone()),
                            ))
                        },
                    );
                }
                SchemaFields {
                    root,
                    fields,
                    types,
                    nested_keys: Vec::new(),
                    nested_rows: Vec::new(),
                    nested_gaps: Vec::new(),
                    changes: Vec::new(),
                    change_containers: Vec::new(),
                    annotations: Vec::new(),
                    recovered_fields: BTreeMap::new(),
                    recovered_types: BTreeMap::new(),
                }
            })
            .collect();
        let mut raw_fields = Vec::new();
        let mut raw_types = Vec::new();
        let mut source_groups = Vec::new();
        let mut paths = BTreeMap::new();
        for root in facts.source.schema_inputs() {
            let mut fields = Vec::new();
            source_inventory(root, Some(&[]), &mut fields, &mut raw_types, &mut paths);
            raw_fields.extend(fields.iter().cloned());
            source_groups.push(fields);
        }
        for (index, root) in facts.source.schema_inputs().iter().enumerate() {
            if let Some(schema) = schemas.get_mut(index)
                && canonical_schema(&schema.root).is_none()
            {
                recover_type(root, &[], schema);
            }
        }
        for (schema, fields) in schemas.iter_mut().zip(&source_groups) {
            for field in fields {
                schema
                    .annotations
                    .push((paths.get(&field.subject).cloned(), field.clone()));
                let changes = field.field("metadata").field("delta.typeChanges");
                let records = changes.elements();
                let dtype = if records.is_empty() {
                    None
                } else {
                    Some(annotation_node(&field.field("type")))
                };
                schema
                    .changes
                    .extend(records.into_iter().filter_map(|record| {
                        let dtype = dtype.as_ref()?;
                        Some(metadata::advanced::schema::TypeChange::qualified(
                            source_anchor(&record),
                            &annotation_node(&record.field("fromType")),
                            &annotation_node(&record.field("toType")),
                            annotation_node(&record.field("fieldPath")),
                            dtype,
                        ))
                    }));
                schema.change_containers.push(changes);
            }
        }
        let mut invariants = BTreeMap::new();
        for field in &raw_fields {
            for (key, metadata) in field.members() {
                if key == "metadata" {
                    for (key, value) in metadata.members() {
                        if key == "delta.invariants" {
                            invariants.insert(value.subject.clone(), facts.source.embedded(&value));
                        }
                    }
                }
            }
        }
        let sql_expressions = prepare_expressions(facts);
        let mut defaults = BTreeMap::new();
        for field in &raw_fields {
            let value = field.field("metadata").field("CURRENT_DEFAULT");
            if value.string().is_some() {
                let expression = sql_expressions
                    .get(&expression_key(&value.subject, value.origins()))
                    .and_then(|result| result.as_ref().ok());
                defaults.insert(
                    value.subject.clone(),
                    expression.and_then(expression_nullness),
                );
            }
        }
        for (index, fields) in source_groups.iter().enumerate() {
            let Some(schema) = schemas.get_mut(index) else {
                continue;
            };
            for field in fields {
                let ids = field
                    .field("metadata")
                    .field("delta.columnMapping.nested.ids");
                if !field.origins().iter().all(|origin| origin.unique) {
                    if !ids.absent() {
                        schema.nested_gaps.push(ids);
                    }
                    continue;
                }
                let path = paths.get(&field.subject).cloned();
                if path.is_none() && !ids.absent() {
                    schema.nested_gaps.push(ids.clone());
                }
                if ids.absent() {
                    if let Some(path) = &path {
                        schema.nested_keys.push((path.clone(), Vec::new(), ids));
                    }
                } else if matches!(ids.raw(), Some(crate::lint::RawValue::Object(_))) {
                    let members = ids.members();
                    let keys = members.iter().map(|(key, _)| key.clone()).collect();
                    if let Some(path) = &path {
                        schema.nested_keys.push((path.clone(), keys, ids.clone()));
                    }
                    let mut seen = std::collections::BTreeSet::new();
                    for (key, _) in members {
                        if !seen.insert(key.clone()) {
                            continue;
                        }
                        let value = ids.field(&key);
                        if let Some(id) = value.integer() {
                            schema.nested_rows.push((path.clone(), key, id, value));
                        } else {
                            schema.nested_gaps.push(value);
                        }
                    }
                } else {
                    schema.nested_gaps.push(ids);
                }
            }
        }
        Self {
            governing: facts.schema.clone(),
            protocol: facts.protocol.clone(),
            mode: metadata::schema::mapping_enabled(&facts.metadata),
            metadata: facts.metadata.clone(),
            schemas,
            raw_fields,
            raw_types,
            invariants,
            defaults,
            sql_expressions,
            source_groups,
            paths,
        }
    }
}

/// Returns only actual child edges for an already qualified collection discriminator.
pub(in crate::lint::metadata) fn collection_children(
    kind: &str,
) -> &'static [(&'static str, &'static str)] {
    match kind {
        "array" => &[("elementType", "element")],
        "map" => &[("keyType", "key"), ("valueType", "value")],
        _ => &[],
    }
}

// Logical paths can repeat; a fragment must belong to this original source occurrence.
pub(super) fn matching_root<'a>(roots: &'a [Node], origins: &[Location]) -> Option<&'a Node> {
    let mut matches = roots.iter().filter(|root| {
        root.origins().iter().any(|parent| {
            origins
                .iter()
                .any(|child| child.source == parent.source && child.path.starts_with(&parent.path))
        })
    });
    let found = matches.next()?;
    matches.next().is_none().then_some(found)
}

/// Qualifies an existing original metadata cell without supplying missing semantic values.
pub(super) fn annotation_node(source: &source::Node) -> Node {
    match source.raw().and_then(canonical_json) {
        Some(value) => Node::present(
            metadata::view::View::Kernel(metadata::kernel_view::KernelView::Metadata(Arc::new(
                delta_kernel::schema::MetadataValue::Other(value),
            ))),
            source.clone(),
            Arc::default(),
        ),
        None => Node {
            subject: source.subject.clone(),
            fact: match &source.fact {
                Fact::Absent { origins } => Fact::Absent {
                    origins: origins.clone(),
                },
                Fact::Ambiguous { origins } => Fact::Ambiguous {
                    origins: origins.clone(),
                },
                Fact::Unavailable { origins, reason } => Fact::Unavailable {
                    origins: origins.clone(),
                    reason: reason.clone(),
                },
                _ => Fact::Malformed {
                    origins: source.origins().to_vec(),
                },
            },
        },
    }
}

// Reuse each already-decoded document rather than the ambiguous governing schema alias.
fn prepared_schema(facts: &MetadataFacts<'_>, source: &source::Node) -> Option<Node> {
    let mut key = source.subject.clone();
    match &mut key {
        crate::lint::Subject::Occurrence(evidence) => {
            evidence.origin.path.pop()?;
        }
        crate::lint::Subject::ActionField { path, .. }
        | crate::lint::Subject::MetadataField(path) => {
            path.pop()?;
        }
        _ => return None,
    }
    for input in facts.metadata_inputs() {
        let Some(value) = input.value() else {
            continue;
        };
        let Some(document) = value.documents.get(&key) else {
            continue;
        };
        return Some(Node {
            subject: document.subject.clone(),
            fact: metadata::node::qualify(&document.fact, |view| metadata::node::Value {
                view: view.clone(),
                qualification: Some(document.qualification.clone()),
                documents: value.documents.clone(),
            }),
        });
    }
    None
}

fn canonical_json(raw: &crate::lint::RawValue) -> Option<serde_json::Value> {
    Some(match raw {
        RawValue::Null => serde_json::Value::Null,
        RawValue::Bool(value) => (*value).into(),
        RawValue::Number(value) => value.clone().into(),
        RawValue::String(value) => value.clone().into(),
        RawValue::Array(values) => values
            .iter()
            .map(canonical_json)
            .collect::<Option<Vec<_>>>()?
            .into(),
        RawValue::Object(values) => {
            let mut object = serde_json::Map::new();
            for (name, value) in values {
                if object
                    .insert(name.clone(), canonical_json(value)?)
                    .is_some()
                {
                    return None;
                }
            }
            object.into()
        }
    })
}

fn recover_field(source: &source::Node, path: &[String], schema: &mut SchemaFields) {
    let field = source
        .raw()
        .and_then(canonical_json)
        .and_then(|value| serde_json::from_value::<StructField>(value).ok());
    if let Some(field) = field {
        let node = Node::present(
            metadata::view::View::Kernel(metadata::kernel_view::KernelView::Field(Arc::new(field))),
            source.clone(),
            Arc::default(),
        );
        if qualified(&node) {
            let mut field_nodes = BTreeMap::new();
            let mut type_nodes = BTreeMap::new();
            node_inventory(
                &node.field("type"),
                &mut path.to_vec(),
                &mut field_nodes,
                &mut type_nodes,
            );
            field_nodes.insert(path.to_vec(), node.clone());
            let Some(field) = canonical_field(&node) else {
                return;
            };
            crate::lint::visit::schema::walk_field(
                field,
                &path[..path.len() - 1],
                &mut (&mut schema.fields, &mut schema.types),
                |path, _, local| {
                    if let Some(node) = field_nodes.get(path) {
                        local.0.push((path.to_vec(), node.clone()));
                    }
                },
                |path, _, local| {
                    if let Some(node) = type_nodes.get(path) {
                        local.1.push((path.to_vec(), node.clone()));
                    }
                },
            );
            schema
                .recovered_fields
                .entry(path.to_vec())
                .or_default()
                .push(node);
            return;
        }
    }
    recover_type(&source.field("type"), path, schema);
}

fn recover_type(source: &source::Node, path: &[String], schema: &mut SchemaFields) {
    let dtype = source
        .raw()
        .and_then(canonical_json)
        .and_then(|value| serde_json::from_value::<DataType>(value).ok());
    if let Some(dtype) = dtype {
        let node = Node::present(
            metadata::view::View::Kernel(metadata::kernel_view::KernelView::Type(Arc::new(dtype))),
            source.clone(),
            Arc::default(),
        );
        if qualified(&node)
            && let Some(dtype) = canonical_type(&node)
        {
            let mut field_nodes = BTreeMap::new();
            let mut type_nodes = BTreeMap::new();
            node_inventory(&node, &mut path.to_vec(), &mut field_nodes, &mut type_nodes);
            crate::lint::visit::schema::walk_type(
                dtype,
                path,
                &mut (&mut schema.fields, &mut schema.types),
                |path, _, local| {
                    if let Some(node) = field_nodes.get(path) {
                        local.0.push((path.to_vec(), node.clone()));
                    }
                },
                |path, _, local| {
                    if let Some(node) = type_nodes.get(path) {
                        local.1.push((path.to_vec(), node.clone()));
                    }
                },
            );
            schema
                .recovered_types
                .entry(path.to_vec())
                .or_default()
                .push(node);
            return;
        }
    }
    match source.field("type").string() {
        Some("struct") if !source.field("fields").uncertain() => {
            for field in source.field("fields").elements() {
                if let Some(name) = field.field("name").string() {
                    let mut path = path.to_vec();
                    path.push(name.to_owned());
                    recover_field(&field, &path, schema);
                }
            }
        }
        Some(kind @ ("array" | "map")) => {
            for &(key, segment) in collection_children(kind) {
                let child = source.field(key);
                if !child.absent() && !child.uncertain() {
                    let mut path = path.to_vec();
                    path.push(segment.to_owned());
                    recover_type(&child, &path, schema);
                }
            }
        }
        _ => {}
    }
}

fn source_inventory(
    node: &source::Node,
    path: Option<&[String]>,
    fields: &mut Vec<source::Node>,
    types: &mut Vec<source::Node>,
    paths: &mut BTreeMap<crate::lint::Subject, Vec<String>>,
) {
    types.push(node.clone());
    if let Some(path) = path {
        paths.insert(node.subject.clone(), path.to_vec());
    }
    let tag = node.field("type");
    let kind = tag.string();
    for (key, child) in node.members() {
        if key == "fields" && kind == Some("struct") {
            for field in child.elements() {
                let name = field.field("name");
                let logical = path.zip(name.string()).map(|(path, name)| {
                    let mut path = path.to_vec();
                    path.push(name.to_owned());
                    path
                });
                if let Some(path) = &logical {
                    paths.insert(field.subject.clone(), path.clone());
                }
                fields.push(field.clone());
                for (key, dtype) in field.members() {
                    if key == "type" {
                        source_inventory(&dtype, logical.as_deref(), fields, types, paths);
                    }
                }
            }
        } else if let Some((_, segment)) = kind.and_then(|kind| {
            collection_children(kind)
                .iter()
                .find(|(name, _)| *name == key)
        }) {
            let path = path.map(|path| {
                let mut path = path.to_vec();
                path.push((*segment).into());
                path
            });
            source_inventory(&child, path.as_deref(), fields, types, paths);
        }
    }
}

fn node_inventory(
    node: &Node,
    path: &mut Vec<String>,
    fields: &mut BTreeMap<Vec<String>, Node>,
    types: &mut BTreeMap<Vec<String>, Node>,
) {
    types.insert(path.clone(), node.clone());
    match node.field("type").string() {
        Some("struct") => {
            for field in node.field("fields").elements() {
                if let Some(name) = field.field("name").string() {
                    path.push(name.to_owned());
                    fields.insert(path.clone(), field.clone());
                    node_inventory(&field.field("type"), path, fields, types);
                    path.pop();
                }
            }
        }
        Some("array") => {
            path.push("element".into());
            node_inventory(&node.field("elementType"), path, fields, types);
            path.pop();
        }
        Some("map") => {
            for (key, segment) in [("keyType", "key"), ("valueType", "value")] {
                path.push(segment.into());
                node_inventory(&node.field(key), path, fields, types);
                path.pop();
            }
        }
        _ => {}
    }
}

fn expression_nullness(expr: &Expr) -> Option<bool> {
    match expr {
        Expr::Value(value) => match &value.value {
            SqlValue::Null => Some(true),
            SqlValue::Number(..) | SqlValue::Boolean(_) | SqlValue::SingleQuotedString(_) => {
                Some(false)
            }
            _ => None,
        },
        Expr::Nested(inner) => expression_nullness(inner),
        Expr::Cast { expr, .. } if expression_nullness(expr) == Some(true) => Some(true),
        Expr::UnaryOp {
            op: UnaryOperator::Minus | UnaryOperator::Plus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(value) if matches!(value.value, SqlValue::Number(..)) => Some(false),
            _ => None,
        },
        _ => None,
    }
}

// Preparation records SQL cells without establishing their semantic applicability or coverage.
fn prepare_expressions(
    facts: &MetadataFacts<'_>,
) -> BTreeMap<crate::lint::Subject, Result<Expr, String>> {
    let mut expressions = BTreeMap::new();
    if facts.source_backed {
        for metadata in facts.source.metadata_inputs() {
            for (key, config) in metadata.members() {
                if key == "configuration" {
                    for (key, value) in config.members() {
                        if key.starts_with("delta.constraints.") {
                            cache_expression(
                                &value.subject,
                                value.origins(),
                                value.string(),
                                &mut expressions,
                            );
                        }
                    }
                }
            }
        }
    } else {
        // Native constraints borrow actual qualified Arrow string cells, not synthetic JSON.
        for metadata in facts.metadata_inputs() {
            for (key, config) in metadata.members() {
                if key == "configuration" {
                    for (key, value) in config.members() {
                        if key.starts_with("delta.constraints.") {
                            cache_expression(
                                &value.subject,
                                value.origins(),
                                value.string(),
                                &mut expressions,
                            );
                        }
                    }
                }
            }
        }
    }
    for schema in facts.source.schema_inputs() {
        prepare_annotation_expressions(schema, facts, &mut expressions);
    }
    expressions
}

fn prepare_annotation_expressions(
    dtype: &source::Node,
    facts: &MetadataFacts<'_>,
    expressions: &mut BTreeMap<crate::lint::Subject, Result<Expr, String>>,
) {
    let tag = dtype.field("type");
    for (key, child) in dtype.members() {
        if key == "fields" && tag.string() == Some("struct") {
            for field in child.elements() {
                for (key, annotations) in field.members() {
                    if key == "metadata" {
                        for (key, value) in annotations.members() {
                            if matches!(
                                key.as_str(),
                                "delta.generationExpression" | "CURRENT_DEFAULT" | "EXISTS_DEFAULT"
                            ) {
                                cache_expression(
                                    &value.subject,
                                    value.origins(),
                                    value.string(),
                                    expressions,
                                );
                            } else if key == "delta.invariants" {
                                // The serialized invariant was already decoded by SourceFacts.
                                let invariant = facts.source.embedded(&value);
                                for (key, wrapper) in invariant.members() {
                                    if key == "expression" {
                                        for (key, sql) in wrapper.members() {
                                            if key == "expression" {
                                                cache_expression(
                                                    &sql.subject,
                                                    sql.origins(),
                                                    sql.string(),
                                                    expressions,
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    } else if key == "type" {
                        prepare_annotation_expressions(&annotations, facts, expressions);
                    }
                }
            }
        } else if collection_children(tag.string().unwrap_or_default())
            .iter()
            .any(|(name, _)| *name == key)
        {
            prepare_annotation_expressions(&child, facts, expressions);
        }
    }
}

fn cache_expression(
    subject: &crate::lint::Subject,
    origins: &[Location],
    sql: Option<&str>,
    expressions: &mut BTreeMap<crate::lint::Subject, Result<Expr, String>>,
) {
    if let Some(sql) = sql {
        expressions
            .entry(expression_key(subject, origins))
            .or_insert_with(|| parse_sql(sql));
    }
}

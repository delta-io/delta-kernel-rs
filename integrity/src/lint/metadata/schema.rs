use std::collections::BTreeSet;

use delta_kernel::schema::{PrimitiveType, StructType};

use super::protocol::Features;
use super::{Kind, MetadataFacts, Node, property};
use crate::lint::Fact;
use crate::lint::rules::RuleRun;
use crate::lint::visit::typed::Diagnostics;

/// Reports partition-reference obligations at their original metadata array elements.
pub(in crate::lint) struct PartitionDiagnostics<'a, 'b, 'c> {
    columns: &'a [Node],
    diagnostics: &'a mut Diagnostics<'b, 'c>,
}

impl PartitionDiagnostics<'_, '_, '_> {
    /// Records a contradiction for one original table-authored reference.
    pub(in crate::lint) fn violation(
        &mut self,
        index: usize,
        expected: &str,
        observed: impl Into<String>,
    ) {
        if let Some(column) = self.columns.get(index) {
            self.diagnostics.with_source(column, |d| {
                d.violation_here(expected, observed);
                d.evaluated_here();
            });
        }
    }

    /// Completes this reference's independently evaluated obligations.
    pub(in crate::lint) fn evaluated(&mut self, index: usize) {
        if let Some(column) = self.columns.get(index) {
            self.diagnostics.source_evaluated(column);
        }
    }
}

/// Runs a canonical partition assertion when its own schema and references are qualified.
///
/// This borrows the prepared schema independently of whole-table configuration. `false` asks
/// the caller to retain its invalid-input recovery checks, without running a second healthy pass.
pub(in crate::lint) fn partition_columns(
    schema: &Node,
    columns: &Node,
    diagnostics: &mut Diagnostics<'_, '_>,
    check: impl FnOnce(&StructType, &[String], &mut PartitionDiagnostics<'_, '_, '_>),
) -> bool {
    let Some(canonical) = schema.struct_type() else {
        return false;
    };
    if !columns.kind(Kind::Array) {
        return false;
    }
    let nodes = columns.elements();
    let Some(names) = nodes
        .iter()
        .map(|node| node.string().map(str::to_owned))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    diagnostics.source_evaluated(columns);
    let fields: std::collections::BTreeMap<_, _> = schema
        .field("fields")
        .elements()
        .into_iter()
        .filter_map(|field| Some((field.field("name").string()?.to_owned(), field)))
        .collect();
    for name in &names {
        if let Some(field) = fields.get(name) {
            diagnostics.source_evaluated(field);
        }
    }
    check(
        canonical,
        &names,
        &mut PartitionDiagnostics {
            columns: &nodes,
            diagnostics,
        },
    );
    true
}

pub(super) fn feature_use(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    let mode = property(&facts.metadata, "delta.columnMapping.mode");
    match mapping_enabled(&facts.metadata) {
        Fact::Usable { value: true, .. } => facts.features.require(&["columnMapping"], &mode, run),
        Fact::Usable { value: false, .. } => mode.inapplicable(run),
        _ => mode.block(run, "mapping feature use depends on qualified mapping mode"),
    }
    for schema in facts.schema_inputs() {
        data_type(
            &schema,
            true,
            &facts.features,
            run,
            column_feature_use,
            primitive,
        );
    }
}

pub(super) fn resolve(schema: &Node, path: &[String], physical: bool) -> Node {
    let Some((first, rest)) = path.split_first() else {
        return unavailable(schema, "column resolution requires a nonempty path");
    };
    if schema.field("type").string() != Some("struct") {
        return unavailable(
            schema,
            "column resolution requires an unambiguous struct type",
        );
    }
    let fields = schema.field("fields");
    if !fields.kind(Kind::Array) {
        return unavailable(&fields, "column enumeration is unavailable or ambiguous");
    }
    let mut matches = Vec::new();
    let mut unknown = false;
    for field in fields.elements() {
        let name = if physical {
            field
                .field("metadata")
                .field("delta.columnMapping.physicalName")
        } else {
            field.field("name")
        };
        match name.string() {
            Some(name)
                if if physical {
                    name == first
                } else {
                    name.to_lowercase() == first.to_lowercase()
                } =>
            {
                matches.push(field);
            }
            Some(_) => {}
            None => unknown = true,
        }
    }
    if matches.len() > 1 || (!matches.is_empty() && unknown) {
        return Node {
            fact: Fact::Ambiguous {
                origins: matches
                    .iter()
                    .flat_map(|node| node.origins().to_vec())
                    .collect(),
            },
            subject: fields.subject,
        };
    }
    if unknown {
        return unavailable(
            &fields,
            "malformed or ambiguous names prevent proving column absence",
        );
    }
    if let Some(field) = matches.pop() {
        if rest.is_empty() {
            field
        } else {
            resolve(&field.field("type"), rest, physical)
        }
    } else {
        Node {
            fact: Fact::Absent {
                origins: fields.origins().to_vec(),
            },
            subject: fields.subject,
        }
    }
}

pub(super) fn usable_type(node: &Node, run: &mut RuleRun<'_>) -> bool {
    if node.kind(Kind::String) || node.kind(Kind::Object) {
        node.evaluated(run);
        true
    } else {
        node.block(
            run,
            "traversal requires an unambiguous type name or type object",
        );
        false
    }
}

/// Checks partition references through canonical schemas or localized invalid-input recovery.
pub(in crate::lint) fn partition_inputs(
    facts: &MetadataFacts<'_>,
    diagnostics: &mut Diagnostics<'_, '_>,
) {
    if facts.source_backed && facts.schema.struct_type().is_none() {
        super::source::partition_recovery(&facts.source, diagnostics);
        return;
    }
    for metadata in facts.metadata_inputs() {
        let columns = metadata.field("partitionColumns");
        let checked = partition_columns(
            &facts.schema,
            &columns,
            diagnostics,
            super::partitions::check,
        );
        if checked {
            continue;
        }
        if !facts.source_backed
            && facts
                .source
                .native_partition_recovery(&metadata, diagnostics)
        {
            continue;
        }
        if !diagnostics.source_usable(&columns, Kind::Array) {
            continue;
        }
        let mut seen = BTreeSet::new();
        for name in columns.elements() {
            if !diagnostics.source_usable(&name, Kind::String) {
                continue;
            }
            let Some(text) = name.string() else {
                continue;
            };
            let repeated = !seen.insert(text.to_lowercase());
            diagnostics.with_source(&name, |d| super::partitions::duplicate(text, repeated, d));
            let field = resolve(&facts.schema, &[text.into()], false);
            if field.absent()
                || field
                    .field("name")
                    .string()
                    .is_some_and(|name| name != text)
            {
                diagnostics.with_source(&name, |d| super::partitions::existing(text, false, d));
                continue;
            }
            if !diagnostics.source_usable(&field, Kind::Object) {
                continue;
            }
            let dtype = field.field("type");
            match dtype.string() {
                _ if dtype.kind(Kind::Object) => diagnostics
                    .with_source(&name, |d| super::partitions::eligible("complex type", d)),
                Some(ty) if matches!(ty, "variant" | "file" | "void") => {
                    diagnostics.with_source(&name, |d| super::partitions::eligible(ty, d));
                }
                Some(ty) if serde_json::from_value::<PrimitiveType>(ty.into()).is_ok() => {
                    diagnostics.source_evaluated(&name);
                }
                _ => diagnostics.source_block(
                    &dtype,
                    "partition type eligibility is unavailable or unsupported",
                ),
            }
        }
    }
}

/// Reads mapping activation independently of schema or whole-table configuration.
pub(super) fn mapping_enabled(metadata: &Node) -> Fact<bool> {
    let config = metadata.field("configuration");
    let mode = config.field("delta.columnMapping.mode");
    match mode.string() {
        Some(text @ ("name" | "id" | "none")) => Fact::Usable {
            value: text != "none",
            origins: mode.origins().to_vec(),
        },
        _ if mode.absent() && config.kind(Kind::Object) => Fact::Usable {
            value: false,
            origins: mode.origins().to_vec(),
        },
        _ if matches!(mode.fact, Fact::Ambiguous { .. }) => Fact::Ambiguous {
            origins: mode.origins().to_vec(),
        },
        _ => Fact::Unavailable {
            reason: "mapping mode cannot be determined".into(),
            origins: mode.origins().to_vec(),
        },
    }
}

fn unavailable(node: &Node, reason: &str) -> Node {
    Node {
        fact: Fact::Unavailable {
            reason: reason.into(),
            origins: node.origins().to_vec(),
        },
        subject: node.subject.clone(),
    }
}

fn data_type(
    node: &Node,
    root: bool,
    features: &Features,
    run: &mut RuleRun<'_>,
    field_check: fn(&Node, &Features, &mut RuleRun<'_>),
    primitive_check: fn(&Node, &str, &Features, &mut RuleRun<'_>),
) {
    if let Some(name) = node.string() {
        if root {
            node.block(run, "table schema is not a struct object");
        }
        primitive_check(node, name, features, run);
        return;
    }
    if !node.usable(Kind::Object, run) {
        return;
    }
    let tag = node.field("type");
    if !tag.usable(Kind::String, run) {
        return;
    }
    if root && tag.string() != Some("struct") {
        tag.block(run, "table schema is not a struct");
    }
    match tag.string() {
        Some("struct") => {
            node.field("fields").usable(Kind::Array, run);
        }
        Some("array") => {
            usable_type(&node.field("elementType"), run);
        }
        Some("map") => {
            usable_type(&node.field("keyType"), run);
            usable_type(&node.field("valueType"), run);
        }
        _ => {
            tag.block(run, "schema type object semantics are unavailable");
        }
    }
    for (key, child) in node.members() {
        if key == "fields" {
            fields(&child, features, run, field_check, primitive_check);
        } else if matches!(key.as_str(), "elementType" | "keyType" | "valueType") {
            data_type(&child, false, features, run, field_check, primitive_check);
        }
    }
    node.evaluated(run);
}

fn fields(
    node: &Node,
    features: &Features,
    run: &mut RuleRun<'_>,
    field_check: fn(&Node, &Features, &mut RuleRun<'_>),
    primitive_check: fn(&Node, &str, &Features, &mut RuleRun<'_>),
) {
    if !node.usable(Kind::Array, run) {
        return;
    }
    for field in node.elements() {
        if !field.usable(Kind::Object, run) {
            continue;
        }
        field_check(&field, features, run);
        let dtype = field.field("type");
        if usable_type(&dtype, run) {
            data_type(&dtype, false, features, run, field_check, primitive_check);
        }
        field.evaluated(run);
    }
}

fn column_feature_use(field: &Node, features: &Features, run: &mut RuleRun<'_>) {
    let metadata = field.field("metadata");
    if metadata.absent() {
        metadata.inapplicable(run);
        return;
    }
    if !metadata.usable(Kind::Object, run) {
        return;
    }
    for (key, value) in metadata.members() {
        let feature = match key.as_str() {
            "delta.generationExpression" => Some(&["generatedColumns"][..]),
            "CURRENT_DEFAULT" | "EXISTS_DEFAULT" => Some(&["allowColumnDefaults"][..]),
            "delta.invariants" => Some(&["invariants"][..]),
            "__COLLATIONS" => Some(&["collations", "collations-preview"][..]),
            "delta.typeChanges" => Some(&["typeWidening", "typeWidening-preview"][..]),
            name if name.starts_with("delta.identity.") => Some(&["identityColumns"][..]),
            _ => None,
        };
        if let Some(names) = feature {
            features.require(names, &value, run);
        }
    }
}

fn primitive(node: &Node, name: &str, features: &Features, run: &mut RuleRun<'_>) {
    match name {
        "timestamp_ntz" => features.require(&["timestampNtz"], node, run),
        "variant" => features.require(&["variantType", "variantType-preview"], node, run),
        "file" => features.require(&["fileType", "fileType-preview"], node, run),
        name if name.starts_with("geometry(") || name.starts_with("geography(") => {
            features.require(&["geospatial"], node, run)
        }
        _ => node.evaluated(run),
    }
}

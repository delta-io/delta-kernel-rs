use std::collections::{BTreeMap, BTreeSet};

use delta_kernel::schema::PrimitiveType;

use super::{Kind, Node, SourceFacts};
use crate::lint::rules::RuleRun;
use crate::lint::{Fact, RawValue};

pub(in crate::lint::metadata) fn schema_json(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for schema in facts.schema_inputs() {
        json(schema, run);
        embedded_invariants(schema, facts, run);
    }
}

pub(in crate::lint::metadata) fn serialization(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for schema in facts.schema_inputs() {
        serialized_type(schema, true, run);
    }
}

pub(in crate::lint::metadata) fn names(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for schema in facts.schema_inputs() {
        data_type(
            schema,
            true,
            facts,
            run,
            |field, names, _, run| {
                let name = field.field("name");
                if name.usable(Kind::String, run)
                    && let Some(text) = name.string()
                    && !names.insert(text.to_lowercase())
                {
                    name.violation(run, "case-insensitively unique field name", text);
                }
            },
            |_, _, _| {},
            |_, _, _| {},
        );
    }
}

pub(in crate::lint::metadata) fn types(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for schema in facts.schema_inputs() {
        data_type(
            schema,
            true,
            facts,
            run,
            |_, _, _, _| {},
            primitive,
            unknown_type,
        );
    }
}

/// Checks every cached original mapping annotation occurrence.
pub(in crate::lint::metadata) fn mapping_fields(fields: &[Node], run: &mut RuleRun<'_>) {
    for field in fields {
        if !field.usable(Kind::Object, run) {
            continue;
        }
        let metadata = field.field("metadata");
        if metadata.uncertain() {
            metadata.block(run, "mapping annotation map is ambiguous or unavailable");
        }
        for (key, map) in field.members() {
            if key != "metadata" || !map.require(Kind::Object, true, run) {
                continue;
            }
            for (key, kind) in [
                ("delta.columnMapping.id", Kind::Integer),
                ("delta.columnMapping.physicalName", Kind::String),
            ] {
                if !map.field(key).absent() {
                    raw_kind(&map, key, kind, true, run);
                }
            }
            let nested = map.field("delta.columnMapping.nested.ids");
            if !nested.absent() {
                super::raw_fields(&map, "delta.columnMapping.nested.ids", |value| {
                    nested_ids(value, run)
                });
            }
        }
        usable_type(&field.field("type"), run);
    }
}

/// Checks cached annotation shapes without another recursive schema traversal.
pub(in crate::lint::metadata) fn annotation_fields(
    fields: &[Node],
    types: &[Node],
    invariants: &BTreeMap<crate::lint::Subject, Node>,
    run: &mut RuleRun<'_>,
) {
    for dtype in types {
        if dtype.string().is_some() {
            continue;
        }
        if !dtype.usable(Kind::Object, run) {
            continue;
        }
        let tag = dtype.field("type");
        if tag.usable(Kind::String, run) {
            match tag.string() {
                Some("struct") => {
                    dtype.field("fields").usable(Kind::Array, run);
                }
                Some("array") => {
                    usable_type(&dtype.field("elementType"), run);
                }
                Some("map") => {
                    usable_type(&dtype.field("keyType"), run);
                    usable_type(&dtype.field("valueType"), run);
                }
                Some("variant") => {}
                Some(other) => unknown_type(&tag, other, run),
                _ => {}
            }
        }
        dtype.evaluated(run);
    }
    for field in fields {
        if field.usable(Kind::Object, run) {
            usable_type(&field.field("type"), run);
            column_annotations(
                field,
                &|node| {
                    invariants
                        .get(&node.subject)
                        .cloned()
                        .unwrap_or_else(|| node.clone())
                },
                run,
            );
            field.evaluated(run);
        }
    }
}

/// Retains source traversal gaps independently of mapping activation.
pub(in crate::lint::metadata) fn mapping_types(types: &[Node], run: &mut RuleRun<'_>) {
    for dtype in types {
        if dtype.string().is_some() {
            continue;
        }
        if !dtype.usable(Kind::Object, run) {
            continue;
        }
        dtype.field("type").usable(Kind::String, run);
        for (key, value) in dtype.members() {
            if key == "fields" {
                value.usable(Kind::Array, run);
            }
        }
        dtype.evaluated(run);
    }
}

pub(super) fn usable_type(node: &Node, run: &mut RuleRun<'_>) -> bool {
    if matches!(node.raw(), Some(RawValue::String(_) | RawValue::Object(_))) {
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

fn serialized_type(node: &Node, root: bool, run: &mut RuleRun<'_>) {
    if node.string().is_some() {
        if root {
            node.violation(
                run,
                "a struct object for the table schema",
                "primitive root",
            );
        }
        return;
    }
    if !node.require(Kind::Object, true, run) {
        return;
    }
    let tag = node.field("type");
    let valid = raw_kind(node, "type", Kind::String, true, run);
    if root && valid && tag.string() != Some("struct") {
        tag.violation(run, "struct", "table schema is not a struct");
    }
    if valid {
        match tag.string() {
            Some("struct") => {
                raw_kind(node, "fields", Kind::Array, true, run);
            }
            Some("array") => {
                raw_kind(node, "containsNull", Kind::Boolean, true, run);
                let element = node.field("elementType");
                if element.uncertain() {
                    element.block(run, "array element type is ambiguous or unavailable");
                } else if element.absent() {
                    element.violation(run, "required array element type", "absent");
                }
            }
            Some("map") => {
                raw_kind(node, "valueContainsNull", Kind::Boolean, true, run);
                for key in ["keyType", "valueType"] {
                    if node.field(key).uncertain() {
                        node.field(key)
                            .block(run, "map child type is ambiguous or unavailable");
                    } else if node.field(key).absent() {
                        node.field(key)
                            .violation(run, "required map type", "absent");
                    }
                }
            }
            _ => {}
        }
    }
    // Observed member contracts and children remain checkable when the type tag is ambiguous.
    for (key, child) in node.members() {
        match key.as_str() {
            "fields" => serialized_fields(&child, run),
            "elementType" | "keyType" | "valueType" => serialized_type(&child, false, run),
            "containsNull" | "valueContainsNull" => {
                let required_tag = if key == "containsNull" {
                    "array"
                } else {
                    "map"
                };
                if node
                    .members()
                    .iter()
                    .any(|(key, tag)| key == "type" && tag.string() == Some(required_tag))
                {
                    child.require(Kind::Boolean, true, run);
                }
            }
            _ => {}
        }
    }
    node.evaluated(run);
}

fn serialized_fields(node: &Node, run: &mut RuleRun<'_>) {
    if !node.require(Kind::Array, true, run) {
        return;
    }
    for field in node.elements() {
        if !field.require(Kind::Object, true, run) {
            continue;
        }
        raw_kind(&field, "name", Kind::String, true, run);
        raw_kind(&field, "metadata", Kind::Object, false, run);
        let metadata_present = field.members().iter().any(|(key, _)| key == "metadata");
        raw_kind(&field, "nullable", Kind::Boolean, metadata_present, run);
        if field.field("type").uncertain() {
            field
                .field("type")
                .block(run, "field type is ambiguous or unavailable");
        } else if field.field("type").absent() {
            field
                .field("type")
                .violation(run, "required field type", "absent");
        }
        for (key, child) in field.members() {
            if key == "type" {
                serialized_type(&child, false, run);
            }
        }
        field.evaluated(run);
    }
}

fn data_type(
    node: &Node,
    root: bool,
    facts: &SourceFacts<'_>,
    run: &mut RuleRun<'_>,
    field_check: fn(&Node, &mut BTreeSet<String>, &SourceFacts<'_>, &mut RuleRun<'_>),
    primitive_check: fn(&Node, &str, &mut RuleRun<'_>),
    unknown_check: fn(&Node, &str, &mut RuleRun<'_>),
) {
    if let Some(name) = node.string() {
        if root {
            node.block(run, "table schema is not a struct object");
        }
        primitive_check(node, name, run);
        return;
    }
    if !node.usable(Kind::Object, run) {
        return;
    }
    let tag = node.field("type");
    let valid = tag.usable(Kind::String, run);
    if root && valid && tag.string() != Some("struct") {
        tag.block(run, "table schema is not a struct");
    }
    if valid {
        match tag.string() {
            Some("struct") => {
                node.field("fields").usable(Kind::Array, run);
            }
            Some("array") => {
                usable_type(&node.field("elementType"), run);
            }
            Some("map") => {
                for key in ["keyType", "valueType"] {
                    usable_type(&node.field(key), run);
                }
            }
            Some("variant") => {}
            Some(other) => unknown_check(&tag, other, run),
            _ => {}
        }
    }
    for (key, child) in node.members() {
        if key == "fields" {
            if !child.usable(Kind::Array, run) {
                continue;
            }
            let mut names = BTreeSet::new();
            for field in child.elements() {
                if !field.usable(Kind::Object, run) {
                    continue;
                }
                usable_type(&field.field("type"), run);
                field_check(&field, &mut names, facts, run);
                for (key, child) in field.members() {
                    if key == "type" {
                        data_type(
                            &child,
                            false,
                            facts,
                            run,
                            field_check,
                            primitive_check,
                            unknown_check,
                        );
                    }
                }
                field.evaluated(run);
            }
        } else if matches!(key.as_str(), "elementType" | "keyType" | "valueType") {
            data_type(
                &child,
                false,
                facts,
                run,
                field_check,
                primitive_check,
                unknown_check,
            );
        }
    }
    node.evaluated(run);
}

fn unknown_type(node: &Node, name: &str, run: &mut RuleRun<'_>) {
    node.block(
        run,
        format!("schema type object semantics are not implemented: {name}"),
    );
}

fn raw_kind(parent: &Node, key: &str, kind: Kind, required: bool, run: &mut RuleRun<'_>) -> bool {
    let qualified = parent.field(key);
    let occurrences: Vec<_> = parent
        .members()
        .into_iter()
        .filter(|(name, _)| name == key)
        .map(|(_, value)| value)
        .collect();
    if occurrences.len() != 1 {
        qualified.require(kind, required, run);
    }
    for occurrence in occurrences {
        occurrence.require(kind, true, run);
    }
    qualified.raw().is_some_and(|value| kind.matches(value))
}

fn column_annotations(field: &Node, embedded: &impl Fn(&Node) -> Node, run: &mut RuleRun<'_>) {
    let qualified = field.field("metadata");
    if qualified.absent() {
        qualified.inapplicable(run);
        return;
    }
    if qualified.uncertain() {
        qualified.block(run, "annotation map is ambiguous or unavailable");
    }
    for (key, metadata) in field.members() {
        if key != "metadata" {
            continue;
        }
        let valid = metadata.require(Kind::Object, true, run);
        if !valid {
            continue;
        }
        for (key, value) in metadata.members() {
            match key.as_str() {
                "delta.generationExpression"
                | "CURRENT_DEFAULT"
                | "EXISTS_DEFAULT"
                | "delta.invariants" => {
                    if value.require(Kind::String, true, run) && key == "delta.invariants" {
                        let invariant = embedded(&value);
                        let object = if invariant.raw().is_some() {
                            invariant.require(Kind::Object, true, run)
                        } else {
                            invariant.usable(Kind::Object, run)
                        };
                        if object {
                            raw_kind(&invariant, "expression", Kind::Object, true, run);
                            for (key, wrapper) in invariant.members() {
                                if key == "expression"
                                    && matches!(wrapper.raw(), Some(RawValue::Object(_)))
                                {
                                    raw_kind(&wrapper, "expression", Kind::String, true, run);
                                }
                            }
                        }
                    }
                }
                key if key.starts_with("delta.identity.") => {
                    match key {
                        "delta.identity.start" | "delta.identity.highWaterMark" => {
                            value.require(Kind::Integer, true, run);
                        }
                        "delta.identity.step" => {
                            value.require(Kind::Integer, true, run);
                        }
                        "delta.identity.allowExplicitInsert" => {
                            value.require(Kind::Boolean, true, run);
                        }
                        _ => value.block(run, "unknown identity annotation semantics"),
                    }
                    for (required, kind) in [
                        ("delta.identity.start", Kind::Integer),
                        ("delta.identity.step", Kind::Integer),
                        ("delta.identity.allowExplicitInsert", Kind::Boolean),
                    ] {
                        metadata.field(required).require(kind, true, run);
                    }
                }
                "__COLLATIONS" => {
                    if value.require(Kind::Object, true, run) {
                        for (_, identifier) in value.members() {
                            identifier.require(Kind::String, true, run);
                        }
                    }
                }
                "delta.typeChanges" => {
                    if value.require(Kind::Array, true, run) {
                        for change in value.elements() {
                            if !change.require(Kind::Object, true, run) {
                                continue;
                            }
                            for name in ["fromType", "toType"] {
                                raw_kind(&change, name, Kind::String, true, run);
                            }
                            raw_kind(&change, "fieldPath", Kind::String, false, run);
                        }
                    }
                }
                "delta.columnMapping.id"
                | "delta.columnMapping.physicalName"
                | "delta.columnMapping.nested.ids"
                | "comment" => {
                    value.inapplicable(run);
                }
                key if key.to_ascii_lowercase().starts_with("delta.") => {
                    value.block(run, "reserved annotation semantics are not implemented");
                }
                _ => value.inapplicable(run),
            }
        }
    }
}

fn embedded_invariants(dtype: &Node, facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for (key, child) in dtype.members() {
        if key == "fields" {
            for field in child.elements() {
                for (key, metadata) in field.members() {
                    if key == "metadata" {
                        for (key, value) in metadata.members() {
                            if key == "delta.invariants" {
                                if value.string().is_some() {
                                    json(&facts.embedded(&value), run);
                                } else {
                                    value.block(run, "invariant JSON requires a string annotation");
                                }
                            }
                        }
                    } else if key == "type" {
                        embedded_invariants(&metadata, facts, run);
                    }
                }
            }
        } else if matches!(key.as_str(), "elementType" | "keyType" | "valueType") {
            embedded_invariants(&child, facts, run);
        }
    }
}

fn primitive(node: &Node, name: &str, run: &mut RuleRun<'_>) {
    if name.starts_with("geometry(") || name.starts_with("geography(") {
        node.block(
            run,
            format!("schema type contracts are not implemented: {name}"),
        );
    } else if matches!(name, "variant" | "file") {
        node.evaluated(run);
    } else if let Err(error) = serde_json::from_value::<PrimitiveType>(name.into()) {
        if name.starts_with("decimal") {
            node.violation(run, "valid decimal precision and scale", error.to_string());
        } else {
            node.block(run, format!("schema type is not understood: {name}"));
        }
    } else {
        node.evaluated(run);
    }
}

fn json(node: &Node, run: &mut RuleRun<'_>) {
    match &node.fact {
        Fact::Malformed { .. } => {
            node.violation(run, "valid embedded JSON", "malformed embedded JSON");
        }
        Fact::Usable { value, .. } => {
            if let RawValue::Object(_) = value {
                let members = node.members();
                let mut counts = BTreeMap::new();
                let mut first = BTreeMap::new();
                for (key, member) in &members {
                    *counts.entry(key.clone()).or_insert(0) += 1;
                    first.entry(key.clone()).or_insert_with(|| member.clone());
                }
                for (key, member) in members {
                    if counts.get(&key).is_some_and(|count| *count > 1)
                        && let Some(first) = first.get(&key)
                    {
                        related(&member, first)
                            .block(run, format!("duplicate embedded JSON member {key:?}"));
                    }
                    json(&member, run);
                }
            } else if let RawValue::Array(_) = value {
                for element in node.elements() {
                    json(&element, run);
                }
            }
            node.evaluated(run);
        }
        _ => node.block(run, "embedded JSON is unavailable or ambiguous"),
    }
}

fn related(node: &Node, first: &Node) -> Node {
    let mut node = node.clone();
    let mut origins = node.origins().to_vec();
    origins.extend(first.origins().iter().cloned());
    match &mut node.fact {
        Fact::Usable { origins: old, .. }
        | Fact::Absent { origins: old }
        | Fact::Malformed { origins: old }
        | Fact::Ambiguous { origins: old }
        | Fact::Unavailable { origins: old, .. } => *old = origins,
    }
    node
}

fn nested_ids(node: &Node, run: &mut RuleRun<'_>) {
    if !node.require(Kind::Object, true, run) {
        return;
    }
    for (name, value) in node.members() {
        let qualified = node.field(&name);
        if qualified.uncertain() {
            qualified.block(run, "nested collection id has repeated declarations");
        }
        value.require(Kind::Integer, true, run);
    }
}

//! Shared source qualification and canonical field/type inventory for selected metadata.

pub(in crate::lint::metadata) mod prepare;

mod expressions;

#[cfg(test)]
include!("tests.rs");

use std::collections::BTreeMap;

use delta_kernel::schema::{DataType, PrimitiveType, StructField, StructType};
use sqlparser::ast::Expr;

use self::prepare::matching_root;
use super::{Fact, Kind, MetadataFacts, Node, property, source};

use crate::lint::Location;
use crate::lint::visit::metadata::MetadataRoot;
use crate::lint::visit::typed::{Diagnostics, Provider};
/// Requests fields independently of full table configuration and supported protocol construction.
pub(in crate::lint) fn fields() -> FieldProvider {
    FieldProvider
}
/// An immutable shared analysis capability, not a second schema representation.
pub(in crate::lint) struct FieldProvider;
impl Provider<MetadataRoot> for FieldProvider {
    type Value<'a> = &'a Fields;
    fn get<'a>(facts: &'a MetadataFacts<'_>) -> Result<&'a Fields, String> {
        Ok(facts.point_fields())
    }
}

/// Holds only original anchors and paths into the existing canonical schema storage.
pub(in crate::lint) struct Fields {
    governing: Node,
    protocol: Node,
    mode: Fact<bool>,
    metadata: Node,
    schemas: Vec<SchemaFields>,
    raw_fields: Vec<source::Node>,
    source_groups: Vec<Vec<source::Node>>,
    raw_types: Vec<source::Node>,
    invariants: BTreeMap<crate::lint::Subject, source::Node>,
    defaults: BTreeMap<crate::lint::Subject, Option<bool>>,
    sql_expressions: BTreeMap<crate::lint::Subject, Result<Expr, String>>,
    paths: BTreeMap<crate::lint::Subject, Vec<String>>,
}
/// One original schema cohort; local passes cannot accidentally merge alternative populations.
pub(in crate::lint) struct SchemaFields {
    root: Node,
    fields: Vec<(Vec<String>, Node)>,
    types: Vec<(Vec<String>, Node)>,
    nested_keys: Vec<(Vec<String>, Vec<String>, source::Node)>,
    nested_rows: Vec<(Option<Vec<String>>, String, i64, source::Node)>,
    nested_gaps: Vec<source::Node>,
    changes: Vec<super::advanced::schema::TypeChange>,
    change_containers: Vec<source::Node>,
    annotations: Vec<(Option<Vec<String>>, source::Node)>,
    recovered_fields: BTreeMap<Vec<String>, Vec<Node>>,
    recovered_types: BTreeMap<Vec<String>, Vec<Node>>,
}
impl SchemaFields {
    /// Supplies closed nested-ID name populations and independently qualified Long entries.
    ///
    /// A malformed value blocks its comparison while known keys and other entries remain usable.
    /// Paths identify the owning named field; physical-prefix/range/feature predicates remain
    /// callers'. Values without a resolved owner path are available through [`Self::nested_ids`].
    pub(in crate::lint) fn nested_allocations<'a, L>(
        &'a self,
        local: &mut L,
        keys: impl Fn(&'a [String], &'a [String], &mut L, &mut Diagnostics<'_, '_>),
        value: impl Fn(&'a [String], &'a str, i64, &mut L, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for gap in &self.nested_gaps {
            d.source_block(
                &source_anchor(gap),
                "nested allocation operand is malformed, ambiguous or unavailable",
            );
        }
        for (path, names, source) in &self.nested_keys {
            let anchor = source_anchor(source);
            d.with_source(&anchor, |d| keys(path, names, local, d));
        }
        for (path, name, id, source) in &self.nested_rows {
            if let Some(path) = path {
                let anchor = source_anchor(source);
                d.with_source(&anchor, |d| value(path, name, *id, local, d));
            }
        }
    }

    /// Supplies qualified nested ID scalars independently of their optional logical owner path.
    pub(in crate::lint) fn nested_ids<L>(
        &self,
        local: &mut L,
        check: impl Fn(i64, &mut L, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (_, _, id, source) in &self.nested_rows {
            let anchor = source_anchor(source);
            d.with_source(&anchor, |d| check(*id, local, d));
        }
    }

    /// Borrows every qualified named field without rewalking its recursive type.
    pub(in crate::lint) fn each_field<'a, L>(
        &'a self,
        local: &mut L,
        check: impl Fn(&'a [String], &'a StructField, &mut L, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let schema = self;
        if canonical_schema(&schema.root).is_none() {
            d.source_block(
                &schema.root,
                "some canonical fields are unavailable or ambiguous",
            );
        }
        for (path, node) in &schema.fields {
            if let Some(field) = schema.field_at(path, node.origins()) {
                if !qualified(node) {
                    d.source_block(
                        node,
                        "canonical field contains unqualified original components",
                    );
                    continue;
                }
                d.with_source(node, |d| check(path, field, local, d));
                d.source_evaluated(node);
            }
        }
        d.source_evaluated(&schema.root);
    }

    /// Borrows named and unnamed collection types from the same canonical inventory.
    pub(in crate::lint) fn each_type<'a, L>(
        &'a self,
        local: &mut L,
        check: impl Fn(&'a [String], &'a DataType, &mut L, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let schema = self;
        if canonical_schema(&schema.root).is_none() {
            d.source_block(
                &schema.root,
                "some canonical types are unavailable or ambiguous",
            );
        }
        for (path, node) in &schema.types {
            if let Some(dtype) = schema.type_at(path, node.origins()) {
                if !qualified(node) {
                    d.source_block(
                        node,
                        "canonical type contains unqualified original components",
                    );
                    continue;
                }
                d.with_source(node, |d| check(path, dtype, local, d));
            }
        }
    }
    /// Supplies independently qualified record endpoints from this original schema cohort.
    pub(in crate::lint) fn type_changes(
        &self,
        check: impl Fn(&PrimitiveType, &PrimitiveType, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.change_sources(d);
        for change in &self.changes {
            change.endpoints(&check, d);
        }
    }
    /// Supplies collection-path proofs independently of the record's endpoint support.
    pub(in crate::lint) fn type_change_paths(
        &self,
        check: impl Fn(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.change_sources(d);
        for change in &self.changes {
            change.path(&check, d);
        }
    }

    /// Supplies qualified field identifiers independently of their optional logical paths.
    pub(in crate::lint) fn identities<L>(
        &self,
        local: &mut L,
        check: impl Fn(Option<&[String]>, i64, Option<&str>, &mut L, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (path, field) in &self.annotations {
            if !field.origins().iter().all(|origin| origin.unique) {
                d.source_block(
                    &source_anchor(field),
                    "ambiguous field population prevents ID comparison",
                );
                continue;
            }
            let metadata = field.field("metadata");
            let id = metadata.field("delta.columnMapping.id");
            let physical = metadata.field("delta.columnMapping.physicalName");
            if let Some(value) = id.integer() {
                let anchor = source_anchor(&id);
                d.with_source(&anchor, |d| {
                    check(path.as_deref(), value, physical.string(), local, d);
                });
            } else {
                d.source_block(
                    &source_anchor(&id),
                    "identifier requires an unambiguous integer",
                );
            }
        }
    }
    /// Supplies native naming operands at the physical-name leaf, retaining the ID witness.
    pub(in crate::lint) fn physical_names(
        &self,
        check: impl Fn(i64, &str, &[Location], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (_, field) in &self.annotations {
            let metadata = field.field("metadata");
            let id = metadata.field("delta.columnMapping.id");
            let physical = metadata.field("delta.columnMapping.physicalName");
            match (id.integer(), physical.string()) {
                (Some(value), Some(name)) => {
                    let anchor = source_anchor(&physical);
                    d.with_source(&anchor, |d| check(value, name, id.origins(), d));
                }
                _ => d.source_block(
                    &source_anchor(field),
                    "native field identity requires a qualified ID and physical name",
                ),
            }
        }
    }

    fn change_sources(&self, d: &mut Diagnostics<'_, '_>) {
        if canonical_schema(&self.root).is_none() {
            d.source_block(
                &self.root,
                "some type-change targets are unavailable or ambiguous",
            );
        }
        for changes in &self.change_containers {
            if changes.absent() {
                d.source_inapplicable(&source_anchor(changes));
            } else {
                d.raw_source_usable(changes, Kind::Array);
            }
        }
    }

    fn field_at(&self, path: &[String], origins: &[Location]) -> Option<&StructField> {
        if let Some(schema) = canonical_schema(&self.root) {
            return resolve_field(schema, path);
        }
        for length in (0..=path.len()).rev() {
            if let Some(roots) = self.recovered_fields.get(&path[..length])
                && let Some(root) = matching_root(roots, origins)
            {
                let field = canonical_field(root)?;
                if length == path.len() {
                    return Some(field);
                }
                let (last, rest) = path[length..].split_last()?;
                let DataType::Struct(parent) = descend_type(field.data_type(), rest)? else {
                    return None;
                };
                return parent.field(last);
            }
            if let Some(roots) = self.recovered_types.get(&path[..length])
                && let Some(root) = matching_root(roots, origins)
            {
                let (last, rest) = path[length..].split_last()?;
                let DataType::Struct(parent) = descend_type(canonical_type(root)?, rest)? else {
                    return None;
                };
                return parent.field(last);
            }
        }
        None
    }
    fn type_at(&self, path: &[String], origins: &[Location]) -> Option<&DataType> {
        if let Some(schema) = canonical_schema(&self.root) {
            return resolve_type(schema, path);
        }
        for length in (0..=path.len()).rev() {
            if let Some(roots) = self.recovered_fields.get(&path[..length])
                && let Some(root) = matching_root(roots, origins)
            {
                return descend_type(canonical_field(root)?.data_type(), &path[length..]);
            }
            if let Some(roots) = self.recovered_types.get(&path[..length])
                && let Some(root) = matching_root(roots, origins)
            {
                return descend_type(canonical_type(root)?, &path[length..]);
            }
        }
        None
    }
}

impl Fields {
    /// Retargets a selected metadata obligation without exposing its semantic representation.
    pub(in crate::lint) fn metadata_context(
        &self,
        check: impl Fn(&mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        d.with_source(&self.metadata, check);
    }
    /// Queries the existing protocol feature catalog without requiring full configuration.
    pub(in crate::lint) fn supports(
        &self,
        name: &str,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        match super::feature(&self.protocol, name) {
            Fact::Usable { value, .. } => Some(value),
            _ => {
                d.source_block(&self.protocol, format!("support for {name} is unavailable"));
                None
            }
        }
    }
    /// Queries a known boolean table property at its original evidence anchor.
    pub(in crate::lint) fn enabled(&self, key: &str, d: &mut Diagnostics<'_, '_>) -> Option<bool> {
        if !self.defined_property(key, d) {
            return None;
        }
        match super::enabled(&self.metadata, key) {
            Fact::Usable { value, .. } => Some(value),
            _ => {
                d.source_block(
                    &property(&self.metadata, key),
                    "activation cannot be established",
                );
                None
            }
        }
    }
    /// Supplies an optional qualified scalar property at its original anchor.
    pub(in crate::lint) fn property(
        &self,
        key: &str,
        check: impl Fn(Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.defined_property(key, d) {
            return;
        }
        let node = property(&self.metadata, key);
        if node.absent() || node.string().is_some() {
            d.with_source(&node, |d| check(node.string(), d));
        } else {
            d.source_block(&node, "property value is ambiguous or unavailable");
        }
    }
    /// Supplies original writer feature declarations and their catalog qualification.
    pub(in crate::lint) fn writer_features(
        &self,
        check: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let node = self.protocol.field("writerFeatures");
        if d.source_usable(&node, Kind::Array) {
            for item in node.elements() {
                if let Some(name) = item.string() {
                    let known = matches!(super::feature(&self.protocol, name), Fact::Usable { .. });
                    d.with_source(&item, |d| check(name, known, d));
                } else {
                    d.source_block(&item, "feature name is ambiguous or unavailable");
                }
            }
        }
    }
    /// Supplies configuration names independently of their values.
    pub(in crate::lint) fn configuration_keys(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let node = self.metadata.field("configuration");
        if d.source_usable(&node, Kind::Object) {
            for (name, value) in node.members() {
                d.with_source(&value, |d| check(&name, d));
            }
        }
    }
    /// Visits qualified annotation names in separate original schema cohorts.
    pub(in crate::lint) fn annotation_keys(
        &self,
        member: impl Fn(&str, &mut Diagnostics<'_, '_>),
        check: impl Fn(&[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.governing.uncertain() {
            d.source_block(
                &self.governing,
                "governing schema is ambiguous or unavailable",
            );
        }
        for (index, fields) in self.source_groups.iter().enumerate() {
            if let Some(schema) = self.schemas.get(index)
                && canonical_schema(&schema.root).is_none()
            {
                d.source_block(
                    &schema.root,
                    "schema annotation population cannot be fully enumerated",
                );
            }
            for field in fields {
                let metadata = field.field("metadata");
                if metadata.absent() {
                    continue;
                }
                if d.raw_source_usable(&metadata, Kind::Object) {
                    let names: Vec<_> = metadata
                        .members()
                        .into_iter()
                        .map(|(key, value)| {
                            let anchor = source_anchor(&value);
                            d.with_source(&anchor, |d| member(&key, d));
                            key
                        })
                        .collect();
                    let node = source_anchor(field);
                    d.with_source(&node, |d| check(&names, d));
                }
            }
        }
    }
    /// Supplies once-parsed SQL defaults and their independently qualified canonical target.
    pub(in crate::lint) fn write_defaults(
        &self,
        check: impl Fn(&DataType, &Expr, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (schema, fields) in self.schemas.iter().zip(&self.source_groups) {
            for field in fields {
                let value = field.field("metadata").field("CURRENT_DEFAULT");
                if value.absent() {
                    d.source_inapplicable(&source_anchor(&value));
                    continue;
                }
                let target = self
                    .paths
                    .get(&field.subject)
                    .and_then(|path| schema.type_at(path, field.origins()));
                match (
                    target,
                    self.sql_expression(&value.subject, value.origins()),
                    value.string(),
                ) {
                    (Some(target), Some(Ok(expr)), Some(text)) => {
                        let node = source_anchor(&value);
                        d.with_source(&node, |d| check(target, expr, text, d));
                    }
                    _ => d.source_block(
                        &source_anchor(&value),
                        "V3 target-specific literal form cannot be established",
                    ),
                }
            }
        }
    }
    /// Visits each original schema observation separately, retaining governing-state gaps.
    pub(in crate::lint) fn schemas<'a>(
        &'a self,
        check: impl Fn(&'a SchemaFields, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.governing.uncertain() {
            d.source_block(
                &self.governing,
                "governing schema is ambiguous or unavailable",
            );
        }
        for schema in &self.schemas {
            check(schema, d);
        }
    }

    /// Supplies independently qualified named-column IDs within each original schema cohort.
    pub(in crate::lint) fn allocated_ids(
        &self,
        eligible: impl Fn(i64) -> bool,
        check: impl Fn(i64, &mut BTreeMap<i64, Vec<Location>>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.mapping_active(d) {
            return;
        }
        for (index, fields) in self.source_groups.iter().enumerate() {
            if let Some(schema) = self.schemas.get(index)
                && canonical_schema(&schema.root).is_none()
            {
                d.source_usable(&schema.root, Kind::Object);
                d.source_block(
                    &schema.root,
                    "mapping allocation requires a qualified struct schema",
                );
            }
            let mut seen = BTreeMap::new();
            for field in fields {
                let id = field.field("metadata").field("delta.columnMapping.id");
                if !field.origins().iter().all(|origin| origin.unique) {
                    d.source_block(
                        &source_anchor(&id),
                        "ambiguous field population prevents allocation comparison",
                    );
                    continue;
                }
                if d.raw_source_usable(&id, Kind::Integer) {
                    if let Some(value) = id.integer().filter(|id| eligible(*id)) {
                        let anchor = source_anchor(&id);
                        d.with_source(&anchor, |d| check(value, &mut seen, d));
                    } else {
                        d.source_block(
                            &source_anchor(&id),
                            "invalid mapping id prevents allocation comparison",
                        );
                    }
                }
            }
        }
    }

    /// Supplies each cohort's observed maximum and its independently qualified declaration.
    pub(in crate::lint) fn maxima(
        &self,
        eligible: impl Fn(i64) -> bool,
        check: impl Fn(i64, Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.allocated_ids(&eligible, |_, _, _| {}, d);
        if !matches!(self.mode, Fact::Usable { value: true, .. }) {
            return;
        }
        for fields in &self.source_groups {
            let maximum = fields
                .iter()
                .filter(|field| field.origins().iter().all(|o| o.unique))
                .filter_map(|field| {
                    field
                        .field("metadata")
                        .field("delta.columnMapping.id")
                        .integer()
                })
                .filter(|id| eligible(*id))
                .max()
                .unwrap_or(0);
            let declared = property(&self.metadata, "delta.columnMapping.maxColumnId");
            if declared.uncertain() {
                d.source_block(&declared, "mapping maximum is ambiguous or unavailable");
            } else {
                d.with_source(&declared, |d| check(maximum, declared.string(), d));
            }
        }
    }

    /// Supplies required mapping operands without selecting ambiguous annotation values.
    pub(in crate::lint) fn mapping_declarations(
        &self,
        id_check: impl Fn(Option<i64>, &mut Diagnostics<'_, '_>),
        name_check: impl Fn(
            Option<&str>,
            &mut BTreeMap<String, Vec<Location>>,
            &mut Diagnostics<'_, '_>,
        ),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.mapping_active(d) {
            return;
        }
        for (index, fields) in self.source_groups.iter().enumerate() {
            if let Some(schema) = self.schemas.get(index)
                && canonical_schema(&schema.root).is_none()
            {
                d.source_usable(&schema.root, Kind::Object);
                d.source_block(
                    &schema.root,
                    "mapping allocation requires a qualified struct schema",
                );
            }
            let mut siblings = BTreeMap::new();
            for field in fields {
                if !field.origins().iter().all(|origin| origin.unique) {
                    d.source_block(
                        &source_anchor(field),
                        "ambiguous field population prevents mapping requiredness",
                    );
                    continue;
                }
                let metadata = field.field("metadata");
                let id = metadata.field("delta.columnMapping.id");
                if id.absent() || d.raw_source_usable(&id, Kind::Integer) {
                    let anchor = source_anchor(&id);
                    d.with_source(&anchor, |d| id_check(id.integer(), d));
                }
                let physical = metadata.field("delta.columnMapping.physicalName");
                if physical.absent() || d.raw_source_usable(&physical, Kind::String) {
                    let mut parent = field
                        .origins()
                        .first()
                        .map(|o| o.path.clone())
                        .unwrap_or_default();
                    parent.pop();
                    let group = siblings.entry(parent).or_insert_with(BTreeMap::new);
                    let anchor = source_anchor(&physical);
                    d.with_source(&anchor, |d| name_check(physical.string(), group, d));
                }
            }
        }
    }

    /// Supplies each original scalar annotation without choosing a repeated declaration.
    pub(in crate::lint) fn scalar_annotations(
        &self,
        integer: impl Fn(&str, i64, &mut Diagnostics<'_, '_>),
        text: impl Fn(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for field in &self.raw_fields {
            for (key, metadata) in field.members() {
                if key != "metadata" {
                    continue;
                }
                for (key, value) in metadata.members() {
                    let anchor = source_anchor(&value);
                    if let Some(value) = value.integer() {
                        d.with_source(&anchor, |d| integer(&key, value, d));
                    } else if let Some(value) = value.string() {
                        d.with_source(&anchor, |d| text(&key, value, d));
                    }
                }
            }
        }
    }

    /// Checks original mapping annotation kinds independently of activation.
    pub(in crate::lint) fn mapping_shapes(&self, d: &mut Diagnostics<'_, '_>) {
        d.check_source_nodes(&self.raw_types, super::source::schema::mapping_types);
        d.check_source_nodes(&self.raw_fields, super::source::schema::mapping_fields);
    }
    /// Checks cached original annotation occurrences and their embedded source contracts.
    pub(in crate::lint) fn annotation_shapes(&self, d: &mut Diagnostics<'_, '_>) {
        d.check_source_fields(
            &self.raw_fields,
            &self.raw_types,
            &self.invariants,
            super::source::schema::annotation_fields,
        );
    }

    /// Supplies canonical target types with separately prepared annotation and type anchors.
    pub(in crate::lint) fn annotation_values(
        &self,
        check: impl Fn(&DataType, &str, &mut Diagnostics<'_, '_>),
        target: impl Fn(&DataType, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.governing.uncertain() {
            d.source_block(
                &self.governing,
                "governing schema is ambiguous or unavailable",
            );
        }
        for (index, fields) in self.source_groups.iter().enumerate() {
            let Some(schema) = self.schemas.get(index) else {
                continue;
            };
            if canonical_schema(&schema.root).is_none() {
                d.source_block(
                    &schema.root,
                    "some canonical annotation targets are unavailable",
                );
            }
            for field in fields {
                let Some(path) = self.paths.get(&field.subject) else {
                    continue;
                };
                let dtype_source = field.field("type");
                if dtype_source.uncertain() || dtype_source.raw().is_none() {
                    d.source_block(
                        &source_anchor(&dtype_source),
                        "annotation target type is ambiguous or unavailable",
                    );
                    continue;
                }
                let Some(dtype) = schema.type_at(path, field.origins()) else {
                    continue;
                };
                let metadata = field.field("metadata");
                if metadata.absent() {
                    d.source_inapplicable(&source_anchor(&metadata));
                    continue;
                }
                if !d.raw_source_usable(&metadata, Kind::Object) {
                    continue;
                }
                for (key, _) in metadata.members() {
                    let annotation = metadata.field(&key);
                    if annotation.uncertain() {
                        d.source_block(
                            &source_anchor(&annotation),
                            "annotation is ambiguous or unavailable",
                        );
                        continue;
                    }
                    let anchor = source_anchor(&annotation);
                    d.with_source(&anchor, |d| check(dtype, &key, d));
                    let anchor = source_anchor(&dtype_source);
                    d.with_source(&anchor, |d| target(dtype, &key, d));
                }
                d.source_evaluated(&source_anchor(field));
            }
        }
    }

    /// Supplies once-parsed Variant default proofs without exposing SQL source navigation.
    pub(in crate::lint) fn variant_defaults(
        &self,
        check: impl Fn(&str, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (index, fields) in self.source_groups.iter().enumerate() {
            let Some(schema) = self.schemas.get(index) else {
                continue;
            };
            if canonical_schema(&schema.root).is_none() {
                d.source_block(
                    &schema.root,
                    "some canonical default target types are unavailable",
                );
            }
            for field in fields {
                let Some(path) = self.paths.get(&field.subject) else {
                    continue;
                };
                if field.field("type").uncertain() {
                    continue;
                }
                if !matches!(
                    schema.type_at(path, field.origins()),
                    Some(DataType::Variant(_))
                ) {
                    continue;
                }
                let metadata = field.field("metadata");
                for key in ["CURRENT_DEFAULT", "EXISTS_DEFAULT"] {
                    let value = metadata.field(key);
                    if value.absent() {
                        d.source_inapplicable(&source_anchor(&value));
                        continue;
                    }
                    let proof = self.defaults.get(&value.subject).copied().flatten();
                    let anchor = source_anchor(&value);
                    d.with_source(&anchor, |d| check(key, proof, d));
                }
            }
        }
    }

    /// Borrows a prepared parse outcome; unavailable preparation is separate from a parse error.
    pub(in crate::lint::metadata) fn sql_expression(
        &self,
        subject: &crate::lint::Subject,
        origins: &[Location],
    ) -> Option<&Result<Expr, String>> {
        self.sql_expressions.get(&expression_key(subject, origins))
    }

    fn defined_property(&self, key: &str, d: &mut Diagnostics<'_, '_>) -> bool {
        if super::property_values::known(key) {
            return true;
        }
        d.definition_error(format!("unknown rule-owned table property {key}"));
        false
    }

    fn mapping_active(&self, d: &mut Diagnostics<'_, '_>) -> bool {
        match &self.mode {
            Fact::Usable { value: true, .. } => true,
            Fact::Usable { value: false, .. } => {
                d.source_inapplicable(&property(&self.metadata, "delta.columnMapping.mode"));
                false
            }
            _ => {
                d.source_usable(&self.metadata, Kind::Object);
                for schema in &self.schemas {
                    d.source_usable(&schema.root, Kind::Object);
                }
                d.source_block(
                    &self.metadata,
                    "mapping activation is ambiguous or unavailable",
                );
                false
            }
        }
    }
}

/// Anchors reporting at actual source evidence without supplying a canonical semantic value.
pub(in crate::lint::metadata) fn source_anchor(source: &source::Node) -> Node {
    Node {
        subject: source.subject.clone(),
        fact: Fact::Absent {
            origins: source.origins().to_vec(),
        },
    }
}

fn canonical_field(node: &Node) -> Option<&StructField> {
    let super::view::View::Kernel(super::kernel_view::KernelView::Field(field)) =
        &node.value()?.view
    else {
        return None;
    };
    Some(field)
}
fn canonical_type(node: &Node) -> Option<&DataType> {
    let super::view::View::Kernel(super::kernel_view::KernelView::Type(dtype)) =
        &node.value()?.view
    else {
        return None;
    };
    Some(dtype)
}
fn descend_type<'a>(mut dtype: &'a DataType, path: &[String]) -> Option<&'a DataType> {
    for segment in path {
        dtype = match dtype {
            DataType::Struct(schema) => schema.field(segment)?.data_type(),
            DataType::Array(array) if segment == "element" => &array.element_type,
            DataType::Map(map) if segment == "key" => &map.key_type,
            DataType::Map(map) if segment == "value" => &map.value_type,
            _ => return None,
        };
    }
    Some(dtype)
}

// This transient serde input rejects repeated members; only Kernel values survive preparation.
fn resolve_field<'a>(schema: &'a StructType, path: &[String]) -> Option<&'a StructField> {
    let (last, prefix) = path.split_last()?;
    let parent = if prefix.is_empty() {
        schema
    } else {
        let DataType::Struct(parent) = resolve_type(schema, prefix)? else {
            return None;
        };
        parent
    };
    parent.field(last)
}
fn resolve_type<'a>(schema: &'a StructType, path: &[String]) -> Option<&'a DataType> {
    let (first, rest) = path.split_first()?;
    let mut current = schema.field(first)?.data_type();
    for name in rest {
        current = match current {
            DataType::Struct(schema) => schema.field(name)?.data_type(),
            DataType::Array(array) if name == "element" => &array.element_type,
            DataType::Map(map) if name == "key" => &map.key_type,
            DataType::Map(map) if name == "value" => &map.value_type,
            _ => return None,
        };
    }
    Some(current)
}
fn canonical_schema(root: &Node) -> Option<&StructType> {
    if root.field("type").string() != Some("struct") {
        return None;
    }
    let super::view::View::Kernel(super::kernel_view::KernelView::Type(dtype)) =
        &root.value()?.view
    else {
        return None;
    };
    let DataType::Struct(schema) = dtype.as_ref() else {
        return None;
    };
    Some(schema)
}

fn qualified(node: &Node) -> bool {
    node.value()
        .and_then(|value| value.qualification.as_ref())
        .is_some_and(|handle| handle.complete())
}

// Unique source paths identify the same cell through member and qualified-field access.
// Nonunique paths retain their actual occurrence ordinals; this is only a cache key.
fn expression_key(subject: &crate::lint::Subject, origins: &[Location]) -> crate::lint::Subject {
    match origins {
        [origin] if origin.unique => {
            let mut origin = origin.clone();
            origin.span = None;
            crate::lint::Subject::Occurrence(crate::lint::EvidenceRef {
                origin,
                ordinals: Vec::new(),
            })
        }
        _ => subject.clone(),
    }
}

//! Recovery of partition obligations whose original schema cannot construct a canonical root.

use std::collections::{BTreeMap, BTreeSet};

use delta_kernel::schema::PrimitiveType;

use super::{Kind, Node, SourceFacts};
use crate::lint::metadata::fields::source_anchor as anchor;
use crate::lint::metadata::partitions;
use crate::lint::visit::typed::Diagnostics;
use crate::lint::{Fact, PathSegment, RawValue};

/// Preserves qualified original partition obligations when canonical schema construction fails.
pub(in crate::lint::metadata) fn check(facts: &SourceFacts<'_>, d: &mut Diagnostics<'_, '_>) {
    for metadata in facts.metadata_inputs() {
        let columns = metadata.field("partitionColumns");
        if !d.raw_source_usable(&columns, Kind::Array) {
            continue;
        }
        let schema = facts.embedded(&metadata.field("schemaString"));
        references(&schema, &columns.elements(), raw_column, d);
    }
}

impl SourceFacts<'_> {
    /// Joins native partition references to their actual prepared serialized schema occurrence.
    pub(in crate::lint::metadata) fn native_partition_recovery(
        &self,
        metadata: &crate::lint::metadata::Node,
        d: &mut Diagnostics<'_, '_>,
    ) -> bool {
        let cell = metadata.field("schemaString");
        if cell.string().is_none() {
            return false;
        }
        let [origin] = cell.origins() else {
            return false;
        };
        if !origin.unique {
            return false;
        }
        let mut path = origin.path.clone();
        path.push(PathSegment::Embedded);
        let mut schemas = self.schema_inputs().iter().filter(|schema| {
            matches!(schema.origins(), [actual]
                if actual.unique && actual.source == origin.source && actual.path == path)
        });
        let Some(schema) = schemas.next() else {
            return false;
        };
        if schemas.next().is_some() {
            d.source_block(&cell, "native partition schema association is ambiguous");
            return true;
        }
        let columns = metadata.field("partitionColumns");
        if d.source_usable(&columns, Kind::Array) {
            references(schema, &columns.elements(), native_column, d);
        }
        true
    }
}

fn references<T>(
    schema: &Node,
    columns: &[T],
    column: impl Fn(&T, &mut Diagnostics<'_, '_>) -> Option<(String, crate::lint::metadata::Node)>,
    d: &mut Diagnostics<'_, '_>,
) {
    let fields = schema.field("fields");
    let mut named = BTreeMap::<String, Vec<_>>::new();
    let mut unknown = schema.field("type").string() != Some("struct")
        || !fields.raw().is_some_and(|raw| Kind::Array.matches(raw));
    for field in fields.elements() {
        let name = field.field("name");
        if let Some(name) = name.string() {
            let dtype = field.field("type");
            let primitive = dtype
                .string()
                .and_then(|name| serde_json::from_value::<PrimitiveType>(name.into()).ok());
            named
                .entry(name.to_lowercase())
                .or_default()
                .push((field, dtype, primitive));
        } else {
            unknown = true;
        }
    }
    let mut seen = BTreeSet::new();
    for input in columns {
        let Some((text, name)) = column(input, d) else {
            continue;
        };
        let key = text.to_lowercase();
        let repeated = !seen.insert(key.clone());
        d.with_source(&name, |d| partitions::duplicate(&text, repeated, d));
        let matches = named.get(&key).map_or(&[][..], Vec::as_slice);
        if unknown || matches.len() > 1 {
            let node = Node {
                fact: Fact::Ambiguous {
                    origins: matches
                        .iter()
                        .flat_map(|(field, _, _)| field.origins().to_vec())
                        .chain(fields.origins().iter().cloned())
                        .collect(),
                },
                subject: fields.subject.clone(),
            };
            d.source_block(
                &anchor(&node),
                "malformed or ambiguous names prevent qualified column resolution",
            );
            continue;
        }
        let [(field, dtype, primitive)] = matches else {
            d.with_source(&name, |d| partitions::existing(&text, false, d));
            continue;
        };
        if field.field("name").string() != Some(text.as_str()) {
            d.with_source(&name, |d| partitions::existing(&text, false, d));
            continue;
        }
        d.source_evaluated(&anchor(field));
        match dtype.string() {
            Some(ty @ ("variant" | "file" | "void")) => {
                d.with_source(&name, |d| partitions::eligible(ty, d));
            }
            _ if primitive.is_some() => d.source_evaluated(&name),
            _ if matches!(dtype.raw(), Some(RawValue::Object(_)))
                && matches!(
                    dtype.field("type").string(),
                    Some("struct" | "array" | "map")
                ) =>
            {
                d.with_source(&name, |d| partitions::eligible("complex type", d));
            }
            _ => d.source_block(
                &anchor(dtype),
                "partition type eligibility is unavailable or unsupported",
            ),
        }
    }
}

fn raw_column(
    node: &Node,
    d: &mut Diagnostics<'_, '_>,
) -> Option<(String, crate::lint::metadata::Node)> {
    if !d.raw_source_usable(node, Kind::String) {
        return None;
    }
    Some((node.string()?.to_owned(), anchor(node)))
}

fn native_column(
    node: &crate::lint::metadata::Node,
    d: &mut Diagnostics<'_, '_>,
) -> Option<(String, crate::lint::metadata::Node)> {
    if !d.source_usable(node, Kind::String) {
        return None;
    }
    Some((node.string()?.to_owned(), node.clone()))
}

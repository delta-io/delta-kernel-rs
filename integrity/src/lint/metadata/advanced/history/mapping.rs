//! Allocation lookbacks use the branch's existing identity, path and maximum indexes.
use super::History;
use crate::lint::metadata::advanced::{
    integer_property,
    mapping::{allocations, mapping_mode},
};
use crate::lint::metadata::{Kind, Node, property, related_node};
use crate::lint::visit::typed::Diagnostics;
use std::collections::BTreeMap;

impl History {
    pub(in crate::lint) fn mapping_watermark(
        &self,
        after: &Node,
        mut check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let current = property(after, "delta.columnMapping.maxColumnId");
        let Some(new) = integer_property(&current) else {
            d.source_block(&current, "current allocation watermark is unavailable");
            return;
        };
        if let Some((old, previous)) = &self.maximum {
            d.with_source(&related_node(&current, previous), |d| check(*old, new, d));
        } else {
            d.source_evaluated(&current);
        }
    }

    pub(in crate::lint) fn mapping_allocations(
        &self,
        after: &Node,
        mut covering: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        mut fresh: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let inventory = self.current_columns(after);
        for gap in &inventory.gaps {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        let current = property(after, "delta.columnMapping.maxColumnId");
        let maximum = integer_property(&current);
        let mut complete = true;
        for (id, path, node) in allocations(inventory, &mut complete) {
            if !self.closed
                || !self.mapping_closed
                || self.next_version != self.event_version.unwrap_or(0)
            {
                d.source_block(
                    &node,
                    "complete historical physical-path uniqueness cannot be established",
                );
            }
            if let Some(maximum) = maximum {
                d.with_source(&related_node(&node, &current), |d| covering(id, maximum, d));
            }
            if !self.allocations.contains_key(&id) {
                if let Some((maximum, previous)) = &self.maximum {
                    if id <= *maximum && (!self.closed || !self.mapping_closed) {
                        d.source_block(
                            &node,
                            "missing allocation history cannot distinguish fresh and \
                                restored identity",
                        );
                    } else {
                        d.with_source(&related_node(&node, previous), |d| fresh(id, *maximum, d));
                    }
                } else if !self.closed || !self.mapping_closed {
                    d.source_block(&node, "preceding allocation history is incomplete");
                }
            }
            let _ = path;
        }
        if !complete {
            d.source_block(
                &after.field("schemaString").embedded(),
                "some allocation identities cannot be established",
            );
        }
    }

    pub(in crate::lint) fn mapping_paths(
        &self,
        after: &Node,
        mut check: impl FnMut(i64, &[String], i64, &[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let mut complete = true;
        for (id, path, node) in allocations(self.current_columns(after), &mut complete) {
            if let Some(paths) = self.allocations.get(&id) {
                if !paths.contains_key(&path) {
                    for (old, previous) in paths {
                        d.with_source(&related_node(&node, previous), |d| {
                            check(id, old, id, &path, d)
                        });
                    }
                } else {
                    d.source_evaluated(&node);
                }
            }
            if let Some(ids) = self.paths.get(&path) {
                for (old, previous) in ids {
                    d.with_source(&related_node(&node, previous), |d| {
                        check(*old, &path, id, &path, d)
                    });
                }
            }
        }
    }

    pub(in crate::lint) fn adjacent_mapping_paths(
        &self,
        after: &Node,
        mut check: impl FnMut(i64, &[String], &[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "adjacent BEFORE metadata unavailable");
            return;
        };
        if before.absent() {
            d.source_inapplicable(after);
            return;
        }
        let old_id = before.field("id");
        let new_id = after.field("id");
        if !d.source_usable(&old_id, Kind::String) | !d.source_usable(&new_id, Kind::String) {
            return;
        }
        if old_id.string() != new_id.string() {
            d.source_inapplicable(after);
            return;
        }
        match (mapping_mode(before), mapping_mode(after)) {
            (Some(false), _) | (_, Some(false)) => {
                d.source_inapplicable(after);
                return;
            }
            (Some(true), Some(true)) => {}
            _ => {
                d.source_block(
                    after,
                    "mapping transition requires qualified preceding and resulting modes",
                );
                return;
            }
        }
        let mut old = std::collections::BTreeMap::new();
        let mut new = std::collections::BTreeMap::new();
        collect_paths(
            &before.field("schemaString").embedded(),
            Vec::new(),
            &mut old,
            d,
        );
        collect_paths(
            &after.field("schemaString").embedded(),
            Vec::new(),
            &mut new,
            d,
        );
        for (id, witnesses) in old {
            let [(path, origin)] = witnesses.as_slice() else {
                continue;
            };
            if let Some(witnesses) = new.get(&id)
                && let [(new_path, new_origin)] = witnesses.as_slice()
            {
                d.with_source(&related_node(new_origin, origin), |d| {
                    check(id, path, new_path, d)
                });
            }
        }
        d.source_evaluated(after);
    }
}

impl History {
    pub(in crate::lint) fn mapping_enabled(
        &self,
        after: &Node,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        match mapping_mode(after) {
            Some(value) => d.with_source(after, |d| check(value, d)),
            None => d.source_block(after, "column allocation requires a qualified mapping mode"),
        }
    }
}

fn collect_paths(
    node: &Node,
    prefix: Vec<String>,
    ids: &mut BTreeMap<i64, Vec<(Vec<String>, Node)>>,
    d: &mut Diagnostics<'_, '_>,
) {
    if node.string().is_some() {
        return;
    }
    if !d.source_usable(node, Kind::Object) {
        return;
    }
    let tag = node.field("type");
    if !d.source_usable(&tag, Kind::String) {
        return;
    }
    if !matches!(tag.string(), Some("struct" | "array" | "map" | "variant")) {
        d.source_block(
            &tag,
            "physical mapping paths for this schema type are not implemented",
        );
        return;
    }
    if tag.string() == Some("struct") {
        let fields = node.field("fields");
        if !d.source_usable(&fields, Kind::Array) {
            return;
        }
        for field in fields.elements() {
            if !d.source_usable(&field, Kind::Object) {
                continue;
            }
            let dtype = field.field("type");
            let valid_type = usable_type(&dtype, d);
            let metadata = field.field("metadata");
            let name = metadata.field("delta.columnMapping.physicalName");
            let id = metadata.field("delta.columnMapping.id");
            let valid_name = d.source_usable(&name, Kind::String);
            let valid_id = d.source_usable(&id, Kind::Integer);
            if !valid_name || !valid_id {
                continue;
            }
            let (Some(name), Some(value)) = (name.string(), id.integer()) else {
                continue;
            };
            let mut path = prefix.clone();
            path.push(name.to_owned());
            let witnesses = ids.entry(value).or_default();
            witnesses.push((path.clone(), field.clone()));
            if witnesses.len() > 1 {
                d.source_block(
                    &id,
                    "duplicate mapping ids prevent unique transition matching",
                );
            }
            if valid_type {
                collect_paths(&dtype, path, ids, d);
            }
        }
    }
    for (key, segment) in [
        ("elementType", "element"),
        ("keyType", "key"),
        ("valueType", "value"),
    ] {
        let child = node.field(key);
        let required = match tag.string() {
            Some("array") => key == "elementType",
            Some("map") => key != "elementType",
            _ => false,
        };
        let traverse = if required {
            usable_type(&child, d)
        } else {
            !child.absent()
        };
        if traverse {
            let mut path = prefix.clone();
            path.push(segment.into());
            collect_paths(&child, path, ids, d);
        }
    }
}

fn usable_type(node: &Node, d: &mut Diagnostics<'_, '_>) -> bool {
    if node.kind(Kind::String) || node.kind(Kind::Object) {
        d.source_evaluated(node);
        true
    } else {
        d.source_block(
            node,
            "traversal requires an unambiguous type name or type object",
        );
        false
    }
}

//! Qualified adjacent column and collection joins share the existing schema inventory.
use super::History;
use crate::lint::metadata::advanced::mapping::mapping_mode;
use crate::lint::metadata::advanced::schema::{change_key, primitive};
use crate::lint::metadata::advanced::{resolve_column, string_array_typed, type_tag};
use crate::lint::metadata::{Kind, Node, related_node};
use crate::lint::visit::typed::Diagnostics;
use delta_kernel::schema::PrimitiveType;

impl History {
    pub(in crate::lint) fn partition_dependencies(
        &self,
        after: &Node,
        mut check: impl FnMut(&str, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding partitions unavailable");
            return;
        };
        let partitions = before.field("partitionColumns");
        let Some(names) = string_array_typed(&partitions, d) else {
            return;
        };
        let inventory = self.current_columns(after);
        for name in names {
            let present = inventory.columns.iter().any(|column| {
                column
                    .logical
                    .as_ref()
                    .is_some_and(|path| path.len() == 1 && path[0].eq_ignore_ascii_case(&name))
            });
            if !present && inventory.unknown_names.iter().any(Vec::is_empty) {
                d.source_block(
                    after,
                    "DROP cannot resolve the preceding partition dependency",
                );
            } else {
                d.with_source(&related_node(after, &partitions), |d| {
                    check(&name, present, d)
                });
            }
        }
    }

    pub(in crate::lint) fn clustering_dependencies(
        &self,
        after: &Node,
        mut check: impl FnMut(&[String], bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(domain) = self.before_domains.get("delta.clustering") else {
            if !self.before_domains_closed {
                d.source_block(
                    after,
                    "preceding clustering dependencies cannot be enumerated",
                );
            }
            return;
        };
        match domain.field("removed").boolean() {
            Some(true) => return,
            Some(false) => {}
            None => {
                d.source_block(
                    domain,
                    "preceding clustering-domain membership is unavailable",
                );
                return;
            }
        }
        let Some(mapped) = self.before_metadata.as_ref().and_then(mapping_mode) else {
            d.source_block(
                domain,
                "preceding clustering paths require a qualified mapping mode",
            );
            return;
        };
        let paths = domain
            .field("configuration")
            .embedded()
            .field("clusteringColumns");
        if !d.source_usable(&paths, Kind::Array) {
            return;
        }
        let inventory = self.current_columns(after);
        for node in paths.elements() {
            let Some(path) = string_array_typed(&node, d) else {
                continue;
            };
            let present = inventory.columns.iter().any(|column| {
                let current = if mapped {
                    &column.physical
                } else {
                    &column.logical
                };
                current.as_ref() == Some(&path)
            });
            let closed = inventory.gaps.is_empty()
                && inventory.columns.iter().all(|column| {
                    if mapped {
                        column.physical.is_some()
                    } else {
                        column.logical.is_some()
                    }
                });
            if !present && !closed {
                d.source_block(
                    &node,
                    "current schema cannot prove clustering-column absence",
                );
            } else {
                d.with_source(&related_node(after, &node), |d| check(&path, present, d));
            }
        }
    }

    pub(in crate::lint) fn evolution_columns(
        &self,
        checks: (
            impl FnMut(Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
            impl FnMut(Option<bool>, &mut Diagnostics<'_, '_>),
            impl FnMut(&PrimitiveType, &PrimitiveType, Option<bool>, &mut Diagnostics<'_, '_>),
            impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
            impl FnMut(&str, Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
        ),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (mut retained, mut introduced, mut changed, mut unsupported, mut collection) = checks;
        let Some(after) = &self.event_metadata else {
            d.gap_here("current branch schema unavailable");
            return;
        };
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding schema unavailable");
            return;
        };
        let old = self.before_columns(before);
        let new = self.current_columns(after);
        for gap in old.gaps.iter().chain(&new.gaps) {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        let mapped = mapping_mode(before)
            .zip(mapping_mode(after))
            .map(|(a, b)| a && b);
        for column in &new.columns {
            #[cfg(test)]
            super::record_work(2);
            let nullable = column.field.field("nullable");
            match resolve_column(column, old, mapped) {
                Ok(Some(previous)) => {
                    let old_nullable = previous.field.field("nullable");
                    d.with_source(&related_node(&nullable, &old_nullable), |d| {
                        retained(old_nullable.boolean(), nullable.boolean(), d)
                    });
                    preserve_changes(&previous.field, &column.field, d);
                    walk_types(
                        (&previous.field.field("type"), &column.field.field("type")),
                        &column.field,
                        "",
                        &mut changed,
                        &mut unsupported,
                        &mut collection,
                        d,
                    );
                }
                Ok(None) => d.with_source(&nullable, |d| introduced(nullable.boolean(), d)),
                Err(reason) => d.source_block(&column.field, reason),
            }
        }
    }
}

fn walk_types<C>(
    pair: (&Node, &Node),
    field: &Node,
    path: &str,
    changed: &mut C,
    unsupported: &mut impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
    collection: &mut impl FnMut(&str, Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
    d: &mut Diagnostics<'_, '_>,
) where
    C: FnMut(&PrimitiveType, &PrimitiveType, Option<bool>, &mut Diagnostics<'_, '_>),
{
    let (before, after) = pair;
    let old = type_tag(before);
    let new = type_tag(after);
    let (Some(old_name), Some(new_name)) = (old.string(), new.string()) else {
        d.source_block(
            after,
            "type evolution requires qualified before/after types",
        );
        return;
    };
    if old_name != new_name {
        let related = related_node(after, before);
        match (primitive(old_name), primitive(new_name)) {
            (Some(from), Some(to)) => {
                let records = field.field("metadata").field("delta.typeChanges");
                let matching =
                    if records.absent() {
                        Some(false)
                    } else if !records.kind(Kind::Array) {
                        None
                    } else {
                        let keys: Vec<_> = records.elements().iter().map(change_key).collect();
                        if keys.iter().flatten().any(|(from, to, key)| {
                            from == old_name && to == new_name && key == path
                        }) {
                            Some(true)
                        } else if keys.iter().any(Option::is_none) {
                            None
                        } else {
                            Some(false)
                        }
                    };
                d.with_source(&related, |d| changed(&from, &to, matching, d));
            }
            _ => d.with_source(&related, |d| unsupported(old_name, new_name, d)),
        }
        return;
    }
    for (flag, children) in [
        ("containsNull", &[("elementType", "element")][..]),
        (
            "valueContainsNull",
            &[("keyType", "key"), ("valueType", "value")][..],
        ),
    ] {
        if !matches!(
            (new_name, flag),
            ("array", "containsNull") | ("map", "valueContainsNull")
        ) {
            continue;
        }
        let old = before.field(flag);
        let new = after.field(flag);
        d.with_source(&related_node(&new, &old), |d| {
            collection(flag, old.boolean(), new.boolean(), d)
        });
        for (child, segment) in children {
            let path = if path.is_empty() {
                (*segment).to_owned()
            } else {
                format!("{path}.{segment}")
            };
            walk_types(
                (&before.field(child), &after.field(child)),
                field,
                &path,
                changed,
                unsupported,
                collection,
                d,
            );
        }
    }
}

fn preserve_changes(before: &Node, after: &Node, d: &mut Diagnostics<'_, '_>) {
    let old = before.field("metadata").field("delta.typeChanges");
    let new = after.field("metadata").field("delta.typeChanges");
    if old.absent() {
        return;
    }
    if new.absent() {
        d.source_block(
            &new,
            "removing widening history requires independent all-file type/rewrite proof",
        );
        return;
    }
    if !d.source_usable(&old, Kind::Array) || !d.source_usable(&new, Kind::Array) {
        return;
    }
    let current: Vec<_> = new.elements().iter().map(change_key).collect();
    for previous in old.elements() {
        let Some(key) = change_key(&previous) else {
            d.source_block(
                &previous,
                "historical type-change record cannot be associated unambiguously",
            );
            continue;
        };
        if !current
            .iter()
            .any(|candidate| candidate.as_ref() == Some(&key))
        {
            d.source_block(
                &new,
                "missing widening records require independent all-file type/rewrite proof",
            );
        }
    }
}

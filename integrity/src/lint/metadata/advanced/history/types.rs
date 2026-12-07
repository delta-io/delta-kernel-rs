//! Historical type associations retain lineage, target versions and rewrite barriers.
use super::History;
use crate::lint::metadata::advanced::identity::{original_version, restore_version};
use crate::lint::metadata::advanced::schema::{
    metadata_operation, primitive, primitive_leaves, record_reachability,
};
use crate::lint::metadata::{Kind, Node, related_node};
use crate::lint::visit::typed::Diagnostics;
use delta_kernel::schema::PrimitiveType;

impl History {
    pub(in crate::lint) fn type_relations(
        &self,
        after: &Node,
        mut restore_check: impl FnMut(&PrimitiveType, &PrimitiveType, &mut Diagnostics<'_, '_>),
        mut record_check: impl FnMut(
            bool,
            &PrimitiveType,
            &PrimitiveType,
            &[String],
            &mut Diagnostics<'_, '_>,
        ),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let history = self;
        let Some(version) = self.event_version else {
            d.source_block(after, "original type history unavailable");
            return;
        };
        let Some(info) = &self.event_info else {
            d.source_block(after, "own type-history operation unavailable");
            return;
        };
        let inventory = self.current_columns(after);
        for gap in &inventory.gaps {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        let restore = info.field("operation").string() == Some("RESTORE");
        let bound = if restore {
            let Some(target) = restore_version(info).filter(|target| *target < version) else {
                d.source_block(
                    info,
                    "RESTORE type association requires its own historical version",
                );
                return;
            };
            if !history.schema_known_at(target) {
                d.source_block(info, "RESTORE target schema is unavailable");
                return;
            }
            target
        } else {
            version
        };
        for column in &inventory.columns {
            let changes = column.field.field("metadata").field("delta.typeChanges");
            let mut leaves = Vec::new();
            primitive_leaves(&column.field.field("type"), Vec::new(), &mut leaves);
            let Some(identity) = history.resolve_identity(column, after, version, info) else {
                if !changes.absent() || restore {
                    d.source_block(&changes, "type history requires qualified column lineage");
                }
                continue;
            };
            if restore && !history.present_at(&identity, bound) {
                d.source_block(
                    &column.field,
                    "column identity is not established at the declared RESTORE target",
                );
                continue;
            }
            if restore {
                for (path, node) in &leaves {
                    let leaf = (identity.clone(), path.clone());
                    match history.type_at(&leaf, bound).and_then(|target| {
                        target
                            .string()
                            .and_then(primitive)
                            .map(|kind| (target, kind))
                    }) {
                        Some((target, old)) => {
                            if let Some(new) = node.string().and_then(primitive) {
                                d.with_source(&related_node(node, target), |d| {
                                    restore_check(&old, &new, d)
                                });
                            } else {
                                d.source_block(
                                    node,
                                    "current primitive type cannot be established",
                                );
                            }
                        }
                        None => d.source_block(
                            node,
                            "historical target primitive type cannot be established",
                        ),
                    }
                }
            }
            if changes.absent() {
                d.source_inapplicable(&changes);
                continue;
            }
            if !d.source_usable(&changes, Kind::Array) {
                continue;
            }
            let records: Vec<_> = column
                .type_changes
                .iter()
                .filter_map(|record| match record.parts() {
                    Some((path, from, to)) => Some((record, path, from, to)),
                    None => {
                        d.source_block(
                            &record.node,
                            "historical record endpoints/path are unavailable",
                        );
                        None
                    }
                })
                .collect();
            for (record, path, from, to) in &records {
                let graph: Vec<_> = records
                    .iter()
                    .filter(|(_, candidate, _, _)| candidate == path)
                    .map(|(_, _, from, to)| (from.as_str(), to.as_str()))
                    .collect();
                let starts = record_reachability(&graph, from, true);
                let ends = record_reachability(&graph, to, false);
                let leaf = (identity.clone(), path.clone());
                let proposed = leaves
                    .iter()
                    .find(|(candidate, _)| candidate == path)
                    .and_then(|(_, node)| {
                        node.string()
                            .and_then(primitive)
                            .map(|kind| (kind.to_string(), node))
                    });
                let previous = history.current_types.get(&leaf);
                let associated = starts.iter().any(|start| {
                    ends.iter().any(|end| {
                        history.observed_type_path(&leaf, start, end, bound)
                            || (!restore
                                && previous.zip(proposed.as_ref()).is_some_and(
                                    |(old, (new, _))| {
                                        old.string() == Some(*start)
                                            && *new == *end
                                            && old.string() != Some(new.as_str())
                                    },
                                ))
                    })
                });
                if associated {
                    if let Some((path, from, to)) = record.typed_parts() {
                        d.with_source(&record.node, |d| record_check(true, from, to, path, d));
                    }
                    continue;
                }
                let born = history
                    .type_events
                    .get(&leaf)
                    .and_then(|events| events.first());
                let first = history
                    .first_records
                    .get(&(leaf.clone(), from.clone(), to.clone()));
                let birth = born.and_then(original_version);
                let baseline = birth.is_none_or(|birth| {
                    first
                        .and_then(original_version)
                        .is_some_and(|first| first <= birth)
                });
                let rewrite = history
                    .possible_rewrites
                    .range(..=bound)
                    .next_back()
                    .is_some_and(|version| birth.is_none_or(|birth| *version >= birth))
                    || (!restore && !metadata_operation(info.field("operation").string()));
                if restore
                    || baseline
                    || !history.closed
                    || history.next_version != version
                    || history.unknown_records.contains_key(&identity)
                    || history
                        .last_knowledge_gap
                        .is_some_and(|gap| birth.is_none_or(|birth| gap >= birth) && gap <= bound)
                    || rewrite
                {
                    d.source_block(&record.node,
                    "type-record association needs missing baseline/rewrite/restore history proof",
                );
                } else if let Some(previous) = previous.or(born) {
                    if let Some((path, from, to)) = record.typed_parts() {
                        d.with_source(&related_node(&record.node, previous), |d| {
                            record_check(false, from, to, path, d)
                        });
                    }
                } else {
                    d.source_block(
                        &record.node,
                        "no historical primitive type witness is available",
                    );
                }
            }
        }
    }
}

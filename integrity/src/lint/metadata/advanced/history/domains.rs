//! Domain queries distinguish original-record history from the adjacent live keyed state.

use std::collections::BTreeMap;

use super::History;
use crate::lint::actions::Action;
use crate::lint::metadata::{Kind, Node, related_node};
use crate::lint::visit::typed::Diagnostics;

impl History {
    pub(in crate::lint) fn domain_removals(
        &self,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.original_enumeration(d);
        for node in &self.event_domains {
            if !d.source_usable(node, Kind::Object) {
                continue;
            }
            if node.origins().iter().any(|origin| !origin.unique) {
                d.source_block(
                    node,
                    "current domain action belongs to an ambiguous source cohort",
                );
                continue;
            }
            let removed = node.field("removed");
            if !d.source_usable(&removed, Kind::Boolean) {
                continue;
            }
            if removed.boolean() == Some(false) {
                d.source_inapplicable(node);
                continue;
            }
            let key = node.field("domain");
            if !d.source_usable(&key, Kind::String) {
                continue;
            }
            let previous = key
                .string()
                .and_then(|key| self.domain_predecessors.get(key));
            if previous.is_none() && !self.domain_predecessors_closed {
                d.source_block(&key, "preceding domain records are incomplete or ambiguous");
                continue;
            }
            let anchor = if previous.is_some() { node } else { &key };
            d.with_source(anchor, |d| {
                check(previous.is_some(), d);
                d.evaluated_here();
            });
        }
    }

    pub(in crate::lint) fn domain_preimages(
        &self,
        mut check: impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.original_enumeration(d);
        for node in &self.event_domains {
            let removed = node.field("removed");
            match removed.boolean() {
                Some(false) => {
                    d.source_inapplicable(&removed);
                    continue;
                }
                Some(true) => {}
                None => {
                    d.source_block(
                        &removed,
                        "domain preimage applicability requires a qualified removed flag",
                    );
                    continue;
                }
            }
            let key = node.field("domain");
            let Some(name) = key.string() else {
                d.source_block(
                    &key,
                    "domain preimage requires a qualified reconciliation key",
                );
                continue;
            };
            let Some(before) = self.before_domains.get(name) else {
                if self.before_domains_closed {
                    d.source_inapplicable(&key);
                } else {
                    d.source_block(
                        &key,
                        "preceding live domain cannot be established from incomplete keyed history",
                    );
                }
                continue;
            };
            match before.field("removed").boolean() {
                Some(true) => {
                    d.source_inapplicable(node);
                    continue;
                }
                Some(false) => {}
                None => {
                    d.source_block(node, "preceding domain state is unavailable or ambiguous");
                    continue;
                }
            }
            let old = before.field("configuration");
            let new = node.field("configuration");
            if let (Some(old_value), Some(new_value)) = (old.string(), new.string()) {
                let related = related_node(&new, &old);
                d.with_source(&related, |d| {
                    check(old_value, new_value, d);
                    d.evaluated_here();
                });
            } else {
                d.source_block(
                    &new,
                    "opaque domain preimage requires both original configuration strings",
                );
            }
        }
    }

    pub(in crate::lint) fn domain_watermarks(
        &self,
        after: &Node,
        actions: &[Action],
        governing: &BTreeMap<String, Node>,
        mut check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.event_version == Some(0) {
            d.inapplicable_scope();
            return;
        }
        self.original_enumeration(d);
        let current: Vec<_> = actions
            .iter()
            .filter(|a| a.name == "domainMetadata")
            .map(|a| &a.node)
            .collect();
        let keys: Vec<_> = current
            .iter()
            .filter_map(|n| n.field("domain").string().map(str::to_owned))
            .collect();
        let nodes = current.into_iter().chain(
            governing
                .iter()
                .filter(|(k, _)| !keys.contains(k))
                .map(|(_, v)| v),
        );
        for node in nodes {
            if node
                .origins()
                .first()
                .is_none_or(|o| Some(o.source.version) != self.event_version)
            {
                d.source_inapplicable(node);
                continue;
            }
            let domain = node.field("domain");
            if !d.source_usable(&domain, Kind::String) {
                continue;
            }
            if domain.string() != Some("delta.rowTracking") {
                d.source_inapplicable(node);
                continue;
            }
            let Some(effective) = governing.get("delta.rowTracking") else {
                d.source_block(node, "governing row tracking domain is unavailable");
                continue;
            };
            if !d.source_usable(effective, Kind::Object) {
                continue;
            }
            let removed = node.field("removed");
            if !d.source_usable(&removed, Kind::Boolean) {
                continue;
            }
            if removed.boolean() == Some(true) {
                d.source_inapplicable(node);
                continue;
            }
            let Some(metadata) = &self.before_metadata else {
                d.source_block(after, "adjacent BEFORE metadata is unavailable");
                continue;
            };
            let old_id = metadata.field("id");
            let new_id = after.field("id");
            if !d.source_usable(&old_id, Kind::String) | !d.source_usable(&new_id, Kind::String) {
                continue;
            }
            if old_id.string() != new_id.string() {
                d.source_inapplicable(node);
                continue;
            }
            let Some(before) = self.before_domains.get("delta.rowTracking") else {
                if self.before_domains_closed {
                    d.source_inapplicable(node);
                } else {
                    d.source_block(node, "preceding row tracking domain unavailable");
                }
                continue;
            };
            let old_removed = before.field("removed");
            if !d.source_usable(&old_removed, Kind::Boolean) {
                continue;
            }
            if old_removed.boolean() == Some(true) {
                d.source_inapplicable(node);
                continue;
            }
            let old = before
                .field("configuration")
                .embedded()
                .field("rowIdHighWaterMark");
            let new = node
                .field("configuration")
                .embedded()
                .field("rowIdHighWaterMark");
            if d.source_usable(&old, Kind::Integer) & d.source_usable(&new, Kind::Integer)
                && let (Some(old_value), Some(new_value)) = (old.integer(), new.integer())
            {
                let related = related_node(&new, &old);
                d.with_source(&related, |d| {
                    check(old_value, new_value, d);
                    d.evaluated_here();
                });
            }
        }
    }
}

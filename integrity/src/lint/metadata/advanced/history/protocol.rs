//! Capability lookbacks retain positive original uses across incomplete prefixes.
use super::History;
use crate::lint::Fact;
use crate::lint::metadata::{Kind, Node, property, protocol, related_node};
use crate::lint::visit::typed::Diagnostics;

impl History {
    pub(in crate::lint) fn protocol_versions(
        &self,
        after: &Node,
        mut check: impl FnMut(Option<(i64, i64)>, Option<(i64, i64)>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_protocol else {
            d.source_block(after, "preceding protocol unavailable");
            return;
        };
        let mut pair = |key| {
            let old = before.field(key);
            let new = after.field(key);
            if d.source_usable(&old, Kind::Integer) & d.source_usable(&new, Kind::Integer) {
                old.integer().zip(new.integer())
            } else {
                None
            }
        };
        let writer = pair("minWriterVersion");
        let reader = pair("minReaderVersion");
        d.with_source(&related_node(after, before), |d| check(writer, reader, d));
    }

    pub(in crate::lint) fn historical_feature_use(
        &self,
        after: &Node,
        feature: &str,
        mut check: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        match protocol::Features::new(after).has(feature) {
            Fact::Usable { value: true, .. } => d.with_source(after, |d| check(true, false, d)),
            Fact::Usable { value: false, .. } => {
                if let Some(previous) = self.uses.get(feature) {
                    d.with_source(&related_node(after, previous), |d| check(false, true, d));
                } else if !self.closed
                    || Some(self.next_version) != self.event_version
                    || self.unknown_use.contains(feature)
                {
                    d.source_block(
                        after,
                        format!("historical non-use of {feature} has not been proved"),
                    );
                } else {
                    d.with_source(after, |d| check(false, false, d));
                }
            }
            _ => d.source_block(
                after,
                format!("current explicit support for {feature} is unresolved"),
            ),
        }
    }

    pub(in crate::lint) fn unknown_feature_removals(
        &self,
        after: &Node,
        known: &[&str],
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_protocol else {
            d.source_block(after, "preceding protocol unavailable");
            return;
        };
        for side in ["readerFeatures", "writerFeatures"] {
            let new = after.field(side);
            for node in before.field(side).elements() {
                let Some(name) = node.string() else {
                    continue;
                };
                if !known.contains(&name)
                    && !new
                        .elements()
                        .iter()
                        .any(|node| node.string() == Some(name))
                {
                    d.source_block(
                        &node,
                        format!("removal semantics of declared feature {name} are not established"),
                    );
                }
            }
        }
    }

    pub(in crate::lint) fn property_presence(
        &self,
        after: &Node,
        key: &str,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let node = property(after, key);
        if node.uncertain() {
            d.source_block(&node, "property presence is ambiguous");
        } else {
            d.with_source(&node, |d| check(!node.absent(), d));
        }
    }

    pub(in crate::lint) fn property_text(
        &self,
        after: &Node,
        key: &str,
        mut check: impl FnMut(Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let node = property(after, key);
        if node.absent() {
            d.with_source(&node, |d| check(None, d));
        } else if d.source_usable(&node, Kind::String) {
            d.with_source(&node, |d| check(node.string(), d));
        }
    }

    pub(in crate::lint) fn annotation_presence(
        &self,
        after: &Node,
        key: &str,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let inventory = self.current_columns(after);
        for gap in &inventory.gaps {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        for column in &inventory.columns {
            let node = column.field.field("metadata").field(key);
            if node.uncertain() {
                d.source_block(&node, "annotation presence is ambiguous");
            } else {
                d.with_source(&node, |d| check(!node.absent(), d));
            }
        }
    }

    pub(in crate::lint) fn annotation_keys(
        &self,
        after: &Node,
        mut check: impl FnMut(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let inventory = self.current_columns(after);
        for gap in &inventory.gaps {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        for column in &inventory.columns {
            for (key, node) in column.field.field("metadata").members() {
                d.with_source(&node, |d| check(&key, d));
            }
        }
    }

    pub(in crate::lint) fn configuration_keys(
        &self,
        after: &Node,
        mut check: impl FnMut(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let config = after.field("configuration");
        if d.source_usable(&config, Kind::Object) {
            for (key, node) in config.members() {
                d.with_source(&node, |d| check(&key, d));
            }
        }
    }
}

impl History {
    pub(in crate::lint) fn support_any(
        &self,
        protocol: &Node,
        keys: &[&str],
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let features = protocol::Features::new(protocol);
        let facts: Vec<_> = keys.iter().map(|key| features.has(key)).collect();
        let known = facts
            .iter()
            .any(|fact| matches!(fact, Fact::Usable { value: true, .. }));
        if known || facts.iter().all(|fact| matches!(fact, Fact::Usable { .. })) {
            let mut origins = d.origins_here();
            origins.extend_from_slice(protocol.origins());
            d.with_origins(&origins, |d| check(known, d));
        } else {
            d.gap_here(&format!(
                "cannot establish protocol support for one of {keys:?}"
            ));
        }
    }
}

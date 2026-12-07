//! Typed endpoint queries reuse protocol support, property and collection qualification.

use super::History;
use crate::lint::Fact;
use crate::lint::metadata::advanced::{enabled_value, mapping, string_array_typed};
use crate::lint::metadata::{Node, enabled, property, protocol, related_node};
use crate::lint::visit::typed::Diagnostics;

impl History {
    pub(in crate::lint) fn bootstrap(&self) -> bool {
        self.event_version == Some(0)
    }

    pub(in crate::lint) fn own_operation(&self) -> Option<String> {
        self.event_info
            .as_ref()?
            .field("operation")
            .string()
            .map(str::to_owned)
    }

    pub(in crate::lint) fn support_pair(
        &self,
        after: &Node,
        key: &str,
        mut check: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(current) = support(after, key, d) else {
            return;
        };
        let Some(before) = &self.before_protocol else {
            d.source_block(after, "preceding protocol unavailable");
            return;
        };
        let previous = if self.bootstrap() {
            false
        } else {
            let Some(value) = support(before, key, d) else {
                return;
            };
            value
        };
        let related = related_node(after, before);
        d.with_source(&related, |d| check(previous, current, d));
    }

    pub(in crate::lint) fn current_support(
        &self,
        after: &Node,
        key: &str,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if let Some(value) = support(after, key, d) {
            d.with_source(after, |d| check(value, d));
        }
    }

    pub(in crate::lint) fn previous_support(
        &self,
        key: &str,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        if self.bootstrap() {
            return Some(false);
        }
        let Some(before) = &self.before_protocol else {
            d.gap_here("preceding protocol unavailable");
            return None;
        };
        support(before, key, d)
    }

    pub(in crate::lint) fn current_activation(
        &self,
        after: &Node,
        key: &str,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if let Some(value) = activation(after, key, d) {
            d.with_source(&property(after, key), |d| check(value, d));
        }
    }

    pub(in crate::lint) fn previous_activation(
        &self,
        key: &str,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        if self.bootstrap() {
            return Some(false);
        }
        let Some(before) = &self.before_metadata else {
            d.gap_here("preceding metadata unavailable");
            return None;
        };
        activation(before, key, d)
    }

    pub(in crate::lint) fn v3_activation_pair(
        &self,
        after: &Node,
        mut check: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding metadata unavailable");
            return;
        };
        let (Some(previous), Some(current)) = (compat_v3_enabled(before), compat_v3_enabled(after))
        else {
            d.source_block(
                &property(before, "delta.enableIcebergCompatV3"),
                "V3 compatibility transition requires qualified activation flags",
            );
            return;
        };
        let related = related_node(
            &property(after, "delta.enableIcebergCompatV3"),
            &property(before, "delta.enableIcebergCompatV3"),
        );
        d.with_source(&related, |d| check(previous, current, d));
    }

    pub(in crate::lint) fn partitions(
        &self,
        after: &Node,
        mut check: impl FnMut(&[String], &[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding metadata unavailable");
            return;
        };
        let old = before.field("partitionColumns");
        let new = after.field("partitionColumns");
        let old_values = string_array_typed(&old, d);
        let new_values = string_array_typed(&new, d);
        if let (Some(old_values), Some(new_values)) = (old_values, new_values) {
            let related = related_node(&new, &old);
            d.with_source(&related, |d| check(&old_values, &new_values, d));
        }
    }

    pub(in crate::lint) fn mapping_modes(
        &self,
        after: &Node,
        mut check: impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding metadata unavailable");
            return;
        };
        let (Some(old), Some(new)) = (mapping::mode_name(before), mapping::mode_name(after)) else {
            d.source_block(
                after,
                "mapping-mode transition requires qualified before/after modes",
            );
            return;
        };
        let related = related_node(
            &property(after, "delta.columnMapping.mode"),
            &property(before, "delta.columnMapping.mode"),
        );
        d.with_source(&related, |d| check(&old, &new, d));
    }
}

fn support(node: &Node, key: &str, d: &mut Diagnostics<'_, '_>) -> Option<bool> {
    match protocol::Features::new(node).has(key) {
        Fact::Usable { value, .. } => Some(value),
        _ => {
            d.source_block(node, format!("support for {key} cannot be established"));
            None
        }
    }
}

fn activation(node: &Node, key: &str, d: &mut Diagnostics<'_, '_>) -> Option<bool> {
    match enabled(node, key) {
        Fact::Usable { value, .. } => Some(value),
        _ => {
            d.source_block(
                &property(node, key),
                format!("{key} activation cannot be established"),
            );
            None
        }
    }
}

fn compat_v3_enabled(metadata: &Node) -> Option<bool> {
    match enabled_value(metadata, "delta.enableIcebergCompatV3") {
        Some(false) => Some(false),
        Some(true)
            if [1, 2].into_iter().all(|version| {
                enabled_value(metadata, &format!("delta.enableIcebergCompatV{version}"))
                    == Some(false)
            }) =>
        {
            Some(true)
        }
        _ => None,
    }
}

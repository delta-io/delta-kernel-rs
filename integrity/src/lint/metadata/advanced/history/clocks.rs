//! Clock boundaries use only actual originals and retain their original source witnesses.

use super::{History, integer_property};
use crate::lint::metadata::advanced::{TimestampBoundary, enabled_value};
use crate::lint::metadata::{Kind, Node, property, related_node};
use crate::lint::visit::typed::Diagnostics;

impl History {
    pub(in crate::lint) fn timestamp_order(
        &self,
        after: &Node,
        mut check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.event_version == Some(0) {
            d.inapplicable_scope();
            return;
        }
        self.original_enumeration(d);
        match enabled_value(after, "delta.enableInCommitTimestamps") {
            Some(false) => {
                d.source_inapplicable(after);
                return;
            }
            Some(true) => {}
            None => {
                d.source_block(after, "in-commit timestamp activation unavailable");
                return;
            }
        }
        let Some(info) = &self.event_info else {
            d.source_block(after, "current commitInfo is unavailable");
            return;
        };
        let current = info.field("inCommitTimestamp");
        if !d.source_usable(&current, Kind::Integer) {
            return;
        }
        if self.event_version != Some(self.next_version) {
            d.source_block(
                &current,
                "required preceding commit timestamp evidence is unavailable",
            );
            return;
        }
        let previous = self
            .before_metadata
            .as_ref()
            .and_then(|metadata| enabled_value(metadata, "delta.enableInCommitTimestamps"));
        let clock = match previous {
            Some(true) => self
                .prior_info
                .as_ref()
                .map(|info| info.field("inCommitTimestamp")),
            Some(false) => self.prior_clock.clone(),
            None => {
                d.source_block(&current, "preceding timestamp activation unavailable");
                return;
            }
        };
        let Some(clock) = clock else {
            d.source_block(
                &current,
                "required preceding commit timestamp evidence is unavailable",
            );
            return;
        };
        let (Some(old), Some(new)) = (clock.integer(), current.integer()) else {
            d.source_block(
                &current,
                "required preceding commit timestamp evidence is unavailable",
            );
            return;
        };
        let related = related_node(&current, &clock);
        d.with_source(&related, |d| {
            check(old, new, d);
            d.evaluated_here();
        });
    }

    pub(in crate::lint) fn timestamp_markers(
        &self,
        after: &Node,
        mut check: impl FnMut(&str, Option<i64>, Option<i64>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.original_enumeration(d);
        match enabled_value(after, "delta.enableInCommitTimestamps") {
            Some(false) => {
                d.source_inapplicable(after);
                return;
            }
            Some(true) => {}
            None => {
                d.source_block(after, "ICT marker applicability is unavailable");
                return;
            }
        }
        let Some(version) = self.event_version else {
            d.source_block(
                after,
                "original ICT enablement transition cannot be established",
            );
            return;
        };
        let boundary =
            if version == 0 || (self.next_version == version && self.enabled == Some(false)) {
                Some(TimestampBoundary {
                    version,
                    required: version != 0,
                    witness: after.clone(),
                    clock: self
                        .event_info
                        .as_ref()
                        .map(|info| info.field("inCommitTimestamp")),
                })
            } else if self.next_version == version && self.enabled == Some(true) {
                self.boundary.clone()
            } else {
                None
            };
        let Some(boundary) = boundary else {
            d.source_block(
                after,
                "original ICT enablement transition cannot be established",
            );
            return;
        };
        for (key, expected, witness) in [
            (
                "delta.inCommitTimestampEnablementVersion",
                i64::try_from(boundary.version).ok(),
                Some(&boundary.witness),
            ),
            (
                "delta.inCommitTimestampEnablementTimestamp",
                boundary.clock.as_ref().and_then(Node::integer),
                boundary.clock.as_ref(),
            ),
        ] {
            let node = property(after, key);
            if node.absent() && !boundary.required {
                d.source_inapplicable(&node);
                continue;
            }
            let observed = if node.absent() {
                None
            } else {
                let Some(value) = integer_property(&node, d) else {
                    continue;
                };
                Some(value)
            };
            let related = related_node(&node, witness.unwrap_or(&boundary.witness));
            d.with_source(&related, |d| {
                check(key, observed, expected, d);
                d.evaluated_here();
            });
            if expected.is_none() {
                d.source_block(
                    &node,
                    "original enablement clock or marker value cannot be established",
                );
            }
        }
    }
}

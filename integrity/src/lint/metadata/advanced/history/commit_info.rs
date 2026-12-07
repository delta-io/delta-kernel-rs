//! Original summary fields keep raw occurrence validation separate from canonical relationships.
use super::{History, integer_property};
use crate::lint::actions::Commit;
use crate::lint::facts::CommitSource;
use crate::lint::metadata::{Kind, Node, property, related_node, source};
use crate::lint::visit::typed::Diagnostics;
use crate::lint::{Fact, RawValue, Subject};

impl History {
    pub(in crate::lint) fn commit_summary(
        &self,
        ict: bool,
        catalog: bool,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(info) = &self.event_info else {
            d.gap_here("own commit summary unavailable");
            return;
        };
        if info.absent() {
            d.with_source(info, |d| check(false, d));
            return;
        }
        if self.event_info_first.is_some() {
            if self.event_raw_info.is_empty() {
                d.source_block(info, "original commitInfo source members unavailable");
            }
            if ict {
                d.check_source_nodes(&self.event_raw_info, source::commit_timestamps);
            }
            if catalog {
                d.check_source_nodes(&self.event_raw_info, source::commit_transaction_ids);
            }
        } else {
            for (active, key, kind) in [
                (ict, "inCommitTimestamp", Kind::Integer),
                (catalog, "txnId", Kind::String),
            ] {
                if active {
                    d.source_require(&info.field(key), kind, true);
                }
            }
        }
        if d.source_usable(info, Kind::Object) {
            d.with_source(info, |d| check(true, d));
        }
    }

    pub(in crate::lint) fn commit_summary_order(
        &self,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(info) = &self.event_info else {
            d.gap_here("own commit summary unavailable");
            return;
        };
        match self.event_info_first {
            Some(first) => d.with_source(info, |d| check(first, d)),
            None => d.source_block(
                info,
                "original action ordering is unavailable from native Arrow or unordered \
                    plan batches",
            ),
        }
    }

    pub(in crate::lint) fn catalog_transactions(
        &self,
        mut check: impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(info) = &self.event_info else {
            d.gap_here("own commit summary unavailable");
            return;
        };
        let id = info.field("txnId");
        if let Some(value) = id.string() {
            if let Some(previous) = self.catalog_ids.get(value) {
                for witness in previous {
                    if let Some(old) = witness.string() {
                        d.with_source(&related_node(&id, witness), |d| check(old, value, d));
                    }
                }
            }
            if !self.catalog_closed {
                d.source_block(
                    &id,
                    "catalog transaction-id history cannot be fully established",
                );
            }
        }
    }

    pub(in crate::lint) fn current_enablement_markers(
        &self,
        after: &Node,
        mut check: impl FnMut(Option<i64>, Option<i64>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(info) = &self.event_info else {
            d.gap_here("own commit summary unavailable");
            return;
        };
        let version = self
            .event_version
            .and_then(|version| i64::try_from(version).ok());
        let clock = info.field("inCommitTimestamp");
        for (key, expected) in [
            ("delta.inCommitTimestampEnablementVersion", version),
            (
                "delta.inCommitTimestampEnablementTimestamp",
                clock.integer(),
            ),
        ] {
            let node = property(after, key);
            let observed = if node.absent() {
                None
            } else {
                let Some(value) = integer_property(&node, d) else {
                    continue;
                };
                Some(value)
            };
            d.with_source(&node, |d| check(observed, expected, d));
        }
    }
    pub(super) fn prepare_info_source(
        &mut self,
        commit: &Commit,
        source: Option<&CommitSource<'_>>,
    ) {
        self.event_raw_info.clear();
        self.event_info_first = source.map(|_| {
            commit
                .actions
                .first()
                .is_some_and(|action| action.name == "commitInfo")
        });
        let Some(source) = source else {
            return;
        };
        for action in commit
            .actions
            .iter()
            .filter(|action| action.name == "commitInfo")
        {
            let Subject::Occurrence(evidence) = &action.node.subject else {
                continue;
            };
            let Some(ordinal) = evidence.ordinals.first() else {
                continue;
            };
            let Some((_, RawValue::Object(members))) = source
                .parsed
                .iter()
                .find(|(origin, _)| origin.source == evidence.origin.source)
            else {
                continue;
            };
            let Some((name, value)) = members.get(*ordinal) else {
                continue;
            };
            if name != &action.name {
                continue;
            }
            self.event_raw_info.push(source::Node::new(
                Fact::Usable {
                    value: value.clone(),
                    origins: action.node.origins().to_vec(),
                },
                action.node.subject.clone(),
            ));
        }
    }
}

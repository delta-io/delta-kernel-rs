//! Column default transitions, identity lifecycles, and opaque domain-preimage advice.

use std::collections::{BTreeMap, BTreeSet};

use super::super::{Kind, Node};
use super::mapping::mapping_mode;
use super::{
    Column, ColumnIdentity, ColumnInterval, ColumnLocator, History, Inventory, ParameterEvent,
    is_replace,
};
use crate::lint::Fact;

pub(super) fn original_version(node: &Node) -> Option<u64> {
    let version = node.origins().first()?.source.version;
    node.origins()
        .iter()
        .all(|origin| origin.source.version == version)
        .then_some(version)
}

pub(super) fn restore_version(info: &Node) -> Option<u64> {
    if info.field("operation").string() != Some("RESTORE") {
        return None;
    }
    info.field("operationParameters")
        .field("version")
        .string()?
        .parse()
        .ok()
}

impl History {
    pub(super) fn observe_columns(
        &mut self,
        cursor: u64,
        metadata: &Node,
        inventory: &Inventory,
        info: &Node,
    ) {
        let Some(version) = original_version(metadata) else {
            self.mark_schema_unknown(cursor);
            return;
        };
        let table = metadata.field("id").string().map(str::to_owned);
        if self
            .table_ids
            .last_key_value()
            .is_none_or(|(_, old)| old != &table)
        {
            self.table_ids.insert(version, table.clone());
        }
        let mut known = table.is_some()
            && mapping_mode(metadata).is_some()
            && inventory.gaps.is_empty()
            && inventory.unknown_names.is_empty();
        let mut next = BTreeMap::new();
        let mut grouped: BTreeMap<ColumnIdentity, Vec<&Column>> = BTreeMap::new();
        let mut ambiguous = BTreeSet::new();
        for column in &inventory.columns {
            let Some(locator) = column_locator(column, table.as_deref()) else {
                continue;
            };
            let Some(identity) = self.resolve_identity(column, metadata, version, info) else {
                known = false;
                continue;
            };
            if next.insert(locator.clone(), identity.clone()).is_some() {
                ambiguous.insert(locator);
            }
            grouped.entry(identity).or_default().push(column);
        }
        for locator in ambiguous {
            next.remove(&locator);
            known = false;
        }
        self.schema_known.insert(version, known);
        if !known {
            self.last_knowledge_gap = Some(cursor);
        }
        let old_keys: BTreeSet<_> = self.present_columns.values().cloned().collect();
        let new_keys: BTreeSet<_> = next.values().cloned().collect();
        for (locator, old) in &self.present_columns {
            if next.get(locator) != Some(old) {
                close_interval(self.logical_presence.get_mut(locator), version);
            }
        }
        for (locator, key) in &next {
            if self.present_columns.get(locator) != Some(key) {
                self.logical_presence
                    .entry(locator.clone())
                    .or_default()
                    .push(ColumnInterval {
                        start: version,
                        end: None,
                        identity: key.clone(),
                    });
            }
        }
        for key in old_keys.difference(&new_keys) {
            close_interval(self.identity_presence.get_mut(key), version);
        }
        for key in new_keys.difference(&old_keys) {
            self.identity_presence
                .entry(key.clone())
                .or_default()
                .push(ColumnInterval {
                    start: version,
                    end: None,
                    identity: key.clone(),
                });
        }
        for (key, columns) in grouped {
            let parameters = if let [column] = columns.as_slice() {
                identity_parameters(column)
            } else {
                Fact::Unavailable {
                    reason: "historical identity has multiple declarations".into(),
                    origins: columns
                        .iter()
                        .flat_map(|column| column.field.origins().to_vec())
                        .collect(),
                }
            };
            let events = self.identity_parameters.entry(key).or_default();
            let same = events
                .last()
                .is_some_and(|last| same_parameters(&last.parameters, &parameters));
            let repaired = events.last().is_some_and(|last| {
                self.last_knowledge_gap
                    .is_some_and(|gap| gap > last.version)
            });
            if !same || repaired {
                events.push(ParameterEvent {
                    version,
                    parameters,
                });
            }
        }
        self.present_columns = next;
    }

    pub(super) fn resolve_identity(
        &self,
        column: &Column,
        metadata: &Node,
        version: u64,
        info: &Node,
    ) -> Option<ColumnIdentity> {
        match mapping_mode(metadata)? {
            true => Some(ColumnIdentity::Mapped(
                column
                    .field
                    .field("metadata")
                    .field("delta.columnMapping.id")
                    .integer()?,
                column.physical.clone()?,
            )),
            false => {
                let table = metadata.field("id").string()?.to_owned();
                let locator = column_locator(column, Some(&table))?;
                if info.field("operation").string() == Some("RESTORE") {
                    let target = restore_version(info).filter(|target| *target < version)?;
                    if !self.schema_known_at(target) {
                        return None;
                    }
                    let target_table = self.table_at(target)?;
                    let target_locator = (target_table.to_owned(), locator.1);
                    return interval_at(self.logical_presence.get(&target_locator)?, target)
                        .map(|interval| interval.identity.clone());
                }
                if info.field("operation").string().is_some_and(is_replace) {
                    return Some(ColumnIdentity::Logical(table, locator.1, version));
                }
                if let Some(identity) = self.present_columns.get(&locator) {
                    return Some(identity.clone());
                }
                if self.logical_presence.contains_key(&locator)
                    && !matches!(
                        info.field("operation").string(),
                        Some(
                            "ADD COLUMNS"
                                | "ADD COLUMN"
                                | "CREATE TABLE"
                                | "CREATE TABLE AS SELECT"
                                | "REPLACE TABLE"
                                | "CREATE OR REPLACE TABLE"
                                | "REPLACE TABLE AS SELECT"
                                | "CREATE OR REPLACE TABLE AS SELECT"
                        )
                    )
                {
                    return None;
                }
                Some(ColumnIdentity::Logical(table, locator.1, version))
            }
        }
    }

    pub(super) fn mark_schema_unknown(&mut self, version: u64) {
        self.schema_known.insert(version, false);
        self.last_knowledge_gap = Some(version);
    }

    pub(super) fn schema_known_at(&self, version: u64) -> bool {
        version < self.next_version
            && self
                .schema_known
                .range(..=version)
                .next_back()
                .is_some_and(|(_, known)| *known)
    }

    pub(super) fn table_at(&self, version: u64) -> Option<&str> {
        self.table_ids.range(..=version).next_back()?.1.as_deref()
    }

    pub(super) fn present_at(&self, key: &ColumnIdentity, version: u64) -> bool {
        self.identity_presence
            .get(key)
            .and_then(|intervals| interval_at(intervals, version))
            .is_some()
    }

    pub(super) fn parameters_at(
        &self,
        key: &ColumnIdentity,
        version: u64,
    ) -> Option<&ParameterEvent> {
        let events = self.identity_parameters.get(key)?;
        let index = events.partition_point(|event| event.version <= version);
        index.checked_sub(1).map(|index| &events[index])
    }
}

fn column_locator(column: &Column, table: Option<&str>) -> Option<ColumnLocator> {
    Some((
        table?.to_owned(),
        column
            .logical
            .as_ref()?
            .iter()
            .map(|part| part.to_lowercase())
            .collect(),
    ))
}

fn close_interval(intervals: Option<&mut Vec<ColumnInterval>>, version: u64) {
    if let Some(interval) = intervals.and_then(|intervals| intervals.last_mut()) {
        interval.end = Some(version);
    }
}

fn interval_at(intervals: &[ColumnInterval], version: u64) -> Option<&ColumnInterval> {
    let index = intervals
        .partition_point(|interval| interval.start <= version)
        .checked_sub(1)?;
    let interval = &intervals[index];
    interval
        .end
        .is_none_or(|end| version < end)
        .then_some(interval)
}

fn same_parameters(a: &Fact<Node>, b: &Fact<Node>) -> bool {
    match (a, b) {
        (Fact::Absent { .. }, Fact::Absent { .. }) => true,
        (Fact::Usable { value: a, .. }, Fact::Usable { value: b, .. }) => parameter_values(a)
            .zip(parameter_values(b))
            .is_some_and(|(a, b)| a == b),
        _ => false,
    }
}

pub(super) fn identity_parameters(column: &Column) -> Fact<Node> {
    let metadata = column.field.field("metadata");
    let origins = metadata.origins().to_vec();
    if metadata.absent() {
        return Fact::Absent { origins };
    }
    if !metadata.kind(Kind::Object) {
        return Fact::Unavailable {
            reason: "identity annotations cannot be enumerated".into(),
            origins,
        };
    }
    if !metadata
        .members()
        .iter()
        .any(|(key, _)| key.starts_with("delta.identity."))
    {
        return Fact::Absent { origins };
    }
    Fact::Usable {
        value: metadata,
        origins,
    }
}

fn parameter_values(metadata: &Node) -> Option<(i64, i64, bool, Option<i64>)> {
    let mark = metadata.field("delta.identity.highWaterMark");
    let mark = if mark.absent() {
        None
    } else {
        Some(mark.integer()?)
    };
    Some((
        metadata.field("delta.identity.start").integer()?,
        metadata.field("delta.identity.step").integer()?,
        metadata
            .field("delta.identity.allowExplicitInsert")
            .boolean()?,
        mark,
    ))
}

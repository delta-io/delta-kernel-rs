//! Column-mapping allocation history, mode transitions, and clustering dependencies.

use std::collections::BTreeSet;

use super::super::{Kind, Node};
use super::Inventory;

pub(super) fn mapping_mode(metadata: &Node) -> Option<bool> {
    let configuration = metadata.field("configuration");
    if !configuration.kind(Kind::Object) {
        return None;
    }
    let mode = configuration.field("delta.columnMapping.mode");
    match mode.string() {
        Some("name" | "id") => Some(true),
        Some("none") => Some(false),
        _ if mode.absent() => Some(false),
        _ => None,
    }
}

pub(super) fn allocations(
    inventory: &Inventory,
    complete: &mut bool,
) -> Vec<(i64, Vec<String>, Node)> {
    let mut found = Vec::new();
    for column in &inventory.columns {
        let metadata = column.field.field("metadata");
        let id = metadata.field("delta.columnMapping.id");
        match (id.integer(), &column.physical) {
            (Some(value), Some(path)) => found.push((value, path.clone(), id)),
            _ => *complete = false,
        }
        let nested = metadata.field("delta.columnMapping.nested.ids");
        if nested.absent() {
            continue;
        }
        if !nested.kind(Kind::Object) {
            *complete = false;
            continue;
        }
        let physical = metadata.field("delta.columnMapping.physicalName");
        let mut seen = BTreeSet::new();
        for (key, _) in nested.members() {
            if !seen.insert(key.clone()) {
                continue;
            }
            let id = nested.field(&key);
            let path = column.physical.as_ref().and_then(|path| {
                let suffix = key.strip_prefix(physical.string()?)?.strip_prefix('.')?;
                let mut path = path.clone();
                path.extend(suffix.split('.').map(str::to_owned));
                Some(path)
            });
            match (id.integer(), path) {
                (Some(value), Some(path)) => found.push((value, path, id)),
                _ => *complete = false,
            }
        }
    }
    found
}

pub(super) fn mode_name(metadata: &Node) -> Option<String> {
    let config = metadata.field("configuration");
    if !config.kind(Kind::Object) {
        return None;
    }
    let mode = config.field("delta.columnMapping.mode");
    match mode.string() {
        Some(mode @ ("none" | "name" | "id")) => Some(mode.into()),
        _ if mode.absent() => Some("none".into()),
        _ => None,
    }
}

//! Schema evolution, widening records, and carried primitive-type history.

use std::collections::{BTreeMap, BTreeSet};

use delta_kernel::schema::{DecimalType, PrimitiveType};

use super::super::{Kind, Node};
use super::identity::original_version;
use super::{History, Inventory, LeafIdentity, type_tag};
use crate::lint::Fact;

pub(in crate::lint::metadata) fn widening(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    // Kernel's physical cast matrix also accepts timestamp equivalence, which is not widening.
    if let (Some(old), Some(new)) = (integer_rank(from), integer_rank(to)) {
        return old < new;
    }
    match (from, to) {
        (PrimitiveType::Float, PrimitiveType::Double)
        | (
            PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer,
            PrimitiveType::Double,
        )
        | (PrimitiveType::Date, PrimitiveType::TimestampNtz) => true,
        (PrimitiveType::Decimal(old), PrimitiveType::Decimal(new)) => {
            new.scale() >= old.scale()
                && new.precision() >= old.precision()
                && new.precision() - old.precision() >= new.scale() - old.scale()
        }
        (_, PrimitiveType::Decimal(new)) if integer_rank(from).is_some() => {
            new.precision().saturating_sub(new.scale())
                >= if *from == PrimitiveType::Long { 20 } else { 10 }
        }
        _ => false,
    }
}

pub(in crate::lint::metadata) fn iceberg_compatible_widening(
    from: &PrimitiveType,
    to: &PrimitiveType,
) -> bool {
    if let (Some(old), Some(new)) = (integer_rank(from), integer_rank(to)) {
        return old < new;
    }
    match (from, to) {
        (PrimitiveType::Float, PrimitiveType::Double) => true,
        (PrimitiveType::Decimal(old), PrimitiveType::Decimal(new)) => {
            new.scale() == old.scale() && new.precision() > old.precision()
        }
        _ => false,
    }
}

#[derive(Clone)]
pub(in crate::lint::metadata) struct TypeChange {
    pub(super) node: Node,
    from: Fact<PrimitiveType>,
    to: Fact<PrimitiveType>,
    path_node: Node,
    field_path: Fact<Vec<String>>,
    path_valid: Fact<bool>,
}

impl TypeChange {
    pub(in crate::lint::metadata) fn new(node: Node, dtype: &Node) -> Self {
        let from = node.field("fromType");
        let to = node.field("toType");
        let path = node.field("fieldPath");
        Self::qualified(node, &from, &to, path, dtype)
    }

    /// Prepares independent record operands without coupling them to unrelated source members.
    pub(in crate::lint::metadata) fn qualified(
        node: Node,
        from: &Node,
        to: &Node,
        path_node: Node,
        dtype: &Node,
    ) -> Self {
        let from = primitive_fact(from);
        let to = primitive_fact(to);
        let field_path = if path_node.absent() {
            Fact::Usable {
                value: Vec::new(),
                origins: path_node.origins().to_vec(),
            }
        } else {
            match path_node.string() {
                Some(path) => Fact::Usable {
                    value: path.split('.').map(str::to_owned).collect(),
                    origins: path_node.origins().to_vec(),
                },
                None => match super::super::node::qualify(&path_node.fact, |_| Vec::new()) {
                    Fact::Usable { origins, .. } => Fact::Malformed { origins },
                    other => other,
                },
            }
        };
        let path_valid = resolve_change_path(dtype, &path_node, &field_path);
        Self {
            node,
            from,
            to,
            path_node,
            field_path,
            path_valid,
        }
    }

    /// Supplies a supported canonical primitive pair at the original record anchor.
    pub(in crate::lint::metadata) fn endpoints(
        &self,
        check: impl Fn(
            &PrimitiveType,
            &PrimitiveType,
            &mut crate::lint::visit::typed::Diagnostics<'_, '_>,
        ),
        d: &mut crate::lint::visit::typed::Diagnostics<'_, '_>,
    ) {
        if let (Fact::Usable { value: from, .. }, Fact::Usable { value: to, .. }) =
            (&self.from, &self.to)
        {
            d.with_source(&self.node, |d| check(from, to, d));
        } else {
            d.source_block(
                &self.node,
                "recorded change requires supported unambiguous primitive types",
            );
        }
    }
    /// Supplies a collection-path proof independently of endpoint support.
    pub(in crate::lint::metadata) fn path(
        &self,
        check: impl Fn(bool, &mut crate::lint::visit::typed::Diagnostics<'_, '_>),
        d: &mut crate::lint::visit::typed::Diagnostics<'_, '_>,
    ) {
        match &self.path_valid {
            Fact::Usable { value, .. } => {
                d.with_source(&self.path_node, |d| check(*value, d));
            }
            _ => d.source_block(&self.path_node, "type-change path cannot be established"),
        }
    }

    /// Borrows qualified canonical endpoints and a collection-only relative path.
    pub(super) fn typed_parts(&self) -> Option<(&[String], &PrimitiveType, &PrimitiveType)> {
        let (
            Fact::Usable { value: from, .. },
            Fact::Usable { value: to, .. },
            Fact::Usable { value: path, .. },
        ) = (&self.from, &self.to, &self.field_path)
        else {
            return None;
        };
        path.iter()
            .all(|part| matches!(part.as_str(), "element" | "key" | "value"))
            .then_some((path, from, to))
    }
    pub(super) fn parts(&self) -> Option<(Vec<String>, String, String)> {
        self.typed_parts()
            .map(|(path, from, to)| (path.to_vec(), from.to_string(), to.to_string()))
    }
}

fn primitive_fact(node: &Node) -> Fact<PrimitiveType> {
    if let Some(value) = node.string().and_then(primitive) {
        Fact::Usable {
            value,
            origins: node.origins().to_vec(),
        }
    } else {
        match &node.fact {
            Fact::Absent { origins } => Fact::Absent {
                origins: origins.clone(),
            },
            Fact::Malformed { origins } => Fact::Malformed {
                origins: origins.clone(),
            },
            Fact::Ambiguous { origins } => Fact::Ambiguous {
                origins: origins.clone(),
            },
            Fact::Unavailable { reason, origins } => Fact::Unavailable {
                reason: reason.clone(),
                origins: origins.clone(),
            },
            Fact::Usable { origins, .. } => Fact::Unavailable {
                reason: "supported primitive type is unavailable".into(),
                origins: origins.clone(),
            },
        }
    }
}

fn resolve_change_path(dtype: &Node, path: &Node, segments: &Fact<Vec<String>>) -> Fact<bool> {
    let result = |value| Fact::Usable {
        value,
        origins: path.origins().to_vec(),
    };
    let unavailable = || Fact::Unavailable {
        reason: "type-change path cannot be established".into(),
        origins: path.origins().to_vec(),
    };
    if path.absent() {
        return if dtype.kind(Kind::String) {
            result(true)
        } else if type_tag(dtype).string().is_some() {
            result(false)
        } else {
            unavailable()
        };
    }
    let Fact::Usable {
        value: segments, ..
    } = segments
    else {
        return unavailable();
    };
    let mut node = dtype.clone();
    for segment in segments {
        let tag = type_tag(&node);
        let child = match (tag.string(), segment.as_str()) {
            (Some("array"), "element") => "elementType",
            (Some("map"), "key") => "keyType",
            (Some("map"), "value") => "valueType",
            (None, _) => return unavailable(),
            _ => return result(false),
        };
        node = node.field(child);
    }
    if node.string().is_some() {
        result(true)
    } else {
        unavailable()
    }
}

pub(super) fn primitive(name: &str) -> Option<PrimitiveType> {
    Some(match name {
        "byte" => PrimitiveType::Byte,
        "short" => PrimitiveType::Short,
        "integer" => PrimitiveType::Integer,
        "long" => PrimitiveType::Long,
        "float" => PrimitiveType::Float,
        "double" => PrimitiveType::Double,
        "date" => PrimitiveType::Date,
        "timestamp" => PrimitiveType::Timestamp,
        "timestamp_ntz" => PrimitiveType::TimestampNtz,
        "string" => PrimitiveType::String,
        "boolean" => PrimitiveType::Boolean,
        "binary" => PrimitiveType::Binary,
        "void" => PrimitiveType::Void,
        name => {
            let (precision, scale) = name
                .strip_prefix("decimal(")?
                .strip_suffix(')')?
                .split_once(',')?;
            PrimitiveType::Decimal(
                DecimalType::try_new(precision.trim().parse().ok()?, scale.trim().parse().ok()?)
                    .ok()?,
            )
        }
    })
}

pub(super) fn metadata_operation(operation: Option<&str>) -> bool {
    matches!(
        operation,
        Some(
            "ADD COLUMNS"
                | "ADD COLUMN"
                | "DROP COLUMNS"
                | "DROP COLUMN"
                | "CHANGE COLUMN"
                | "RENAME COLUMN"
                | "REPLACE COLUMNS"
                | "SET TBLPROPERTIES"
                | "UNSET TBLPROPERTIES"
        )
    )
}

impl History {
    pub(super) fn observe_types(
        &mut self,
        cursor: u64,
        metadata: &Node,
        inventory: &Inventory,
        info: &Node,
    ) {
        let Some(version) = original_version(metadata) else {
            return;
        };
        let mut next = BTreeMap::new();
        let mut duplicates = BTreeSet::new();
        for column in &inventory.columns {
            let Some(key) = self.resolve_identity(column, metadata, version, info) else {
                continue;
            };
            let mut leaves = Vec::new();
            let complete = primitive_leaves(&column.field.field("type"), Vec::new(), &mut leaves);
            if !complete {
                self.unknown_records.insert(key.clone(), cursor);
            }
            for (path, node) in leaves {
                // Queries borrow the canonical name and original version from each admitted Node.
                if !node.string().is_some_and(|name| {
                    primitive(name).is_some_and(|kind| kind.to_string() == name)
                }) || original_version(&node) != Some(version)
                {
                    continue;
                }
                let leaf = (key.clone(), path);
                if next.insert(leaf.clone(), node).is_some() {
                    duplicates.insert(leaf);
                }
            }
            let records = column.field.field("metadata").field("delta.typeChanges");
            if records.absent() {
                continue;
            }
            if !records.kind(Kind::Array) {
                self.unknown_records.insert(key.clone(), cursor);
                continue;
            }
            for record in &column.type_changes {
                let Some((path, from, to)) = record.parts() else {
                    self.unknown_records.insert(key.clone(), cursor);
                    continue;
                };
                self.first_records
                    .entry(((key.clone(), path), from, to))
                    .or_insert_with(|| record.node.clone());
            }
        }
        for leaf in duplicates {
            next.remove(&leaf);
            self.unknown_records.insert(leaf.0, cursor);
        }
        for (leaf, witness) in &next {
            let events = self.type_events.entry(leaf.clone()).or_default();
            if events
                .last()
                .is_none_or(|old| old.string() != witness.string())
            {
                events.push(witness.clone());
            }
            if let Some(previous) = self.current_types.get(leaf).and_then(Node::string)
                && let Some(name) = witness.string()
                && previous != name
            {
                self.type_edges
                    .entry(leaf.clone())
                    .or_default()
                    .entry((previous.to_owned(), name.to_owned()))
                    .or_default()
                    .push(version);
            }
        }
        self.current_types = next;
    }

    pub(super) fn type_at(&self, leaf: &LeafIdentity, version: u64) -> Option<&Node> {
        let events = self.type_events.get(leaf)?;
        let index = events
            .partition_point(|event| {
                original_version(event).is_some_and(|original| original <= version)
            })
            .checked_sub(1)?;
        Some(&events[index])
    }

    pub(super) fn observed_type_path(
        &self,
        leaf: &LeafIdentity,
        start: &str,
        end: &str,
        bound: u64,
    ) -> bool {
        if start == end {
            return false;
        }
        let Some(edges) = self.type_edges.get(leaf) else {
            return false;
        };
        let mut arrivals = BTreeMap::from([(start.to_owned(), 0)]);
        let mut pending = vec![start.to_owned()];
        while let Some(current) = pending.pop() {
            let arrival = arrivals[&current];
            for ((from, to), events) in edges.range((current.clone(), String::new())..) {
                if from != &current {
                    break;
                }
                let index = events.partition_point(|version| *version < arrival);
                let Some(event) = events.get(index).filter(|version| **version <= bound) else {
                    continue;
                };
                if to == end {
                    return true;
                }
                if arrivals.get(to).is_none_or(|old| *event < *old) {
                    arrivals.insert(to.clone(), *event);
                    pending.push(to.clone());
                }
            }
        }
        false
    }
}

pub(super) fn primitive_leaves(
    node: &Node,
    path: Vec<String>,
    leaves: &mut Vec<(Vec<String>, Node)>,
) -> bool {
    let tag = type_tag(node);
    match tag.string() {
        Some("struct") => true,
        Some("array") => {
            let mut path = path;
            path.push("element".into());
            primitive_leaves(&node.field("elementType"), path, leaves)
        }
        Some("map") => {
            let mut complete = true;
            for (field, segment) in [("keyType", "key"), ("valueType", "value")] {
                let mut child = path.clone();
                child.push(segment.into());
                complete &= primitive_leaves(&node.field(field), child, leaves);
            }
            complete
        }
        Some(name) if primitive(name).is_some() => {
            leaves.push((path, tag));
            true
        }
        _ => false,
    }
}

fn integer_rank(dtype: &PrimitiveType) -> Option<u8> {
    match dtype {
        PrimitiveType::Byte => Some(0),
        PrimitiveType::Short => Some(1),
        PrimitiveType::Integer => Some(2),
        PrimitiveType::Long => Some(3),
        _ => None,
    }
}

pub(super) fn change_key(node: &Node) -> Option<(String, String, String)> {
    let from = node.field("fromType").string()?.to_owned();
    let to = node.field("toType").string()?.to_owned();
    let path = node.field("fieldPath");
    let path = if path.absent() {
        String::new()
    } else {
        path.string()?.to_owned()
    };
    Some((from, to, path))
}

pub(super) fn record_reachability<'a>(
    edges: &[(&'a str, &'a str)],
    start: &'a str,
    reverse: bool,
) -> BTreeSet<&'a str> {
    let mut reached = BTreeSet::from([start]);
    let mut pending = vec![start];
    while let Some(current) = pending.pop() {
        for (from, to) in edges {
            let (from, to) = if reverse { (*to, *from) } else { (*from, *to) };
            if from == current && reached.insert(to) {
                pending.push(to);
            }
        }
    }
    reached
}

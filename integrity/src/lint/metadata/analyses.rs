//! Source-qualified inputs shared by selected metadata predicates.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(in crate::lint) mod action_contracts;
pub(super) mod source;
pub(in crate::lint) use domains::{DomainProvider, Domains, clustering_paths, domains};

mod domains;

use delta_kernel::actions::{Metadata, Protocol};

use super::{Kind, MetadataFacts, Node, protocol};
use crate::lint::Fact;
use crate::lint::rules::RuleRun;
use crate::lint::visit::metadata::MetadataRoot;
use crate::lint::visit::typed::{Diagnostics, Provider};

/// Requests independent protocol fields rather than a validated whole-table configuration.
pub(in crate::lint) fn protocols() -> ProtocolProvider {
    ProtocolProvider
}

/// Requests independent property analysis, not a successful TableConfiguration.
pub(in crate::lint) fn properties() -> PropertyProvider {
    PropertyProvider
}

/// Capability for once-prepared protocol observations.
pub(in crate::lint) struct ProtocolProvider;

/// Protocol observations retain source qualification independently of semantic construction.
pub(in crate::lint) struct Protocols {
    governing: Node,
    inputs: Vec<Node>,
    canonical: Vec<Result<Protocol, String>>,
    support: Vec<Arc<Support>>,
    governing_support: Arc<Support>,
}

/// Caches feature support and writer-side evidence for one source-qualified protocol.
pub(in crate::lint) struct Support {
    protocol: Node,
    facts: BTreeMap<&'static str, (Fact<bool>, Fact<bool>)>,
}

/// Capability for scoped property strings and activation evidence.
pub(in crate::lint) struct PropertyProvider;

/// Qualified configuration observations and once-prepared activations.
pub(in crate::lint) struct Properties {
    metadata: Node,
    inputs: Vec<(Node, Result<Metadata, String>)>,
    activation: BTreeMap<&'static str, Fact<bool>>,
    governing_canonical: Option<usize>,
}

impl Provider<MetadataRoot> for ProtocolProvider {
    type Value<'a> = &'a Protocols;
    fn get<'a>(facts: &'a MetadataFacts<'_>) -> Result<&'a Protocols, String> {
        Ok(facts.point_protocols())
    }
}

impl Protocols {
    #[cfg(test)]
    pub(in crate::lint) fn each(
        &self,
        check: impl Fn(&Protocol, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (node, value) in self.inputs.iter().zip(&self.canonical) {
            match value {
                Ok(protocol) => check(protocol, d),
                Err(reason) => d.source_block(node, reason),
            }
        }
    }

    pub(in crate::lint) fn versions(
        &self,
        check: impl Fn(&Protocol, &mut Diagnostics<'_, '_>),
        partial: impl Fn(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.governing.uncertain() {
            d.source_block(
                &self.governing,
                "governing protocol is ambiguous or unavailable",
            );
        }
        for (protocol, canonical) in self.inputs.iter().zip(&self.canonical) {
            if !d.source_usable(protocol, Kind::Object) {
                continue;
            }
            let reader = protocol.field("minReaderVersion");
            let writer = protocol.field("minWriterVersion");
            if d.source_usable(&reader, Kind::Integer)
                && d.source_usable(&writer, Kind::Integer)
                && let (Some(reader), Some(writer_value)) = (reader.integer(), writer.integer())
            {
                d.with_source(protocol, |d| match canonical {
                    Ok(value) => check(value, d),
                    Err(_) => partial(reader, writer_value, d),
                });
            }
        }
    }

    pub(super) fn new(facts: &MetadataFacts<'_>) -> Self {
        let inputs = facts.protocol_inputs();
        let canonical = inputs
            .iter()
            .map(crate::lint::visit::canonical::protocol)
            .collect();
        let support: Vec<_> = inputs
            .iter()
            .map(|node| Arc::new(Support::new(node)))
            .collect();
        let governing_support = inputs
            .iter()
            .position(|node| {
                node.subject == facts.protocol.subject && node.origins() == facts.protocol.origins()
            })
            .map(|index| support[index].clone())
            .unwrap_or_else(|| Arc::new(Support::new(&facts.protocol)));
        Self {
            governing: facts.protocol.clone(),
            inputs,
            canonical,
            support,
            governing_support,
        }
    }

    pub(super) fn governing_support(&self) -> &Support {
        &self.governing_support
    }

    pub(super) fn entries(
        &self,
        check: impl Fn(&str, &str, protocol::FeatureInfo, &Support, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.governing_guard(d);
        for (protocol, support) in self.inputs.iter().zip(&self.support) {
            if d.source_usable(protocol, Kind::Object) {
                feature_entries(protocol, support, d, &check);
            }
        }
    }

    /// Visits writer-list absence and qualified catalog members at their original anchors.
    pub(super) fn writer_features(
        &self,
        absent: impl Fn(Option<i64>, &mut Diagnostics<'_, '_>),
        member: impl Fn(Option<protocol::FeatureInfo>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for protocol in &self.inputs {
            let array = protocol.field("writerFeatures");
            if array.absent() || array.null() {
                let version = protocol.field("minWriterVersion").integer();
                d.with_source(&array, |d| absent(version, d));
                continue;
            }
            if !d.source_usable(&array, Kind::Array) {
                continue;
            }
            for node in array.elements() {
                if !d.source_usable(&node, Kind::String) {
                    continue;
                }
                let info = node.string().and_then(protocol::catalog);
                d.with_source(&node, |d| member(info, d));
            }
        }
    }

    /// Establishes whether the selected protocol has a qualified governing observation.
    pub(super) fn governing_available(&self) -> bool {
        !self.governing.uncertain()
    }

    fn governing_guard(&self, d: &mut Diagnostics<'_, '_>) {
        if self.governing.uncertain() {
            d.source_block(
                &self.governing,
                "governing protocol is ambiguous or unavailable",
            );
        }
    }
}

impl Support {
    pub(in crate::lint) fn matching(
        &self,
        name: &str,
        writer: bool,
        expected: &str,
        d: &mut Diagnostics<'_, '_>,
    ) {
        match self.fact(name, writer) {
            Fact::Usable { value: true, .. } => d.evaluated_here(),
            Fact::Usable { value: false, .. } => {
                d.violation_here(expected, "required support is absent")
            }
            _ => d.gap_here(&format!("cannot establish {expected}")),
        }
    }

    pub(in crate::lint) fn require(&self, names: &[&str], d: &mut Diagnostics<'_, '_>) {
        d.source_evaluated(&self.protocol);
        let mut uncertain = false;
        let mut origins = d.origins_here();
        for name in names {
            let fact = self.fact(name, false);
            origins.extend_from_slice(fact.origins());
            match fact {
                Fact::Usable { value: true, .. } => {
                    d.evaluated_here();
                    return;
                }
                Fact::Usable { value: false, .. } => {}
                _ => uncertain = true,
            }
        }
        let mut seen = BTreeSet::new();
        origins.retain(|origin| seen.insert(origin.clone()));
        d.with_origins(&origins, |d| {
            if uncertain {
                d.gap_here(&format!(
                    "cannot establish protocol support for one of {names:?}"
                ));
            } else {
                d.violation_here(
                    &format!("protocol support for one of {names:?}"),
                    "required feature is not supported",
                );
            }
        });
    }

    pub(super) fn observed(&self, d: &mut Diagnostics<'_, '_>) {
        d.source_evaluated(&self.protocol);
    }

    pub(super) fn supported(&self, names: &[&str], d: &mut Diagnostics<'_, '_>) -> Option<bool> {
        let mut uncertain = false;
        for name in names {
            match self.fact(name, false) {
                Fact::Usable { value: true, .. } => {
                    d.evaluated_here();
                    return Some(true);
                }
                Fact::Usable { value: false, .. } => {}
                _ => uncertain = true,
            }
        }
        if uncertain {
            d.gap_here(&format!("cannot establish support for one of {names:?}"));
            None
        } else {
            d.evaluated_here();
            Some(false)
        }
    }

    fn new(protocol: &Node) -> Self {
        let source = protocol::Features::new(protocol);
        let facts = protocol::catalog_names()
            .filter_map(|name| {
                let info = protocol::catalog(name)?;
                Some((name, (source.has(name), source.side(name, false, info))))
            })
            .collect();
        Self {
            protocol: protocol.clone(),
            facts,
        }
    }

    fn fact(&self, name: &str, writer: bool) -> Fact<bool> {
        self.facts
            .get(name)
            .map(|(support, writing)| {
                if writer {
                    writing.clone()
                } else {
                    support.clone()
                }
            })
            .unwrap_or_else(|| Fact::Unavailable {
                reason: format!("unrecognized protocol feature {name}"),
                origins: self.protocol.origins().to_vec(),
            })
    }
}

impl Provider<MetadataRoot> for PropertyProvider {
    type Value<'a> = &'a Properties;
    fn get<'a>(facts: &'a MetadataFacts<'_>) -> Result<&'a Properties, String> {
        Ok(facts.point_properties())
    }
}

impl Properties {
    pub(super) fn new(facts: &MetadataFacts<'_>) -> Self {
        let inputs: Vec<_> = facts
            .metadata_inputs()
            .into_iter()
            .map(|node| {
                let canonical = crate::lint::visit::canonical::metadata(&node);
                (node, canonical)
            })
            .collect();
        let governing_canonical = inputs.iter().position(|(node, _)| {
            node.subject == facts.metadata.subject && node.origins() == facts.metadata.origins()
        });
        let canonical = governing_canonical.and_then(|index| inputs[index].1.as_ref().ok());
        let activation = super::points::ACTIVATIONS
            .iter()
            .map(|(key, _)| {
                let mut fact = super::enabled(&facts.metadata, key);
                if let Fact::Usable { value, .. } = &mut fact
                    && let Some(text) = canonical.and_then(|m| m.configuration().get(*key))
                {
                    *value = text.eq_ignore_ascii_case("true");
                }
                (*key, fact)
            })
            .collect();
        Self {
            metadata: facts.metadata.clone(),
            inputs,
            activation,
            governing_canonical,
        }
    }

    pub(super) fn available(&self, d: &mut Diagnostics<'_, '_>) -> bool {
        d.source_usable(&self.metadata, Kind::Object)
            && d.source_usable(&self.metadata.field("configuration"), Kind::Object)
    }

    pub(super) fn at_metadata(
        &self,
        d: &mut Diagnostics<'_, '_>,
        check: impl FnOnce(&mut Diagnostics<'_, '_>),
    ) {
        d.with_source(&self.metadata, check);
    }

    pub(super) fn at(
        &self,
        key: &str,
        d: &mut Diagnostics<'_, '_>,
        check: impl FnOnce(&mut Diagnostics<'_, '_>),
    ) {
        let node = super::property(&self.metadata, key);
        d.with_source(&node, check);
    }

    pub(super) fn active(&self, key: &str, d: &mut Diagnostics<'_, '_>) -> Option<bool> {
        let fact = self
            .activation
            .get(key)
            .cloned()
            .unwrap_or_else(|| super::enabled(&self.metadata, key));
        let node = super::property(&self.metadata, key);
        match fact {
            Fact::Usable { value, .. } => {
                d.source_evaluated(&node);
                Some(value)
            }
            _ => {
                d.source_block(
                    &node,
                    "property activation is malformed, ambiguous or unavailable",
                );
                None
            }
        }
    }

    pub(super) fn require_active(&self, key: &str, d: &mut Diagnostics<'_, '_>) {
        if self.active(key, d) == Some(false) {
            self.at(key, d, |d| {
                d.violation_here(
                    "property active for the governing feature",
                    "property is absent or false",
                )
            });
        }
    }

    pub(super) fn value(&self, key: &str, d: &mut Diagnostics<'_, '_>) -> Option<String> {
        let node = super::property(&self.metadata, key);
        if node.absent() {
            return None;
        }
        if !d.source_usable(&node, Kind::String) {
            return None;
        }
        self.governing_canonical
            .and_then(|index| self.inputs[index].1.as_ref().ok())
            .and_then(|metadata| metadata.configuration().get(key))
            .cloned()
            .or_else(|| node.string().map(str::to_owned))
    }

    pub(super) fn require_value(
        &self,
        key: &str,
        values: &[&str],
        expected: &str,
        d: &mut Diagnostics<'_, '_>,
    ) {
        let node = super::property(&self.metadata, key);
        if node.absent() {
            d.with_source(&node, |d| d.violation_here(expected, "property is absent"));
        } else if d.source_usable(&node, Kind::String)
            && !values.contains(&node.string().unwrap_or_default())
        {
            d.with_source(&node, |d| {
                d.violation_here(expected, node.string().unwrap_or_default())
            });
        }
    }

    pub(super) fn presence(
        &self,
        key: &str,
        d: &mut Diagnostics<'_, '_>,
        check: impl FnOnce(&mut Diagnostics<'_, '_>),
    ) {
        let node = super::property(&self.metadata, key);
        if node.absent() {
            return;
        }
        if node.uncertain() {
            d.source_block(
                &node,
                "checkpoint protection property presence is ambiguous",
            );
        } else {
            d.with_source(&node, check);
        }
    }

    pub(super) fn conflict(
        &self,
        left: &str,
        right: &str,
        observed: String,
        d: &mut Diagnostics<'_, '_>,
    ) {
        d.source_relation(
            &super::property(&self.metadata, left),
            &super::property(&self.metadata, right),
            "only one active Iceberg compatibility version",
            observed,
        );
    }

    pub(super) fn keys(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.entries(|key, _, _, d| check(key, d), d);
    }

    pub(super) fn strings(
        &self,
        check: impl Fn(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.entries(
            |key, value, canonical, d| {
                if d.source_usable(value, Kind::String) {
                    let text = canonical
                        .and_then(|metadata| metadata.configuration().get(key))
                        .map(String::as_str)
                        .or_else(|| value.string());
                    if let Some(text) = text {
                        check(key, text, d);
                    }
                }
            },
            d,
        );
    }

    pub(super) fn governing_keys(
        &self,
        d: &mut Diagnostics<'_, '_>,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
    ) {
        for (key, node) in self.metadata.field("configuration").members() {
            d.with_source(&node, |d| check(&key, d));
        }
    }

    fn entries(
        &self,
        check: impl Fn(&str, &Node, Option<&Metadata>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.metadata.uncertain() {
            d.source_block(
                &self.metadata,
                "governing metadata is ambiguous or unavailable",
            );
        }
        for (metadata, canonical) in &self.inputs {
            if !d.source_usable(metadata, Kind::Object) {
                continue;
            }
            let maps: Vec<_> = metadata
                .members()
                .into_iter()
                .filter(|(key, _)| key == "configuration")
                .map(|(_, node)| node)
                .collect();
            if maps.is_empty() {
                d.source_usable(&metadata.field("configuration"), Kind::Object);
            }
            for map in maps {
                if d.source_usable(&map, Kind::Object) {
                    for (key, node) in map.members() {
                        d.with_source(&node, |d| check(&key, &node, canonical.as_ref().ok(), d));
                    }
                }
            }
        }
    }
}

pub(super) fn arrays(protocol: &Node, run: &mut RuleRun<'_>) {
    for (key, version_key, modern) in [
        ("readerFeatures", "minReaderVersion", 3),
        ("writerFeatures", "minWriterVersion", 7),
    ] {
        let version = protocol.field(version_key);
        let field = protocol.field(key);
        let members: Vec<_> = protocol
            .members()
            .into_iter()
            .filter(|(name, _)| name == key)
            .map(|(_, n)| n)
            .collect();
        if field.uncertain() {
            field.block(run, "feature-array presence is ambiguous or unavailable");
        }
        let known_version = version.usable(Kind::Integer, run)
            && version.integer().is_some_and(|v| (1..=modern).contains(&v));
        if !known_version {
            version.block(run, "feature-array version applicability is unavailable");
        }
        let required = version.integer() == Some(modern);
        if members.is_empty() {
            if known_version {
                field.require(Kind::Array, required, run);
            } else {
                field.block(run, "required feature-array presence cannot be established");
            }
            continue;
        }
        for node in members {
            if node.null() {
                if required {
                    node.violation(run, "non-null feature array under feature protocol", "null");
                } else {
                    node.inapplicable(run);
                }
                continue;
            }
            if !node.usable(Kind::Array, run) {
                continue;
            }
            if version.integer().is_some_and(|v| v > 0 && v < modern) {
                node.violation(
                    run,
                    "feature arrays absent or null under legacy protocol versions",
                    "feature array is present",
                );
            }
        }
    }
}

pub(super) fn versions(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    for protocol in facts.protocol_inputs() {
        for (key, modern) in [("minReaderVersion", 3), ("minWriterVersion", 7)] {
            let node = protocol.field(key);
            if !node.usable(Kind::Integer, run) {
                continue;
            }
            if let Some(value) = node.integer() {
                if !(1..=i64::from(i32::MAX)).contains(&value) {
                    node.violation(run, "positive 32-bit protocol version", value.to_string());
                } else if value > modern {
                    node.block(
                        run,
                        "semantics of a future protocol version are not implemented",
                    );
                }
            }
        }
    }
}

pub(super) fn features(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.protocol.uncertain() {
        facts
            .protocol
            .block(run, "governing protocol is ambiguous or unavailable");
    }
    for protocol in facts.protocol_inputs() {
        if protocol.usable(Kind::Object, run) {
            arrays(&protocol, run);
        }
    }
}

fn feature_entries(
    protocol: &Node,
    support: &Support,
    d: &mut Diagnostics<'_, '_>,
    check: impl Fn(&str, &str, protocol::FeatureInfo, &Support, &mut Diagnostics<'_, '_>),
) {
    for key in ["readerFeatures", "writerFeatures"] {
        let array = protocol.field(key);
        if array.absent() || array.null() {
            let (version_key, modern) = if key == "readerFeatures" {
                ("minReaderVersion", 3)
            } else {
                ("minWriterVersion", 7)
            };
            if protocol
                .field(version_key)
                .integer()
                .is_some_and(|v| v > 0 && v < modern)
            {
                d.source_inapplicable(&array);
            } else {
                d.source_block(&array, "required feature declarations are unavailable");
            }
            continue;
        }
        if !d.source_usable(&array, Kind::Array) {
            continue;
        }
        for node in array.elements() {
            if !d.source_usable(&node, Kind::String) {
                continue;
            }
            let Some(name) = node.string() else {
                continue;
            };
            let Some(info) = protocol::catalog(name) else {
                d.source_block(&node, format!("unrecognized protocol feature {name}"));
                continue;
            };
            d.with_source(&node, |d| check(key, name, info, support, d));
        }
    }
}

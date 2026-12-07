//! Borrowed, independently qualified inputs for metadata action contracts.

use std::collections::BTreeMap;

use crate::lint::Fact;
use crate::lint::metadata::{Kind, MetadataFacts, Node, fields, source};
use crate::lint::visit::metadata::MetadataRoot;
use crate::lint::visit::typed::{Diagnostics, Provider};

/// Requests table-action facts without requiring complete Metadata or configuration.
pub(in crate::lint) fn action_contracts() -> ActionContractsProvider {
    ActionContractsProvider
}

/// Capability for independently qualified table-action contracts.
pub(in crate::lint) struct ActionContractsProvider;

/// A scoped borrow of existing selected metadata facts, without another semantic model.
#[derive(Clone)]
pub(in crate::lint) struct ActionContracts<'a> {
    facts: &'a MetadataFacts<'a>,
}

impl Provider<MetadataRoot> for ActionContractsProvider {
    type Value<'a> = ActionContracts<'a>;
    fn get<'a>(facts: &'a MetadataFacts<'_>) -> Result<ActionContracts<'a>, String> {
        Ok(ActionContracts { facts })
    }
}

impl ActionContracts<'_> {
    /// Visits current action kinds even when their payloads cannot be decoded.
    pub(in crate::lint) fn action_names(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (name, node) in &self.facts.current {
            d.with_source(node, |d| check(name, d));
        }
    }

    /// Visits reconciliation multiplicities within actual raw cohorts or one native commit.
    pub(in crate::lint) fn reconciliation_counts(
        &self,
        check: impl Fn(usize, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let mut seen = BTreeMap::<_, BTreeMap<_, Vec<&Node>>>::new();
        for (index, (name, node)) in self.facts.current.iter().enumerate() {
            let key = match name.as_str() {
                "protocol" | "metaData" => Some(String::new()),
                "domainMetadata" => self.reconciliation_key(index, node, "domain"),
                "txn" => self.reconciliation_key(index, node, "appId"),
                _ => continue,
            };
            let Some(key) = key else {
                d.source_block(
                    node,
                    "metadata reconciliation key is not uniquely available",
                );
                continue;
            };
            let cohort = if self.facts.source_backed {
                let Some(origin) = node.origins().first() else {
                    d.source_block(node, "metadata action source cohort is unavailable");
                    continue;
                };
                (
                    origin.source.version,
                    origin.source.source.clone(),
                    origin.source.occurrence,
                )
            } else {
                // Native batch occurrences are fragments of the supplied commit, not alternatives.
                (self.facts.env.version, String::new(), 0)
            };
            seen.entry((name, key))
                .or_default()
                .entry(cohort)
                .or_default()
                .push(node);
        }
        for cohorts in seen.into_values() {
            for nodes in cohorts.into_values() {
                let origins: Vec<_> = nodes
                    .iter()
                    .flat_map(|node| node.origins().to_vec())
                    .collect();
                for node in &nodes {
                    d.with_source(node, |d| {
                        d.with_origins(&origins, |d| check(nodes.len(), d));
                    });
                }
            }
        }
    }

    /// Visits provider strings independently of unrelated malformed metadata fields.
    pub(in crate::lint) fn providers(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.facts.source_backed
            && !self.facts.metadata_inputs().iter().all(|metadata| {
                metadata
                    .field("format")
                    .field("provider")
                    .kind(Kind::String)
            })
        {
            for node in self.facts.source.metadata_inputs() {
                if !d.raw_source_require(node, Kind::Object, true) {
                    continue;
                }
                raw_field(node, "format", |format| {
                    raw_field(format, "provider", |provider| {
                        if d.raw_source_usable(provider, Kind::String)
                            && let Some(text) = provider.string()
                        {
                            d.with_source(&fields::source_anchor(provider), |d| check(text, d));
                        }
                    });
                });
            }
            return;
        }
        for metadata in self.facts.metadata_inputs() {
            let provider = metadata.field("format").field("provider");
            if d.source_usable(&provider, Kind::String)
                && let Some(text) = provider.string()
            {
                d.with_source(&provider, |d| check(text, d));
            }
        }
    }

    /// Visits independently qualified identifier strings, including rejected-action source fields.
    pub(in crate::lint) fn ids(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.facts.source_backed
            && !self
                .facts
                .metadata_inputs()
                .iter()
                .all(|metadata| metadata.field("id").kind(Kind::String))
        {
            for node in self.facts.source.metadata_inputs() {
                if !d.raw_source_require(node, Kind::Object, true) {
                    continue;
                }
                source::raw_fields(node, "id", |id| {
                    if d.raw_source_usable(id, Kind::String)
                        && let Some(text) = id.string()
                    {
                        d.with_source(&fields::source_anchor(id), |d| check(text, d));
                    }
                });
            }
            return;
        }
        for metadata in self.facts.metadata_inputs() {
            let id = metadata.field("id");
            if d.source_usable(&id, Kind::String)
                && let Some(text) = id.string()
            {
                d.with_source(&id, |d| check(text, d));
            }
        }
    }

    /// Visits each independently selected required table action.
    pub(in crate::lint) fn table_actions(
        &self,
        check: impl Fn(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for node in [&self.facts.protocol, &self.facts.metadata] {
            if node.absent() {
                d.with_source(node, |d| check(false, d));
            } else if d.source_usable(node, Kind::Object) {
                d.with_source(node, |d| check(true, d));
            }
        }
    }
    fn reconciliation_key(&self, index: usize, node: &Node, key: &str) -> Option<String> {
        node.field(key).string().map(str::to_owned).or_else(|| {
            // Source-backed current nodes retain the environment's original occurrence order.
            self.facts
                .source_backed
                .then(|| {
                    let action = self.facts.env.actions.get(index)?;
                    source::Node::action(action)
                        .field(key)
                        .string()
                        .map(str::to_owned)
                })
                .flatten()
        })
    }
}

fn raw_field(node: &source::Node, key: &str, mut check: impl FnMut(&source::Node)) {
    let field = node.field(key);
    if matches!(field.fact, Fact::Ambiguous { .. }) {
        source::raw_fields(node, key, check);
    } else {
        // Unique provider fields keep their direct-field reporting identity.
        check(&field);
    }
}

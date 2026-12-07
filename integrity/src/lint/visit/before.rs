//! Shared qualified BEFORE-history and conditional whole-commit metadata queries.

use delta_kernel::actions::Add;

use super::typed::{Diagnostics, Prepared, Provider, State};
use crate::lint::actions::CommitView;
use crate::lint::artifacts::actions::{file_key, literal_path};
use crate::lint::artifacts::replay;
use crate::lint::metadata::{self, Kind, Node};
use crate::lint::{Fact, Location};

/// Requests adjacent original history. Only the BEFORE dispatcher installs this capability's data.
/// An ordinary AFTER execution leaves history unavailable rather than reusing an earlier frame.
pub(in crate::lint) fn before_state() -> BeforeStateProvider {
    BeforeStateProvider
}

/// A shared history query capability, independent of full table-configuration construction.
pub(in crate::lint) struct BeforeStateProvider;

/// Requests independently qualified metadata without interpreting properties until queried.
pub(in crate::lint) fn effective_metadata() -> EffectiveMetadataProvider {
    EffectiveMetadataProvider
}

/// Conditional metadata queries use the existing property catalog and qualification.
pub(in crate::lint) struct EffectiveMetadataProvider;

impl Provider for BeforeStateProvider {
    type Value<'a> = (Option<&'a replay::State>, &'a CommitView<'a>);
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        Ok((prepared.before, prepared.commit))
    }
}

impl Provider for EffectiveMetadataProvider {
    type Value<'a> = &'a Node;
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        Ok(prepared.commit.metadata)
    }
}

impl State<'_, BeforeStateProvider> {
    /// Visits original Remove flags with independently qualified adjacent permission operands.
    /// Known bootstrap has no prior restriction; unavailable later history never defaults false.
    pub(in crate::lint) fn removal_permissions(
        &self,
        check: impl Fn(Option<bool>, Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let before = self.value.0;
        let active = before.map(|s| metadata::enabled(&s.metadata, "delta.appendOnly"));
        let support = before.map(|s| metadata::feature(&s.protocol, "appendOnly"));
        let mut found = false;
        for action in self.value.1.actions.iter().filter(|a| a.name == "remove") {
            found = true;
            let flag = action.node.field("dataChange");
            if self.value.1.version == 0 {
                d.source_inapplicable(&flag);
                continue;
            }
            let mut origins = flag.origins().to_vec();
            for fact in [&active, &support].into_iter().flatten() {
                origins.extend_from_slice(fact.origins());
            }
            let value = |fact: &Option<Fact<bool>>| match fact {
                Some(Fact::Usable { value, .. }) => Some(*value),
                _ => None,
            };
            d.with_source(&flag, |d| {
                d.with_origins(&origins, |d| {
                    check(flag.boolean(), value(&active), value(&support), d);
                });
            });
        }
        if !self.closed {
            d.gap_here("original Remove enumeration is incomplete or ambiguous");
        } else if !found {
            d.inapplicable_here();
        }
    }

    /// Visits independently known attributes of the latest original Add for this physical path.
    pub(in crate::lint) fn historical_attributes(
        &self,
        size: impl Fn(i64, i64, &mut Diagnostics<'_, '_>),
        partition: impl Fn(bool, Option<&str>, bool, Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for action in self
            .value
            .1
            .actions
            .iter()
            .filter(|a| matches!(a.name.as_str(), "add" | "remove"))
        {
            let path = action.node.field("path");
            let Some((name, before)) = path.string().zip(self.value.0) else {
                d.source_block(
                    &path,
                    "physical attributes need a qualified path and prior history",
                );
                continue;
            };
            let prior = match before.last_add(name) {
                Fact::Usable { value, .. } => value,
                Fact::Absent { .. } => continue,
                fact => {
                    let origins = path
                        .origins()
                        .iter()
                        .chain(fact.origins())
                        .cloned()
                        .collect::<Vec<_>>();
                    d.run.block(
                        path.subject.clone(),
                        &origins,
                        "historical physical attributes are unavailable or ambiguous",
                    );
                    continue;
                }
            };
            let old = prior.field("size");
            let new = action.node.field("size");
            if !new.absent() && !new.null() {
                if let Some((old_value, new_value)) = old.integer().zip(new.integer()) {
                    d.with_source(&new, |d| {
                        d.with_origins(
                            &new.origins()
                                .iter()
                                .chain(old.origins())
                                .cloned()
                                .collect::<Vec<_>>(),
                            |d| size(old_value, new_value, d),
                        )
                    });
                } else {
                    let origins = new
                        .origins()
                        .iter()
                        .chain(old.origins())
                        .cloned()
                        .collect::<Vec<_>>();
                    d.run.block(
                        new.subject.clone(),
                        &origins,
                        "physical size comparison needs both qualified integers",
                    );
                }
            }
            let old = prior.field("partitionValues");
            let new = action.node.field("partitionValues");
            if new.absent() || new.null() {
                continue;
            }
            if !old.kind(Kind::Object) || !new.kind(Kind::Object) {
                let origins = new
                    .origins()
                    .iter()
                    .chain(old.origins())
                    .cloned()
                    .collect::<Vec<_>>();
                d.run.block(
                    new.subject.clone(),
                    &origins,
                    "physical partition comparison needs qualified maps",
                );
                continue;
            }
            let names: std::collections::BTreeSet<_> = old
                .members()
                .into_iter()
                .chain(new.members())
                .map(|(name, _)| name)
                .collect();
            for name in names {
                let old = old.field(&name);
                let new = new.field(&name);
                let known = |node: &Node| node.absent() || node.null() || node.string().is_some();
                if !known(&old) || !known(&new) {
                    let origins = new
                        .origins()
                        .iter()
                        .chain(old.origins())
                        .cloned()
                        .collect::<Vec<_>>();
                    d.run.block(
                        new.subject.clone(),
                        &origins,
                        "physical partition comparison needs qualified values",
                    );
                    continue;
                }
                let origins = new
                    .origins()
                    .iter()
                    .chain(old.origins())
                    .cloned()
                    .collect::<Vec<_>>();
                d.with_source(&new, |d| {
                    d.with_origins(&origins, |d| {
                        partition(!old.absent(), old.string(), !new.absent(), new.string(), d);
                    })
                });
            }
        }
    }

    /// Establishes whether this exact identity has an earlier original add, retaining uncertainty.
    /// Unsupported URI and external-object equivalence cannot establish either absence or reuse.
    pub(in crate::lint) fn has_prior_add(
        &self,
        add: &Add,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        if self.value.1.version == 0 && self.value.0.is_some_and(|before| before.version.is_none())
        {
            return Some(false);
        }
        let Some(key) = file_key(diagnostics.node) else {
            diagnostics.gap("deletionVector", "historical identity is not qualified");
            return None;
        };
        if key.path != add.path()
            || !literal_path(&key.path)
            || key
                .dv
                .as_ref()
                .is_some_and(|(storage, _, _)| storage != "i")
        {
            diagnostics.gap(
                "deletionVector",
                "historical identity needs an established URI/external-object interpretation",
            );
            return None;
        }
        let Some(before) = self.value.0 else {
            diagnostics.gap("deletionVector", "adjacent BEFORE history is unavailable");
            return None;
        };
        let fact = before.prior_add(&key);
        match fact {
            Fact::Usable { .. } => Some(true),
            Fact::Absent { .. } if before.unresolved_add_paths().is_empty() => Some(false),
            _ => {
                let node = diagnostics.node.field("deletionVector");
                let mut origins = node.origins().to_vec();
                origins.extend_from_slice(fact.origins());
                if matches!(&fact, Fact::Absent { .. }) {
                    origins.extend_from_slice(before.unresolved_add_paths());
                }
                diagnostics.run.block(
                    node.subject,
                    &origins,
                    "historical identity is uncertain or needs unsupported URI interpretation",
                );
                None
            }
        }
    }
}

impl State<'_, EffectiveMetadataProvider> {
    /// Whether activation is proved true; other table values produce no dependent diagnostic.
    pub(in crate::lint) fn known_enabled(
        &self,
        key: &str,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> bool {
        matches!(
            self.enablement(key, diagnostics),
            Some(Fact::Usable { value: true, .. })
        )
    }

    /// Reads one rule-owned enablement key, blocking only this query if its value is unqualified.
    pub(in crate::lint) fn enabled(
        &self,
        key: &str,
        diagnostics: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        let fact = self.enablement(key, diagnostics)?;
        if let Fact::Usable { value, .. } = fact {
            return Some(value);
        }
        let property = metadata::property(self.value, key);
        let mut origins = property.origins().to_vec();
        origins.extend_from_slice(diagnostics.node.field("deletionVector").origins());
        diagnostics.run.block(
            property.subject,
            &origins,
            format!("effective {key} activation is unavailable or ambiguous"),
        );
        None
    }

    /// Returns original governing-property witnesses for a relationship diagnostic.
    pub(in crate::lint) fn property_origins(&self, key: &str) -> Vec<Location> {
        metadata::property(self.value, key).origins().to_vec()
    }

    fn enablement(&self, key: &str, diagnostics: &mut Diagnostics<'_, '_>) -> Option<Fact<bool>> {
        if !metadata::property_values::known(key) {
            diagnostics
                .run
                .builder
                .fail(vec![crate::lint::ExecutionError {
                    operation: "rule definition".into(),
                    source: None,
                    message: format!("unknown property key {key}"),
                }]);
            return None;
        }
        Some(metadata::enabled(self.value, key))
    }
}

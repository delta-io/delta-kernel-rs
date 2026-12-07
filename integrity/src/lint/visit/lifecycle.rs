//! Qualified original file-key relationships over the shared BEFORE capability.

use std::collections::BTreeMap;

use super::before::BeforeStateProvider;
use super::typed::{Diagnostics, State};
use crate::lint::Fact;
use crate::lint::actions::same_cohort;
use crate::lint::artifacts::actions::{FileKey, file_key, literal_path};
use crate::lint::metadata::Node;

impl State<'_, BeforeStateProvider> {
    /// Visits known live identities conflicting with each new add, using a path-keyed range.
    pub(in crate::lint) fn active_replacements(
        &self,
        check: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
        diagnostics: &mut Diagnostics<'_, '_>,
    ) {
        let mut removes: BTreeMap<FileKey, Vec<&Node>> = BTreeMap::new();
        let mut uncertain = Vec::new();
        for action in self.value.1.actions.iter().filter(|a| a.name == "remove") {
            if let Some(key) = file_key(&action.node).filter(|key| literal_path(&key.path)) {
                removes.entry(key).or_default().push(&action.node);
            } else {
                uncertain.push(&action.node);
            }
        }
        for action in self.value.1.actions.iter().filter(|a| a.name == "add") {
            let path = action.node.field("path");
            let (Some(key), Some(before)) = (file_key(&action.node), self.value.0) else {
                diagnostics.source_block(
                    &path,
                    "active replacement needs a qualified identity and adjacent history",
                );
                continue;
            };
            let identity = action.node.field("deletionVector");
            let exact_existing = before
                .files
                .get(&key)
                .is_some_and(|previous| file_key(previous).as_ref() == Some(&key));
            if !literal_path(&key.path) && !exact_existing {
                diagnostics.source_block(
                    &path,
                    "active replacement needs an established URI interpretation",
                );
                continue;
            }
            let start = FileKey {
                path: key.path.clone(),
                dv: None,
            };
            for (old, previous) in before
                .files
                .range(start..)
                .take_while(|(old, _)| old.path == key.path)
            {
                let mut origins = identity.origins().to_vec();
                origins.extend_from_slice(previous.field("path").origins());
                origins.extend_from_slice(previous.field("deletionVector").origins());
                let previous_key = file_key(previous);
                if previous_key.as_ref() == Some(old) && old == &key {
                    continue;
                }
                if previous_key.as_ref() != Some(old) || !comparable_dvs(old, &key) {
                    diagnostics.with_source(&identity, |d| {
                        d.with_origins(&origins, |d| {
                            d.gap_here(
                                "active logical identity is ambiguous or needs unsupported \
                         external-object interpretation",
                            );
                        })
                    });
                    continue;
                }
                let matching = removes
                    .get(old)
                    .and_then(|nodes| nodes.iter().find(|node| same_cohort(node, &path)));
                if let Some(matching) = matching {
                    origins.extend_from_slice(matching.field("path").origins());
                    origins.extend_from_slice(matching.field("deletionVector").origins());
                }
                let unknown = uncertain.iter().any(|node| {
                    same_cohort(node, &path)
                        && node
                            .field("path")
                            .string()
                            .is_none_or(|p| !literal_path(p) || p == key.path)
                }) || removes.iter().any(|(removed, nodes)| {
                    removed.path == key.path
                        && !comparable_dvs(removed, old)
                        && nodes.iter().any(|node| same_cohort(node, &path))
                });
                diagnostics.with_source(&identity, |d| {
                    d.with_origins(&origins, |d| {
                        if matching.is_some() || (self.value.1.closed && !unknown) {
                            check(&key.path, matching.is_some(), d);
                        } else {
                            d.gap_here(
                                "matching predecessor Remove enumeration is incomplete or \
                             ambiguous",
                            );
                        }
                    })
                });
            }
            if !exact_existing
                && (!before.files_closed || !before.unresolved_add_paths().is_empty())
            {
                let mut origins = path.origins().to_vec();
                origins.extend_from_slice(before.unresolved_add_paths());
                diagnostics.with_source(&path, |d| {
                    d.with_origins(&origins, |d| {
                        d.gap_here(
                            "active identity population is incomplete or needs unsupported \
                         URI interpretation",
                        );
                    })
                });
            }
        }
    }

    /// Visits path equality within each original action-type/source cohort.
    pub(in crate::lint) fn unique_paths(
        &self,
        check: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
        diagnostics: &mut Diagnostics<'_, '_>,
    ) {
        let mut seen: BTreeMap<_, Vec<Node>> = BTreeMap::new();
        for action in self
            .value
            .1
            .actions
            .iter()
            .filter(|a| matches!(a.name.as_str(), "add" | "remove"))
        {
            let path = action.node.field("path");
            let Some(name) = path.string() else {
                diagnostics.source_block(&path, "same-commit uniqueness needs a qualified path");
                continue;
            };
            let witnesses = seen
                .entry((action.name.as_str(), name.to_owned()))
                .or_default();
            if let Some(prior) = witnesses.iter().find(|prior| same_cohort(prior, &path)) {
                let mut origins = path.origins().to_vec();
                origins.extend_from_slice(prior.origins());
                diagnostics.with_source(&path, |d| {
                    d.with_origins(&origins, |d| check(name, true, d));
                });
            } else {
                diagnostics.with_source(&path, |d| check(name, false, d));
                witnesses.push(path);
            }
        }
    }

    /// Visits qualified original remove identities without requiring the rest of a Remove.
    pub(in crate::lint) fn remove_predecessors(
        &self,
        check: impl Fn(&str, bool, bool, &mut Diagnostics<'_, '_>),
        diagnostics: &mut Diagnostics<'_, '_>,
    ) {
        for action in self
            .value
            .1
            .actions
            .iter()
            .filter(|action| action.name == "remove")
        {
            let path = action.node.field("path");
            let (Some(key), Some(before)) = (file_key(&action.node), self.value.0) else {
                diagnostics.source_block(
                    &path,
                    "remove predecessor needs a qualified identity and adjacent history",
                );
                continue;
            };
            let fact = before.prior_add(&key);
            match fact {
                Fact::Usable { .. } => diagnostics.with_source(&path, |d| {
                    check(&key.path, true, key.dv.is_some(), d);
                }),
                Fact::Absent { .. }
                    if literal_path(&key.path)
                        && key.dv.as_ref().is_none_or(|(storage, _, _)| storage == "i")
                        && before.unresolved_add_paths().is_empty() =>
                {
                    diagnostics.with_source(&path, |d| {
                        check(&key.path, false, key.dv.is_some(), d);
                    });
                }
                _ => {
                    let mut origins = path.origins().to_vec();
                    origins.extend_from_slice(fact.origins());
                    if matches!(fact, Fact::Absent { .. }) {
                        origins.extend_from_slice(before.unresolved_add_paths());
                    }
                    diagnostics.with_source(&path, |d| {
                        d.with_origins(&origins, |d| {
                            d.gap_here(
                                "preceding logical-file ADD history is incomplete or ambiguous",
                            );
                        });
                    });
                }
            }
        }
    }

    /// Retains the original commit's shared file-cohort coverage boundary.
    pub(in crate::lint) fn close_file_cohort(&self, diagnostics: &mut Diagnostics<'_, '_>) {
        if self.closed {
            diagnostics.run.finish_subject(
                crate::lint::Subject::Commit,
                crate::lint::Disposition::Evaluated,
            );
        } else {
            diagnostics.run.block(
                crate::lint::Subject::Commit,
                &[],
                "original action enumeration is incomplete or ambiguous",
            );
        }
    }
}

fn comparable_dvs(left: &FileKey, right: &FileKey) -> bool {
    match (&left.dv, &right.dv) {
        (None, _) | (_, None) => true,
        (Some((a, x, _)), Some((b, y, _))) => {
            (a == "i" && b == "i") || (a == "p" && b == "p" && x == y)
        }
    }
}

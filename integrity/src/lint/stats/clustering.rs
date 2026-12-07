//! Source qualification and one resulting-live-file traversal for clustering requirements.

use crate::lint::Fact;
use crate::lint::artifacts::replay;
use crate::lint::metadata::{self, Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::visit::typed::Diagnostics;

/// Visits each known live file and resolved clustering path without weakening source uncertainty.
pub(in crate::lint) fn visit(
    state: &replay::State,
    run: &mut RuleRun<'_>,
    present: impl Fn(bool, &mut Diagnostics<'_, '_>),
    count: impl Fn(bool, &mut Diagnostics<'_, '_>),
    required: impl Fn(
        (Option<i64>, Option<i64>, Option<bool>, Option<i64>),
    ) -> (Option<bool>, Option<bool>),
    nulls: impl Fn(bool, &mut Diagnostics<'_, '_>),
    bounds: impl Fn(bool, &mut Diagnostics<'_, '_>),
) {
    if state.files.is_empty() && state.files_closed {
        state.protocol.inapplicable(run);
        return;
    }
    let support = metadata::feature(&state.protocol, "clustering");
    let governing = support.origins().to_vec();
    match support {
        Fact::Usable { value: false, .. } => {
            state.protocol.inapplicable(run);
            return;
        }
        Fact::Usable { value: true, .. } => {}
        _ => {
            state
                .protocol
                .block(run, "clustering writer support is unavailable");
            return;
        }
    }
    let mut paths = None;
    for file in state.files.values() {
        if !file.usable(Kind::Object, run) {
            continue;
        }
        let text = file.field("stats");
        let Some(exists) = presence(&text, Kind::String, run) else {
            paths.get_or_insert_with(|| metadata::analyses::clustering_paths(state, run));
            continue;
        };
        let witnesses: Vec<_> = text.origins().iter().chain(&governing).cloned().collect();
        Diagnostics::from_prepared(&text, &state.protocol, run)
            .with_origins(&witnesses, |d| present(exists, d));
        if !exists {
            paths.get_or_insert_with(|| metadata::analyses::clustering_paths(state, run));
            continue;
        }
        let stats = text.embedded();
        if !stats.usable(Kind::Object, run) {
            paths.get_or_insert_with(|| metadata::analyses::clustering_paths(state, run));
            continue;
        }
        let records = stats.field("numRecords");
        if let Some(exists) = presence(&records, Kind::Integer, run) {
            let witnesses: Vec<_> = records
                .origins()
                .iter()
                .chain(&governing)
                .cloned()
                .collect();
            Diagnostics::from_prepared(&records, &state.protocol, run)
                .with_origins(&witnesses, |d| count(exists, d));
        }
        let physical = match super::num_records(file) {
            Fact::Usable { value, .. } => i64::try_from(value).ok(),
            _ => None,
        };
        let dv = file.field("deletionVector");
        let deleted = if super::absent(&dv) {
            Some(0)
        } else {
            dv.field("cardinality").integer().filter(|n| *n >= 0)
        };
        if required((physical, deleted, None, None)).0 == Some(false) {
            continue;
        }
        let paths = paths.get_or_insert_with(|| metadata::analyses::clustering_paths(state, run));
        for (path, column) in paths.iter() {
            let null = at(&stats.field("nullCount"), path);
            let mut origins = column.origins().to_vec();
            origins.extend_from_slice(&governing);
            origins.extend_from_slice(records.origins());
            origins.extend_from_slice(dv.origins());
            origins.extend_from_slice(stats.field("tightBounds").origins());
            let population = (
                physical,
                deleted,
                super::checks::tight(&stats),
                null.integer().filter(|n| *n >= 0),
            );
            let (needs_null, needs_bounds) = required(population);
            if needs_null == Some(false) {
                null.inapplicable(run);
            } else if let Some(exists) = presence(&null, Kind::Integer, run) {
                let mut witnesses = null.origins().to_vec();
                witnesses.extend_from_slice(&origins);
                let mut d = Diagnostics::from_prepared(&null, &state.protocol, run);
                d.with_origins(&witnesses, |d| {
                    if exists || needs_null == Some(true) {
                        nulls(exists, d);
                    } else {
                        d.gap_here("required nullCount depends on a qualified live population");
                    }
                });
            }
            for category in ["minValues", "maxValues"] {
                let bound = at(&stats.field(category), path);
                if needs_bounds == Some(false) {
                    bound.inapplicable(run);
                    continue;
                }
                let Some(exists) = bound_presence(&bound, run) else {
                    continue;
                };
                let mut witnesses = bound.origins().to_vec();
                witnesses.extend_from_slice(null.origins());
                witnesses.extend_from_slice(&origins);
                let mut d = Diagnostics::from_prepared(&bound, &state.protocol, run);
                d.with_origins(&witnesses, |d| {
                    if exists || needs_bounds == Some(true) {
                        bounds(exists, d);
                    } else {
                        d.gap_here("required bounds depend on a qualified non-null population");
                    }
                });
            }
        }
    }
    if !state.files_closed {
        state
            .protocol
            .block(run, "resulting live-file enumeration is incomplete");
    }
}

fn presence(node: &Node, kind: Kind, run: &mut RuleRun<'_>) -> Option<bool> {
    if super::absent(node) {
        Some(false)
    } else if node.kind(kind) {
        Some(true)
    } else {
        node.block(
            run,
            "required statistic lacks its qualified source representation",
        );
        None
    }
}

fn bound_presence(node: &Node, run: &mut RuleRun<'_>) -> Option<bool> {
    if super::absent(node) {
        Some(false)
    } else if node.scalar().is_some() {
        Some(true)
    } else {
        node.block(
            run,
            "bound presence requires its qualified emission schema and value",
        );
        None
    }
}

fn at(node: &Node, path: &[String]) -> Node {
    path.iter().fold(node.clone(), |node, key| node.field(key))
}

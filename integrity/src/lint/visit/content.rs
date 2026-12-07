//! Qualified original content operands shared by named scalar policies.

use std::collections::BTreeSet;

use super::View;
use super::before::BeforeStateProvider;
use super::statistics::ResultingFiles;
use super::typed::{Diagnostics, Prepared, Provider, State};
use crate::lint::actions::CommitView;
use crate::lint::actions::{close_cohort, same_cohort};
use crate::lint::artifacts::actions::{FileKey, file_key};
use crate::lint::metadata::{self, Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Fact, Subject};
use delta_kernel::arrow::datatypes::DataType;

/// Requests current original actions and effective P&M without full-action construction.
pub(in crate::lint) struct Content;

impl Provider for Content {
    type Value<'a> = &'a CommitView<'a>;
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        Ok(prepared.commit)
    }
}

impl State<'_, Content> {
    /// Visits qualified CDC flags independently of other action fields.
    pub(in crate::lint) fn cdc_flags(
        &self,
        check: impl Fn(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for action in self.value.actions.iter().filter(|a| a.name == "cdc") {
            let flag = action.node.field("dataChange");
            if let Some(value) = flag.boolean() {
                d.with_source(&flag, |d| check(value, d));
            } else {
                d.source_block(&flag, "CDC dataChange is not an unambiguous typed boolean");
            }
        }
        self.close(d);
    }

    /// Visits each independently known CDC protocol and property requirement with its witnesses.
    pub(in crate::lint) fn cdc_requirements(
        &self,
        check: impl Fn(bool, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for action in self.value.actions.iter().filter(|a| a.name == "cdc") {
            if !action.node.kind(Kind::Object) {
                d.source_block(
                    &action.node,
                    "CDC eligibility needs an unambiguous action object",
                );
                continue;
            }
            for (fact, requirement) in [
                (
                    metadata::feature(self.value.protocol, "changeDataFeed"),
                    "CDF protocol support",
                ),
                (
                    metadata::enabled(self.value.metadata, "delta.enableChangeDataFeed"),
                    "CDF enablement",
                ),
            ] {
                let mut origins = action.node.origins().to_vec();
                origins.extend_from_slice(fact.origins());
                d.with_source(&action.node, |d| {
                    d.with_origins(&origins, |d| match fact {
                        Fact::Usable { value, .. } => check(value, requirement, d),
                        _ => d.gap_here(&format!("cannot establish {requirement}")),
                    })
                });
            }
        }
        self.close(d);
    }

    /// Reports one source cohort using an exact aggregate decision or qualified partial witnesses.
    pub(in crate::lint) fn file_flag_pairs_for(
        &self,
        cohort: usize,
        mixed: Option<bool>,
        check: impl Fn(bool, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let mut known: Vec<Node> = Vec::new();
        let cohorts = crate::lint::actions::action_cohorts(self.value.actions);
        for (action, _) in self
            .value
            .actions
            .iter()
            .zip(cohorts)
            .filter(|(a, current)| {
                *current == cohort && matches!(a.name.as_str(), "add" | "remove")
            })
        {
            let flag = action.node.field("dataChange");
            let Some(value) = flag.boolean() else {
                d.source_block(&flag, "file dataChange is not an unambiguous typed boolean");
                continue;
            };
            let other = known
                .iter()
                .find(|n| n.boolean() != Some(value) && same_cohort(n, &flag));
            let mut origins = flag.origins().to_vec();
            if let Some(other) = other {
                origins.extend_from_slice(other.origins());
            }
            d.with_source(&flag, |d| {
                d.with_origins(&origins, |d| {
                    let other = if mixed == Some(false) {
                        None
                    } else {
                        other.and_then(Node::boolean)
                    };
                    check(value, other, d);
                })
            });
            if !known
                .iter()
                .any(|n| n.boolean() == Some(value) && same_cohort(n, &flag))
            {
                known.push(flag);
            }
        }
    }

    /// Retains provable contradictions and field gaps only in prequalified incomplete cohorts.
    pub(in crate::lint) fn partial_file_flag_pairs(
        &self,
        origins: &[crate::lint::Location],
        check: impl Fn(bool, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let cohorts = crate::lint::actions::action_cohorts(self.value.actions);
        let mut blocked = BTreeSet::new();
        for (action, cohort) in self.value.actions.iter().zip(cohorts) {
            if action.node.origins().iter().any(|actual| {
                origins.iter().any(|unknown| {
                    (actual.unique && unknown.unique)
                        || (actual.source.source == unknown.source.source
                            && actual.source.occurrence == unknown.source.occurrence)
                })
            }) {
                blocked.insert(cohort);
            }
        }
        for cohort in blocked {
            self.file_flag_pairs_for(cohort, None, &check, d);
        }
    }

    /// Supplies a CDC's source-qualified data-changing file-population witness.
    pub(in crate::lint) fn cdc_file_flags(
        &self,
        check: impl Fn(Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let flags: Vec<_> = self
            .value
            .actions
            .iter()
            .filter(|a| matches!(a.name.as_str(), "add" | "remove"))
            .map(|a| a.node.field("dataChange"))
            .collect();
        let mut found = false;
        for action in self.value.actions.iter().filter(|a| a.name == "cdc") {
            found = true;
            if !action.node.kind(Kind::Object) {
                d.source_block(&action.node, "CDC action is not an unambiguous object");
                continue;
            }
            let any = if flags
                .iter()
                .any(|n| n.boolean() == Some(true) && same_cohort(n, &action.node))
            {
                Some(true)
            } else if self.value.closed && flags.iter().all(|n| n.boolean() == Some(false)) {
                Some(false)
            } else {
                None
            };
            d.with_source(&action.node, |d| check(any, d));
        }
        if !found && self.value.closed {
            d.inapplicable_here();
        } else if !self.value.closed {
            d.gap_here("original CDC enumeration is incomplete or ambiguous");
        }
    }

    /// Qualifies this commit's unique original operation independently of other summary fields.
    pub(in crate::lint) fn intent(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) -> bool {
        intent(self.value, check, d)
    }

    /// Visits a known operation parameter after the enclosing intent has been qualified.
    pub(in crate::lint) fn parameter(
        &self,
        key: &str,
        check: impl Fn(Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if let Some(info) = self.value.actions.iter().find(|a| a.name == "commitInfo") {
            let field = info.node.field("operationParameters").field(key);
            d.with_source(&field, |d| check(field.string(), d));
        }
    }

    /// Whether the complete original population has no file actions.
    pub(in crate::lint) fn empty_files(&self) -> bool {
        self.value.closed && !self.has_files()
    }

    /// Whether any file-action occurrence was observed, including unusable occurrences.
    pub(in crate::lint) fn has_files(&self) -> bool {
        self.value
            .actions
            .iter()
            .any(|a| matches!(a.name.as_str(), "add" | "remove" | "cdc"))
    }

    /// Whether every original data-file flag is known false in a closed population.
    pub(in crate::lint) fn nonchanging_files(&self) -> bool {
        self.value.closed
            && self
                .value
                .actions
                .iter()
                .filter(|a| matches!(a.name.as_str(), "add" | "remove"))
                .all(|a| a.node.field("dataChange").boolean() == Some(false))
    }

    /// Whether DELETE has only independently qualified data-changing removals.
    pub(in crate::lint) fn only_changing_removes(&self) -> bool {
        self.value.closed
            && self
                .value
                .actions
                .iter()
                .filter(|a| matches!(a.name.as_str(), "add" | "remove"))
                .all(|a| {
                    a.name == "remove"
                        && a.node.kind(Kind::Object)
                        && a.node.field("path").string().is_some()
                        && a.node.field("dataChange").boolean() == Some(true)
                })
    }

    /// Supplies independently qualified support and activation without forcing a full config.
    pub(in crate::lint) fn cdf_status(&self) -> (Option<bool>, Option<bool>) {
        (
            boolean(&metadata::feature(self.value.protocol, "changeDataFeed")),
            boolean(&metadata::enabled(
                self.value.metadata,
                "delta.enableChangeDataFeed",
            )),
        )
    }

    /// Completes the first qualified CDC presence witness, without requiring its file fields.
    pub(in crate::lint) fn cdc_present(&self, d: &mut Diagnostics<'_, '_>) -> bool {
        if let Some(cdc) = self
            .value
            .actions
            .iter()
            .find(|a| a.name == "cdc" && a.node.kind(Kind::Object))
        {
            d.source_evaluated(&cdc.node);
            true
        } else {
            false
        }
    }

    /// Retains the separate missing CDF prerequisites at their established fact witnesses.
    pub(in crate::lint) fn cdf_gaps(&self, d: &mut Diagnostics<'_, '_>) {
        for (fact, reason) in [
            (
                metadata::feature(self.value.protocol, "changeDataFeed"),
                "CDF support is unavailable",
            ),
            (
                metadata::enabled(self.value.metadata, "delta.enableChangeDataFeed"),
                "CDF activation is unavailable",
            ),
        ] {
            if boolean(&fact) != Some(true) {
                d.run.block(Subject::Commit, fact.origins(), reason);
            }
        }
    }

    /// Reports observed unusable CDCs without treating them as absence.
    pub(in crate::lint) fn unusable_cdcs(&self, d: &mut Diagnostics<'_, '_>) -> bool {
        let mut found = false;
        for cdc in self.value.actions.iter().filter(|a| a.name == "cdc") {
            found = true;
            d.source_block(
                &cdc.node,
                "observed CDC cannot establish a usable CDC action",
            );
        }
        found
    }

    /// Visits optional independently qualified Remove flags in their original order.
    pub(in crate::lint) fn remove_flags(
        &self,
        check: impl Fn(Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let related = d.origins_here();
        for action in self.value.actions.iter().filter(|a| a.name == "remove") {
            let flag = action.node.field("dataChange");
            let mut origins = flag.origins().to_vec();
            origins.extend_from_slice(&related);
            d.with_source(&flag, |d| {
                d.with_origins(&origins, |d| check(flag.boolean(), d))
            });
        }
    }

    /// Visits file flags or qualified CDC presence beside the current intent witness.
    pub(in crate::lint) fn rearrangement_actions(
        &self,
        check: impl Fn(bool, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let related = d.origins_here();
        for action in self
            .value
            .actions
            .iter()
            .filter(|a| matches!(a.name.as_str(), "add" | "remove" | "cdc"))
        {
            let cdc = action.name == "cdc";
            if cdc && !action.node.kind(Kind::Object) {
                d.source_block(
                    &action.node,
                    "OPTIMIZE CDC presence needs an unambiguous action object",
                );
                continue;
            }
            let flag = action.node.field("dataChange");
            let primary = if cdc { &action.node } else { &flag };
            let mut origins = primary.origins().to_vec();
            origins.extend_from_slice(&related);
            // OPTIMIZE's contradiction belongs to the action, while successful flags use the leaf.
            if cdc || flag.boolean() == Some(true) {
                d.with_source(&action.node, |d| {
                    d.with_origins(&origins, |d| check(cdc, flag.boolean(), d))
                });
            } else {
                d.with_source(&flag, |d| check(cdc, flag.boolean(), d));
            }
        }
    }

    /// Reuses the selected action expression recipe before visiting inherited live sizes.
    pub(in crate::lint) fn selected_ranges(&self, d: &mut Diagnostics<'_, '_>) {
        super::ranges(self.value, d.run);
    }

    /// Visits original path strings with the owning action's ADD-only nonempty precondition.
    pub(in crate::lint) fn paths(
        &self,
        check: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for action in self
            .value
            .actions
            .iter()
            .filter(|a| matches!(a.name.as_str(), "add" | "remove" | "cdc"))
        {
            let path = action.node.field("path");
            if let Some(value) = path.string() {
                d.with_source(&path, |d| check(value, action.name == "add", d));
            } else {
                d.source_block(&path, "file path is not an unambiguous typed string");
            }
        }
        self.close(d);
    }

    /// Visits only conditionally required extended Remove presence, retaining unknown flags.
    pub(in crate::lint) fn extended_removes(
        &self,
        check: impl Fn(Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for action in self.value.actions.iter().filter(|a| a.name == "remove") {
            let flag = action.node.field("extendedFileMetadata");
            let enabled = if flag.absent() || flag.null() {
                Some(false)
            } else {
                flag.boolean()
            };
            for name in ["size", "partitionValues"] {
                let field = action.node.field(name);
                let present = if field.absent() || field.null() {
                    Some(false)
                } else if field.uncertain() {
                    None
                } else {
                    Some(true)
                };
                let mut origins = field.origins().to_vec();
                origins.extend_from_slice(flag.origins());
                d.with_source(&field, |d| {
                    d.with_origins(&origins, |d| check(enabled, present, d))
                });
            }
        }
        self.close(d);
    }

    /// Validates DV source representation and visits each independent signed numeric operand.
    pub(in crate::lint) fn dv_fields(
        &self,
        integer: impl Fn(i64, bool, &mut Diagnostics<'_, '_>),
        inline_offset: impl Fn(&mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let mut found = false;
        for action in self
            .value
            .actions
            .iter()
            .filter(|a| matches!(a.name.as_str(), "add" | "remove"))
        {
            let dv = action.node.field("deletionVector");
            if dv.absent() || dv.null() {
                continue;
            }
            found = true;
            if !dv.require(Kind::Object, true, d.run) {
                continue;
            }
            dv.field("storageType").require(Kind::String, true, d.run);
            dv.field("pathOrInlineDv")
                .require(Kind::String, true, d.run);
            for name in ["sizeInBytes", "cardinality", "offset"] {
                let field = dv.field(name);
                let valid = field.require(Kind::Integer, name != "offset", d.run);
                if let Some(value) = field.integer() {
                    // The source check owns requiredness; a known independent range still runs.
                    if valid || name != "cardinality" {
                        d.with_source(&field, |d| integer(value, name != "cardinality", d));
                    }
                }
            }
            if dv.field("storageType").string() == Some("i") {
                let offset = dv.field("offset");
                if !offset.uncertain() && !offset.absent() && !offset.null() {
                    d.with_source(&offset, |d| inline_offset(d));
                }
            }
        }
        if !self.value.closed {
            d.gap_here("DV action enumeration is incomplete");
        } else if !found {
            d.inapplicable_here();
        }
    }

    /// Closes only the original source population used by a commit-local relationship.
    pub(in crate::lint) fn close(&self, d: &mut Diagnostics<'_, '_>) {
        close_cohort(self.value, d.run);
    }
}

impl State<'_, BeforeStateProvider> {
    /// Qualifies current-only intent without requiring adjacent history.
    pub(in crate::lint) fn content_intent(
        &self,
        check: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        intent(self.value.1, check, d);
    }

    /// Visits each preceding live identity against this source's qualified removal population.
    pub(in crate::lint) fn replacement_membership(
        &self,
        check: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let commit = self.value.1;
        let Some(before) = self.value.0 else {
            d.gap_here("replacement needs adjacent preceding active-file witnesses");
            return;
        };
        let intent_origins = d.origins_here();
        let mut removed = BTreeSet::new();
        let mut closed = commit.closed;
        for action in commit.actions.iter().filter(|a| a.name == "remove") {
            if let Some(key) = file_key(&action.node) {
                removed.insert(key);
            } else {
                d.source_block(&action.node, "replacement remove identity is unavailable");
                closed = false;
            }
        }
        for (key, prior) in before.files.iter() {
            if !prior.kind(Kind::Object) {
                d.source_block(prior, "preceding replacement membership is ambiguous");
            } else if removed.contains(key) || closed {
                let mut origins = prior.origins().to_vec();
                origins.extend_from_slice(&intent_origins);
                d.with_source(prior, |d| {
                    d.with_origins(&origins, |d| check(&key.path, removed.contains(key), d))
                });
            } else {
                d.source_block(prior, "replacement remove absence is not established");
            }
        }
        if !before.files_closed {
            d.gap_here("preceding active-file enumeration is incomplete");
        } else {
            d.evaluated_here();
        }
        close_cohort(commit, d.run);
    }

    /// Pairs qualified ADD flags, same-source removal context and adjacent path membership.
    pub(in crate::lint) fn update_membership(
        &self,
        check: impl Fn(bool, Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let commit = self.value.1;
        let related = d.origins_here();
        let has_remove = commit.actions.iter().any(|a| {
            a.name == "remove"
                && a.node.kind(Kind::Object)
                && a.node.field("path").string().is_some()
        });
        let observed_remove = commit.actions.iter().any(|a| a.name == "remove");
        let removed = if has_remove {
            Some(true)
        } else if observed_remove {
            None
        } else {
            Some(false)
        };
        for action in commit.actions.iter().filter(|a| a.name == "add") {
            let flag = action.node.field("dataChange");
            let Some(changing) = flag.boolean() else {
                d.source_block(&flag, "UPDATE/DELETE add flag is unavailable");
                continue;
            };
            if !changing || removed != Some(false) {
                d.with_source(&flag, |d| check(changing, removed, None, d));
                continue;
            }
            let path = action.node.field("path");
            let (Some(before), Some(name)) = (self.value.0, path.string()) else {
                d.source_block(
                    &path,
                    "UPDATE/DELETE needs adjacent preceding membership and a typed path",
                );
                continue;
            };
            let prior = before
                .files
                .range(
                    FileKey {
                        path: name.to_owned(),
                        dv: None,
                    }..,
                )
                .next()
                .filter(|(key, _)| key.path == name);
            let member = if prior.is_some_and(|(_, node)| node.kind(Kind::Object)) {
                Some(true)
            } else if commit.closed && before.files_closed && prior.is_none() {
                Some(false)
            } else {
                None
            };
            let mut origins = path.origins().to_vec();
            origins.extend_from_slice(&related);
            d.with_source(&path, |d| {
                d.with_origins(&origins, |d| check(changing, removed, member, d))
            });
        }
        d.evaluated_here();
        close_cohort(commit, d.run);
    }
}

impl State<'_, ResultingFiles> {
    /// Visits inherited live ADD sizes only; current originals retain their selected traversal.
    pub(in crate::lint) fn inherited_sizes(
        &self,
        check: impl Fn(i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for file in self.value.files.values() {
            if file
                .origins()
                .iter()
                .any(|o| Some(o.source.version) == self.value.version)
            {
                continue;
            }
            let size = file.field("size");
            let canonical = size.value().is_some_and(|value| {
                matches!(&value.view, View::Arrow {array,..} if array.data_type()==&DataType::Int64)
            });
            if let Some(value) = size.integer().filter(|_| canonical) {
                d.with_source(&size, |d| check(value, d));
            } else {
                d.source_block(&size, "inherited live file size is unavailable");
            }
        }
        if self.value.version.is_some_and(|version| version > 0) && !self.value.files_closed {
            d.gap_here("resulting live-file population is incomplete");
        }
    }
}

fn boolean(fact: &Fact<bool>) -> Option<bool> {
    match fact {
        Fact::Usable { value, .. } => Some(*value),
        _ => None,
    }
}

fn intent(
    commit: &CommitView<'_>,
    check: impl Fn(&str, &mut Diagnostics<'_, '_>),
    d: &mut Diagnostics<'_, '_>,
) -> bool {
    if let Some(operation) = operation(commit, d.run)
        && let Some(name) = operation.string()
    {
        d.with_source(&operation, |d| check(name, d));
        true
    } else {
        false
    }
}

fn operation(commit: &CommitView<'_>, run: &mut RuleRun<'_>) -> Option<Node> {
    let infos: Vec<_> = commit
        .actions
        .iter()
        .filter(|a| a.name == "commitInfo")
        .collect();
    if infos.len() > 1 {
        let origins: Vec<_> = infos
            .iter()
            .flat_map(|a| a.node.origins().to_vec())
            .collect();
        run.block(
            Subject::Commit,
            &origins,
            "multiple commitInfo occurrences prevent unique intent",
        );
        return None;
    }
    let Some(info) = infos.first() else {
        if commit.closed {
            run.finish_subject(Subject::Commit, Disposition::Inapplicable);
        } else {
            run.block(Subject::Commit, &[], "operation enumeration is incomplete");
        }
        return None;
    };
    if commit
        .actions
        .iter()
        .any(|a| !same_cohort(&info.node, &a.node))
    {
        info.node.block(
            run,
            "alternative sources do not establish one operation cohort",
        );
        return None;
    }
    let operation = info.node.field("operation");
    if operation.absent() || operation.null() {
        operation.inapplicable(run);
        return None;
    }
    if operation.string().is_none() {
        operation.block(run, "original operation is not an unambiguous typed string");
        return None;
    }
    Some(operation)
}

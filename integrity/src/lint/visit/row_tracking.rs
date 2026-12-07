//! Shared current row-default preparation and qualified adjacent original-history queries.

use super::before::BeforeStateProvider;
use super::statistics::ResultingFiles;
use super::typed::{Diagnostics, Prepared, Provider, State};
use crate::lint::actions::CommitView;
use crate::lint::actions::{close_cohort, same_cohort};
use crate::lint::artifacts::actions::{FileKey, file_key, literal_path};
use crate::lint::artifacts::replay;
use crate::lint::metadata::{self, Kind, Node};
use crate::lint::{Fact, Subject, stats};

/// Requests row-default observations independently of complete actions or configuration.
pub(in crate::lint) struct RowTracking;

/// A source-ordered census of current operands; historical state remains borrowed through BEFORE.
pub(in crate::lint) struct Analysis {
    files: Vec<FileObservation>,
    domains: Vec<Node>,
    unknown_domain: bool,
    support: Fact<bool>,
    suspension: Fact<bool>,
}

type FileObservation = (String, Node, [Node; 2], Fact<u64>, Option<FileKey>);

impl Provider for RowTracking {
    type Value<'a> = (&'a Analysis, <BeforeStateProvider as Provider>::Value<'a>);
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        Ok((
            prepared
                .row_tracking
                .get_or_init(|| Analysis::new(prepared.commit)),
            BeforeStateProvider::get(prepared)?,
        ))
    }
}

impl State<'_, RowTracking> {
    /// Checks only optional integer representation, independently of row-tracking activation.
    pub(in crate::lint) fn source_fields(&self, d: &mut Diagnostics<'_, '_>) {
        for (_, _, fields, _, _) in &self.value.0.files {
            for field in fields {
                field.require(Kind::Integer, false, d.run);
            }
        }
        self.close(d);
    }

    /// Visits scalar defaults and physical ranges in the original per-action diagnostic order.
    pub(in crate::lint) fn ranges(
        &self,
        base_check: impl Fn(i64, &mut Diagnostics<'_, '_>),
        version_check: impl Fn(i64, u64, &mut Diagnostics<'_, '_>),
        range_check: impl Fn(i64, u64, Option<i64>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (name, _, fields, count, _) in &self.value.0.files {
            for (index, field) in fields.iter().enumerate() {
                if field.absent() || field.null() {
                    d.source_inapplicable(field);
                } else if let Some(value) = field.integer() {
                    d.with_source(field, |d| {
                        if index == 0 {
                            base_check(value, d);
                        } else {
                            version_check(value, self.value.1.1.version, d);
                        }
                    });
                    d.source_evaluated(field);
                } else {
                    d.source_block(field, "row default is not a qualified integer");
                }
            }
            if name != "add" {
                continue;
            }
            let base = &fields[0];
            let Some(start) = base.integer().filter(|v| *v >= 0) else {
                continue;
            };
            let Fact::Usable { value, origins } = count else {
                d.run.block(
                    base.subject.clone(),
                    count.origins(),
                    "physical row count is unavailable for the row-ID range",
                );
                continue;
            };
            if *value == 0 {
                d.source_evaluated(base);
                continue;
            }
            let mut related = base.origins().to_vec();
            related.extend_from_slice(origins);
            d.with_source(base, |d| {
                d.with_origins(&related, |d| {
                    range_check(start, *value, interval_end(start, *value), d);
                })
            });
            d.source_evaluated(base);
        }
        self.close(d);
    }

    /// Enumerates physical interval neighbors without discarding independently known intersections.
    pub(in crate::lint) fn active_intersections(
        &self,
        check: impl Fn(i64, i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.assigning(d) {
            return;
        }
        let mut intervals = Vec::new();
        for (name, _, fields, count, _) in &self.value.0.files {
            if name == "add" {
                collect_interval(&fields[0], count, &mut intervals, d);
            }
        }
        if let Some(before) = self.value.1.0 {
            let closed = self.closed && self.value.0.files.iter().all(|f| f.4.is_some());
            for (key, prior) in before.files.iter() {
                if self.value.0.files.iter().any(|f| f.4.as_ref() == Some(key)) {
                    continue;
                }
                if closed {
                    collect_interval(
                        &prior.field("baseRowId"),
                        &stats::num_records(prior),
                        &mut intervals,
                        d,
                    );
                } else {
                    d.source_block(prior, "selected cancellation identities are incomplete");
                }
            }
            if !before.files_closed {
                d.run.block(
                    Subject::Commit,
                    &[],
                    "active row-ID enumeration has missing history",
                );
            }
        } else {
            d.run.block(
                Subject::Commit,
                &[],
                "adjacent active row-ID population is unavailable",
            );
        }
        intervals.sort_by_key(|(start, _, _)| *start);
        let mut largest: Option<(i64, Node)> = None;
        for (start, end, node) in intervals {
            if let Some((previous_end, prior)) = &largest
                && same_cohort(prior, &node)
            {
                let mut origins = node.origins().to_vec();
                origins.extend_from_slice(prior.origins());
                d.with_source(&node, |d| {
                    d.with_origins(&origins, |d| {
                        check(start, end, *previous_end, d);
                    })
                });
            }
            if largest.as_ref().is_none_or(|(previous, _)| *previous < end) {
                largest = Some((end, node));
            }
        }
        self.close(d);
    }

    /// Supplies the unique live mark and independent prior/current physical allocation operands.
    pub(in crate::lint) fn high_water(
        &self,
        monotone: impl Fn(i64, i64, &mut Diagnostics<'_, '_>),
        covers: impl Fn(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.assigning(d) {
            return;
        }
        let (analysis, (before, _)) = self.value;
        let selected = if analysis.domains.len() == 1 && !analysis.unknown_domain && self.closed {
            analysis.domains.first()
        } else if analysis.domains.is_empty() && !analysis.unknown_domain && self.closed {
            before.and_then(|s| s.domains.get("delta.rowTracking"))
        } else {
            None
        };
        let Some(domain) = selected else {
            d.run.block(
                Subject::Commit,
                &[],
                "row-ID high-water domain cannot be uniquely established",
            );
            return;
        };
        let mark = domain
            .field("configuration")
            .embedded()
            .field("rowIdHighWaterMark");
        let Some(value) = mark
            .integer()
            .filter(|_| domain.field("removed").boolean() == Some(false))
        else {
            d.source_block(&mark, "a live qualified row-ID high-water mark is required");
            return;
        };
        if let Some(previous) = before.and_then(|s| s.domains.get("delta.rowTracking")) {
            let old = previous
                .field("configuration")
                .embedded()
                .field("rowIdHighWaterMark");
            if let Some(old_value) = old.integer() {
                let mut origins = mark.origins().to_vec();
                origins.extend_from_slice(old.origins());
                d.with_source(&mark, |d| {
                    d.with_origins(&origins, |d| monotone(old_value, value, d))
                });
            } else {
                d.source_block(&old, "preceding high-water mark is unavailable");
            }
        } else if before.is_none_or(|s| !s.domains_closed) {
            d.source_block(&mark, "preceding high-water enumeration is incomplete");
        }
        let mut intervals = Vec::new();
        for (name, _, fields, count, _) in &analysis.files {
            if name == "add" {
                collect_interval(&fields[0], count, &mut intervals, d);
            }
        }
        for (_, end, base) in intervals {
            let mut origins = mark.origins().to_vec();
            origins.extend_from_slice(base.origins());
            d.with_source(&mark, |d| {
                d.with_origins(&origins, |d| covers(value, end, d))
            });
        }
        d.source_evaluated(&mark);
        self.close(d);
    }

    /// Matches the latest original path before querying defaults, including inactive originals.
    pub(in crate::lint) fn preserved_defaults(
        &self,
        check: impl Fn(i64, Option<i64>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.assigning(d) {
            return;
        }
        for (_, node, fields, _, _) in &self.value.0.files {
            let path = node.field("path");
            if path.string().is_none() || self.value.1.0.is_none() {
                d.source_block(
                    &path,
                    "preservation needs adjacent history and a qualified path",
                );
                continue;
            }
            match previous(&path, self.value.1.0) {
                Fact::Usable { value: prior, .. } => {
                    for (name, new) in ["baseRowId", "defaultRowCommitVersion"].iter().zip(fields) {
                        let old = prior.field(name);
                        if let Some(value) = old.integer() {
                            if new.integer().is_some() || new.absent() || new.null() {
                                let mut origins = new.origins().to_vec();
                                origins.extend_from_slice(old.origins());
                                d.with_source(new, |d| {
                                    d.with_origins(&origins, |d| {
                                        check(value, new.integer(), d);
                                    })
                                });
                                d.source_evaluated(new);
                            } else {
                                d.source_block(new, "current row default is unavailable");
                            }
                        } else if old.absent() || old.null() {
                            d.source_inapplicable(&old);
                        } else {
                            d.source_block(&old, "previous row default is unavailable");
                        }
                    }
                }
                Fact::Absent { .. } => d.source_inapplicable(&path),
                fact => {
                    let mut origins = path.origins().to_vec();
                    origins.extend_from_slice(fact.origins());
                    d.run.block(
                        path.subject.clone(),
                        &origins,
                        "latest original add has an ambiguity or history barrier",
                    );
                }
            }
        }
        self.close(d);
    }

    /// Visits fresh default versions only after resolving qualified original lineage.
    pub(in crate::lint) fn fresh_versions(
        &self,
        check: impl Fn(i64, u64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.assigning(d) {
            return;
        }
        for (name, node, fields, _, _) in &self.value.0.files {
            if name != "add" {
                continue;
            }
            let field = &fields[1];
            let path = node.field("path");
            if path.string().is_none() {
                d.source_block(field, "freshness needs a qualified original path");
                continue;
            }
            if self.value.1.0.is_none() {
                d.source_block(field, "freshness needs adjacent last-add history");
                continue;
            }
            let fresh = match previous(&path, self.value.1.0) {
                Fact::Absent { .. } => true,
                Fact::Usable { value: prior, .. } => {
                    let old = prior.field("defaultRowCommitVersion");
                    if old.integer().is_some() {
                        false
                    } else if old.absent() || old.null() {
                        true
                    } else {
                        d.source_block(&old, "prior default version is unavailable");
                        continue;
                    }
                }
                fact => {
                    d.run.block(
                        field.subject.clone(),
                        fact.origins(),
                        "freshness cannot cross a last-add history barrier",
                    );
                    continue;
                }
            };
            if !fresh {
                d.source_inapplicable(field);
            } else if let Some(value) = field.integer() {
                d.with_source(field, |d| check(value, self.value.1.1.version, d));
                d.source_evaluated(field);
            } else {
                d.source_block(field, "fresh default row commit version is unavailable");
            }
        }
        self.close(d);
    }

    /// Visits fresh nonempty bases with a qualified prior mark, leaving low reservations unknown.
    pub(in crate::lint) fn fresh_reservations(
        &self,
        check: impl Fn(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.assigning(d) {
            return;
        }
        for (name, node, fields, count, _) in &self.value.0.files {
            if name != "add" {
                continue;
            }
            let base = &fields[0];
            let path = node.field("path");
            let Some(before) = self.value.1.0.filter(|_| path.string().is_some()) else {
                d.source_block(
                    base,
                    "reservation checking needs qualified path and adjacent history",
                );
                continue;
            };
            match previous(&path, Some(before)) {
                Fact::Usable { value: prior, .. } => {
                    let old = prior.field("baseRowId");
                    if old.integer().is_some() {
                        d.source_inapplicable(base);
                        continue;
                    }
                    if !old.absent() && !old.null() {
                        d.source_block(&old, "previous row-ID assignment is unavailable");
                        continue;
                    }
                }
                Fact::Absent { .. } => {}
                fact => {
                    d.run.block(
                        base.subject.clone(),
                        fact.origins(),
                        "fresh allocation crosses a last-add history barrier",
                    );
                    continue;
                }
            }
            if matches!(count, Fact::Usable { value: 0, .. }) {
                d.source_inapplicable(base);
                continue;
            }
            let Some(value) = base.integer() else {
                d.source_block(base, "fresh base is unavailable");
                continue;
            };
            let domain = before.domains.get("delta.rowTracking");
            let old = domain.map(|node| {
                node.field("configuration")
                    .embedded()
                    .field("rowIdHighWaterMark")
            });
            let mark = old
                .as_ref()
                .and_then(Node::integer)
                .filter(|_| domain.is_some_and(|n| n.field("removed").boolean() == Some(false)))
                .or_else(|| before.version.is_none().then_some(-1));
            if let Some(mark) = mark {
                let mut origins = base.origins().to_vec();
                if let Some(old) = old {
                    origins.extend_from_slice(old.origins());
                }
                d.with_source(base, |d| {
                    d.with_origins(&origins, |d| check(value, mark, d))
                });
            } else {
                d.source_block(
                    base,
                    "preceding high-water mark is unavailable for fresh allocation",
                );
            }
        }
        self.close(d);
    }

    /// Visits present assignments without a proved retained original default during suspension.
    pub(in crate::lint) fn unpreserved_assignments(
        &self,
        advice: impl Fn(&mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if !self.supported(d) {
            return;
        }
        let commit = self.value.1.1;
        match &self.value.0.suspension {
            Fact::Usable { value: false, .. } => {
                d.source_inapplicable(commit.metadata);
                return;
            }
            Fact::Usable { value: true, .. } => {}
            fact => {
                d.run.block(
                    Subject::Commit,
                    fact.origins(),
                    "suspension state is unavailable",
                );
                return;
            }
        }
        for (name, node, fields, _, _) in &self.value.0.files {
            if name != "add" {
                continue;
            }
            let prior = previous(&node.field("path"), self.value.1.0);
            for (name, field) in ["baseRowId", "defaultRowCommitVersion"].iter().zip(fields) {
                if field.absent() || field.null() {
                    d.source_inapplicable(field);
                    continue;
                }
                if let Fact::Usable { value: old, .. } = &prior
                    && field.integer().is_some()
                    && field.integer() == old.field(name).integer()
                {
                    d.source_evaluated(field);
                    continue;
                }
                d.with_source(field, |d| advice(d));
                d.source_evaluated(field);
            }
        }
        self.close(d);
    }

    /// Requires each Add default only when support and nonsuspension are established.
    fn require_defaults(&self, live: &replay::State, d: &mut Diagnostics<'_, '_>) {
        if !self.assigning(d) {
            return;
        }
        for (name, _, fields, _, _) in &self.value.0.files {
            if name == "add" {
                for field in fields {
                    field.require(Kind::Integer, true, d.run);
                }
            }
        }
        let commit = self.value.1.1;
        match metadata::enabled(commit.metadata, "delta.enableRowTracking") {
            Fact::Usable { value: false, .. } => {}
            Fact::Usable {
                value: true,
                origins,
            } => {
                let selected: std::collections::BTreeSet<_> = self
                    .value
                    .0
                    .files
                    .iter()
                    .filter(|(name, _, _, _, _)| name == "add")
                    .map(|(_, node, _, _, _)| &node.subject)
                    .collect();
                for node in live.files.values() {
                    if selected.contains(&node.subject) || !node.usable(Kind::Object, d.run) {
                        continue;
                    }
                    for name in ["baseRowId", "defaultRowCommitVersion"] {
                        let field = node.field(name);
                        d.with_source(&field, |d| {
                            let related = field
                                .origins()
                                .iter()
                                .chain(&origins)
                                .cloned()
                                .collect::<Vec<_>>();
                            d.with_origins(&related, |d| {
                                d.node.require(Kind::Integer, true, d.run);
                            });
                        });
                    }
                }
                if !live.files_closed {
                    d.gap_here("inherited row defaults need a qualified live-file population");
                }
            }
            fact => d.run.block(
                Subject::Commit,
                fact.origins(),
                "inherited row-default requirements need qualified effective enablement",
            ),
        }
        self.close(d);
    }

    fn assigning(&self, d: &mut Diagnostics<'_, '_>) -> bool {
        if !self.supported(d) {
            return false;
        }
        match &self.value.0.suspension {
            Fact::Usable { value: false, .. } => true,
            Fact::Usable { value: true, .. } => {
                d.source_inapplicable(self.value.1.1.metadata);
                false
            }
            fact => {
                d.run.block(
                    Subject::Commit,
                    fact.origins(),
                    "row-tracking suspension is unavailable",
                );
                false
            }
        }
    }

    fn supported(&self, d: &mut Diagnostics<'_, '_>) -> bool {
        match &self.value.0.support {
            Fact::Usable { value: false, .. } => {
                d.source_inapplicable(self.value.1.1.protocol);
                false
            }
            Fact::Usable { value: true, .. } => true,
            fact => {
                d.run.block(
                    Subject::Commit,
                    fact.origins(),
                    "row-tracking support is unavailable",
                );
                false
            }
        }
    }

    fn close(&self, d: &mut Diagnostics<'_, '_>) {
        close_cohort(self.value.1.1, d.run);
    }
}

impl State<'_, (RowTracking, ResultingFiles)> {
    /// Checks current assignments and required inherited defaults against the same live index.
    pub(in crate::lint) fn required_defaults(&self, d: &mut Diagnostics<'_, '_>) {
        self.first().require_defaults(self.value.1, d);
    }
}

impl Analysis {
    fn new(commit: &CommitView<'_>) -> Self {
        let mut files = Vec::new();
        let mut domains = Vec::new();
        let mut unknown_domain = false;
        for action in commit.actions {
            match action.name.as_str() {
                "add" | "remove" => files.push((
                    action.name.clone(),
                    action.node.clone(),
                    [
                        action.node.field("baseRowId"),
                        action.node.field("defaultRowCommitVersion"),
                    ],
                    stats::num_records(&action.node),
                    file_key(&action.node),
                )),
                "domainMetadata" => match action.node.field("domain").string() {
                    Some("delta.rowTracking") => domains.push(action.node.clone()),
                    None => unknown_domain = true,
                    _ => {}
                },
                _ => {}
            }
        }
        Self {
            files,
            domains,
            unknown_domain,
            support: metadata::feature(commit.protocol, "rowTracking"),
            suspension: metadata::enabled(commit.metadata, "delta.rowTrackingSuspended"),
        }
    }
}

fn previous<'a>(path: &Node, before: Option<&'a replay::State>) -> Fact<&'a Node> {
    let Some((value, before)) = path.string().zip(before) else {
        return Fact::Unavailable {
            reason: "qualified path and adjacent history are required".into(),
            origins: path.origins().to_vec(),
        };
    };
    let fact = before.last_add(value);
    if matches!(fact, Fact::Usable { .. }) {
        return fact;
    }
    if matches!(fact, Fact::Absent { .. })
        && (!literal_path(value) || !before.unresolved_add_paths().is_empty())
    {
        let mut origins = path.origins().to_vec();
        origins.extend_from_slice(before.unresolved_add_paths());
        return Fact::Unavailable {
            reason: "original path absence requires qualified URI history".into(),
            origins,
        };
    }
    fact
}

fn collect_interval(
    base: &Node,
    count: &Fact<u64>,
    ranges: &mut Vec<(i64, i64, Node)>,
    d: &mut Diagnostics<'_, '_>,
) {
    if let (Some(start), Fact::Usable { value, origins }) =
        (base.integer().filter(|v| *v >= 0), count)
    {
        if *value == 0 {
            d.source_evaluated(base);
            return;
        }
        if let Some(end) = interval_end(start, *value) {
            let mut base = base.clone();
            if let Fact::Usable {
                origins: related, ..
            } = &mut base.fact
            {
                related.extend_from_slice(origins);
            }
            ranges.push((start, end, base.clone()));
            d.source_evaluated(&base);
            return;
        }
    }
    d.source_block(
        base,
        "a checked physical row-ID interval cannot be established",
    );
}

fn interval_end(start: i64, records: u64) -> Option<i64> {
    let last = u64::try_from(start)
        .ok()?
        .checked_add(records.checked_sub(1)?)?;
    i64::try_from(last).ok()
}

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::lint::metadata::{Kind, Node};
use crate::lint::{Fact, Location};

use super::actions::{
    Action, Commit, FileKey, absent, complete_object, file_key, literal_path, unavailable,
};

#[derive(Clone)]
/// Independent state retains current keyed observations without checkpoint-derived expectations.
pub(in crate::lint) struct State {
    pub metadata_history: Option<Arc<crate::lint::metadata::advanced::History>>,
    pub version: Option<u64>,
    pub protocol: Node,
    pub metadata: Node,
    pub commit_info: Node,
    pub files: Arc<BTreeMap<FileKey, Node>>,
    pub removes: Arc<BTreeMap<FileKey, Node>>,
    pub domains: Arc<BTreeMap<String, Node>>,
    pub txns: Arc<BTreeMap<String, Node>>,
    pub files_closed: bool,
    emissions_closed: bool,
    pub removes_closed: bool,
    /// Complete latest-record history, including retained tombstones, for prior-record absence.
    pub domains_closed: bool,
    /// Complete current live-domain population; a snapshot never closes prior-record history.
    pub live_domains_closed: bool,
    pub txns_closed: bool,
    /// Frozen current occurrences include adds canceled or duplicated in this commit.
    pub prepared_actions: Vec<Action>,
    statistic_emissions: Arc<BTreeMap<String, Arc<Vec<Emission>>>>,
    unresolved_add_paths: Arc<Vec<Location>>,
}

#[derive(Clone)]
struct Emission {
    version: u64,
    removed: Option<u64>,
    file: Node,
    source: Option<Arc<crate::lint::stats::Source>>,
    file_metadata: Node,
    metadata: Node,
}

pub(in crate::lint) struct Summary {
    pub num_files: Fact<u64>,
    pub total_size: Fact<u64>,
    pub num_deletion_vectors: Fact<u64>,
    pub num_deleted_records: Fact<u64>,
    pub file_sizes: Fact<BTreeMap<u64, u64>>,
    pub dv_histogram: Fact<[u64; 10]>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            metadata_history: None,
            version: None,
            protocol: unavailable(&[], "no original protocol"),
            metadata: unavailable(&[], "no original metadata"),
            commit_info: unavailable(&[], "no original commitInfo"),
            files: Arc::default(),
            removes: Arc::default(),
            domains: Arc::default(),
            txns: Arc::default(),
            files_closed: true,
            emissions_closed: true,
            removes_closed: true,
            domains_closed: true,
            live_domains_closed: true,
            txns_closed: true,
            prepared_actions: Vec::new(),
            statistic_emissions: Arc::default(),
            unresolved_add_paths: Arc::default(),
        }
    }
}

impl State {
    /// Finds an original logical identity without crossing an uncertain last-add event.
    pub fn prior_add(&self, key: &FileKey) -> Fact<&Node> {
        if let Some(events) = self.statistic_emissions.get(&key.path) {
            for event in events.iter().rev() {
                let Some(observed) = file_key(&event.file) else {
                    return match &event.file.fact {
                        Fact::Ambiguous { origins } => Fact::Ambiguous {
                            origins: origins.clone(),
                        },
                        _ => Fact::Unavailable {
                            reason: "an uncertain add blocks earlier identity witnesses".into(),
                            origins: event.file.origins().to_vec(),
                        },
                    };
                };
                if observed == *key {
                    return Fact::Usable {
                        value: &event.file,
                        origins: event.file.origins().to_vec(),
                    };
                }
            }
        }
        if self.emissions_closed {
            Fact::Absent {
                origins: Vec::new(),
            }
        } else {
            Fact::Unavailable {
                reason: "prior logical identity history is incomplete".into(),
                origins: Vec::new(),
            }
        }
    }

    /// Historical spellings that prevent a literal miss from proving identity absence.
    pub fn unresolved_add_paths(&self) -> &[Location] {
        &self.unresolved_add_paths
    }

    /// Borrows the latest original add, including ambiguity barriers and inactive files.
    pub fn last_add(&self, path: &str) -> Fact<&Node> {
        let Some(event) = self
            .statistic_emissions
            .get(path)
            .and_then(|events| events.last())
        else {
            return if self.emissions_closed {
                Fact::Absent {
                    origins: Vec::new(),
                }
            } else {
                Fact::Unavailable {
                    reason: "last-add history is incomplete".into(),
                    origins: Vec::new(),
                }
            };
        };
        let origins = event.file.origins().to_vec();
        match &event.file.fact {
            Fact::Usable { .. } if event.file.kind(Kind::Object) => Fact::Usable {
                value: &event.file,
                origins,
            },
            Fact::Ambiguous { .. } => Fact::Ambiguous { origins },
            Fact::Malformed { .. } => Fact::Malformed { origins },
            _ => Fact::Unavailable {
                reason: "latest add is not qualified".into(),
                origins,
            },
        }
    }

    /// Proves that forks retain the exact same original-emission observations and barriers.
    #[cfg(test)]
    pub fn shares_original_history(&self, other: &Self) -> bool {
        self.emissions_closed == other.emissions_closed
            && Arc::ptr_eq(&self.statistic_emissions, &other.statistic_emissions)
            && Arc::ptr_eq(&self.unresolved_add_paths, &other.unresolved_add_paths)
    }

    /// Activates requested history once; existing state cannot establish its unobserved past.
    pub fn request_metadata_history(&mut self) {
        if self.metadata_history.is_none() {
            let mut history = crate::lint::metadata::advanced::History::default();
            if let Some(version) = self.version {
                history.barrier(version);
            }
            self.metadata_history = Some(Arc::new(history));
        }
    }

    pub fn advance(&mut self, commit: &Commit) {
        self.advance_scoped(commit, None, None);
    }

    /// Supplies an original source clock without changing source-cohort qualification.
    pub fn advance_original(
        &mut self,
        commit: &Commit,
        source: Option<&crate::lint::facts::CommitSource<'_>>,
    ) {
        self.advance_scoped(commit, None, source);
    }

    /// Consumes one actual source cohort without upgrading any action or source qualification.
    pub fn advance_cohort(
        &mut self,
        commit: &Commit,
        source: &crate::lint::facts::CommitSource<'_>,
        occurrence: usize,
    ) -> Result<(), String> {
        if commit.version != source.raw.version
            || source.origins.is_empty()
            || source.origins.iter().any(|origin| {
                origin.source.source != source.raw.source
                    || origin.source.version != source.raw.version
                    || origin.source.occurrence != occurrence
            })
            || commit.actions.iter().any(|action| {
                action.node.origins().is_empty()
                    || action.node.origins().iter().any(|origin| {
                        origin.source.source != source.raw.source
                            || origin.source.version != source.raw.version
                            || origin.source.occurrence != occurrence
                    })
            })
        {
            return Err("history cohort reference does not match its actual source".into());
        }
        self.advance_scoped(commit, Some((source, occurrence)), Some(source));
        Ok(())
    }

    /// Starts a candidate from one checkpoint, keeping missing original history unknown.
    pub fn from_checkpoint(checkpoint: &super::Checkpoint, independent: Option<&Self>) -> Self {
        let mut state = Self {
            version: Some(checkpoint.version),
            files_closed: checkpoint.complete,
            removes_closed: false,
            domains_closed: false,
            live_domains_closed: checkpoint.roots_complete,
            txns_closed: false,
            emissions_closed: false,
            prepared_actions: checkpoint
                .actions
                .iter()
                .enumerate()
                .filter(|(index, action)| {
                    *index < checkpoint.root_action_count
                        || matches!(action.name.as_str(), "add" | "remove")
                })
                .map(|(_, action)| action.clone())
                .collect(),
            protocol: materialized_singleton(
                checkpoint.root_actions(),
                "protocol",
                checkpoint.roots_complete,
                std::slice::from_ref(&checkpoint.origin),
            ),
            metadata: materialized_singleton(
                checkpoint.root_actions(),
                "metaData",
                checkpoint.roots_complete,
                std::slice::from_ref(&checkpoint.origin),
            ),
            ..Self::default()
        };
        state.reconcile(checkpoint.version, checkpoint.root_actions(), None, None);
        state.qualify_materialized_files(false);
        if !checkpoint.complete {
            state.unknown_file_contents("checkpoint file/sidecar closure is incomplete");
        }
        if !checkpoint.roots_complete {
            for node in Arc::make_mut(&mut state.domains)
                .values_mut()
                .chain(Arc::make_mut(&mut state.txns).values_mut())
            {
                *node = unavailable(node.origins(), "checkpoint root closure is incomplete");
            }
        }
        state.live_domains_closed &= state
            .domains
            .values()
            .all(|node| node.field("removed").boolean() == Some(false));
        state.associate_original_history(checkpoint.version, independent);
        state
    }

    /// Starts a CRC candidate without interpreting absent optional collections as empty.
    pub fn from_crc(crc: &super::crc::Crc, independent: Option<&Self>) -> Self {
        let mut state = Self::default();
        let version = crc.origin.source.version;
        state.version = Some(version);
        state.protocol = crc.actions.field("protocol");
        state.metadata = crc.actions.field("metadata");
        let files_known = matches!(crc.collections.get("allFiles"), Some(Fact::Usable { .. }))
            && crc.actions.field("allFiles").kind(Kind::Array);
        state.files_closed = files_known;
        state.removes_closed = false;
        state.domains_closed = false;
        state.live_domains_closed = matches!(
            crc.collections.get("domainMetadata"),
            Some(Fact::Usable { .. })
        ) && crc.actions.field("domainMetadata").kind(Kind::Array);
        state.txns_closed = false;
        state.emissions_closed = false;
        for (field, name) in [
            ("allFiles", "add"),
            ("setTransactions", "txn"),
            ("domainMetadata", "domainMetadata"),
        ] {
            state
                .prepared_actions
                .extend(
                    crc.actions
                        .field(field)
                        .elements()
                        .into_iter()
                        .map(|node| Action {
                            name: name.into(),
                            node,
                        }),
                );
        }
        let actions = state.prepared_actions.clone();
        state.reconcile(version, &actions, None, None);
        state.qualify_materialized_files(false);
        if !files_known {
            state.unknown_file_contents("CRC allFiles is absent, ambiguous or incomplete");
        }
        state.live_domains_closed &= state
            .domains
            .values()
            .all(|node| node.field("removed").boolean() == Some(false));
        state.associate_original_history(version, independent);
        state
    }

    /// Applies an observed range at its actual bounds, preserving producer pair order.
    pub fn apply_compaction(
        &mut self,
        compacted: &super::compaction::Compaction,
        independent: Option<&Self>,
    ) {
        if let Some(history) = &mut self.metadata_history {
            Arc::make_mut(history).barrier(*compacted.range.start());
        }
        if compacted.range.start() > compacted.range.end() {
            self.files = Arc::default();
            self.removes = Arc::default();
            self.domains = Arc::default();
            self.txns = Arc::default();
            self.statistic_emissions = Arc::default();
            self.unresolved_add_paths = Arc::default();
            self.files_closed = false;
            self.removes_closed = false;
            self.domains_closed = false;
            self.live_domains_closed = false;
            self.txns_closed = false;
            self.emissions_closed = false;
            self.version = None;
            self.protocol = unavailable(std::slice::from_ref(&compacted.origin), "reversed range");
            self.metadata = self.protocol.clone();
            self.commit_info = self.protocol.clone();
            self.prepared_actions.clear();
            return;
        }
        let adjacent = compacted.range.start().checked_sub(1) == self.version;
        if !adjacent || !compacted.complete {
            self.files = Arc::default();
            self.removes = Arc::default();
            self.domains = Arc::default();
            self.txns = Arc::default();
            self.statistic_emissions = Arc::default();
            self.unresolved_add_paths = Arc::default();
            self.files_closed = false;
            self.removes_closed = false;
            self.domains_closed = false;
            self.live_domains_closed = false;
            self.txns_closed = false;
            self.protocol = unavailable(
                std::slice::from_ref(&compacted.origin),
                "compaction predecessor or action population is unavailable",
            );
            self.metadata = self.protocol.clone();
        }
        self.version = Some(*compacted.range.end());
        self.commit_info = unavailable(
            std::slice::from_ref(&compacted.origin),
            "a compacted range is not an original commitInfo event",
        );
        let mut grouped = BTreeMap::<FileKey, Vec<usize>>::new();
        for (index, action) in compacted.actions.iter().enumerate() {
            if matches!(action.name.as_str(), "add" | "remove")
                && let Some(key) = file_key(&action.node)
            {
                grouped.entry(key).or_default().push(index);
            }
        }
        let mut skipped = std::collections::BTreeSet::new();
        for indices in grouped.values() {
            if indices.len() == 2
                && compacted.actions[indices[0]].name != compacted.actions[indices[1]].name
            {
                skipped.insert(indices[0]);
            }
        }
        self.prepared_actions = compacted
            .actions
            .iter()
            .enumerate()
            .filter(|(index, _)| !skipped.contains(index))
            .map(|(_, action)| action.clone())
            .collect();
        if compacted
            .actions
            .iter()
            .any(|action| action.name == "protocol")
        {
            self.protocol = materialized_singleton(
                &compacted.actions,
                "protocol",
                compacted.complete,
                std::slice::from_ref(&compacted.origin),
            );
        }
        if compacted
            .actions
            .iter()
            .any(|action| action.name == "metaData")
        {
            self.metadata = materialized_singleton(
                &compacted.actions,
                "metaData",
                compacted.complete,
                std::slice::from_ref(&compacted.origin),
            );
        }
        self.reconcile(*compacted.range.end(), &compacted.actions, None, None);
        // Diagnose the original collection, not the order-reduced range transition.
        let reduced = std::mem::replace(&mut self.prepared_actions, compacted.actions.clone());
        self.qualify_materialized_files(true);
        self.prepared_actions = reduced;
        if !compacted.complete {
            self.unknown_file_contents("compaction action population is incomplete");
            for node in Arc::make_mut(&mut self.domains)
                .values_mut()
                .chain(Arc::make_mut(&mut self.txns).values_mut())
            {
                *node = unavailable(node.origins(), "compaction action population is incomplete");
            }
        }
        if !self.associate_original_history(*compacted.range.end(), independent) {
            self.range_history_barriers(compacted);
        }
    }

    fn advance_scoped(
        &mut self,
        commit: &Commit,
        cohort: Option<(&crate::lint::facts::CommitSource<'_>, usize)>,
        source: Option<&crate::lint::facts::CommitSource<'_>>,
    ) {
        if let Some(history) = &mut self.metadata_history {
            Arc::make_mut(history).enter(
                commit,
                self.version,
                &self.protocol,
                &self.metadata,
                (&self.domains, self.live_domains_closed),
                source,
            );
        }
        let closed = commit.closed && cohort.is_none_or(|(source, _)| source.enumeration_closed);
        let adjacent = match self.version {
            Some(prior) => prior.checked_add(1) == Some(commit.version),
            None => commit.version == 0,
        };
        if !adjacent || !closed {
            self.files = Arc::default();
            self.removes = Arc::default();
            self.domains = Arc::default();
            self.txns = Arc::default();
            self.files_closed = false;
            self.emissions_closed = false;
            self.removes_closed = false;
            self.domains_closed = false;
            self.live_domains_closed = false;
            self.txns_closed = false;
            self.protocol = unavailable(&[], "original history has a gap or ambiguous commit");
            self.metadata = unavailable(&[], "original history has a gap or ambiguous commit");
            self.statistic_emissions = Arc::default();
            self.unresolved_add_paths = Arc::default();
        }
        self.version = Some(commit.version);
        if !closed {
            self.prepared_actions = commit.actions.clone();
            self.commit_info = unavailable(&[], "original commit action enumeration is incomplete");
            return;
        }
        self.commit_info = singleton(&commit.actions, "commitInfo")
            .unwrap_or_else(|| unavailable(&[], "commitInfo is absent from original commit"));
        if let Some(node) = singleton(&commit.actions, "protocol") {
            self.protocol = node;
        }
        if let Some(node) = singleton(&commit.actions, "metaData") {
            self.metadata = node;
        }
        self.prepare_statistics(commit);
        self.reconcile(
            commit.version,
            &commit.actions,
            Some(&commit.statistics),
            cohort,
        );
    }

    fn qualify_materialized_files(&mut self, range: bool) {
        let mut files = BTreeMap::<FileKey, Vec<&Action>>::new();
        for action in &self.prepared_actions {
            if matches!(action.name.as_str(), "add" | "remove")
                && let Some(key) = file_key(&action.node)
            {
                files.entry(key).or_default().push(action);
            }
        }
        let unknown = self
            .prepared_actions
            .iter()
            .filter(|action| matches!(action.name.as_str(), "add" | "remove"))
            .any(|action| {
                !complete_object(&action.node)
                    || !super::compaction::file_identity_known(&action.node)
            });
        for (key, actions) in files {
            let legal_pair = range && actions.len() == 2 && actions[0].name != actions[1].name;
            if actions.len() > 1 && !legal_pair {
                let node = Node {
                    subject: crate::lint::Subject::Commit,
                    fact: Fact::Ambiguous {
                        origins: actions
                            .iter()
                            .flat_map(|action| action.node.origins().to_vec())
                            .collect(),
                    },
                };
                Arc::make_mut(&mut self.files).insert(key.clone(), node.clone());
                Arc::make_mut(&mut self.removes).insert(key, node);
                self.files_closed = false;
                self.removes_closed = false;
            }
        }
        if unknown {
            self.unknown_file_contents("materialized file identity is not qualified");
        }
    }

    fn unknown_file_contents(&mut self, reason: &str) {
        for node in Arc::make_mut(&mut self.files)
            .values_mut()
            .chain(Arc::make_mut(&mut self.removes).values_mut())
        {
            // A known key cannot certify its live payload after an unknown cancellation.
            if !matches!(node.fact, Fact::Ambiguous { .. }) {
                *node = unavailable(node.origins(), reason);
            }
        }
        self.files_closed = false;
        self.removes_closed = false;
    }

    fn associate_original_history(&mut self, version: u64, independent: Option<&Self>) -> bool {
        if let Some(original) = independent.filter(|original| original.version == Some(version)) {
            self.statistic_emissions = original.statistic_emissions.clone();
            self.unresolved_add_paths = original.unresolved_add_paths.clone();
            self.emissions_closed = original.emissions_closed;
            true
        } else {
            self.emissions_closed = false;
            false
        }
    }

    fn range_history_barriers(&mut self, compacted: &super::compaction::Compaction) {
        let mut paths = BTreeMap::<String, Vec<Location>>::new();
        for action in compacted
            .actions
            .iter()
            .filter(|action| matches!(action.name.as_str(), "add" | "remove"))
        {
            let path = action.node.field("path");
            let Some(path) = path.string() else {
                self.statistic_emissions = Arc::default();
                self.unresolved_add_paths = Arc::default();
                self.emissions_closed = false;
                return;
            };
            paths
                .entry(path.to_owned())
                .or_default()
                .extend_from_slice(action.node.origins());
        }
        for (path, origins) in paths {
            let node = unavailable(
                &origins,
                "original emission inside the compacted range is unknown",
            );
            let events = Arc::make_mut(&mut self.statistic_emissions)
                .entry(path)
                .or_default();
            let events = Arc::make_mut(events);
            if let Some(previous) = events.last_mut()
                && previous
                    .removed
                    .is_none_or(|end| end > *compacted.range.start())
            {
                previous.removed = Some(*compacted.range.start());
            }
            events.push(Emission {
                version: *compacted.range.start(),
                removed: None,
                file: node.clone(),
                source: None,
                file_metadata: node.clone(),
                metadata: node,
            });
        }
        self.emissions_closed = false;
    }

    fn reconcile(
        &mut self,
        version: u64,
        actions: &[Action],
        statistics: Option<&crate::lint::stats::Sources>,
        cohort: Option<(&crate::lint::facts::CommitSource<'_>, usize)>,
    ) {
        let mut adds = BTreeMap::<FileKey, Vec<Node>>::new();
        let mut removes = BTreeMap::<FileKey, Vec<Node>>::new();
        let mut unknown_identity = false;
        for action in &self.prepared_actions {
            if !matches!(action.name.as_str(), "add" | "remove") {
                continue;
            }
            let Some(key) = file_key(&action.node).filter(|_| cohort_object(&action.node, cohort))
            else {
                // An unknown key may cancel any preceding identity. No stale facts survive it.
                self.files = Arc::default();
                self.removes = Arc::default();
                self.files_closed = false;
                self.emissions_closed = false;
                self.removes_closed = false;
                unknown_identity = true;
                continue;
            };
            let updates = if action.name == "add" {
                &mut adds
            } else {
                &mut removes
            };
            updates.entry(key).or_default().push(action.node.clone());
        }
        // Cancellation precedes retention. An expired remove never resurrects its old add.
        for (key, nodes) in removes {
            if statistics.is_some()
                && let Some(emission) = Arc::make_mut(&mut self.statistic_emissions)
                    .get_mut(&key.path)
                    .and_then(|events| Arc::make_mut(events).last_mut())
            {
                emission.removed = Some(version);
            }
            Arc::make_mut(&mut self.files).remove(&key);
            Arc::make_mut(&mut self.removes).insert(
                key,
                if unknown_identity {
                    unavailable(
                        &all_origins(&nodes),
                        "unknown original file key may affect this identity",
                    )
                } else {
                    qualified(nodes, "ambiguous original remove identity")
                },
            );
        }
        for (key, nodes) in adds {
            Arc::make_mut(&mut self.removes).remove(&key);
            Arc::make_mut(&mut self.files).insert(
                key,
                if unknown_identity {
                    unavailable(
                        &all_origins(&nodes),
                        "unknown original file key may affect this identity",
                    )
                } else {
                    qualified(nodes, "ambiguous original add identity")
                },
            );
        }
        if let Some(statistics) = statistics {
            self.record_emissions(version, statistics);
        }
        if actions.iter().any(|action| action.name == "domainMetadata") {
            advance_keys(
                actions,
                "domainMetadata",
                "domain",
                &mut self.domains,
                &mut self.domains_closed,
            );
            self.live_domains_closed &= actions
                .iter()
                .filter(|action| action.name == "domainMetadata")
                .all(|action| domain_value_known(&action.node, cohort))
                && self
                    .domains
                    .values()
                    .all(|node| matches!(node.fact, Fact::Usable { .. }));
        }
        if actions.iter().any(|action| action.name == "txn") {
            advance_keys(
                actions,
                "txn",
                "appId",
                &mut self.txns,
                &mut self.txns_closed,
            );
        }
    }

    fn record_emissions(&mut self, version: u64, statistics: &crate::lint::stats::Sources) {
        let mut paths = BTreeMap::<String, Vec<Node>>::new();
        let mut unknown = Vec::new();
        for action in self.prepared_actions.iter().filter(|a| a.name == "add") {
            let path_node = action.node.field("path");
            if let Some(path) = path_node.string() {
                if !literal_path(path) {
                    Arc::make_mut(&mut self.unresolved_add_paths)
                        .extend_from_slice(path_node.origins());
                }
                paths
                    .entry(path.to_owned())
                    .or_default()
                    .push(action.node.clone());
            } else {
                unknown.extend_from_slice(action.node.origins());
            }
        }
        if !unknown.is_empty() {
            self.statistic_emissions = Arc::default();
            self.unresolved_add_paths = Arc::default();
            self.files_closed = false;
            self.emissions_closed = false;
        }
        for (path, nodes) in paths {
            let mut file = qualified(nodes.clone(), "ambiguous latest add path");
            if nodes.len() > 1 {
                file.fact = Fact::Ambiguous {
                    origins: all_origins(&nodes),
                };
            }
            if !unknown.is_empty() {
                let mut origins = file.origins().to_vec();
                origins.extend_from_slice(&unknown);
                file = unavailable(&origins, "unknown add path may affect the latest add");
            }
            let metadata = crate::lint::stats::emission_metadata(&file)
                .unwrap_or_else(|| unavailable(file.origins(), "stats emission unavailable"));
            let file_metadata = crate::lint::stats::file_metadata(&file)
                .unwrap_or_else(|| unavailable(file.origins(), "file origin unavailable"));
            let source = statistics.get(&file.subject).cloned();
            let events = Arc::make_mut(&mut self.statistic_emissions)
                .entry(path)
                .or_default();
            let events = Arc::make_mut(events);
            if let Some(previous) = events.last_mut()
                && previous.removed.is_none()
            {
                previous.removed = Some(version);
            }
            events.push(Emission {
                version,
                removed: None,
                file,
                source,
                metadata,
                file_metadata,
            });
        }
    }

    fn prepare_statistics(&mut self, commit: &Commit) {
        let restore = self.commit_info.field("operation").string() == Some("RESTORE");
        let recomputed = matches!(
            self.commit_info.field("operation").string(),
            Some("COMPUTE STATS" | "ANALYZE")
        );
        let target = self
            .commit_info
            .field("operationParameters")
            .field("version")
            .string()
            .and_then(|value| value.parse::<u64>().ok());
        let current_schema = commit.metadata.field("schemaString").embedded();
        self.prepared_actions = commit
            .actions
            .iter()
            .map(|action| {
                if action.name == "remove" {
                    if let Some(prior) = file_key(&action.node).and_then(|key| self.files.get(&key))
                    {
                        return Action {
                            name: action.name.clone(),
                            node: crate::lint::stats::inherit_file_origin(
                                action.node.clone(),
                                prior,
                            ),
                        };
                    }
                    return action.clone();
                }
                if action.name != "add" {
                    return action.clone();
                }
                let source = commit.statistics.get(&action.node.subject);
                let key = file_key(&action.node);
                let latest = key
                    .as_ref()
                    .and_then(|key| self.statistic_emissions.get(&key.path))
                    .and_then(|events| {
                        if restore {
                            let target = target?;
                            events.iter().rev().find(|event| {
                                event.version <= target
                                    && event.removed.is_none_or(|end| target < end)
                            })
                        } else {
                            events.last()
                        }
                    });
                let tainted = latest.is_some_and(|event| !event.file.kind(Kind::Object));
                let previous = latest.filter(|event| {
                    ["size", "modificationTime"].iter().all(|field| {
                        event
                            .file
                            .field(field)
                            .integer()
                            .zip(action.node.field(field).integer())
                            .is_some_and(|(left, right)| left == right)
                    })
                });
                let unknown = || {
                    unavailable(
                        action.node.origins(),
                        "file/schema association cannot be independently established",
                    )
                };
                let file_metadata = previous
                    .map(|prior| prior.file_metadata.clone())
                    .unwrap_or_else(|| {
                        if restore || !self.files_closed || !self.emissions_closed || tainted {
                            unknown()
                        } else {
                            commit.metadata.clone()
                        }
                    });
                let same = previous
                    .and_then(|event| source.zip(event.source.as_ref()))
                    .map(|(left, right)| left.same(right));
                let same_schema = previous.is_some_and(|event| {
                    let prior = event.metadata.field("schemaString").embedded();
                    prior
                        .struct_type()
                        .zip(current_schema.struct_type())
                        .is_some_and(|(before, after)| before == after)
                });
                let previous_stats = previous.filter(|_| {
                    !recomputed && same == Some(Some(true)) && (restore || same_schema)
                });
                let uncertain_stats =
                    same == Some(None) || (same == Some(Some(true)) && !restore && !same_schema);
                let metadata = if recomputed {
                    commit.metadata.clone()
                } else {
                    previous_stats
                        .map(|previous| previous.metadata.clone())
                        .unwrap_or_else(|| {
                            if restore
                                || !self.files_closed
                                || !self.emissions_closed
                                || uncertain_stats
                                || tainted
                            {
                                unknown()
                            } else {
                                commit.metadata.clone()
                            }
                        })
                };
                let mut node = if let Some(source) = source {
                    source.bind(&action.node, &metadata)
                } else {
                    action.node.clone()
                };
                node = crate::lint::stats::attach_file_metadata(node, &file_metadata);
                Action {
                    name: action.name.clone(),
                    node,
                }
            })
            .collect();
    }

    /// Computes all requested numeric populations in one traversal with checked arithmetic.
    pub fn summary(&self, at_version: u64) -> Summary {
        let mut total = Some(0u64);
        let mut dvs = Some(0u64);
        let mut deleted = Some(0u64);
        let mut sizes = Some(BTreeMap::<u64, u64>::new());
        let mut histogram = Some([0u64; 10]);
        let mut origins = Vec::new();
        for node in self.files.values() {
            origins.extend_from_slice(node.origins());
            let size = unsigned(&node.field("size"));
            total = total
                .zip(size)
                .and_then(|(sum, size)| sum.checked_add(size));
            sizes = sizes.zip(size).and_then(|(mut bins, size)| {
                let count = bins.entry(size).or_default();
                *count = count.checked_add(1)?;
                Some(bins)
            });
            let dv = node.field("deletionVector");
            let cardinality = if absent(&dv) {
                Some(0)
            } else {
                unsigned(&dv.field("cardinality"))
            };
            dvs = dvs.and_then(|count| {
                if absent(&dv) {
                    Some(count)
                } else {
                    dv.kind(Kind::Object)
                        .then_some(())
                        .and_then(|_| count.checked_add(1))
                }
            });
            deleted = deleted
                .zip(cardinality)
                .and_then(|(sum, value)| sum.checked_add(value));
            histogram = histogram.zip(cardinality).and_then(|(mut bins, value)| {
                let index = dv_bin(value);
                bins[index] = bins[index].checked_add(1)?;
                Some(bins)
            });
        }
        let closed = self.version == Some(at_version)
            && self.files_closed
            && self.files.values().all(|node| node.kind(Kind::Object));
        Summary {
            num_files: number(closed.then_some(self.files.len() as u64), &origins),
            total_size: number(total.filter(|_| closed), &origins),
            num_deletion_vectors: number(dvs.filter(|_| closed), &origins),
            num_deleted_records: number(deleted.filter(|_| closed), &origins),
            file_sizes: number(sizes.filter(|_| closed), &origins),
            dv_histogram: number(histogram.filter(|_| closed), &origins),
        }
    }
}

pub(in crate::lint) fn unsigned(node: &Node) -> Option<u64> {
    u64::try_from(node.integer()?).ok()
}

fn dv_bin(value: u64) -> usize {
    match value {
        0 => 0,
        1..=9 => 1,
        10..=99 => 2,
        100..=999 => 3,
        1000..=9999 => 4,
        10000..=99999 => 5,
        100000..=999999 => 6,
        1000000..=9999999 => 7,
        10000000..=2147483646 => 8,
        _ => 9,
    }
}

fn number<T>(value: Option<T>, origins: &[Location]) -> Fact<T> {
    value.map_or_else(
        || Fact::Unavailable {
            reason: "independent original population or checked numeric values are incomplete"
                .into(),
            origins: origins.to_vec(),
        },
        |value| Fact::Usable {
            value,
            origins: origins.to_vec(),
        },
    )
}

fn singleton(actions: &[Action], name: &str) -> Option<Node> {
    let nodes = actions
        .iter()
        .filter(|action| action.name == name)
        .map(|action| action.node.clone())
        .collect::<Vec<_>>();
    (!nodes.is_empty()).then(|| qualified(nodes, "ambiguous original singleton action"))
}

fn qualified(nodes: Vec<Node>, reason: &str) -> Node {
    if nodes.len() == 1 {
        return nodes
            .into_iter()
            .next()
            .unwrap_or_else(|| unavailable(&[], reason));
    }
    unavailable(&all_origins(&nodes), reason)
}

fn advance_keys(
    actions: &[Action],
    name: &str,
    key: &str,
    state: &mut Arc<BTreeMap<String, Node>>,
    closed: &mut bool,
) {
    let mut updates = BTreeMap::<String, Vec<Node>>::new();
    let mut unknown_key = false;
    for action in actions.iter().filter(|action| action.name == name) {
        let node = &action.node;
        let field = node.field(key);
        let Some(value) = field.string().filter(|_| node.kind(Kind::Object)) else {
            *state = Arc::default();
            *closed = false;
            unknown_key = true;
            continue;
        };
        updates.entry(value.into()).or_default().push(node.clone());
    }
    for (key, nodes) in updates {
        Arc::make_mut(state).insert(
            key,
            if unknown_key {
                unavailable(
                    &all_origins(&nodes),
                    "unknown original reconciliation key may affect this key",
                )
            } else {
                qualified(nodes, "ambiguous original keyed action")
            },
        );
    }
}

fn all_origins(nodes: &[Node]) -> Vec<Location> {
    nodes
        .iter()
        .flat_map(|node| node.origins().iter().cloned())
        .collect()
}

fn materialized_singleton(
    actions: &[Action],
    name: &str,
    closed: bool,
    origins: &[Location],
) -> Node {
    let nodes: Vec<_> = actions
        .iter()
        .filter(|action| action.name == name)
        .map(|action| action.node.clone())
        .collect();
    if nodes.len() > 1 {
        return Node {
            subject: crate::lint::Subject::Commit,
            fact: Fact::Ambiguous {
                origins: all_origins(&nodes),
            },
        };
    }
    if closed {
        singleton(actions, name).unwrap_or_else(|| unavailable(origins, "root member absent"))
    } else {
        unavailable(
            &[origins, &all_origins(&nodes)].concat(),
            "root enumeration incomplete",
        )
    }
}

// The global original path retains its original complete_object requirement.
fn cohort_object(
    node: &Node,
    cohort: Option<(&crate::lint::facts::CommitSource<'_>, usize)>,
) -> bool {
    let Some((source, occurrence)) = cohort else {
        return complete_object(node);
    };
    source.enumeration_closed
        && matches!(node.fact, Fact::Usable { .. })
        && node.kind(Kind::Object)
        && !node.origins().is_empty()
        && node.origins().iter().all(|origin| {
            origin.source.source == source.raw.source
                && origin.source.version == source.raw.version
                && origin.source.occurrence == occurrence
        })
}

fn domain_value_known(
    node: &Node,
    cohort: Option<(&crate::lint::facts::CommitSource<'_>, usize)>,
) -> bool {
    cohort_object(node, cohort)
        && node.field("domain").string().is_some()
        && node.field("configuration").string().is_some()
        && node.field("removed").boolean().is_some()
}

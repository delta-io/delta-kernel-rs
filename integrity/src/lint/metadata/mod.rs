//! Metadata assertions over prepared typed Arrow and Kernel observations.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use super::facts::{CommitEvidence, PrecedingEvidence};
use super::rules::RuleRun;
use super::{Disposition, Fact, PathSegment, Subject, VersionEnvironment};
pub(in crate::lint) use node::{Kind, Node};

pub(in crate::lint) mod action_contracts;
pub(super) mod advanced;
pub(in crate::lint) mod analyses;
pub(in crate::lint) mod annotations;
pub(in crate::lint) mod expression_rules;
pub(in crate::lint) mod fields;
pub(in crate::lint) mod historical;
pub(in crate::lint) mod iceberg;
pub(in crate::lint) mod mapping;
pub(in crate::lint) mod native;
pub(in crate::lint) mod partitions;
pub(in crate::lint) mod points;
pub(super) mod prepare;
pub(super) mod property_values;
pub(in crate::lint) mod source;
pub(in crate::lint) mod type_changes;

mod domains;
mod expressions;
mod kernel_view;
mod node;
mod protocol;
mod qualification;
mod schema;
mod view;
pub(super) use view::View;

/// Source checks and typed cells are prepared once for both selected checking groups.
pub(super) struct PreparedActions<'a> {
    pub nodes: prepare::Actions,
    source: source::SourceFacts<'a>,
}

pub(super) fn prepare_actions<'a>(
    env: &'a VersionEnvironment,
    commits: &[CommitEvidence<'_>],
) -> PreparedActions<'a> {
    let source = source::SourceFacts::new(env, commits);
    let nodes = prepare::actions(commits, &source);
    PreparedActions { nodes, source }
}

pub(super) struct MetadataFacts<'a> {
    pub env: &'a VersionEnvironment,
    pub protocol: Node,
    pub before_protocol: Node,
    pub metadata: Node,
    pub schema: Node,
    guard_origins: Vec<super::Location>,
    current: Vec<(String, Node)>,
    source_backed: bool,
    source: source::SourceFacts<'a>,
    schema_inputs: Vec<Node>,
    pub features: protocol::Features,
    point_protocols: OnceLock<analyses::Protocols>,
    point_properties: OnceLock<analyses::Properties>,
    point_domains: OnceLock<analyses::Domains>,
    point_fields: OnceLock<fields::Fields>,
    domains: BTreeMap<String, Node>,
    txns: BTreeMap<String, Node>,
    domain_closed: bool,
    txn_closed: bool,
}

impl<'a> MetadataFacts<'a> {
    /// Shares selected-schema preparation across point visitors.
    pub(in crate::lint) fn point_fields(&self) -> &fields::Fields {
        self.point_fields.get_or_init(|| fields::Fields::new(self))
    }

    pub(in crate::lint) fn point_protocols(&self) -> &analyses::Protocols {
        self.point_protocols
            .get_or_init(|| analyses::Protocols::new(self))
    }

    pub(in crate::lint) fn point_properties(&self) -> &analyses::Properties {
        self.point_properties
            .get_or_init(|| analyses::Properties::new(self))
    }

    pub(in crate::lint) fn point_domains(&self) -> &analyses::Domains {
        self.point_domains
            .get_or_init(|| analyses::Domains::new(self))
    }

    pub fn new(
        env: &'a VersionEnvironment,
        commits: &'a [CommitEvidence<'a>],
        prepared: PreparedActions<'a>,
        originals: &[super::actions::Commit],
    ) -> Self {
        let PreparedActions {
            source,
            nodes: actions,
        } = prepared;
        let missing = || Node {
            fact: Fact::Unavailable {
                reason: "preceding table state is unavailable".into(),
                origins: Vec::new(),
            },
            subject: Subject::Commit,
        };
        let target = commits.last();
        let (protocol, metadata) = originals
            .last()
            .filter(|commit| commit.view().version == env.version)
            .map_or_else(
                || (missing(), missing()),
                |commit| {
                    let view = commit.view();
                    (view.protocol.clone(), view.metadata.clone())
                },
            );
        let before_protocol = match target.map(|target| &target.preceding) {
            Some(PrecedingEvidence::At(pm)) => {
                prepare::governing(&actions, &pm.protocol, "protocol")
            }
            Some(PrecedingEvidence::Bootstrap) => Node {
                fact: Fact::Absent {
                    origins: Vec::new(),
                },
                subject: Subject::MetadataField(vec![PathSegment::Key("protocol".into())]),
            },
            _ => missing(),
        };
        let mut domains = BTreeMap::new();
        let mut txns = BTreeMap::new();
        let mut domain_closed = true;
        let mut txn_closed = true;
        for commit in commits {
            if matches!(commit.preceding, PrecedingEvidence::Unavailable) {
                domains.clear();
                txns.clear();
                domain_closed = false;
                txn_closed = false;
            }
            domain_closed &= commit.enumeration_closed;
            replay_keys(
                commit,
                &actions,
                "domainMetadata",
                "domain",
                &mut domains,
                &mut domain_closed,
            );
            txn_closed &= commit.enumeration_closed;
            replay_keys(commit, &actions, "txn", "appId", &mut txns, &mut txn_closed);
        }
        let metadata_inputs: Vec<_> = env
            .actions
            .iter()
            .filter(|action| action.name == "metaData")
            .map(|action| prepare::action(&actions, action))
            .collect();
        let schema_inputs = if metadata_inputs.is_empty() {
            vec![metadata.field("schemaString").embedded()]
        } else {
            metadata_inputs
                .into_iter()
                .map(|node| node.field("schemaString").embedded())
                .collect()
        };
        Self {
            env,
            schema: metadata.field("schemaString").embedded(),
            schema_inputs,
            features: protocol::Features::new(&protocol),
            point_protocols: OnceLock::new(),
            point_properties: OnceLock::new(),
            point_domains: OnceLock::new(),
            point_fields: OnceLock::new(),
            protocol,
            before_protocol,
            metadata,
            guard_origins: target.map(prepare::guard_origins).unwrap_or_default(),
            current: env
                .actions
                .iter()
                .map(|action| (action.name.clone(), prepare::action(&actions, action)))
                .collect(),
            source_backed: true,
            source,
            domains,
            txns,
            domain_closed,
            txn_closed,
        }
    }
    pub(super) fn commit(&self) -> super::actions::Commit {
        let mut commit = super::actions::Commit {
            version: self.env.version,
            actions: self
                .current
                .iter()
                .map(|(name, node)| super::actions::Action {
                    name: name.clone(),
                    node: node.clone(),
                })
                .collect(),
            closed: self.env.enumeration_closed,
            protocol: self.protocol.clone(),
            metadata: self.metadata.clone(),
            statistics: Default::default(),
        };
        commit.statistics = super::stats::prepare_actions(&mut commit.actions, &commit.metadata);
        commit
    }

    pub fn metadata_inputs(&self) -> Vec<Node> {
        self.inputs("metaData", &self.metadata)
    }
    pub fn protocol_inputs(&self) -> Vec<Node> {
        self.inputs("protocol", &self.protocol)
    }
    pub fn schema_inputs(&self) -> Vec<Node> {
        self.schema_inputs.clone()
    }

    pub fn actions_named(&self, name: &str) -> Vec<Node> {
        self.current
            .iter()
            .filter(|(action, _)| action == name)
            .map(|(_, node)| node.clone())
            .collect()
    }
    fn inputs(&self, name: &str, governing: &Node) -> Vec<Node> {
        let inputs = self.actions_named(name);
        if inputs.is_empty() {
            vec![governing.clone()]
        } else {
            inputs
        }
    }

    pub fn from_arrow(
        env: &'a VersionEnvironment,
        batches: &[delta_kernel::arrow::array::RecordBatch],
    ) -> Self {
        let (current, schemas) = prepare::native_actions(batches, env.version);
        let mut facts = Self::new(env, &[], prepare_actions(env, &[]), &[]);
        facts.source_backed = false;
        facts.source = facts.source.with_schemas(schemas);
        facts.current = current;
        let select = |name: &str| {
            let nodes: Vec<_> = facts
                .current
                .iter()
                .filter(|(action, _)| action == name)
                .map(|(_, node)| node.clone())
                .collect();
            match nodes.as_slice() {
                _ if !env.enumeration_closed && nodes.len() <= 1 => Node {
                    fact: Fact::Unavailable {
                        reason: "native action enumeration is incomplete".into(),
                        origins: nodes
                            .iter()
                            .flat_map(|node| node.origins().to_vec())
                            .collect(),
                    },
                    subject: Subject::MetadataField(vec![PathSegment::Key(name.into())]),
                },
                [node] => node.clone(),
                [] if env.version == 0 => Node {
                    fact: Fact::Absent {
                        origins: env.origins.clone(),
                    },
                    subject: Subject::MetadataField(vec![PathSegment::Key(name.into())]),
                },
                [] => Node {
                    fact: Fact::Unavailable {
                        reason: "preceding state was not supplied with native Arrow input".into(),
                        origins: env.origins.clone(),
                    },
                    subject: Subject::MetadataField(vec![PathSegment::Key(name.into())]),
                },
                _ => Node {
                    fact: Fact::Ambiguous {
                        origins: nodes
                            .iter()
                            .flat_map(|node| node.origins().to_vec())
                            .collect(),
                    },
                    subject: Subject::MetadataField(vec![PathSegment::Key(name.into())]),
                },
            }
        };
        facts.protocol = select("protocol");
        facts.metadata = select("metaData");
        facts.schema = facts.metadata.field("schemaString").embedded();
        facts.schema_inputs = facts
            .actions_named("metaData")
            .iter()
            .map(|node| node.field("schemaString").embedded())
            .collect();
        if facts.schema_inputs.is_empty() {
            facts.schema_inputs.push(facts.schema.clone());
        }
        facts.features = protocol::Features::new(&facts.protocol);
        facts.domain_closed = env.version == 0 && env.enumeration_closed;
        facts.txn_closed = facts.domain_closed;
        for (name, key) in [("domainMetadata", "domain"), ("txn", "appId")] {
            let mut updates: BTreeMap<String, Vec<Node>> = BTreeMap::new();
            for node in facts.actions_named(name) {
                if let Some(key) = node.field(key).string() {
                    updates.entry(key.into()).or_default().push(node);
                } else if name == "domainMetadata" {
                    facts.domain_closed = false;
                } else {
                    facts.txn_closed = false;
                }
            }
            for (key, nodes) in updates {
                let mut node = nodes[0].clone();
                if nodes.len() > 1 {
                    node.fact = Fact::Ambiguous {
                        origins: nodes
                            .iter()
                            .flat_map(|node| node.origins().to_vec())
                            .collect(),
                    };
                }
                if name == "domainMetadata" {
                    facts.domains.insert(key, node);
                } else {
                    facts.txns.insert(key, node);
                }
            }
        }
        facts
    }
}

pub(super) fn feature(protocol: &Node, name: &str) -> Fact<bool> {
    protocol::Features::new(protocol).has(name)
}

pub(super) fn property(metadata: &Node, key: &str) -> Node {
    metadata.field("configuration").field(key)
}

pub(super) fn enabled(metadata: &Node, key: &str) -> Fact<bool> {
    let configuration = metadata.field("configuration");
    if !configuration.kind(Kind::Object) {
        return match &configuration.fact {
            Fact::Usable { origins, .. } => Fact::Malformed {
                origins: origins.clone(),
            },
            fact => node::qualify(fact, |_| false),
        };
    }
    let value = configuration.field(key);
    if let Some(text) = value.string()
        && (text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false"))
    {
        return Fact::Usable {
            value: text.eq_ignore_ascii_case("true"),
            origins: value.origins().to_vec(),
        };
    }
    match &value.fact {
        Fact::Absent { origins } => Fact::Usable {
            value: false,
            origins: origins.clone(),
        },
        Fact::Usable { origins, .. } => Fact::Malformed {
            origins: origins.clone(),
        },
        fact => node::qualify(fact, |_| false),
    }
}

pub(super) fn begin(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) -> bool {
    if !facts.env.enumeration_closed {
        run.block(
            Subject::Commit,
            &facts.guard_origins,
            "unclassified or conflicting source records leave metadata obligations unenumerated",
        );
    }
    true
}

pub(super) fn fields(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::fields(&facts.source, run);
    } else {
        run.finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

pub(super) fn map(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::map(&facts.source, run);
    } else {
        run.finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

pub(super) fn txn_fields(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::txn_fields(&facts.source, run);
    } else {
        run.finish_subject(Subject::Commit, Disposition::Evaluated);
    }
}

pub(super) fn schema_json(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    source::schema_json(&facts.source, run);
}

pub(super) fn schema_serialization(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    source::schema_serialization(&facts.source, run);
}

pub(super) fn schema_names(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    source::schema_names(&facts.source, run);
}

pub(super) fn schema_type(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    source::schema_type(&facts.source, run);
}

pub(super) fn expression_syntax(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.source_backed {
        source::expression_syntax(&facts.source, facts.point_fields(), run);
    } else {
        expressions::syntax(facts, run);
    }
}

fn related_node(primary: &Node, related: &Node) -> Node {
    let mut node = primary.clone();
    fact_origins_mut(&mut node.fact).extend_from_slice(related.origins());
    node
}

fn state_nodes(facts: &MetadataFacts<'_>, name: &str, state: &BTreeMap<String, Node>) -> Vec<Node> {
    let mut nodes = facts.actions_named(name);
    let mut subjects: BTreeSet<_> = nodes.iter().map(|n| n.subject.clone()).collect();
    for node in state.values() {
        if name == "domainMetadata"
            && node.field("removed").boolean() == Some(true)
            && node
                .origins()
                .first()
                .is_some_and(|origin| origin.source.version < facts.env.version)
        {
            continue;
        }
        if subjects.insert(node.subject.clone()) || node.uncertain() {
            nodes.push(node.clone());
        }
    }
    nodes
}

fn raw_fields(node: &Node, key: &str, mut check: impl FnMut(&Node)) {
    let fields: Vec<_> = node
        .members()
        .into_iter()
        .filter(|(name, _)| name == key)
        .map(|(_, node)| node)
        .collect();
    if fields.len() > 1 {
        check(&node.field(key));
    }
    if fields.is_empty() {
        check(&node.field(key));
    } else {
        for field in fields {
            check(&field);
        }
    }
}

fn replay_keys(
    commit: &CommitEvidence<'_>,
    actions: &prepare::Actions,
    name: &str,
    key: &str,
    state: &mut BTreeMap<String, Node>,
    closed: &mut bool,
) {
    let mut updates: BTreeMap<String, Vec<Node>> = BTreeMap::new();
    let mut uncertain_keys: BTreeMap<String, Vec<super::Location>> = BTreeMap::new();
    let mut unknown_key_origins = Vec::new();
    for action in commit.actions.iter().filter(|a| a.name == name) {
        let node = prepare::action(actions, action);
        match node.field(key).string() {
            Some(value) => updates.entry(value.into()).or_default().push(node),
            None => {
                *closed = false;
                let fields: Vec<_> = node
                    .members()
                    .into_iter()
                    .filter(|(name, _)| name == key)
                    .map(|(_, field)| field)
                    .collect();
                let candidates: Option<BTreeSet<String>> = fields
                    .iter()
                    .map(|field| field.string().map(str::to_owned))
                    .collect();
                if let Some(candidates) = candidates.filter(|_| !fields.is_empty()) {
                    for candidate in candidates {
                        uncertain_keys
                            .entry(candidate)
                            .or_default()
                            .extend_from_slice(node.origins());
                    }
                } else {
                    unknown_key_origins.extend_from_slice(node.origins());
                }
            }
        }
    }
    if !commit.enumeration_closed {
        unknown_key_origins.extend(
            commit
                .sources
                .iter()
                .flat_map(|source| source.origins.clone()),
        );
    }
    for (key, node) in state.iter_mut() {
        if !unknown_key_origins.is_empty() || uncertain_keys.contains_key(key) {
            let mut origins = node.origins().to_vec();
            origins.extend_from_slice(&unknown_key_origins);
            if let Some(uncertain) = uncertain_keys.get(key) {
                origins.extend_from_slice(uncertain);
            }
            node.fact = Fact::Unavailable {
                reason: "an unclassified action or uncertain key may replace this state".into(),
                origins,
            };
        }
    }
    for (key, values) in updates {
        let mut node = values[0].clone();
        if values.len() > 1 {
            node.fact = Fact::Ambiguous {
                origins: values.iter().flat_map(|n| n.origins().to_vec()).collect(),
            };
        } else if !unknown_key_origins.is_empty() || uncertain_keys.contains_key(&key) {
            let mut origins = node.origins().to_vec();
            origins.extend_from_slice(&unknown_key_origins);
            if let Some(uncertain) = uncertain_keys.get(&key) {
                origins.extend_from_slice(uncertain);
            }
            node.fact = Fact::Unavailable {
                reason: "an unclassified action or uncertain key may also replace this state"
                    .into(),
                origins,
            };
        }
        state.insert(key, node);
    }
}

fn fact_origins_mut<T>(fact: &mut Fact<T>) -> &mut Vec<super::Location> {
    match fact {
        Fact::Usable { origins, .. }
        | Fact::Absent { origins }
        | Fact::Malformed { origins }
        | Fact::Ambiguous { origins }
        | Fact::Unavailable { origins, .. } => origins,
    }
}

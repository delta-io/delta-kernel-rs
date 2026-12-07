//! Bytes-only metadata representation checks over original occurrences.

use std::collections::{BTreeMap, BTreeSet};

pub(super) use super::node::Kind;

use crate::lint::facts::{CommitEvidence, PrecedingEvidence};
use crate::lint::rules::RuleRun;
use crate::lint::structure::{self, SourceIssue};
use crate::lint::{
    ActionOccurrence, Disposition, EvidenceRef, Fact, PathSegment, RawValue, Subject,
    VersionEnvironment,
};

pub(in crate::lint::metadata) mod schema;

mod domains;
mod expressions;
mod partitions;
mod properties;

pub(super) use domains::{
    clustering as domain_clustering, json as domain_json, row_tracking as domain_row_tracking,
};
pub(super) use expressions::check as expression_syntax;
pub(super) use partitions::check as partition_recovery;
pub(super) use properties::check as property_syntax;
pub(super) use schema::{
    names as schema_names, schema_json, serialization as schema_serialization, types as schema_type,
};

/// One localized value and its original occurrence identity, independent of lint policy.
#[derive(Clone)]
pub(in crate::lint) struct Node {
    pub fact: Fact<RawValue>,
    pub subject: Subject,
}

impl Kind {
    pub fn matches(self, value: &RawValue) -> bool {
        match (self, value) {
            (Self::String, RawValue::String(_))
            | (Self::Boolean, RawValue::Bool(_))
            | (Self::Object, RawValue::Object(_))
            | (Self::Array, RawValue::Array(_)) => true,
            (Self::Integer, RawValue::Number(number)) => number.is_i64(),
            _ => false,
        }
    }
}

impl Node {
    pub fn new(fact: Fact<RawValue>, subject: Subject) -> Self {
        Self { fact, subject }
    }

    pub fn action(action: &ActionOccurrence) -> Self {
        Self {
            fact: Fact::Usable {
                value: action.value.clone(),
                origins: vec![action.origin.clone()],
            },
            subject: Subject::Occurrence(EvidenceRef {
                origin: action.origin.clone(),
                ordinals: vec![action.ordinal],
            }),
        }
    }

    pub fn governing(fact: &Fact<RawValue>, name: &str) -> Self {
        let subject = fact
            .origins()
            .first()
            .filter(|_| matches!(fact, Fact::Usable { .. }))
            .map_or_else(
                || Subject::MetadataField(vec![PathSegment::Key(name.into())]),
                |origin| {
                    Subject::Occurrence(EvidenceRef {
                        origin: origin.clone(),
                        ordinals: Vec::new(),
                    })
                },
            );
        Self::new(fact.clone(), subject)
    }

    pub fn raw(&self) -> Option<&RawValue> {
        match &self.fact {
            Fact::Usable { value, .. } => Some(value),
            _ => None,
        }
    }

    pub fn string(&self) -> Option<&str> {
        match self.raw()? {
            RawValue::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn integer(&self) -> Option<i64> {
        match self.raw()? {
            RawValue::Number(n) => n.as_i64(),
            _ => None,
        }
    }

    pub fn boolean(&self) -> Option<bool> {
        match self.raw()? {
            RawValue::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn origins(&self) -> &[crate::lint::Location] {
        self.fact.origins()
    }
    pub fn absent(&self) -> bool {
        matches!(self.fact, Fact::Absent { .. })
    }
    pub fn uncertain(&self) -> bool {
        matches!(self.fact, Fact::Ambiguous { .. } | Fact::Unavailable { .. })
    }

    fn subject_child(&self, segment: PathSegment, ordinal: Option<usize>) -> Subject {
        match &self.subject {
            Subject::Occurrence(evidence) => {
                let mut evidence = evidence.clone();
                evidence.origin.path.push(segment);
                evidence.origin.span = None;
                if let Some(ordinal) = ordinal {
                    evidence.ordinals.push(ordinal);
                }
                Subject::Occurrence(evidence)
            }
            Subject::MetadataField(path) => {
                let mut path = path.clone();
                path.push(segment);
                Subject::MetadataField(path)
            }
            Subject::ActionField { action, path } => {
                let mut path = path.clone();
                path.push(segment);
                Subject::ActionField {
                    action: action.clone(),
                    path,
                }
            }
            _ => Subject::MetadataField(vec![segment]),
        }
    }

    pub fn field(&self, key: &str) -> Self {
        let mut fact = crate::lint::facts::field(&self.fact, key);
        for origin in fact_origins_mut(&mut fact) {
            origin.span = None;
        }
        let subject = if matches!(fact, Fact::Usable { .. }) {
            self.subject_child(PathSegment::Key(key.into()), None)
        } else if let Subject::Occurrence(action) = &self.subject {
            Subject::ActionField {
                action: action.clone(),
                path: vec![PathSegment::Key(key.into())],
            }
        } else {
            self.subject_child(PathSegment::Key(key.into()), None)
        };
        Self { fact, subject }
    }

    pub fn elements(&self) -> Vec<Self> {
        let Some(RawValue::Array(values)) = self.raw() else {
            return Vec::new();
        };
        values
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let mut origins = self.origins().to_vec();
                for origin in &mut origins {
                    origin.path.push(PathSegment::Index(index));
                    origin.span = None;
                }
                Self {
                    fact: Fact::Usable {
                        value: value.clone(),
                        origins,
                    },
                    subject: self.subject_child(PathSegment::Index(index), None),
                }
            })
            .collect()
    }

    pub fn members(&self) -> Vec<(String, Self)> {
        let Some(RawValue::Object(values)) = self.raw() else {
            return Vec::new();
        };
        values
            .iter()
            .enumerate()
            .map(|(index, (key, value))| {
                let unique = values.iter().filter(|(name, _)| name == key).count() == 1;
                let mut origins = self.origins().to_vec();
                for origin in &mut origins {
                    origin.path.push(PathSegment::Key(key.clone()));
                    origin.span = None;
                    origin.unique &= unique;
                }
                let mut subject = self.subject_child(PathSegment::Key(key.clone()), Some(index));
                if let Subject::Occurrence(evidence) = &mut subject {
                    evidence.origin.unique &= unique;
                }
                (
                    key.clone(),
                    Self {
                        fact: Fact::Usable {
                            value: value.clone(),
                            origins,
                        },
                        subject,
                    },
                )
            })
            .collect()
    }

    pub fn embedded(&self) -> Self {
        self.decode_embedded(|text| serde_json::from_str(text).ok())
    }

    fn decode_embedded(&self, decode: impl FnOnce(&str) -> Option<RawValue>) -> Self {
        let Some(RawValue::String(text)) = self.raw() else {
            let fact = if self.uncertain() || self.absent() {
                self.fact.clone()
            } else {
                Fact::Unavailable {
                    reason: "serialized JSON text has an unusable value kind".into(),
                    origins: self.origins().to_vec(),
                }
            };
            let subject = if let Subject::Occurrence(action) = &self.subject {
                Subject::ActionField {
                    action: action.clone(),
                    path: vec![PathSegment::Embedded],
                }
            } else {
                self.subject_child(PathSegment::Embedded, None)
            };
            return Self { fact, subject };
        };
        let mut origins = self.origins().to_vec();
        for origin in &mut origins {
            origin.path.push(PathSegment::Embedded);
            origin.span = None;
        }
        let fact = match decode(text) {
            Some(value) => Fact::Usable { value, origins },
            None => Fact::Malformed { origins },
        };
        Self {
            fact,
            subject: self.subject_child(PathSegment::Embedded, None),
        }
    }

    pub fn require(&self, kind: Kind, required: bool, run: &mut RuleRun<'_>) -> bool {
        run.start_subject(self.subject.clone());
        if self.uncertain() {
            self.block(run, format!("ambiguous or unavailable {kind:?} field"));
            return false;
        }
        if !required && (self.absent() || self.raw() == Some(&RawValue::Null)) {
            self.inapplicable(run);
            return false;
        }
        if self.raw().is_some_and(|v| kind.matches(v)) {
            self.evaluated(run);
            true
        } else {
            self.violation(
                run,
                &format!("{}JSON {kind:?}", if required { "required " } else { "" }),
                self.raw().map_or_else(
                    || "required value is absent or its parent is malformed".into(),
                    |value| format!("{value:?}"),
                ),
            );
            false
        }
    }

    pub fn usable(&self, kind: Kind, run: &mut RuleRun<'_>) -> bool {
        run.start_subject(self.subject.clone());
        if self.raw().is_some_and(|v| kind.matches(v)) {
            self.evaluated(run);
            true
        } else {
            self.block(
                run,
                format!("required unambiguous {kind:?} fact is unavailable"),
            );
            false
        }
    }

    pub fn violation(&self, run: &mut RuleRun<'_>, expected: &str, observed: impl Into<String>) {
        run.violation(
            self.subject.clone(),
            self.origins(),
            expected,
            observed.into(),
        );
        self.evaluated(run);
    }

    pub fn block(&self, run: &mut RuleRun<'_>, reason: impl Into<String>) {
        run.block(self.subject.clone(), self.origins(), reason);
    }
    pub fn evaluated(&self, run: &mut RuleRun<'_>) {
        run.finish_subject(self.subject.clone(), Disposition::Evaluated);
    }
    pub fn inapplicable(&self, run: &mut RuleRun<'_>) {
        run.finish_subject(self.subject.clone(), Disposition::Inapplicable);
    }
}

/// Original source observations prepared independently of typed reader acceptance.
pub(super) struct SourceFacts<'a> {
    pub env: &'a VersionEnvironment,
    pub protocol: Node,
    pub metadata: Node,
    metadata_inputs: Vec<Node>,
    protocol_inputs: Vec<Node>,
    shape_issues: Vec<SourceIssue>,
    schema_inputs: Vec<Node>,
    domains: Vec<Node>,
    txns: Vec<Node>,
    domain_closed: bool,
    txn_closed: bool,
    docs: Documents,
}

impl<'a> SourceFacts<'a> {
    pub fn new(env: &'a VersionEnvironment, commits: &[CommitEvidence<'_>]) -> Self {
        let protocol = Node::governing(&env.effective.protocol, "protocol");
        let metadata = Node::governing(&env.effective.metadata, "metaData");
        let mut metadata_inputs: Vec<_> = env
            .actions
            .iter()
            .filter(|a| a.name == "metaData")
            .map(Node::action)
            .collect();
        if metadata_inputs.is_empty() {
            metadata_inputs.push(metadata.clone());
        }
        let protocol_inputs = {
            let inputs: Vec<_> = env
                .actions
                .iter()
                .filter(|a| a.name == "protocol")
                .map(Node::action)
                .collect();
            if inputs.is_empty() {
                vec![protocol.clone()]
            } else {
                inputs
            }
        };
        let mut docs = Documents::default();
        let mut action_issues = BTreeMap::new();
        let mut origin_subjects: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for commit in commits {
            for action in commit.actions.iter().filter(|action| {
                matches!(
                    action.name.as_str(),
                    "protocol" | "metaData" | "domainMetadata" | "txn"
                )
            }) {
                let node = Node::action(action);
                prepare_documents(&node, &mut docs);
                origin_subjects
                    .entry(action.origin.clone())
                    .or_default()
                    .push(node.subject.clone());
                action_issues
                    .entry(node.subject)
                    .or_insert_with(|| structure::source_issues(action));
            }
        }
        prepare_documents(&metadata, &mut docs);
        if let crate::lint::PrecedingState::At(before) = &env.preceding {
            prepare_documents(&Node::governing(&before.metadata, "metaData"), &mut docs);
        }
        let mut schema_inputs = Vec::new();
        for input in &metadata_inputs {
            let fields: Vec<_> = input
                .members()
                .into_iter()
                .filter(|(key, _)| key == "schemaString")
                .map(|(_, field)| field)
                .collect();
            if fields.is_empty() {
                schema_inputs.push(prepare_document(&input.field("schemaString"), &mut docs));
            } else {
                for field in fields {
                    schema_inputs.push(prepare_document(&field, &mut docs));
                }
            }
        }
        for schema in &schema_inputs {
            prepare_documents(schema, &mut docs);
        }
        let mut domains = BTreeMap::new();
        let mut txns = BTreeMap::new();
        let mut domain_originals = BTreeMap::new();
        let mut txn_originals = BTreeMap::new();
        let mut domain_closed = true;
        let mut txn_closed = true;
        for commit in commits {
            if matches!(commit.preceding, PrecedingEvidence::Unavailable) {
                domains.clear();
                txns.clear();
                domain_originals.clear();
                txn_originals.clear();
                domain_closed = false;
                txn_closed = false;
            }
            domain_closed &= commit.enumeration_closed;
            replay_keys(
                commit,
                "domainMetadata",
                "domain",
                &mut domains,
                &mut domain_originals,
                &mut domain_closed,
            );
            txn_closed &= commit.enumeration_closed;
            replay_keys(
                commit,
                "txn",
                "appId",
                &mut txns,
                &mut txn_originals,
                &mut txn_closed,
            );
        }
        let domains = state_nodes(env, "domainMetadata", &domains, &domain_originals);
        let txns = state_nodes(env, "txn", &txns, &txn_originals);
        for domain in &domains {
            if matches!(
                domain.field("domain").string(),
                Some("delta.rowTracking" | "delta.clustering")
            ) {
                raw_fields(domain, "configuration", |field| {
                    prepare_document(field, &mut docs);
                });
            }
        }
        let mut selected: BTreeSet<_> = env
            .actions
            .iter()
            .map(|a| Node::action(a).subject)
            .collect();
        for node in metadata_inputs
            .iter()
            .chain(&protocol_inputs)
            .chain(&domains)
            .chain(&txns)
        {
            if action_issues.contains_key(&node.subject) {
                selected.insert(node.subject.clone());
            } else {
                for origin in node.origins() {
                    if let Some(subjects) = origin_subjects.get(origin) {
                        selected.extend(subjects.iter().cloned());
                    }
                }
            }
        }
        let shape_issues = selected
            .into_iter()
            .filter_map(|subject| action_issues.remove(&subject))
            .flatten()
            .collect();
        docs.parsed.clear();
        Self {
            env,
            protocol,
            metadata,
            metadata_inputs,
            protocol_inputs,
            shape_issues,
            schema_inputs,
            domains,
            txns,
            domain_closed,
            txn_closed,
            docs,
        }
    }

    pub fn metadata_inputs(&self) -> &[Node] {
        &self.metadata_inputs
    }

    /// Replaces schema observations with decoded roots from actual serialized schema cells.
    pub fn with_schemas(mut self, inputs: Vec<Node>) -> Self {
        self.docs = Documents::default();
        for schema in &inputs {
            prepare_documents(schema, &mut self.docs);
        }
        self.docs.parsed.clear();
        self.schema_inputs = inputs;
        self
    }

    pub fn schema_inputs(&self) -> &[Node] {
        &self.schema_inputs
    }

    /// Looks up a serialized document decoded during source preparation.
    pub fn embedded(&self, node: &Node) -> Node {
        self.docs
            .nodes
            .get(&node.subject)
            .cloned()
            .unwrap_or_else(|| Node {
                fact: Fact::Unavailable {
                    reason: "embedded source document was not prepared".into(),
                    origins: node.origins().to_vec(),
                },
                subject: node.subject_child(PathSegment::Embedded, None),
            })
    }
}

pub(super) fn fields(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    shape(&facts.metadata_inputs, facts, run);
}

pub(super) fn map(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    shape(&facts.metadata_inputs, facts, run);
}

pub(super) fn protocol_fields(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    shape(&facts.protocol_inputs, facts, run);
}

pub(super) fn protocol_features(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    shape(&facts.protocol_inputs, facts, run);
    duplicate_features(facts, run);
}

pub(super) fn domain_fields(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    shape(&facts.domains, facts, run);
    if !facts.domain_closed {
        run.block(
            Subject::Commit,
            &facts.env.origins,
            "domain state enumeration is unavailable after missing or unclassified history",
        );
    }
}

pub(super) fn txn_fields(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    shape(&facts.txns, facts, run);
    if !facts.txn_closed {
        run.block(
            Subject::Commit,
            &facts.env.origins,
            "surviving transactions cannot be fully enumerated from missing or \
             unclassified history",
        );
    }
}

/// Checks original commitInfo field shapes after typed facts establish feature applicability.
/// Checks required original timestamps without discarding duplicate source members.
pub(super) fn commit_timestamps(nodes: &[Node], run: &mut RuleRun<'_>) {
    commit_field_nodes(nodes, "inCommitTimestamp", Kind::Integer, run);
}

/// Checks required original transaction IDs without a canonical-summary prerequisite.
pub(super) fn commit_transaction_ids(nodes: &[Node], run: &mut RuleRun<'_>) {
    commit_field_nodes(nodes, "txnId", Kind::String, run);
}

/// Returns whether text has canonical or compact GUID spelling.
pub(super) fn valid_guid(text: &str) -> bool {
    match text.len() {
        32 => text.bytes().all(|b| b.is_ascii_hexdigit()),
        36 => text.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        }),
        _ => false,
    }
}

pub(super) fn protocol_version(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    if facts.protocol.uncertain() {
        facts
            .protocol
            .block(run, "governing protocol is ambiguous or unavailable");
    }
    let actions: Vec<_> = facts
        .env
        .actions
        .iter()
        .filter(|a| a.name == "protocol")
        .collect();
    let mut inputs = Vec::new();
    if actions.is_empty() {
        for key in ["minReaderVersion", "minWriterVersion"] {
            inputs.push((
                key,
                Node {
                    fact: crate::lint::facts::field(&facts.protocol.fact, key),
                    subject: Subject::ProtocolField(key.into()),
                },
            ));
        }
    }
    for action in actions {
        let protocol = Node::action(action);
        for key in ["minReaderVersion", "minWriterVersion"] {
            let mut node = protocol.field(key);
            node.fact = crate::lint::facts::field(&protocol.fact, key);
            node.subject = Subject::ProtocolOccurrence {
                origin: action.origin.clone(),
                action_ordinal: action.ordinal,
                field: key.into(),
                occurrence: if node.uncertain() || node.absent() {
                    None
                } else {
                    Some(0)
                },
            };
            let members: Vec<_> = protocol
                .members()
                .into_iter()
                .filter(|(name, _)| name == key)
                .collect();
            if members.len() > 1 {
                inputs.push((key, node));
                for (index, (_, mut member)) in members.into_iter().enumerate() {
                    let mut origin = action.origin.clone();
                    origin.unique = false;
                    if let Fact::Usable { origins, .. } = &mut member.fact {
                        *origins = vec![origin.clone()];
                    }
                    member.subject = Subject::ProtocolOccurrence {
                        origin,
                        action_ordinal: action.ordinal,
                        field: key.into(),
                        occurrence: Some(index),
                    };
                    inputs.push((key, member));
                }
            } else {
                inputs.push((key, node));
            }
        }
    }
    for (key, node) in inputs {
        let Some(RawValue::Number(number)) = node
            .raw()
            .filter(|v| matches!(v, RawValue::Number(n) if n.is_i64() || n.is_u64()))
        else {
            node.block(run, "required JSON integer protocol version is unavailable");
            continue;
        };
        if number
            .as_i64()
            .is_none_or(|value| !(1..=i64::from(i32::MAX)).contains(&value))
        {
            node.violation(run, "positive 32-bit protocol version", number.to_string());
        } else if number
            .as_i64()
            .is_some_and(|v| v > if key == "minReaderVersion" { 3 } else { 7 })
        {
            node.block(
                run,
                "semantics of a future protocol version are not implemented",
            );
        } else {
            node.evaluated(run);
        }
    }
}

/// Recognizes accepted GUID envelopes whose producer spelling is outside the checked subset.
pub(super) fn alternative_guid(text: &str) -> bool {
    text.strip_prefix('{')
        .and_then(|text| text.strip_suffix('}'))
        .or_else(|| text.strip_prefix("urn:uuid:"))
        .is_some_and(valid_guid)
}

/// Visits original field occurrences alongside the ambiguity of repeated keys.
pub(in crate::lint::metadata) fn raw_fields(node: &Node, key: &str, mut check: impl FnMut(&Node)) {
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

fn duplicate_features(facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    for protocol in &facts.protocol_inputs {
        for (key, array) in protocol.members() {
            if !matches!(key.as_str(), "readerFeatures" | "writerFeatures") {
                continue;
            }
            let mut seen: BTreeMap<String, Node> = BTreeMap::new();
            for item in array.elements() {
                let Some(name) = item.string() else {
                    continue;
                };
                if let Some(first) = seen.get(name) {
                    let origins: Vec<_> = item
                        .origins()
                        .iter()
                        .chain(first.origins())
                        .cloned()
                        .collect();
                    run.violation(
                        item.subject.clone(),
                        &origins,
                        "unique feature names",
                        format!("duplicate feature {name}"),
                    );
                } else {
                    seen.insert(name.to_owned(), item.clone());
                }
                item.evaluated(run);
            }
        }
    }
}

fn shape(nodes: &[Node], facts: &SourceFacts<'_>, run: &mut RuleRun<'_>) {
    structure::emit_issues(&facts.shape_issues, run);
    for node in nodes {
        node.usable(Kind::Object, run);
    }
}

fn prepare_document(node: &Node, docs: &mut Documents) -> Node {
    if let Some(document) = docs.nodes.get(&node.subject) {
        return document.clone();
    }
    let document = if node.string().is_some() {
        node.decode_embedded(|text| {
            docs.parsed
                .entry(text.to_owned())
                .or_insert_with(|| serde_json::from_str(text).ok())
                .clone()
        })
    } else {
        node.embedded()
    };
    docs.nodes.insert(node.subject.clone(), document.clone());
    document
}

fn prepare_documents(node: &Node, docs: &mut Documents) {
    for (key, child) in node.members() {
        let document = matches!(key.as_str(), "schemaString" | "delta.invariants")
            || key == "configuration"
                && matches!(
                    node.field("domain").string(),
                    Some("delta.rowTracking" | "delta.clustering")
                );
        if document {
            let parsed = prepare_document(&child, docs);
            let qualified = node.field(&key);
            if !qualified.uncertain() {
                let parsed = prepare_document(&qualified, docs);
                prepare_documents(&parsed, docs);
            }
            prepare_documents(&parsed, docs);
        } else {
            prepare_documents(&child, docs);
        }
    }
    for child in node.elements() {
        prepare_documents(&child, docs);
    }
}

fn state_nodes(
    env: &VersionEnvironment,
    name: &str,
    state: &BTreeMap<String, Node>,
    originals: &BTreeMap<String, Vec<Node>>,
) -> Vec<Node> {
    let mut nodes: Vec<_> = env
        .actions
        .iter()
        .filter(|a| a.name == name)
        .map(Node::action)
        .collect();
    let mut subjects: BTreeSet<_> = nodes.iter().map(|n| n.subject.clone()).collect();
    for (key, node) in state {
        if name == "domainMetadata"
            && node.field("removed").boolean() == Some(true)
            && node
                .origins()
                .first()
                .is_some_and(|origin| origin.source.version < env.version)
        {
            continue;
        }
        if let Some(originals) = originals.get(key) {
            for original in originals {
                if subjects.insert(original.subject.clone()) {
                    nodes.push(original.clone());
                }
            }
        }
        if subjects.insert(node.subject.clone()) || node.uncertain() {
            nodes.push(node.clone());
        }
    }
    nodes
}

fn commit_field_nodes(nodes: &[Node], key: &str, kind: Kind, run: &mut RuleRun<'_>) {
    for node in nodes {
        if !node.require(Kind::Object, true, run) {
            continue;
        }
        raw_fields(node, key, |field| {
            field.require(kind, true, run);
        });
    }
}

fn replay_keys(
    commit: &CommitEvidence<'_>,
    name: &str,
    key: &str,
    state: &mut BTreeMap<String, Node>,
    originals: &mut BTreeMap<String, Vec<Node>>,
    closed: &mut bool,
) {
    let mut updates: BTreeMap<String, Vec<Node>> = BTreeMap::new();
    let mut uncertain_keys: BTreeMap<String, Vec<crate::lint::Location>> = BTreeMap::new();
    let mut unknown_key_origins = Vec::new();
    for action in commit.actions.iter().filter(|a| a.name == name) {
        let node = Node::action(action);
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
        originals.insert(key.clone(), values.clone());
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

#[derive(Default)]
struct Documents {
    nodes: BTreeMap<Subject, Node>,
    parsed: BTreeMap<String, Option<RawValue>>,
}

fn fact_origins_mut<T>(fact: &mut Fact<T>) -> &mut Vec<crate::lint::Location> {
    match fact {
        Fact::Usable { origins, .. }
        | Fact::Absent { origins }
        | Fact::Malformed { origins }
        | Fact::Ambiguous { origins }
        | Fact::Unavailable { origins, .. } => origins,
    }
}

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Number;

use super::{ByteSpan, Location, PathSegment, RawCommit, Source, SourceId};

/// Original JSON values retain object occurrences and ordering, including duplicate keys.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum RawValue {
    /// JSON null.
    Null,
    /// JSON boolean.
    Bool(bool),
    /// JSON number; original spelling remains in the source bytes.
    Number(Number),
    /// Decoded JSON string; never an original-byte span.
    String(String),
    /// Ordered array values.
    Array(Vec<RawValue>),
    /// Ordered object member occurrences, without last-wins normalization.
    Object(Vec<(String, RawValue)>),
}

/// Certainty of one localized fact, independent of lint selection and findings.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "certainty", rename_all = "snake_case")]
pub enum Fact<T> {
    /// A usable value with original provenance.
    Usable {
        /// Interpreted value.
        value: T,
        /// Original observations.
        origins: Vec<Location>,
    },
    /// Closed enumeration establishes absence.
    Absent {
        /// Parent observations establishing absence.
        origins: Vec<Location>,
    },
    /// Observed evidence cannot supply the required value kind.
    Malformed {
        /// Original malformed observations.
        origins: Vec<Location>,
    },
    /// Multiple occurrences prevent a unique interpretation.
    Ambiguous {
        /// Every conflicting occurrence.
        origins: Vec<Location>,
    },
    /// Open or missing evidence cannot establish a value or absence.
    Unavailable {
        /// Explanation of the missing evidence.
        reason: String,
        /// Available observations surrounding the gap.
        origins: Vec<Location>,
    },
}

impl<T> Fact<T> {
    /// Original observations relevant to this fact, including invalid occurrences.
    pub fn origins(&self) -> &[Location] {
        match self {
            Self::Usable { origins, .. }
            | Self::Absent { origins }
            | Self::Malformed { origins }
            | Self::Ambiguous { origins }
            | Self::Unavailable { origins, .. } => origins,
        }
    }
}

/// Effective protocol and metadata at one version; raw values preserve unsupported fields.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ProtocolMetadata {
    /// Governing protocol, including same-commit updates regardless of action ordering.
    pub protocol: Fact<RawValue>,
    /// Governing metadata, independently qualified from protocol certainty.
    pub metadata: Fact<RawValue>,
}

/// Predecessor evidence distinguishes initial absence from unavailable history.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", content = "state", rename_all = "snake_case")]
pub enum PrecedingState {
    /// The selected version is zero, with known initial absence.
    Bootstrap,
    /// The immediately preceding commit is available; its individual facts may remain uncertain.
    At(ProtocolMetadata),
    /// The immediate predecessor is unavailable.
    Unavailable,
}

/// Whole-commit facts shared by independently selected checking groups.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct VersionEnvironment {
    /// Evaluation target, distinct from each fact's evidence origins.
    pub version: u64,
    /// State before the target commit.
    pub preceding: PrecedingState,
    /// Resulting governing protocol and metadata.
    pub effective: ProtocolMetadata,
    /// All original target action member occurrences, including duplicates and malformed payloads.
    pub actions: Vec<ActionOccurrence>,
    /// Whether all target action lines were classified.
    pub enumeration_closed: bool,
    /// Original target parent locations, usable for absent-action diagnostics.
    pub origins: Vec<Location>,
}

/// One original action occurrence; no reconciliation or deduplication is applied.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ActionOccurrence {
    /// Zero-based member ordinal within the original JSONL line.
    pub ordinal: usize,
    /// Literal original action name.
    pub name: String,
    /// Original parsed value, retaining duplicate nested members.
    pub value: RawValue,
    /// Original action origin.
    pub origin: Location,
}

/// Parsed witnesses and the selected commit, without per-version file or domain state.
pub(super) struct Prepared<'a> {
    pub commits: Vec<CommitEvidence<'a>>,
    pub sources: Vec<Source>,
}

/// Original inputs remain borrowed so their optional storage clocks and source identities survive.
pub(super) struct CommitSource<'a> {
    pub raw: &'a RawCommit,
    pub parsed: Vec<(Location, RawValue)>,
    pub origins: Vec<Location>,
    pub unclassified: Vec<(Location, String)>,
    pub enumeration_closed: bool,
}

/// One version's original occurrences and shared whole-commit P&M, independent of lint selection.
/// Multiple sources retain their own optional clocks; none is selected as the version's clock.
pub(super) struct CommitEvidence<'a> {
    pub version: u64,
    pub sources: Vec<CommitSource<'a>>,
    pub actions: Vec<Arc<ActionOccurrence>>,
    pub preceding: PrecedingEvidence,
    pub effective: GoverningEvidence,
    pub enumeration_closed: bool,
}

/// Independently qualified P&M, sharing original actions and inherited facts across versions.
#[derive(Clone)]
pub(super) struct GoverningEvidence {
    pub protocol: Arc<Fact<Arc<ActionOccurrence>>>,
    pub metadata: Arc<Fact<Arc<ActionOccurrence>>>,
}

/// Immediate predecessor P&M, with initial absence distinct from a missing version.
pub(super) enum PrecedingEvidence {
    Bootstrap,
    At(GoverningEvidence),
    Unavailable,
}

impl CommitEvidence<'_> {
    /// Creates an owned selected-version view for the bounded evaluators.
    pub fn environment(&self) -> VersionEnvironment {
        VersionEnvironment {
            version: self.version,
            preceding: match &self.preceding {
                PrecedingEvidence::Bootstrap => PrecedingState::Bootstrap,
                PrecedingEvidence::At(pm) => PrecedingState::At(pm.materialize()),
                PrecedingEvidence::Unavailable => PrecedingState::Unavailable,
            },
            effective: self.effective.materialize(),
            actions: self.actions.iter().map(|a| a.as_ref().clone()).collect(),
            enumeration_closed: self.enumeration_closed,
            origins: self
                .sources
                .iter()
                .flat_map(|s| s.origins.clone())
                .collect(),
        }
    }
}

impl GoverningEvidence {
    fn materialize(&self) -> ProtocolMetadata {
        ProtocolMetadata {
            protocol: materialize(&self.protocol),
            metadata: materialize(&self.metadata),
        }
    }
}

pub(super) fn prepare(commits: &[RawCommit], target: u64) -> Prepared<'_> {
    let mut ordered: BTreeMap<u64, Vec<&RawCommit>> = BTreeMap::new();
    for commit in commits.iter().filter(|c| c.version <= target) {
        ordered.entry(commit.version).or_default().push(commit);
    }
    for commits in ordered.values_mut() {
        commits.sort_by(|a, b| {
            (&a.source, &a.bytes, a.last_modified).cmp(&(&b.source, &b.bytes, b.last_modified))
        });
    }
    let mut pm = GoverningEvidence {
        protocol: Arc::new(Fact::Absent {
            origins: Vec::new(),
        }),
        metadata: Arc::new(Fact::Absent {
            origins: Vec::new(),
        }),
    };
    let mut expected = Some(0);
    let mut sources = Vec::new();
    let mut evidence = Vec::new();
    for (version, commits) in ordered {
        let contiguous = expected == Some(version);
        if !contiguous {
            pm = GoverningEvidence {
                protocol: Arc::new(unavailable("missing preceding history")),
                metadata: Arc::new(unavailable("missing preceding history")),
            };
        }
        let preceding = if version == 0 {
            PrecedingEvidence::Bootstrap
        } else if contiguous {
            PrecedingEvidence::At(pm.clone())
        } else {
            PrecedingEvidence::Unavailable
        };
        let unique = commits.len() == 1;
        let mut commit = CommitEvidence {
            version,
            sources: Vec::new(),
            actions: Vec::new(),
            preceding,
            effective: pm.clone(),
            enumeration_closed: unique,
        };
        for (occurrence, raw) in commits.into_iter().enumerate() {
            let mut source = CommitSource {
                raw,
                parsed: Vec::new(),
                origins: Vec::new(),
                unclassified: Vec::new(),
                enumeration_closed: true,
            };
            parse_source(
                &mut source,
                occurrence,
                unique,
                &mut commit.actions,
                &mut sources,
            );
            commit.enumeration_closed &= source.enumeration_closed;
            commit.sources.push(source);
        }
        let origins: Vec<_> = commit
            .sources
            .iter()
            .flat_map(|s| s.origins.clone())
            .collect();
        pm.protocol = update(
            "protocol",
            pm.protocol,
            &commit.actions,
            &origins,
            commit.enumeration_closed,
        );
        pm.metadata = update(
            "metaData",
            pm.metadata,
            &commit.actions,
            &origins,
            commit.enumeration_closed,
        );
        commit.effective = pm.clone();
        expected = version.checked_add(1);
        evidence.push(commit);
    }
    Prepared {
        commits: evidence,
        sources,
    }
}

fn parse_source(
    source: &mut CommitSource<'_>,
    occurrence: usize,
    unique: bool,
    actions: &mut Vec<Arc<ActionOccurrence>>,
    sources: &mut Vec<Source>,
) {
    let mut offset = 0;
    let mut lines: Vec<_> = source.raw.bytes.split_inclusive(|b| *b == b'\n').collect();
    if lines.is_empty() {
        lines.push(&[]);
    }
    for (index, line) in lines.into_iter().enumerate() {
        let id = SourceId {
            version: source.raw.version,
            source: source.raw.source.clone(),
            occurrence,
            first_line: index + 1,
            byte_offset: offset,
        };
        let origin = Location {
            source: id.clone(),
            path: Vec::new(),
            unique,
            span: Some(ByteSpan {
                start: 0,
                end: line.len(),
            }),
        };
        offset += line.len();
        sources.push(Source {
            id,
            bytes: line.to_vec(),
        });
        source.origins.push(origin.clone());
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let parsed = serde_json::from_slice::<RawValue>(line);
        if let Ok(value) = &parsed {
            source.parsed.push((origin.clone(), value.clone()));
        }
        match parsed {
            Ok(RawValue::Object(members)) if !members.is_empty() => {
                let known_count = members
                    .iter()
                    .filter(|(name, _)| known_action(name))
                    .count();
                if known_count > 1 {
                    source.unclassified.push((
                        origin.clone(),
                        "multiple known actions in one original line".into(),
                    ));
                }
                for (ordinal, (name, value)) in members.into_iter().enumerate() {
                    let mut action_origin = origin.clone();
                    action_origin.path.push(PathSegment::Key(name.clone()));
                    action_origin.unique &= known_count <= 1;
                    actions.push(Arc::new(ActionOccurrence {
                        ordinal,
                        name,
                        value,
                        origin: action_origin,
                    }));
                }
            }
            Ok(_) => source
                .unclassified
                .push((origin, "expected a nonempty action object".into())),
            Err(error) => source.unclassified.push((origin, error.to_string())),
        }
    }
    source.enumeration_closed = source.unclassified.is_empty();
}

fn materialize(fact: &Fact<Arc<ActionOccurrence>>) -> Fact<RawValue> {
    match fact {
        Fact::Usable { value, origins } => Fact::Usable {
            value: value.value.clone(),
            origins: origins.clone(),
        },
        Fact::Absent { origins } => Fact::Absent {
            origins: origins.clone(),
        },
        Fact::Malformed { origins } => Fact::Malformed {
            origins: origins.clone(),
        },
        Fact::Ambiguous { origins } => Fact::Ambiguous {
            origins: origins.clone(),
        },
        Fact::Unavailable { reason, origins } => Fact::Unavailable {
            reason: reason.clone(),
            origins: origins.clone(),
        },
    }
}

pub(super) fn field(value: &Fact<RawValue>, key: &str) -> Fact<RawValue> {
    match value {
        Fact::Usable {
            value: RawValue::Object(members),
            origins,
        } => {
            let values: Vec<_> = members.iter().filter(|(k, _)| k == key).collect();
            let mut located = origins.to_vec();
            if !values.is_empty() {
                for origin in &mut located {
                    if values.len() == 1 {
                        origin.path.push(PathSegment::Key(key.into()));
                    } else {
                        origin.unique = false;
                    }
                }
            }
            match values.as_slice() {
                [] => Fact::Absent { origins: located },
                [(_, value)] => Fact::Usable {
                    value: value.clone(),
                    origins: located,
                },
                _ => Fact::Ambiguous { origins: located },
            }
        }
        Fact::Usable { origins, .. } | Fact::Malformed { origins } => Fact::Malformed {
            origins: origins.clone(),
        },
        Fact::Absent { origins } => Fact::Absent {
            origins: origins.clone(),
        },
        Fact::Ambiguous { origins } => Fact::Ambiguous {
            origins: origins.clone(),
        },
        Fact::Unavailable { reason, origins } => Fact::Unavailable {
            reason: reason.clone(),
            origins: origins.clone(),
        },
    }
}

fn update(
    name: &str,
    prior: Arc<Fact<Arc<ActionOccurrence>>>,
    actions: &[Arc<ActionOccurrence>],
    origins: &[Location],
    closed: bool,
) -> Arc<Fact<Arc<ActionOccurrence>>> {
    let updates: Vec<_> = actions.iter().filter(|a| a.name == name).collect();
    let update_origins: Vec<_> = updates.iter().map(|a| a.origin.clone()).collect();
    Arc::new(if updates.len() > 1 {
        Fact::Ambiguous {
            origins: update_origins,
        }
    } else if !closed {
        Fact::Unavailable {
            reason: "unclassified or ambiguous original action lines".into(),
            origins: origins.into(),
        }
    } else {
        match updates.first() {
            Some(action) if matches!(action.value, RawValue::Object(_)) => Fact::Usable {
                value: Arc::clone(action),
                origins: update_origins,
            },
            Some(_) => Fact::Malformed {
                origins: update_origins,
            },
            None => match prior.as_ref() {
                Fact::Absent { .. } => Fact::Absent {
                    origins: origins.into(),
                },
                _ => return prior,
            },
        }
    })
}

fn unavailable<T>(reason: &str) -> Fact<T> {
    Fact::Unavailable {
        reason: reason.into(),
        origins: Vec::new(),
    }
}

fn known_action(name: &str) -> bool {
    matches!(
        name,
        "protocol"
            | "metaData"
            | "commitInfo"
            | "add"
            | "remove"
            | "cdc"
            | "txn"
            | "domainMetadata"
            | "sidecar"
            | "checkpointMetadata"
    )
}

impl<'de> Deserialize<'de> for RawValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(RawVisitor)
    }
}

struct RawVisitor;
impl<'de> Visitor<'de> for RawVisitor {
    type Value = RawValue;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an original JSON value")
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(RawValue::Null)
    }
    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Self::Value, E> {
        Ok(RawValue::Bool(v))
    }
    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
        Ok(RawValue::Number(v.into()))
    }
    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
        Ok(RawValue::Number(v.into()))
    }
    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
        Number::from_f64(v)
            .map(RawValue::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }
    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(RawValue::String(v.into()))
    }
    fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
        Ok(RawValue::String(v))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::new();
        while let Some(v) = seq.next_element()? {
            values.push(v);
        }
        Ok(RawValue::Array(values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::new();
        while let Some(v) = map.next_entry()? {
            values.push(v);
        }
        Ok(RawValue::Object(values))
    }
}

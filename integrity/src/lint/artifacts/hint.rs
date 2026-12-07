//! Prepares original hint claims, canonical MD5 inputs and exact-instance operands.

use std::collections::BTreeMap;
use std::sync::Arc;

use delta_kernel::arrow::array::StructArray;
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine::arrow_conversion::TryIntoKernel;
use delta_kernel::schema::{DataType as KernelType, StructType};
use serde::Deserialize;

use crate::lint::metadata::{Kind, Node};

use md5::{Digest, Md5};

use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Fact, Location, RawValue};

use super::claims::{self, Document, Issue};

pub(in crate::lint) struct Hint {
    pub(in crate::lint) origin: Location,
    pub(in crate::lint) amt: bool,
    pub(super) version: Fact<u64>,
    pub(in crate::lint) size: Fact<u64>,
    pub(super) parts: Fact<u32>,
    pub(in crate::lint) size_in_bytes: Fact<u64>,
    pub(in crate::lint) num_add_files: Fact<u64>,
    pub(super) checksum: Fact<String>,
    pub(super) v2_path: Fact<String>,
    pub(in crate::lint) v2_size: Fact<u64>,
    pub(in crate::lint) v2_modified: Fact<u64>,
    pub(super) schema: Fact<StructType>,
    pub(super) embedded: Node,
    pub(in crate::lint) issues: Vec<Issue>,
    digest: Fact<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SchemaClaim {
    checkpoint_schema: Option<StructType>,
}

pub(super) fn prepare(bytes: &[u8], origin: Location) -> Hint {
    let mut document = Document::parse(bytes, origin.clone());
    let amt = !matches!(document.field("amtCheckpoint"), Fact::Absent { .. });
    if amt {
        let version = document.typed(
            "version",
            false,
            "nonnegative Long version",
            claims::unsigned,
        );
        let unavailable = || Fact::Unavailable {
            reason: "AMT semantics excluded".into(),
            origins: vec![origin.clone()],
        };
        return Hint {
            origin: origin.clone(),
            amt,
            version,
            size: unavailable(),
            parts: Fact::Unavailable {
                reason: "AMT semantics excluded".into(),
                origins: vec![origin.clone()],
            },
            size_in_bytes: unavailable(),
            num_add_files: unavailable(),
            checksum: Fact::Absent {
                origins: vec![origin.clone()],
            },
            v2_path: Fact::Absent {
                origins: vec![origin.clone()],
            },
            v2_size: unavailable(),
            v2_modified: unavailable(),
            schema: Fact::Absent {
                origins: vec![origin.clone()],
            },
            embedded: Node {
                fact: Fact::Unavailable {
                    reason: "AMT semantics excluded".into(),
                    origins: vec![origin.clone()],
                },
                subject: claims::subject(&origin, &[]),
            },
            digest: Fact::Unavailable {
                reason: "AMT semantics excluded".into(),
                origins: vec![origin],
            },
            issues: document.issues,
        };
    }
    let version = document.typed(
        "version",
        true,
        "nonnegative Long version",
        claims::unsigned,
    );
    let size = document.typed(
        "size",
        true,
        "nonnegative Long action count",
        claims::unsigned,
    );
    let parts = document.typed("parts", false, "positive Int part count", |value| {
        claims::unsigned(value)
            .and_then(|value| u32::try_from(value).ok())
            .filter(|value| *value > 0 && *value <= i32::MAX as u32)
    });
    let size_in_bytes = document.typed(
        "sizeInBytes",
        false,
        "nonnegative Long bytes",
        claims::unsigned,
    );
    let num_add_files = document.typed(
        "numOfAddFiles",
        false,
        "nonnegative Long count",
        claims::unsigned,
    );
    let checksum = document.typed(
        "checksum",
        false,
        "32 hexadecimal MD5 characters",
        |value| {
            claims::string(value).filter(|value| {
                value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        },
    );
    document.typed(
        "tags",
        false,
        "string-string tags map or null",
        |value| match value {
            RawValue::Null => Some(()),
            RawValue::Object(members)
                if members
                    .iter()
                    .all(|(_, value)| matches!(value, RawValue::String(_))) =>
            {
                Some(())
            }
            _ => None,
        },
    );
    document.typed("v2Checkpoint", false, "V2 checkpoint object", |value| {
        matches!(value, RawValue::Object(_)).then_some(())
    });
    let v2 = document.field("v2Checkpoint");
    let mut nested = Document {
        origin: v2
            .origins()
            .first()
            .cloned()
            .unwrap_or_else(|| origin.clone()),
        root: v2,
        issues: Vec::new(),
    };
    let v2_present = !matches!(nested.root, Fact::Absent { .. });
    let (v2_path, v2_size, v2_modified) = v2_fields(&mut nested, v2_present);
    if matches!(nested.root, Fact::Ambiguous { .. }) {
        if let Fact::Usable {
            value: RawValue::Object(members),
            ..
        } = &document.root
        {
            for (ordinal, (key, value)) in members.iter().enumerate() {
                if key != "v2Checkpoint" {
                    continue;
                }
                let mut parent = document.origin.clone();
                parent.path.push(crate::lint::PathSegment::Key(key.clone()));
                parent.unique = false;
                let mut alternative = Document {
                    root: Fact::Usable {
                        value: value.clone(),
                        origins: vec![parent.clone()],
                    },
                    origin: parent,
                    issues: Vec::new(),
                };
                v2_fields(&mut alternative, true);
                embedded_source(&alternative.root, &mut alternative.issues);
                claims::prefix_ordinals(&mut alternative.issues, &[ordinal]);
                document.issues.extend(alternative.issues);
            }
        }
    } else {
        embedded_source(&nested.root, &mut nested.issues);
        document.issues.extend(nested.issues);
    }
    let schema = schema_claim(bytes, &mut document);
    let embedded = prepare_embedded(bytes, &document.root, &origin);
    let digest = if document
        .issues
        .iter()
        .any(|issue| issue.expected == "unique JSON object key")
    {
        Fact::Ambiguous {
            origins: vec![origin.clone()],
        }
    } else if !integer_lexemes_supported(bytes) {
        Fact::Unavailable {
            reason:
                "numeric MD5 canonicalization outside exact signed-integer spelling is unverified"
                    .into(),
            origins: vec![origin.clone()],
        }
    } else if let Fact::Usable { value, .. } = &document.root {
        let mut leaves = BTreeMap::new();
        canonical_leaves(value, "", &mut leaves);
        let text = leaves
            .into_iter()
            .map(|(path, value)| format!("{path}={value}"))
            .collect::<Vec<_>>()
            .join(",");
        Fact::Usable {
            value: format!("{:x}", Md5::digest(text.as_bytes())),
            origins: vec![origin.clone()],
        }
    } else {
        Fact::Malformed {
            origins: vec![origin.clone()],
        }
    };
    Hint {
        amt,
        origin,
        version,
        size,
        parts,
        size_in_bytes,
        num_add_files,
        checksum,
        v2_path,
        v2_size,
        v2_modified,
        schema,
        embedded,
        issues: document.issues,
        digest,
    }
}

/// Compares an optional original claim against a qualified checked measurement.
pub(in crate::lint) fn compare_number(
    fact: &Fact<u64>,
    expected: Option<u64>,
    hint: &Hint,
    key: &str,
    run: &mut RuleRun<'_>,
) {
    if matches!(fact, Fact::Absent { .. }) {
        return;
    }
    let subject = claims::subject(&hint.origin, &[key]);
    match (fact, expected) {
        (Fact::Usable { value, origins }, Some(expected)) => {
            if *value != expected {
                run.violation(
                    subject.clone(),
                    origins,
                    "claim equals exact checkpoint instance",
                    format!("{key}: claimed {value}, measured {expected}"),
                );
            }
            run.finish_subject(subject, Disposition::Evaluated);
        }
        _ => run.block(
            subject,
            fact.origins(),
            format!("{key} exact checkpoint population unavailable"),
        ),
    }
}

/// Compares a present schema claim against original checkpoint declarations.
pub(in crate::lint) fn compare_schema(
    hint: &Hint,
    cp: &super::Checkpoint,
    artifacts: &[super::Artifact],
    decoded: &[super::Decoded],
    run: &mut RuleRun<'_>,
) {
    if matches!(hint.schema, Fact::Absent { .. }) {
        return;
    }
    let Fact::Usable {
        value: expected,
        origins,
    } = &hint.schema
    else {
        run.block(
            claims::subject(&hint.origin, &["checkpointSchema"]),
            hint.schema.origins(),
            "hint schema is unavailable or ambiguous",
        );
        return;
    };
    for index in &cp.roots {
        let subject = claims::subject(
            &hint.origin,
            &["checkpointSchema", &artifacts[*index].source],
        );
        let actual = decoded
            .iter()
            .find(|decoded| decoded.artifact == *index)
            .and_then(|decoded| decoded.batches.first())
            .filter(|_| artifacts[*index].source.ends_with(".parquet"))
            .and_then(|batch| {
                let schema: Result<StructType, _> = batch.schema().try_into_kernel();
                schema.ok()
            });
        let Some(actual) = actual else {
            run.block(
                subject,
                origins,
                "faithful logical root footer schema unavailable",
            );
            continue;
        };
        let mut witnesses = origins.clone();
        witnesses.push(artifacts[*index].origin());
        if &actual != expected && schema_shape(expected, &actual) {
            run.block(
                subject,
                &witnesses,
                "Arrow-only schema cannot establish faithful embedded metadata equivalence",
            );
            continue;
        }
        if &actual != expected {
            run.violation(
                subject.clone(),
                &witnesses,
                "hint schema equals exact root's logical footer schema",
                "checkpointSchema differs from root".into(),
            );
        }
        run.finish_subject(subject, Disposition::Evaluated);
    }
}

/// Compares supplied embedded actions against the named original checkpoint root.
pub(in crate::lint) fn compare_embedded(
    hint: &Hint,
    cp: &super::Checkpoint,
    run: &mut RuleRun<'_>,
) {
    for (field, sidecars) in [("nonFileActions", false), ("sidecarFiles", true)] {
        let collection = hint.embedded.field(field);
        if collection.absent() {
            continue;
        }
        if !collection.kind(Kind::Array) {
            collection.block(run, "embedded hint collection unavailable");
            continue;
        }
        for item in collection.elements() {
            let entries = if sidecars {
                vec![("sidecar".into(), item.clone())]
            } else {
                item.members()
            };
            for (name, node) in entries {
                let candidates: Vec<_> = cp
                    .actions
                    .iter()
                    .filter(|action| action.name == name)
                    .filter(|action| match name.as_str() {
                        "sidecar" => {
                            action.node.field("path").string() == node.field("path").string()
                        }
                        "txn" => {
                            action.node.field("appId").string() == node.field("appId").string()
                        }
                        "domainMetadata" => {
                            action.node.field("domain").string() == node.field("domain").string()
                        }
                        _ => true,
                    })
                    .collect();
                match candidates.as_slice() {
                    [actual] => super::compare::compare_action(&name, &actual.node, &node, run),
                    [] if cp.complete => node.violation(
                        run,
                        "embedded member from exact checkpoint root",
                        "embedded hint member is not in root",
                    ),
                    _ => node.block(
                        run,
                        "embedded action correspondence is unavailable or ambiguous",
                    ),
                }
            }
        }
    }
}

pub(in crate::lint) fn resolve_reference<'a>(
    hint: &Hint,
    checkpoints: &'a [super::Checkpoint],
    artifacts: &[super::Artifact],
    _decoded: &[super::Decoded],
    run: &mut RuleRun<'_>,
) -> Option<&'a super::Checkpoint> {
    if hint.amt {
        run.block(
            claims::subject(&hint.origin, &[]),
            std::slice::from_ref(&hint.origin),
            "AMT checkpoint hint semantics are outside this inspection scope",
        );
        return None;
    }
    let Fact::Usable { value: version, .. } = &hint.version else {
        run.block(
            claims::subject(&hint.origin, &["version"]),
            hint.version.origins(),
            "named checkpoint version unavailable",
        );
        return None;
    };
    let candidates: Vec<_> = checkpoints
        .iter()
        .filter(|cp| cp.version == *version)
        .filter(|cp| match &hint.v2_path {
            Fact::Absent { .. } => true,
            Fact::Usable { value, .. } => cp.roots.iter().any(|index| {
                artifacts[*index].file.location.path().rsplit('/').next() == Some(value.as_str())
                    || artifacts[*index].source == *value
            }),
            _ => false,
        })
        .filter(|cp| match &hint.parts {
            Fact::Usable { value, .. } => cp.roots.len() == *value as usize,
            Fact::Absent { .. } => cp.roots.len() == 1,
            _ => false,
        })
        .collect();
    let [cp] = candidates.as_slice() else {
        run.block(
            claims::subject(&hint.origin, &["version"]),
            hint.version.origins(),
            "hint must identify one available exact checkpoint instance",
        );
        return None;
    };
    Some(*cp)
}

/// Resolves qualified original MD5 operands and preserves unsupported canonicalization gaps.
pub(in crate::lint) fn checksum_operands(
    hint: &Hint,
    run: &mut RuleRun<'_>,
    check: impl Fn(&str, &str, &mut crate::lint::visit::typed::Diagnostics<'_, '_>),
) {
    let subject = claims::subject(&hint.origin, &["checksum"]);
    match (&hint.checksum, &hint.digest) {
        (Fact::Absent { .. }, _) => run.finish_subject(subject, Disposition::Inapplicable),
        (
            Fact::Usable {
                value: expected,
                origins,
            },
            Fact::Usable { value: actual, .. },
        ) => {
            let node = Node {
                subject: subject.clone(),
                fact: Fact::Absent {
                    origins: origins.clone(),
                },
            };
            check(
                expected,
                actual,
                &mut crate::lint::visit::typed::Diagnostics::from_prepared(&node, &node, run),
            );
            run.finish_subject(subject, Disposition::Evaluated);
        }
        (_, Fact::Unavailable { reason, .. }) => {
            run.block(subject, hint.checksum.origins(), reason)
        }
        _ => run.block(
            subject,
            hint.checksum.origins(),
            "hint checksum or canonicalization is unavailable or ambiguous",
        ),
    }
}

fn canonical_leaves(value: &RawValue, path: &str, leaves: &mut BTreeMap<String, String>) {
    match value {
        RawValue::Object(members) => {
            for (key, value) in members {
                if path.is_empty() && key == "checksum" {
                    continue;
                }
                let segment = quote(key);
                let child = if path.is_empty() {
                    segment
                } else {
                    format!("{path}+{segment}")
                };
                canonical_leaves(value, &child, leaves);
            }
        }
        RawValue::Array(values) => {
            for (index, value) in values.iter().enumerate() {
                let child = if path.is_empty() {
                    index.to_string()
                } else {
                    format!("{path}+{index}")
                };
                canonical_leaves(value, &child, leaves);
            }
        }
        RawValue::String(value) => {
            leaves.insert(path.into(), quote(value));
        }
        RawValue::Number(value) => {
            leaves.insert(path.into(), value.to_string());
        }
        RawValue::Bool(value) => {
            leaves.insert(path.into(), value.to_string());
        }
        RawValue::Null => {
            leaves.insert(path.into(), "null".into());
        }
    }
}

fn quote(value: &str) -> String {
    let mut encoded = String::from("\"");
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded.push('"');
    encoded
}

fn integer_lexemes_supported(bytes: &[u8]) -> bool {
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => {
                index += 1;
                while index < bytes.len() && bytes[index] != b'"' {
                    if bytes[index] == b'\\' {
                        index += 1;
                    }
                    index += 1;
                }
                index += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = index;
                while index < bytes.len() && b"0123456789eE+-.".contains(&bytes[index]) {
                    index += 1;
                }
                let Ok(text) = std::str::from_utf8(&bytes[start..index]) else {
                    return false;
                };
                if text
                    .parse::<i64>()
                    .ok()
                    .is_none_or(|value| value.to_string() != text)
                {
                    return false;
                }
            }
            _ => index += 1,
        }
    }
    true
}

fn schema_claim(bytes: &[u8], document: &mut Document) -> Fact<StructType> {
    let fact = document.field("checkpointSchema");
    match fact {
        Fact::Absent { origins } => Fact::Absent { origins },
        Fact::Ambiguous { origins } => Fact::Ambiguous { origins },
        Fact::Usable { origins, .. } => {
            let nested_duplicates = document.issues.iter().any(|issue| {
                issue.origin.path.first()
                    == Some(&crate::lint::PathSegment::Key("checkpointSchema".into()))
                    && issue.expected == "unique JSON object key"
            });
            if nested_duplicates {
                return Fact::Ambiguous { origins };
            }
            match serde_json::from_slice::<SchemaClaim>(bytes)
                .ok()
                .and_then(|claim| claim.checkpoint_schema)
            {
                Some(value) => Fact::Usable { value, origins },
                None => {
                    document.issues.push(claims::issue(
                        &origins[0],
                        &[],
                        "canonical StructType checkpoint schema",
                        "unreadable checkpointSchema",
                    ));
                    Fact::Malformed { origins }
                }
            }
        }
        other => Fact::Unavailable {
            reason: "hint source unavailable".into(),
            origins: other.origins().to_vec(),
        },
    }
}

fn prepare_embedded(bytes: &[u8], root: &Fact<RawValue>, origin: &Location) -> Node {
    let typed = crate::lint::structure::action_schema().and_then(|canonical| {
        let non_file = Field::new(
            "nonFileActions",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::Struct(canonical.fields().clone()),
                true,
            ))),
            true,
        );
        let mut fields = vec![non_file];
        if let Ok(sidecar) = canonical.field_with_name("sidecar") {
            fields.push(Field::new(
                "sidecarFiles",
                DataType::List(Arc::new(Field::new(
                    "element",
                    sidecar.data_type().clone(),
                    true,
                ))),
                true,
            ));
        }
        let schema = Schema::new(vec![Field::new(
            "v2Checkpoint",
            DataType::Struct(fields.into()),
            true,
        )]);
        crate::lint::structure::read_line(bytes, Arc::new(schema))
    });
    if let (Ok(batch), Fact::Usable { value, .. }) = (&typed, root)
        && let Some(node) = Node::from_document(
            Arc::new(StructArray::from(batch.clone())),
            0,
            value,
            origin.clone(),
        )
    {
        return node.field("v2Checkpoint");
    }
    Node {
        fact: Fact::Unavailable {
            reason: "standard reader rejected embedded hint actions".into(),
            origins: vec![origin.clone()],
        },
        subject: claims::subject(origin, &["v2Checkpoint"]),
    }
}

fn v2_fields(nested: &mut Document, v2_present: bool) -> (Fact<String>, Fact<u64>, Fact<u64>) {
    let v2_path = nested.typed(
        "path",
        v2_present,
        "checkpoint root path string",
        claims::string,
    );
    let v2_size = nested.typed(
        "sizeInBytes",
        v2_present,
        "nonnegative Long root bytes",
        claims::unsigned,
    );
    let v2_modified = nested.typed(
        "modificationTime",
        false,
        "nonnegative Long root mtime",
        claims::unsigned,
    );
    for key in ["nonFileActions", "sidecarFiles"] {
        nested.typed(
            key,
            false,
            "array of embedded action objects",
            |value| match value {
                RawValue::Array(values)
                    if values
                        .iter()
                        .all(|value| matches!(value, RawValue::Object(_))) =>
                {
                    Some(())
                }
                _ => None,
            },
        );
    }
    (v2_path, v2_size, v2_modified)
}

fn embedded_source(root: &Fact<RawValue>, issues: &mut Vec<Issue>) {
    let Fact::Usable {
        value: RawValue::Object(members),
        origins,
    } = root
    else {
        return;
    };
    let Some(parent) = origins.first() else {
        return;
    };
    for (field_ordinal, (field, value)) in members.iter().enumerate() {
        let RawValue::Array(values) = value else {
            continue;
        };
        for (index, value) in values.iter().enumerate() {
            let mut origin = parent.clone();
            origin.path.extend([
                crate::lint::PathSegment::Key(field.clone()),
                crate::lint::PathSegment::Index(index),
            ]);
            origin.unique &= members.iter().filter(|(key, _)| key == field).count() == 1;
            if field == "sidecarFiles" {
                let mut children = claims::action_issues("sidecar", value, origin, index);
                claims::prefix_ordinals(&mut children, &[field_ordinal]);
                issues.extend(children);
            } else if field == "nonFileActions"
                && let RawValue::Object(actions) = value
            {
                if actions.len() != 1 {
                    let mut issue = claims::issue(
                        &origin,
                        &[],
                        "one embedded action",
                        "action envelope cardinality differs",
                    );
                    issue.subject = crate::lint::Subject::Occurrence(crate::lint::EvidenceRef {
                        origin: origin.clone(),
                        ordinals: vec![field_ordinal, index],
                    });
                    issues.push(issue);
                }
                for (ordinal, (name, value)) in actions.iter().enumerate() {
                    let mut origin = origin.clone();
                    origin
                        .path
                        .push(crate::lint::PathSegment::Key(name.clone()));
                    origin.unique &= actions.iter().filter(|(key, _)| key == name).count() == 1;
                    let start = issues.len();
                    if matches!(
                        name.as_str(),
                        "add" | "remove" | "cdc" | "commitInfo" | "sidecar"
                    ) {
                        let mut issue = claims::issue(
                            &origin,
                            &[],
                            "non-file checkpoint action",
                            "forbidden cached action",
                        );
                        issue.subject =
                            crate::lint::Subject::Occurrence(crate::lint::EvidenceRef {
                                origin: origin.clone(),
                                ordinals: vec![ordinal],
                            });
                        issues.push(issue);
                    }
                    if name == "protocol" {
                        issues.extend(claims::feature_issues(value, &origin, ordinal));
                    }
                    issues.extend(claims::action_issues(name, value, origin, ordinal));
                    claims::prefix_ordinals(&mut issues[start..], &[field_ordinal, index]);
                }
            }
        }
    }
}

fn schema_shape(left: &StructType, right: &StructType) -> bool {
    left.fields().len() == right.fields().len()
        && left.fields().all(|field| {
            right.field(field.name()).is_some_and(|other| {
                field.is_nullable() == other.is_nullable()
                    && type_shape(field.data_type(), other.data_type())
            })
        })
}

fn type_shape(left: &KernelType, right: &KernelType) -> bool {
    match (left, right) {
        (KernelType::Struct(left), KernelType::Struct(right)) => schema_shape(left, right),
        (KernelType::Array(left), KernelType::Array(right)) => {
            left.contains_null == right.contains_null
                && type_shape(&left.element_type, &right.element_type)
        }
        (KernelType::Map(left), KernelType::Map(right)) => {
            left.value_contains_null == right.value_contains_null
                && type_shape(&left.key_type, &right.key_type)
                && type_shape(&left.value_type, &right.value_type)
        }
        _ => left == right,
    }
}

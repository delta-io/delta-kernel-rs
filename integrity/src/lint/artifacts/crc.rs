//! Prepares CRC claims and qualified numeric, collection and histogram comparisons.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::lint::metadata::{Kind, Node};
use delta_kernel::arrow::array::{RecordBatch, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};

use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, Fact, Location, RawValue};

use super::claims::{self, Document, Issue};

pub(super) const OPTIONAL: &[&str] = &[
    "txnId",
    "setTransactions",
    "domainMetadata",
    "fileSizeHistogram",
    "allFiles",
    "numDeletedRecordsOpt",
    "numDeletionVectorsOpt",
    "deletedRecordCountsHistogramOpt",
];

pub(in crate::lint) struct Crc {
    pub(in crate::lint) origin: Location,
    pub(super) counts: BTreeMap<&'static str, Fact<u64>>,
    pub(super) txn_id: Fact<String>,
    pub(super) ict: Fact<u64>,
    pub(in crate::lint) absent_optional: Vec<&'static str>,
    pub(in crate::lint) issues: Vec<Issue>,
    pub(super) actions: Node,
    pub(super) collections: BTreeMap<&'static str, Fact<()>>,
    pub(super) file_histograms: Vec<FileHistogram>,
    pub(super) histogram_ambiguous: bool,
    pub(super) deleted_histogram: Fact<Vec<u64>>,
}

pub(super) struct FileHistogram {
    pub name: &'static str,
    pub boundaries: Fact<Vec<u64>>,
    pub counts: Fact<Vec<u64>>,
    pub bytes: Fact<Vec<u64>>,
}

pub(super) fn prepare(bytes: &[u8], origin: Location) -> Crc {
    let mut document = Document::parse(bytes, origin.clone());
    let mut counts = BTreeMap::new();
    for key in ["tableSizeBytes", "numFiles", "numMetadata", "numProtocol"] {
        let fact = if matches!(key, "numMetadata" | "numProtocol") {
            document.typed(key, true, "exactly one action", |value| {
                claims::unsigned(value).filter(|value| *value == 1)
            })
        } else {
            document.typed(key, true, "nonnegative Long", claims::unsigned)
        };
        counts.insert(key, fact);
    }
    for key in ["numDeletedRecordsOpt", "numDeletionVectorsOpt"] {
        counts.insert(
            key,
            document.typed(key, false, "nonnegative Long", claims::unsigned),
        );
    }
    for key in ["metadata", "protocol"] {
        document.typed(key, true, "action object", |value| {
            matches!(value, RawValue::Object(_)).then_some(())
        });
    }
    let txn_id = document.typed("txnId", false, "transaction id string", claims::string);
    let ict = document.typed(
        "inCommitTimestampOpt",
        false,
        "nonnegative Long ICT",
        claims::unsigned,
    );
    let mut collections = BTreeMap::new();
    for key in ["allFiles", "setTransactions", "domainMetadata"] {
        collections.insert(
            key,
            document.typed(key, false, "array of action objects", |value| match value {
                RawValue::Array(values)
                    if values
                        .iter()
                        .all(|value| matches!(value, RawValue::Object(_))) =>
                {
                    Some(())
                }
                _ => None,
            }),
        );
    }
    let absent_optional = OPTIONAL
        .iter()
        .copied()
        .filter(|key| {
            matches!(document.field(key), Fact::Absent { .. })
                && (*key != "fileSizeHistogram"
                    || matches!(document.field("histogramOpt"), Fact::Absent { .. }))
        })
        .collect();
    source_actions(&mut document);
    for issue in &mut document.issues {
        if issue.expected == "unique JSON object key" {
            issue.kind = crate::lint::DiagnosticKind::Blocked;
        }
    }
    let actions = prepare_actions(bytes, &document.root, &origin);
    let file_histograms: Vec<_> = ["fileSizeHistogram", "histogramOpt"]
        .into_iter()
        .filter_map(|name| prepare_histogram(&mut document, name))
        .collect();
    let histogram_ambiguous = match file_histograms.as_slice() {
        [left, right] => {
            !same_array(&left.boundaries, &right.boundaries)
                || !same_array(&left.counts, &right.counts)
                || !same_array(&left.bytes, &right.bytes)
        }
        _ => false,
    };
    let deleted_histogram = deleted_histogram(&mut document);
    Crc {
        actions,
        collections,
        file_histograms,
        histogram_ambiguous,
        deleted_histogram,
        origin,
        counts,
        txn_id,
        ict,
        absent_optional,
        issues: document.issues,
    }
}

/// Checks supplied histogram totals independently of any reconstructed expected state.
pub(in crate::lint) fn histogram_totals(crc: &Crc, run: &mut RuleRun<'_>) {
    for histogram in &crc.file_histograms {
        for (field, values, total) in [
            ("fileCounts", &histogram.counts, "numFiles"),
            ("totalBytes", &histogram.bytes, "tableSizeBytes"),
        ] {
            if let Some(total) = crc.counts.get(total) {
                supplied_total(values, total, &crc.origin, &[histogram.name, field], run);
            }
        }
    }
    if let Some(total) = crc.counts.get("numFiles") {
        supplied_total(
            &crc.deleted_histogram,
            total,
            &crc.origin,
            &["deletedRecordCountsHistogramOpt", "deletedRecordCounts"],
            run,
        );
    }
}

/// Whether independent replay reached this CRC filename version, retaining a gap otherwise.
pub(in crate::lint) fn at_version(
    crc: &Crc,
    state: &super::replay::State,
    run: &mut RuleRun<'_>,
) -> bool {
    if state.version != Some(crc.origin.source.version) {
        run.block(
            claims::subject(&crc.origin, &[]),
            std::slice::from_ref(&crc.origin),
            "original commit at the CRC's own version is unavailable",
        );
        return false;
    }
    true
}

/// Resolves ICT activation, source presence and independently qualified current-commit operands.
pub(in crate::lint) fn ict_operands(
    crc: &Crc,
    state: &super::replay::State,
    run: &mut RuleRun<'_>,
    presence: impl Fn(bool, bool, &mut crate::lint::visit::typed::Diagnostics<'_, '_>),
    compare: impl Fn(u64, u64, &mut crate::lint::visit::typed::Diagnostics<'_, '_>),
) {
    let configuration = state.metadata.field("configuration");
    let enabled = configuration.field("delta.enableInCommitTimestamps");
    let enabled = if !configuration.kind(Kind::Object) {
        None
    } else if enabled.absent() {
        Some(false)
    } else {
        enabled
            .string()
            .and_then(|value| value.parse::<bool>().ok())
    };
    let subject = claims::subject(&crc.origin, &["inCommitTimestampOpt"]);
    let present = !matches!(crc.ict, Fact::Absent { .. });
    let Some(enabled) = enabled else {
        run.block(
            subject,
            if present {
                crc.ict.origins()
            } else {
                enabled_origins(state)
            },
            "ICT applicability unavailable from independent metadata",
        );
        return;
    };
    let node = Node {
        subject,
        fact: Fact::Absent {
            origins: crc.ict.origins().to_vec(),
        },
    };
    presence(
        enabled,
        present,
        &mut crate::lint::visit::typed::Diagnostics::from_prepared(&node, &node, run),
    );
    if enabled && present {
        let original = state.commit_info.field("inCommitTimestamp");
        let expected = original
            .integer()
            .and_then(|v| u64::try_from(v).ok())
            .map(|value| Fact::Usable {
                value,
                origins: original.origins().to_vec(),
            })
            .unwrap_or_else(|| Fact::Unavailable {
                reason: "original commit ICT unavailable".into(),
                origins: original.origins().to_vec(),
            });
        with_claim(
            &crc.ict,
            &expected,
            &crc.origin,
            "inCommitTimestampOpt",
            run,
            |actual, expected, d| compare(*actual, *expected, d),
        );
    }
}

/// Compares supplied bins against checked independent state at the same version.
pub(in crate::lint) fn histograms(
    crc: &Crc,
    summary: &super::replay::Summary,
    run: &mut RuleRun<'_>,
) {
    if crc.histogram_ambiguous {
        let origins: Vec<_> = crc
            .file_histograms
            .iter()
            .flat_map(|histogram| {
                histogram
                    .boundaries
                    .origins()
                    .iter()
                    .chain(histogram.counts.origins())
                    .chain(histogram.bytes.origins())
                    .cloned()
            })
            .collect();
        run.block(
            claims::subject(&crc.origin, &["fileSizeHistogram"]),
            &origins,
            "canonical and legacy histogram aliases disagree or cannot be uniquely compared",
        );
    }
    for histogram in crc
        .file_histograms
        .iter()
        .filter(|_| !crc.histogram_ambiguous)
    {
        if let (
            Fact::Usable {
                value: boundaries, ..
            },
            Fact::Usable {
                value: sizes,
                origins,
            },
        ) = (&histogram.boundaries, &summary.file_sizes)
        {
            if boundaries.first() == Some(&0) && boundaries.windows(2).all(|p| p[0] < p[1]) {
                let mut counts = Some(vec![0u64; boundaries.len()]);
                let mut bytes = Some(vec![0u64; boundaries.len()]);
                for (size, count) in sizes {
                    let bin = boundaries.partition_point(|start| start <= size) - 1;
                    counts = counts.and_then(|mut counts| {
                        counts[bin] = counts[bin].checked_add(*count)?;
                        Some(counts)
                    });
                    bytes = bytes.and_then(|mut bytes| {
                        bytes[bin] = bytes[bin].checked_add(size.checked_mul(*count)?)?;
                        Some(bytes)
                    });
                }
                let expected = |value| match value {
                    Some(value) => Fact::Usable {
                        value,
                        origins: origins.clone(),
                    },
                    None => Fact::Unavailable {
                        reason: "histogram sum overflow".into(),
                        origins: origins.clone(),
                    },
                };
                compare_fact(
                    &histogram.counts,
                    &expected(counts),
                    &crc.origin,
                    &format!("{}.fileCounts", histogram.name),
                    run,
                );
                compare_fact(
                    &histogram.bytes,
                    &expected(bytes),
                    &crc.origin,
                    &format!("{}.totalBytes", histogram.name),
                    run,
                );
            }
        } else {
            run.block(
                claims::subject(&crc.origin, &["fileSizeHistogram"]),
                std::slice::from_ref(&crc.origin),
                "file histogram requires qualified bins and independent file sizes",
            );
        }
    }
    if !matches!(crc.deleted_histogram, Fact::Absent { .. }) {
        let expected = match &summary.dv_histogram {
            Fact::Usable { value, origins } => Fact::Usable {
                value: value.to_vec(),
                origins: origins.clone(),
            },
            other => Fact::Unavailable {
                reason: "independent DV histogram unavailable".into(),
                origins: other.origins().to_vec(),
            },
        };
        compare_fact(
            &crc.deleted_histogram,
            &expected,
            &crc.origin,
            "deletedRecordCountsHistogramOpt",
            run,
        );
    }
}

/// Compares every supplied live-file identity against qualified independent state.
pub(in crate::lint) fn files(crc: &Crc, state: &super::replay::State, run: &mut RuleRun<'_>) {
    if matches!(crc.collections.get("allFiles"), Some(Fact::Absent { .. })) {
        return;
    }
    let collection = crc.actions.field("allFiles");
    if collection.absent() {
        return;
    }
    if !collection.kind(crate::lint::metadata::Kind::Array) {
        collection.block(run, "present allFiles collection is not qualified");
        return;
    }
    let mut seen = BTreeMap::new();
    let mut members_bound = true;
    for node in collection.elements() {
        let Some(key) = super::actions::file_key(&node) else {
            members_bound = false;
            node.block(run, "allFiles identity unavailable");
            continue;
        };
        *seen.entry(key.clone()).or_insert(0usize) += 1;
        if let Some(expected) = state.files.get(&key) {
            super::compare::compare_action("add", expected, &node, run);
        } else if state.files_closed {
            node.violation(
                run,
                "live add from independently replayed state",
                "unexpected CRC allFiles identity",
            );
        } else {
            node.block(
                run,
                "allFiles membership requires closed independent history",
            );
        }
    }
    for (key, count) in &seen {
        if *count > 1 {
            collection.violation(
                run,
                "unique live add identity in allFiles",
                format!("duplicate {key:?}"),
            );
        }
    }
    if state.files_closed && members_bound {
        for (key, node) in state.files.iter() {
            if !seen.contains_key(key) {
                let mut origins = collection.origins().to_vec();
                origins.extend_from_slice(node.origins());
                run.violation(
                    collection.subject.clone(),
                    &origins,
                    "complete CRC allFiles collection",
                    format!("missing {key:?}"),
                );
            }
        }
    } else {
        collection.block(
            run,
            "allFiles completeness requires closed independent history",
        );
    }
}

/// Compares a supplied keyed collection with its independently qualified population.
pub(in crate::lint) fn keyed_collection(
    crc: &Crc,
    field: &str,
    action: &str,
    key: &str,
    expected: (&BTreeMap<String, Node>, bool),
    retain_all: bool,
    run: &mut RuleRun<'_>,
) {
    let (expected, closed) = expected;
    if matches!(crc.collections.get(field), Some(Fact::Absent { .. })) {
        return;
    }
    let collection = crc.actions.field(field);
    if collection.absent() {
        return;
    }
    if !collection.kind(crate::lint::metadata::Kind::Array) {
        collection.block(run, "present CRC collection is not qualified");
        return;
    }
    let mut seen = BTreeMap::new();
    let mut members_bound = true;
    for node in collection.elements() {
        let id = node.field(key);
        let Some(id) = id.string() else {
            members_bound = false;
            node.block(run, "CRC collection key unavailable");
            continue;
        };
        *seen.entry(id.to_owned()).or_insert(0usize) += 1;
        if action == "domainMetadata" && node.field("removed").boolean() == Some(true) {
            node.violation(run, "live domain metadata", "CRC contains domain tombstone");
        }
        if let Some(original) = expected.get(id) {
            super::compare::compare_action(action, original, &node, run);
        } else if closed {
            node.violation(
                run,
                "member from independently replayed state",
                "unexpected CRC member",
            );
        } else {
            node.block(
                run,
                "CRC collection membership requires closed independent history",
            );
        }
    }
    for (id, count) in &seen {
        if *count > 1 {
            collection.violation(run, "unique CRC collection keys", format!("duplicate {id}"));
        }
    }
    if closed && members_bound {
        for (id, original) in expected {
            if !seen.contains_key(id) {
                let mut origins = collection.origins().to_vec();
                origins.extend_from_slice(original.origins());
                if action == "domainMetadata" && original.field("removed").boolean() == Some(true) {
                    continue;
                }
                if !original.kind(crate::lint::metadata::Kind::Object)
                    || (action == "domainMetadata" && original.field("removed").boolean().is_none())
                {
                    run.block(
                        collection.subject.clone(),
                        &origins,
                        "latest original collection member unavailable",
                    );
                    continue;
                }
                if !retain_all {
                    run.block(
                        collection.subject.clone(),
                        &origins,
                        "transaction expiry cutoff is unavailable",
                    );
                    continue;
                }
                run.violation(
                    collection.subject.clone(),
                    &origins,
                    "complete CRC collection",
                    format!("missing {id}"),
                );
            }
        }
    } else {
        collection.block(
            run,
            "CRC collection completeness requires closed independent history",
        );
    }
}

/// Supplies independently qualified numeric claims without conflating absent optional evidence.
pub(in crate::lint) fn number_claims(
    crc: &Crc,
    summary: &super::replay::Summary,
    run: &mut RuleRun<'_>,
    check: impl Fn(&str, u64, u64, &mut crate::lint::visit::typed::Diagnostics<'_, '_>),
) {
    for (key, expected) in [
        ("tableSizeBytes", &summary.total_size),
        ("numFiles", &summary.num_files),
        ("numDeletedRecordsOpt", &summary.num_deleted_records),
        ("numDeletionVectorsOpt", &summary.num_deletion_vectors),
    ] {
        if let Some(actual) = crc.counts.get(key) {
            if matches!(actual, Fact::Absent { .. }) && key.ends_with("Opt") {
                continue;
            }
            with_claim(
                actual,
                expected,
                &crc.origin,
                key,
                run,
                |actual, expected, d| check(key, *actual, *expected, d),
            );
        }
    }
}

/// Resolves only the original current-commit transaction id for a present CRC claim.
pub(in crate::lint) fn transaction_id(
    crc: &Crc,
    state: &super::replay::State,
    run: &mut RuleRun<'_>,
) {
    if !matches!(crc.txn_id, Fact::Absent { .. }) {
        let original = state.commit_info.field("txnId");
        let expected = original
            .string()
            .map(|value| Fact::Usable {
                value: value.to_owned(),
                origins: original.origins().to_vec(),
            })
            .unwrap_or_else(|| Fact::Unavailable {
                reason: "original commit transaction id unavailable".into(),
                origins: original.origins().to_vec(),
            });
        compare_fact(&crc.txn_id, &expected, &crc.origin, "txnId", run);
    }
}

/// Whether an optional histogram population was actually supplied in this CRC.
pub(in crate::lint) fn has_histograms(crc: &Crc) -> bool {
    !crc.file_histograms.is_empty() || !matches!(crc.deleted_histogram, Fact::Absent { .. })
}

/// Whether any optional keyed or file collection was supplied in this CRC.
pub(in crate::lint) fn has_collections(crc: &Crc) -> bool {
    !crc.collections
        .values()
        .all(|fact| matches!(fact, Fact::Absent { .. }))
}

/// Retention-dependent omission needs independently qualified absent configuration.
pub(in crate::lint) fn transaction_omission_known(state: &super::replay::State) -> bool {
    state.metadata.field("configuration").kind(Kind::Object)
        && state
            .metadata
            .field("configuration")
            .field("delta.setTransactionRetentionDuration")
            .absent()
}

/// Resolves independent and retained P&M operands without requiring either whole action.
pub(in crate::lint) fn governing_pairs(
    crc: &Crc,
    original: &super::replay::State,
    run: &mut RuleRun<'_>,
    compare: impl Fn(&str, &Node, &Node, &mut RuleRun<'_>),
) {
    compare(
        "protocol",
        &original.protocol,
        &crc.actions.field("protocol"),
        run,
    );
    compare(
        "metaData",
        &original.metadata,
        &crc.actions.field("metadata"),
        run,
    );
}

fn unsigned_array(value: &RawValue) -> Option<Vec<u64>> {
    let RawValue::Array(values) = value else {
        return None;
    };
    values.iter().map(claims::unsigned).collect()
}

fn prepare_histogram(document: &mut Document, name: &'static str) -> Option<FileHistogram> {
    document.typed(name, false, "histogram object", |value| {
        matches!(value, RawValue::Object(_)).then_some(())
    });
    let fact = document.field(name);
    if matches!(fact, Fact::Ambiguous { .. }) {
        histogram_alternatives(document, name);
    }
    if matches!(fact, Fact::Absent { .. }) {
        return None;
    }
    let origin = fact
        .origins()
        .first()
        .cloned()
        .unwrap_or_else(|| document.origin.clone());
    let mut nested = Document {
        root: fact,
        origin,
        issues: Vec::new(),
    };
    let boundaries = nested.typed(
        "sortedBinBoundaries",
        true,
        "nonnegative Long array",
        unsigned_array,
    );
    let counts = nested.typed("fileCounts", true, "nonnegative Long array", unsigned_array);
    let bytes = nested.typed("totalBytes", true, "nonnegative Long array", unsigned_array);
    if let Fact::Usable { value, origins } = &boundaries {
        if value.first() != Some(&0) || value.windows(2).any(|pair| pair[0] >= pair[1]) {
            nested.issues.push(claims::issue(
                &origins[0],
                &[],
                "strictly increasing bin boundaries starting at zero",
                "invalid boundaries",
            ));
        }
        for array in [&counts, &bytes] {
            if let Fact::Usable {
                value: other,
                origins,
            } = array
                && value.len() != other.len()
            {
                nested.issues.push(claims::issue(
                    &origins[0],
                    &[],
                    "array length matching sortedBinBoundaries",
                    "histogram length differs",
                ));
            }
        }
    }
    document.issues.extend(nested.issues);
    Some(FileHistogram {
        name,
        boundaries,
        counts,
        bytes,
    })
}

fn deleted_histogram(document: &mut Document) -> Fact<Vec<u64>> {
    document.typed(
        "deletedRecordCountsHistogramOpt",
        false,
        "histogram object",
        |value| matches!(value, RawValue::Object(_)).then_some(()),
    );
    let fact = document.field("deletedRecordCountsHistogramOpt");
    if matches!(fact, Fact::Ambiguous { .. }) {
        histogram_alternatives(document, "deletedRecordCountsHistogramOpt");
    }
    if matches!(fact, Fact::Absent { .. }) {
        return Fact::Absent {
            origins: fact.origins().to_vec(),
        };
    }
    let origin = fact
        .origins()
        .first()
        .cloned()
        .unwrap_or_else(|| document.origin.clone());
    let mut nested = Document {
        root: fact,
        origin,
        issues: Vec::new(),
    };
    let counts = nested.typed(
        "deletedRecordCounts",
        true,
        "ten nonnegative Long bins",
        |value| unsigned_array(value).filter(|values| values.len() == 10),
    );
    document.issues.extend(nested.issues);
    counts
}

fn prepare_actions(bytes: &[u8], root: &Fact<RawValue>, origin: &Location) -> Node {
    let result = crate::lint::structure::action_schema()
        .map_err(|error| error.to_string())
        .and_then(|canonical| {
            let mut fields = Vec::new();
            for (name, action) in [("metadata", "metaData"), ("protocol", "protocol")] {
                if let Ok(field) = canonical.field_with_name(action) {
                    fields.push(Field::new(name, field.data_type().clone(), true));
                }
            }
            for (name, action) in [
                ("allFiles", "add"),
                ("setTransactions", "txn"),
                ("domainMetadata", "domainMetadata"),
            ] {
                if let Ok(field) = canonical.field_with_name(action) {
                    fields.push(Field::new(
                        name,
                        DataType::List(Arc::new(Field::new(
                            "element",
                            field.data_type().clone(),
                            true,
                        ))),
                        true,
                    ));
                }
            }
            let schema = Arc::new(Schema::new(fields));
            crate::lint::structure::read_line(bytes, schema.clone())
                .map_err(|error| error.to_string())
                .or_else(|error| {
                    let mut fields = Vec::new();
                    let mut columns = Vec::new();
                    for name in ["metadata", "protocol"] {
                        if let Ok(array) = crate::lint::metadata::prepare::metadata_projection(
                            bytes, name, &schema,
                        ) {
                            fields.push(Field::new(name, array.data_type().clone(), true));
                            columns.push(array);
                        }
                    }
                    if columns.is_empty() {
                        return Err(error);
                    }
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                        .map_err(|error| error.to_string())
                })
        });
    if let (Ok(batch), Fact::Usable { value, .. }) = (&result, root)
        && let Some(node) = Node::from_document(
            Arc::new(StructArray::from(batch.clone())),
            0,
            value,
            origin.clone(),
        )
    {
        let metadata = crate::lint::metadata::prepare::metadata_documents(node.field("metadata"));
        return node.with_documents_from(&metadata);
    }
    Node {
        fact: Fact::Unavailable {
            reason: format!(
                "canonical CRC action reader unavailable: {:?}",
                result.err()
            ),
            origins: vec![origin.clone()],
        },
        subject: claims::subject(origin, &[]),
    }
}

fn with_claim<T>(
    actual: &Fact<T>,
    expected: &Fact<T>,
    origin: &Location,
    key: &str,
    run: &mut RuleRun<'_>,
    check: impl Fn(&T, &T, &mut crate::lint::visit::typed::Diagnostics<'_, '_>),
) {
    let path = match key {
        "fileSizeHistogram.fileCounts" => vec!["fileSizeHistogram", "fileCounts"],
        "fileSizeHistogram.totalBytes" => vec!["fileSizeHistogram", "totalBytes"],
        "histogramOpt.fileCounts" => vec!["histogramOpt", "fileCounts"],
        "histogramOpt.totalBytes" => vec!["histogramOpt", "totalBytes"],
        _ => vec![key],
    };
    let subject = claims::subject(origin, &path);
    match (actual, expected) {
        (
            Fact::Usable {
                value: actual,
                origins,
            },
            Fact::Usable {
                value: expected,
                origins: previous,
            },
        ) => {
            let mut all = origins.clone();
            all.extend_from_slice(previous);
            let node = Node {
                subject: subject.clone(),
                fact: Fact::Absent { origins: all },
            };
            check(
                actual,
                expected,
                &mut crate::lint::visit::typed::Diagnostics::from_prepared(&node, &node, run),
            );
            run.finish_subject(subject, Disposition::Evaluated);
        }
        _ => {
            let mut origins = actual.origins().to_vec();
            origins.extend_from_slice(expected.origins());
            run.block(
                subject,
                &origins,
                format!("{key} comparison requires qualified claim and independent state"),
            );
        }
    }
}

fn compare_fact<T: PartialEq + std::fmt::Debug>(
    actual: &Fact<T>,
    expected: &Fact<T>,
    origin: &Location,
    key: &str,
    run: &mut RuleRun<'_>,
) {
    with_claim(actual, expected, origin, key, run, |actual, expected, d| {
        if actual != expected {
            d.violation_here(
                "claim equals independently replayed original state",
                format!("{key}: claimed {actual:?}, replayed {expected:?}"),
            );
        }
    });
}

fn enabled_origins(state: &super::replay::State) -> &[Location] {
    state.metadata.origins()
}

fn source_actions(document: &mut Document) {
    let Fact::Usable {
        value: RawValue::Object(members),
        ..
    } = &document.root
    else {
        return;
    };
    for (ordinal, (key, value)) in members.iter().enumerate() {
        let mut origin = document.origin.clone();
        origin.path.push(crate::lint::PathSegment::Key(key.clone()));
        origin.unique &= members.iter().filter(|(name, _)| name == key).count() == 1;
        match key.as_str() {
            "metadata" | "protocol" => {
                let name = if key == "metadata" {
                    "metaData"
                } else {
                    "protocol"
                };
                if name == "protocol" {
                    document
                        .issues
                        .extend(claims::feature_issues(value, &origin, ordinal));
                }
                document
                    .issues
                    .extend(claims::action_issues(name, value, origin, ordinal));
            }
            "allFiles" | "setTransactions" | "domainMetadata" => {
                let name = match key.as_str() {
                    "allFiles" => "add",
                    "setTransactions" => "txn",
                    _ => "domainMetadata",
                };
                if let RawValue::Array(values) = value {
                    for (index, value) in values.iter().enumerate() {
                        let mut origin = origin.clone();
                        origin.path.push(crate::lint::PathSegment::Index(index));
                        let mut issues = claims::action_issues(name, value, origin, index);
                        claims::prefix_ordinals(&mut issues, &[ordinal]);
                        document.issues.extend(issues);
                    }
                }
            }
            _ => {}
        }
    }
}

fn same_array(left: &Fact<Vec<u64>>, right: &Fact<Vec<u64>>) -> bool {
    match (left, right) {
        (Fact::Usable { value: left, .. }, Fact::Usable { value: right, .. }) => left == right,
        _ => false,
    }
}

fn histogram_alternatives(document: &mut Document, name: &'static str) {
    let Fact::Usable {
        value: RawValue::Object(fields),
        ..
    } = &document.root
    else {
        return;
    };
    let mut issues = Vec::new();
    for (ordinal, (key, value)) in fields
        .iter()
        .enumerate()
        .filter(|(_, (key, _))| key == name)
    {
        let mut origin = document.origin.clone();
        origin.unique = false;
        let mut alternative = Document {
            root: Fact::Usable {
                value: RawValue::Object(vec![(key.clone(), value.clone())]),
                origins: vec![origin.clone()],
            },
            origin,
            issues: Vec::new(),
        };
        if name == "deletedRecordCountsHistogramOpt" {
            deleted_histogram(&mut alternative);
        } else {
            prepare_histogram(&mut alternative, name);
        }
        for issue in &mut alternative.issues {
            issue.origin.unique = false;
            match &mut issue.subject {
                crate::lint::Subject::Occurrence(evidence)
                | crate::lint::Subject::ActionField {
                    action: evidence, ..
                } => {
                    evidence.origin.unique = false;
                    evidence.ordinals.insert(0, ordinal);
                }
                _ => {}
            }
        }
        issues.extend(alternative.issues);
    }
    document.issues.extend(issues);
}

fn supplied_total(
    bins: &Fact<Vec<u64>>,
    total: &Fact<u64>,
    origin: &Location,
    path: &[&str],
    run: &mut RuleRun<'_>,
) {
    if let (
        Fact::Usable {
            value: bins,
            origins,
        },
        Fact::Usable {
            value: total,
            origins: other,
        },
    ) = (bins, total)
    {
        let sum = bins
            .iter()
            .try_fold(0_u64, |sum, value| sum.checked_add(*value));
        let mut origins = origins.clone();
        origins.extend_from_slice(other);
        let subject = claims::subject(origin, path);
        if sum != Some(*total) {
            run.violation(
                subject.clone(),
                &origins,
                "histogram sum equals supplied CRC total",
                format!("sum {sum:?}, supplied total {total}"),
            );
        }
        run.finish_subject(subject, crate::lint::Disposition::Evaluated);
    }
}

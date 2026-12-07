use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use delta_kernel::arrow::array::{Array, ArrayRef, RecordBatch, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use delta_kernel::arrow::json::ReaderBuilder;

use super::kernel_view::KernelView;
use super::node::{Document, Node, Value, qualify};
use super::source::{self, SourceFacts};
use super::view::View;
use super::{Fact, PathSegment, Subject};
use crate::lint::ActionOccurrence;
use crate::lint::EvidenceRef;
use crate::lint::facts::CommitEvidence;

pub(in crate::lint) type Actions = BTreeMap<Subject, Node>;

/// Recovers independent P&M fields through the canonical Arrow projection reader.
pub(in crate::lint) fn metadata_projection(
    line: &[u8],
    name: &str,
    canonical: &Schema,
) -> Result<ArrayRef, String> {
    let field = canonical
        .field_with_name(name)
        .map_err(|error| error.to_string())?;
    let schema = Arc::new(Schema::new(vec![field.clone()]));
    match read_action(line, name, &schema)? {
        View::Arrow { array, .. } => Ok(array),
        _ => Err("canonical action projection is unavailable".into()),
    }
}

/// Prepares embedded metadata documents with the artifact's qualified cell identities.
pub(in crate::lint) fn metadata_documents(mut node: Node) -> Node {
    let mut documents = BTreeMap::new();
    collect_native_documents(&node, &mut documents, &mut Vec::new());
    if let Fact::Usable { value, .. } = &mut node.fact {
        value.documents = Arc::new(documents);
    }
    node
}

pub(super) fn actions(commits: &[CommitEvidence<'_>], source: &SourceFacts<'_>) -> Actions {
    let canonical = super::super::structure::action_schema().map_err(|error| error.to_string());
    let projections: BTreeMap<_, _> = canonical
        .as_ref()
        .map(|schema| {
            schema
                .fields()
                .iter()
                .map(|field| {
                    (
                        field.name().clone(),
                        Arc::new(Schema::new(vec![field.clone()])),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let info_schemas = canonical
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|schema| commit_info_schemas(schema));
    let restore_schema = canonical
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|schema| operation_parameters_schema(schema, "version"));
    let write_schema = canonical
        .as_ref()
        .map_err(Clone::clone)
        .and_then(|schema| operation_parameters_schema(schema, "mode"));
    let mut prepared = BTreeMap::new();
    for commit in commits {
        let mut by_source: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for action in &commit.actions {
            by_source
                .entry(action.origin.source.clone())
                .or_default()
                .push(action);
        }
        for original in &commit.sources {
            for (origin, _) in &original.parsed {
                let Some(relevant) = by_source.get(&origin.source) else {
                    continue;
                };
                let start = origin.source.byte_offset;
                let len = origin.span.as_ref().map_or(0, |span| span.end - span.start);
                let line = original.raw.bytes.get(start..start + len);
                // Malformed multi-action lines must not make unrelated action projections fail.
                let mut typed = BTreeMap::new();
                let mut occurrences: BTreeMap<_, Vec<_>> = BTreeMap::new();
                for action in relevant {
                    occurrences
                        .entry(action.name.as_str())
                        .or_default()
                        .push(action.origin.clone());
                    typed.entry(action.name.as_str()).or_insert_with(|| {
                        let line =
                            line.ok_or_else(|| "original line range unavailable".to_owned())?;
                        if action.name == "commitInfo" {
                            return read_projections(
                                line,
                                "commitInfo",
                                info_schemas.as_ref().map_err(Clone::clone)?,
                            );
                        }
                        let schema = projections.get(&action.name).ok_or_else(|| {
                            canonical.as_ref().err().cloned().unwrap_or_else(|| {
                                "action is outside the canonical Arrow schema".into()
                            })
                        })?;
                        read_action(line, &action.name, schema)
                    });
                }
                for action in relevant {
                    let raw = source::Node::action(action);
                    let mut documents = BTreeMap::new();
                    if is_metadata(&action.name) {
                        collect_documents(&raw, source, &mut documents);
                    }
                    let value = typed.get(action.name.as_str()).map_or_else(
                        || Err("typed action is unavailable".to_owned()),
                        |value| value.as_ref().map_err(Clone::clone).cloned(),
                    );
                    let mut node = match value {
                        Ok(mut view) => {
                            if action.name == "commitInfo"
                                && !raw.field("operation").uncertain()
                                && let Some(line) = line
                            {
                                let schema = match view
                                    .field("operation")
                                    .and_then(|n| n.string().map(str::to_owned))
                                {
                                    Some(op) if op.trim().eq_ignore_ascii_case("RESTORE") => {
                                        restore_schema.as_ref().ok()
                                    }
                                    Some(op) if op.trim().eq_ignore_ascii_case("WRITE") => {
                                        write_schema.as_ref().ok()
                                    }
                                    _ => None,
                                };
                                view = supplemental(view, line, schema);
                            }
                            Node::present(view, raw, Arc::new(documents))
                        }
                        Err(reason) => Node {
                            fact: Fact::Unavailable {
                                reason: format!(
                                    "standard Arrow reader cannot supply action semantics: {reason}"
                                ),
                                origins: vec![action.origin.clone()],
                            },
                            subject: raw.subject,
                        },
                    };
                    if let Some(duplicates) = occurrences
                        .get(action.name.as_str())
                        .filter(|values| values.len() > 1)
                    {
                        // Repeated outer keys cannot be bound to their individual originals.
                        node.fact = Fact::Ambiguous {
                            origins: duplicates.clone(),
                        };
                    }
                    prepared.insert(action_subject(action), node);
                }
            }
        }
    }
    prepared
}

fn read_action(line: &[u8], name: &str, schema: &SchemaRef) -> Result<View, String> {
    let batch = match super::super::structure::read_line(line, schema.clone()) {
        Ok(batch) => batch,
        Err(error)
            if matches!(
                name,
                "add" | "remove" | "cdc" | "protocol" | "metaData" | "metadata"
            ) =>
        {
            let field = schema
                .field_with_name(name)
                .map_err(|error| error.to_string())?;
            let DataType::Struct(fields) = field.data_type() else {
                return Err(error.to_string());
            };
            let projections: Vec<_> = fields
                .iter()
                .filter(|field| {
                    matches!(name, "protocol" | "metaData" | "metadata")
                        || matches!(
                            field.name().as_str(),
                            "dataChange"
                                | "size"
                                | "path"
                                | "deletionVector"
                                | "baseRowId"
                                | "defaultRowCommitVersion"
                                | "extendedFileMetadata"
                                | "partitionValues"
                        )
                })
                .map(|projected| {
                    let projection = field
                        .clone()
                        .with_data_type(DataType::Struct(vec![projected.clone()].into()));
                    Arc::new(Schema::new(vec![projection]))
                })
                .collect();
            // Independent projections retain readable operands beside rejected siblings.
            match read_projections(line, name, &projections) {
                Ok(view) => return Ok(view),
                Err(_) if name == "cdc" => {
                    // Object presence is independent of every scalar in the CDC payload.
                    let presence = field
                        .clone()
                        .with_data_type(DataType::Struct(Default::default()));
                    super::super::structure::read_line(line, Arc::new(Schema::new(vec![presence])))
                        .map_err(|error| error.to_string())?
                }
                Err(error) => return Err(error.to_string()),
            }
        }
        Err(error) => return Err(error.to_string()),
    };
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| "action column is unavailable".to_owned())?;
    View::arrow(array.clone(), 0).ok_or_else(|| "action row is empty".to_owned())
}

fn is_metadata(action: &str) -> bool {
    matches!(
        action,
        "protocol" | "metaData" | "domainMetadata" | "txn" | "commitInfo"
    )
}

pub(super) fn action_subject(action: &ActionOccurrence) -> Subject {
    Subject::Occurrence(EvidenceRef {
        origin: action.origin.clone(),
        ordinals: vec![action.ordinal],
    })
}

pub(in crate::lint) fn action(actions: &Actions, original: &ActionOccurrence) -> Node {
    actions
        .get(&action_subject(original))
        .cloned()
        .unwrap_or_else(|| Node {
            fact: Fact::Unavailable {
                reason: "typed action is unavailable".into(),
                origins: vec![original.origin.clone()],
            },
            subject: action_subject(original),
        })
}

pub(in crate::lint) fn governing(
    actions: &Actions,
    fact: &Fact<Arc<ActionOccurrence>>,
    name: &str,
) -> Node {
    let subject = Subject::MetadataField(vec![PathSegment::Key(name.into())]);
    if let Fact::Usable { value, .. } = fact {
        return action(actions, value);
    }
    Node {
        fact: qualify(fact, |_| Value {
            view: View::Clock(0),
            qualification: None,
            documents: Arc::default(),
        }),
        subject,
    }
}

fn collect_documents(
    node: &source::Node,
    source: &SourceFacts<'_>,
    documents: &mut BTreeMap<Subject, Document>,
) {
    for (key, child) in node.members() {
        let parser = match key.as_str() {
            "schemaString" => Some(DocumentKind::Schema),
            "delta.invariants" => Some(DocumentKind::Invariant),
            "configuration" if node.field("domain").string() == Some("delta.rowTracking") => {
                Some(DocumentKind::RowTracking)
            }
            "configuration" if node.field("domain").string() == Some("delta.clustering") => {
                Some(DocumentKind::Clustering)
            }
            _ => None,
        };
        if let Some(parser) = parser {
            let embedded = source.embedded(&child);
            let origins = embedded.origins().to_vec();
            let fact = match child.string() {
                Some(text) => parse_document(text, parser).map_or_else(
                    |reason| Fact::Unavailable {
                        reason,
                        origins: origins.clone(),
                    },
                    |value| Fact::Usable {
                        value,
                        origins: origins.clone(),
                    },
                ),
                None => qualify(&embedded.fact, |_| View::Clock(0)),
            };
            let document = Document {
                qualification: super::qualification::Handle::prepare_typed(
                    &embedded,
                    match &fact {
                        Fact::Usable { value, .. } => Some(value),
                        _ => None,
                    },
                ),
                subject: embedded.subject.clone(),
                fact,
            };
            documents.insert(child.subject.clone(), document.clone());
            let qualified = node.field(&key);
            if !qualified.uncertain() {
                let source = source.embedded(&qualified);
                documents.insert(
                    qualified.subject,
                    Document {
                        subject: source.subject,
                        qualification: document.qualification,
                        fact: document.fact,
                    },
                );
            }
            collect_documents(&embedded, source, documents);
        } else {
            collect_documents(&child, source, documents);
        }
    }
    for child in node.elements() {
        collect_documents(&child, source, documents);
    }
}

#[derive(Clone, Copy)]
enum DocumentKind {
    Schema,
    Invariant,
    RowTracking,
    Clustering,
}

fn parse_document(text: &str, kind: DocumentKind) -> Result<View, String> {
    if matches!(kind, DocumentKind::Schema) {
        return KernelView::parse(text).map(View::Kernel).map_err(|reason| {
            format!("canonical Kernel schema reader cannot supply schema semantics: {reason}")
        });
    }
    let fields = match kind {
        DocumentKind::Invariant => vec![Field::new(
            "expression",
            DataType::Struct(vec![Field::new("expression", DataType::Utf8, true)].into()),
            true,
        )],
        DocumentKind::RowTracking => vec![Field::new("rowIdHighWaterMark", DataType::Int64, true)],
        DocumentKind::Clustering => vec![Field::new(
            "clusteringColumns",
            DataType::List(Arc::new(Field::new(
                "element",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            ))),
            true,
        )],
        DocumentKind::Schema => return Err("schema parser is unavailable".into()),
    };
    let mut reader = ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .build(Cursor::new(text.as_bytes()))
        .map_err(|error| error.to_string())?;
    let batch = reader
        .next()
        .ok_or_else(|| "embedded document has no typed row".to_owned())?
        .map_err(|error| error.to_string())?;
    batch_view(&batch)
}

pub(super) fn batch_view(batch: &RecordBatch) -> Result<View, String> {
    let array: ArrayRef = Arc::new(StructArray::from(batch.clone()));
    View::arrow(array, 0).ok_or_else(|| "typed document is empty".into())
}

pub(super) fn native_actions(
    batches: &[RecordBatch],
    version: u64,
) -> (Vec<(String, Node)>, Vec<source::Node>) {
    let mut actions = Vec::new();
    let mut schemas = Vec::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        let schema = batch.schema();
        let mut names = BTreeMap::new();
        for field in schema.fields() {
            *names.entry(field.name()).or_insert(0) += 1;
        }
        for row in 0..batch.num_rows() {
            for (column, field) in schema.fields().iter().enumerate() {
                if batch.column(column).is_null(row) {
                    continue;
                }
                let origin = crate::lint::Location {
                    source: crate::lint::SourceId {
                        version,
                        source: "native-arrow".into(),
                        occurrence: batch_index,
                        first_line: row + 1,
                        byte_offset: 0,
                    },
                    path: vec![PathSegment::Key(field.name().clone())],
                    unique: names.get(field.name()) == Some(&1),
                    span: None,
                };
                let view = View::Arrow {
                    array: batch.column(column).clone(),
                    row,
                };
                let qualification =
                    super::qualification::Handle::native(&view, std::slice::from_ref(&origin));
                let mut node = Node {
                    fact: Fact::Usable {
                        value: Value {
                            view,
                            qualification: Some(qualification),
                            documents: Arc::default(),
                        },
                        origins: vec![origin.clone()],
                    },
                    subject: Subject::Occurrence(EvidenceRef {
                        origin,
                        ordinals: vec![column],
                    }),
                };
                if !node.origins().iter().all(|origin| origin.unique) {
                    node.fact = Fact::Ambiguous {
                        origins: node.origins().to_vec(),
                    };
                }
                let mut documents = BTreeMap::new();
                if is_metadata(field.name()) {
                    collect_native_documents(&node, &mut documents, &mut schemas);
                }
                if let Fact::Usable { value, .. } = &mut node.fact {
                    value.documents = Arc::new(documents);
                }
                actions.push((field.name().clone(), node));
            }
        }
    }
    (actions, schemas)
}

fn collect_native_documents(
    node: &Node,
    documents: &mut BTreeMap<Subject, Document>,
    schemas: &mut Vec<source::Node>,
) {
    for (key, child) in node.members() {
        let kind = match key.as_str() {
            "schemaString" => Some(DocumentKind::Schema),
            "delta.invariants" => Some(DocumentKind::Invariant),
            "configuration" if node.field("domain").string() == Some("delta.rowTracking") => {
                Some(DocumentKind::RowTracking)
            }
            "configuration" if node.field("domain").string() == Some("delta.clustering") => {
                Some(DocumentKind::Clustering)
            }
            _ => None,
        };
        if let Some(kind) = kind {
            let Some(text) = child.string() else {
                continue;
            };
            let mut origins = child.origins().to_vec();
            for origin in &mut origins {
                origin.path.push(PathSegment::Embedded);
            }
            let raw = source::Node {
                fact: serde_json::from_str(text).map_or_else(
                    |_| Fact::Malformed {
                        origins: origins.clone(),
                    },
                    |value| Fact::Usable {
                        value,
                        origins: origins.clone(),
                    },
                ),
                subject: super::qualification::embedded_subject(&child.subject),
            };
            if matches!(kind, DocumentKind::Schema) {
                schemas.push(raw.clone());
            }
            let fact = parse_document(text, kind).map_or_else(
                |reason| Fact::Unavailable {
                    reason,
                    origins: origins.clone(),
                },
                |value| Fact::Usable {
                    value,
                    origins: origins.clone(),
                },
            );
            let document = Document {
                qualification: super::qualification::Handle::prepare_typed(
                    &raw,
                    match &fact {
                        Fact::Usable { value, .. } => Some(value),
                        _ => None,
                    },
                ),
                subject: raw.subject.clone(),
                fact,
            };
            documents.insert(child.subject.clone(), document.clone());
            let qualified = node.field(&key);
            documents.insert(
                qualified.subject.clone(),
                Document {
                    subject: super::qualification::embedded_subject(&qualified.subject),
                    ..document
                },
            );
            // Invariants are serialized strings inside the actual schema cell, not action JSON.
            collect_raw_native_documents(&raw, documents);
        } else {
            collect_native_documents(&child, documents, schemas);
        }
    }
    for child in node.elements() {
        collect_native_documents(&child, documents, schemas);
    }
}

fn collect_raw_native_documents(node: &source::Node, documents: &mut BTreeMap<Subject, Document>) {
    for (key, child) in node.members() {
        if key == "delta.invariants" {
            if let Some(text) = child.string() {
                let raw = child.embedded();
                let origins = raw.origins().to_vec();
                let fact = parse_document(text, DocumentKind::Invariant).map_or_else(
                    |reason| Fact::Unavailable {
                        reason,
                        origins: origins.clone(),
                    },
                    |value| Fact::Usable {
                        value,
                        origins: origins.clone(),
                    },
                );
                let document = Document {
                    qualification: super::qualification::Handle::prepare_typed(
                        &raw,
                        match &fact {
                            Fact::Usable { value, .. } => Some(value),
                            _ => None,
                        },
                    ),
                    subject: raw.subject.clone(),
                    fact,
                };
                documents.insert(child.subject.clone(), document.clone());
                let qualified = node.field(&key);
                documents.insert(
                    qualified.subject.clone(),
                    Document {
                        subject: super::qualification::embedded_subject(&qualified.subject),
                        ..document
                    },
                );
            }
        } else {
            collect_raw_native_documents(&child, documents);
        }
    }
    for child in node.elements() {
        collect_raw_native_documents(&child, documents);
    }
}

pub(super) fn guard_origins(commit: &CommitEvidence<'_>) -> Vec<crate::lint::Location> {
    let mut origins = Vec::new();
    for source in &commit.sources {
        if commit.sources.len() > 1 {
            origins.extend(source.origins.clone());
        }
        for (origin, _) in &source.unclassified {
            let actions: Vec<_> = commit
                .actions
                .iter()
                .filter(|action| action.origin.source == origin.source)
                .map(|action| action.origin.clone())
                .collect();
            if actions.is_empty() {
                origins.push(origin.clone());
            } else {
                origins.extend(actions);
            }
        }
    }
    origins
}

fn operation_parameters_schema(canonical: &Schema, key: &str) -> Result<SchemaRef, String> {
    let info = canonical
        .field_with_name("commitInfo")
        .map_err(|error| error.to_string())?;
    let DataType::Struct(fields) = info.data_type() else {
        return Err("canonical commitInfo is not a struct".into());
    };
    let parameters = fields
        .iter()
        .find(|field| field.name() == "operationParameters")
        .ok_or_else(|| "canonical operationParameters field is unavailable".to_owned())?;
    let DataType::Map(entries, _) = parameters.data_type() else {
        return Err("canonical operationParameters is not a map".into());
    };
    let DataType::Struct(entries) = entries.data_type() else {
        return Err("canonical map entries are unavailable".into());
    };
    let value = entries
        .get(1)
        .ok_or_else(|| "canonical map value is unavailable".to_owned())?;
    let version = Field::new(key, value.data_type().clone(), true);
    let parameters = parameters
        .as_ref()
        .clone()
        .with_data_type(DataType::Struct(vec![Arc::new(version)].into()));
    let info = info
        .clone()
        .with_data_type(DataType::Struct(vec![Arc::new(parameters)].into()));
    Ok(Arc::new(Schema::new(vec![info])))
}

fn commit_info_schemas(canonical: &Schema) -> Result<Vec<SchemaRef>, String> {
    let info = canonical
        .field_with_name("commitInfo")
        .map_err(|error| error.to_string())?;
    let DataType::Struct(fields) = info.data_type() else {
        return Err("canonical commitInfo is not a struct".into());
    };
    let mut projections: Vec<_> = fields
        .iter()
        .filter(|field| {
            matches!(
                field.name().as_str(),
                "operation" | "inCommitTimestamp" | "txnId"
            )
        })
        .cloned()
        .collect();
    projections.push(Arc::new(Field::new("dataChange", DataType::Boolean, true)));
    Ok(projections
        .into_iter()
        .map(|field| {
            let info = info
                .clone()
                .with_data_type(DataType::Struct(vec![field].into()));
            Arc::new(Schema::new(vec![info]))
        })
        .collect())
}

fn read_projections(line: &[u8], name: &str, schemas: &[SchemaRef]) -> Result<View, String> {
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let mut nulls = None;
    let mut errors = Vec::new();
    // Independent fields remain usable when another field rejects its typed projection.
    for schema in schemas {
        let info = match super::super::structure::read_line(line, schema.clone()) {
            Ok(batch) => {
                let Some(info) = batch
                    .column_by_name(name)
                    .and_then(|array| array.as_any().downcast_ref::<StructArray>())
                else {
                    continue;
                };
                info.clone()
            }
            Err(error) => match descriptor_projection(line, name, schema) {
                Ok(info) => info,
                Err(_) => {
                    errors.push(error.to_string());
                    continue;
                }
            },
        };
        if columns.is_empty() {
            nulls = info.nulls().cloned();
        }
        fields.extend(info.fields().iter().cloned());
        columns.extend(info.columns().iter().cloned());
    }
    if columns.is_empty() {
        return Err(format!(
            "{name} projections unavailable: {}",
            errors.join("; ")
        ));
    }
    let array =
        StructArray::try_new(fields.into(), columns, nulls).map_err(|error| error.to_string())?;
    View::arrow(Arc::new(array), 0).ok_or_else(|| format!("{name} row is empty"))
}

fn descriptor_projection(
    line: &[u8],
    name: &str,
    schema: &SchemaRef,
) -> Result<StructArray, String> {
    let action = schema
        .field_with_name(name)
        .map_err(|error| error.to_string())?;
    let DataType::Struct(fields) = action.data_type() else {
        return Err("action projection is not a struct".into());
    };
    let [descriptor] = fields.as_ref() else {
        return Err("descriptor projection needs one canonical field".into());
    };
    let DataType::Struct(children) = descriptor.data_type() else {
        return Err("descriptor projection is not a struct".into());
    };
    if descriptor.name() != "deletionVector" || children.len() < 2 {
        return Err("descriptor leaf cannot be projected further".into());
    }
    let schemas: Vec<_> = children
        .iter()
        .map(|child| {
            let descriptor = descriptor
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(vec![child.clone()].into()));
            let action = action
                .clone()
                .with_data_type(DataType::Struct(vec![Arc::new(descriptor)].into()));
            Arc::new(Schema::new(vec![action]))
        })
        .collect();
    let View::Arrow { array, .. } = read_projections(line, name, &schemas)? else {
        return Err("canonical descriptor leaves are unavailable".into());
    };
    let original = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| "descriptor parent is not a struct".to_owned())?;
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let mut nulls = None;
    for column in original.columns() {
        let Some(part) = column.as_any().downcast_ref::<StructArray>() else {
            continue;
        };
        if columns.is_empty() {
            nulls = part.nulls().cloned();
        }
        fields.extend(part.fields().iter().cloned());
        columns.extend(part.columns().iter().cloned());
    }
    let nested =
        StructArray::try_new(fields.into(), columns, nulls).map_err(|error| error.to_string())?;
    let field = descriptor
        .as_ref()
        .clone()
        .with_data_type(nested.data_type().clone());
    StructArray::try_new(
        vec![Arc::new(field)].into(),
        vec![Arc::new(nested)],
        original.nulls().cloned(),
    )
    .map_err(|error| error.to_string())
}

fn supplemental(core: View, line: &[u8], schema: Option<&SchemaRef>) -> View {
    let Some(schema) = schema else {
        return core;
    };
    let Ok(batch) = super::super::structure::read_line(line, schema.clone()) else {
        return core;
    };
    let Some(info) = batch
        .column_by_name("commitInfo")
        .and_then(|column| column.as_any().downcast_ref::<StructArray>())
    else {
        return core;
    };
    let View::Arrow { array, row } = &core else {
        return core;
    };
    let Some(original) = array.as_any().downcast_ref::<StructArray>() else {
        return core;
    };
    let mut fields = original.fields().to_vec();
    fields.extend(info.fields().iter().cloned());
    let mut columns = original.columns().to_vec();
    columns.extend(info.columns().iter().cloned());
    let Ok(merged) = StructArray::try_new(fields.into(), columns, original.nulls().cloned()) else {
        return core;
    };
    View::Arrow {
        array: Arc::new(merged),
        row: *row,
    }
}

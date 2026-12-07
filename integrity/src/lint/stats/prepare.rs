use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::{Arc, Mutex, OnceLock};

use delta_kernel::arrow::array::{ArrayRef, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::arrow::json::ReaderBuilder;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::expressions::Scalar;
use delta_kernel::schema::StructType;
use delta_kernel::table_features::ColumnMappingMode;

use crate::lint::artifacts::actions::complete_object;
use crate::lint::metadata::Node;
use crate::lint::{EvidenceRef, Fact, Location, PathSegment, RawValue, Subject};

/// Unbound source remains private to preparation; evaluators consume only cached typed documents.
pub(in crate::lint) struct Source {
    text: Arc<str>,
    raw: RawValue,
    original: Node,
    numbers: Option<super::numbers::Tokens>,
    fixed: OnceLock<Node>,
    bound: Mutex<BoundDocuments>,
}

pub(in crate::lint) type Sources = BTreeMap<Subject, Arc<Source>>;

type BoundDocuments = BTreeMap<(Subject, Subject, Vec<Location>), Vec<(StructType, Node)>>;

pub(in crate::lint) fn prepare_actions(
    actions: &mut [crate::lint::actions::Action],
    metadata: &Node,
) -> Sources {
    let mut sources = Sources::new();
    for action in actions {
        let (node, source) = prepare_source(&action.node, metadata);
        if let Some(source) = source {
            sources.insert(node.subject.clone(), source);
        }
        action.node = node;
    }
    sources
}

pub(super) fn physical_schema(metadata: &Node) -> Option<StructType> {
    let schema = metadata.field("schemaString").embedded();
    let schema = schema.struct_type()?;
    let mode = metadata
        .field("configuration")
        .field("delta.columnMapping.mode");
    let mode = if mode.absent() {
        ColumnMappingMode::None
    } else {
        match mode.string()? {
            "none" => ColumnMappingMode::None,
            "name" => ColumnMappingMode::Name,
            "id" => ColumnMappingMode::Id,
            _ => return None,
        }
    };
    schema.make_physical(mode).ok()
}

impl Source {
    pub fn new(original: &Node) -> Option<Self> {
        let text = original.string()?;
        let raw = serde_json::from_str::<RawValue>(text).ok()?;
        let numbers = super::numbers::tokens(text, &raw);
        Some(Self {
            text: Arc::from(text),
            raw,
            original: original.clone(),
            numbers,
            fixed: OnceLock::new(),
            bound: Mutex::new(BoundDocuments::new()),
        })
    }

    pub fn same(&self, other: &Self) -> Option<bool> {
        if let Some((left, right)) = self.numbers.as_ref().zip(other.numbers.as_ref()) {
            super::numbers::same(&self.raw, &other.raw, left, right, &mut Vec::new())
        } else {
            None
        }
    }

    /// Fixed-shape fields are prepared independently of dynamic column schemas.
    pub fn fixed(&self, action: &Node) -> Node {
        self.fixed.get_or_init(|| self.fixed_fields(action)).clone()
    }

    /// Binds dynamic projections after the existing replay cursor resolves their emission schema.
    pub fn bind(&self, action: &Node, metadata: &Node) -> Node {
        let Some(schema) = physical_schema(metadata) else {
            return action.clone();
        };
        let Ok(arrow): Result<Schema, _> = (&schema).try_into_arrow() else {
            return action.clone();
        };
        let cacheable = complete_object(metadata) && !metadata.origins().is_empty();
        let key = (
            action.subject.clone(),
            metadata.subject.clone(),
            metadata.origins().to_vec(),
        );
        let cached = cacheable
            .then(|| {
                self.bound.lock().ok().and_then(|cache| {
                    cache
                        .get(&key)
                        .into_iter()
                        .flatten()
                        .find_map(|(prior, document)| (prior == &schema).then(|| document.clone()))
                })
            })
            .flatten();
        if let Some(document) = cached {
            return action
                .clone()
                .with_document(self.original.subject.clone(), &document)
                .with_document(
                    super::schema_key(action),
                    &metadata.field("schemaString").embedded(),
                )
                .with_document(super::metadata_key(action), metadata);
        }
        let dynamic = DataType::Struct(arrow.fields().clone());
        let mut result = self.project(
            action,
            &[
                Field::new("numRecords", DataType::Int64, true),
                Field::new("tightBounds", DataType::Boolean, true),
                Field::new("nullCount", self.null_counts_type(), true),
                Field::new("minValues", dynamic.clone(), true),
                Field::new("maxValues", dynamic, true),
            ],
        );
        let schema_node = metadata.field("schemaString").embedded();
        result = result.with_document(super::schema_key(action), &schema_node);
        result = result.with_document(super::metadata_key(action), metadata);
        if cacheable && let Ok(mut cache) = self.bound.lock() {
            let entries = cache.entry(key).or_default();
            if !entries.iter().any(|(prior, _)| prior == &schema) {
                entries.push((schema, result.field("stats").embedded()));
            }
        }
        result
    }

    fn fixed_fields(&self, action: &Node) -> Node {
        let mut fields = vec![
            Field::new("numRecords", DataType::Int64, true),
            Field::new("tightBounds", DataType::Boolean, true),
            Field::new(
                "minValues",
                DataType::Struct(Vec::<Field>::new().into()),
                true,
            ),
            Field::new(
                "maxValues",
                DataType::Struct(Vec::<Field>::new().into()),
                true,
            ),
        ];
        if let RawValue::Object(members) = &self.raw
            && let Some((_, RawValue::Object(children))) =
                members.iter().find(|(key, _)| key == "nullCount")
        {
            fields.push(Field::new("nullCount", null_type(children), true));
        }
        if !fields.iter().any(|field| field.name() == "nullCount") {
            fields.push(Field::new(
                "nullCount",
                DataType::Struct(Vec::<Field>::new().into()),
                true,
            ));
        }
        self.project(action, &fields)
    }

    fn null_counts_type(&self) -> DataType {
        if let RawValue::Object(members) = &self.raw
            && let Some((_, RawValue::Object(children))) =
                members.iter().find(|(key, _)| key == "nullCount")
        {
            return null_type(children);
        }
        DataType::Struct(Vec::<Field>::new().into())
    }

    fn project(&self, action: &Node, fields: &[Field]) -> Node {
        let Some(origin) = self.original.origins().first() else {
            return action.clone();
        };
        let mut origin = origin.clone();
        origin.path.push(PathSegment::Embedded);
        origin.span = None;
        if !matches!(self.raw, RawValue::Object(_)) {
            let subject = embedded_subject(&self.original, origin.clone());
            return action.clone().with_document(
                self.original.subject.clone(),
                &issue(origin, subject, false),
            );
        }
        let subject = embedded_subject(&self.original, origin.clone());
        let mut issues = Vec::new();
        validate_object(
            &self.raw,
            fields,
            &origin,
            &subject,
            self.numbers.as_ref(),
            &mut issues,
        );
        let projected = readable_fields(fields, &origin.path, &issues);
        let array = read_fields(&self.text, &projected, &[], &self.raw);
        let Some(mut document) = Node::from_document(array, 0, &self.raw, origin.clone()) else {
            return action.clone();
        };
        document.subject = subject;
        let mut result = action
            .clone()
            .with_document(self.original.subject.clone(), &document);
        for issue in issues {
            result = result.with_document(issue.subject.clone(), &issue);
        }
        result
    }
}

/// Prepares original fixed facts without changing source qualification or original action values.
fn prepare_source(action: &Node, metadata: &Node) -> (Node, Option<Arc<Source>>) {
    let stats = action.field("stats");
    let source = Source::new(&stats).map(Arc::new);
    let mut result = if let Some(source) = &source {
        source.fixed(action)
    } else if let Some(text) = stats.string() {
        let mut issue = stats.clone();
        let valid_object = text.trim_start().starts_with('{') && valid_unprojected_json(text);
        issue.fact = if valid_object {
            Fact::Unavailable {
                reason:
                    "lossless stats source parser cannot preserve this numeric/depth representation"
                        .into(),
                origins: stats.origins().to_vec(),
            }
        } else {
            Fact::Malformed {
                origins: stats.origins().to_vec(),
            }
        };
        action.clone().with_document(stats.subject.clone(), &issue)
    } else {
        action.clone()
    };
    if let Some(schema) = physical_schema(metadata) {
        for (name, source) in action.field("partitionValues").members() {
            let Some(field) = schema.field(&name) else {
                continue;
            };
            let Some(primitive) = field.data_type().as_primitive_opt() else {
                continue;
            };
            let decoded = if source.null() {
                Some(Ok(Scalar::Null(field.data_type().clone())))
            } else {
                source.string().and_then(|text| {
                    if *primitive == delta_kernel::schema::PrimitiveType::Timestamp
                        && !text.is_empty()
                        && !has_zone(text)
                    {
                        return None;
                    }
                    Some(primitive.parse_scalar(text))
                })
            };
            let key = action.field("partitionValues").field(&name).subject;
            match decoded {
                Some(Ok(scalar)) => {
                    result = result.with_document(key, &source.parsed_scalar(scalar))
                }
                Some(Err(error))
                    if matches!(
                        error.without_backtrace(),
                        delta_kernel::KernelError::ParseError(..)
                    ) =>
                {
                    let malformed = Node {
                        fact: Fact::Malformed {
                            origins: source.origins().to_vec(),
                        },
                        subject: source.subject.clone(),
                    };
                    result = result.with_document(key, &malformed);
                }
                _ => {}
            }
        }
    }
    (result, source)
}

fn has_zone(text: &str) -> bool {
    text.ends_with('Z')
        || text.ends_with('z')
        || text
            .get(10..)
            .is_some_and(|time| time.contains('+') || time.contains('-'))
}

fn valid_unprojected_json(text: &str) -> bool {
    let Ok(reader) =
        ReaderBuilder::new(Arc::new(Schema::empty())).build(Cursor::new(text.as_bytes()))
    else {
        return false;
    };
    let mut rows = 0;
    for batch in reader {
        let Ok(batch) = batch else { return false };
        rows += batch.num_rows();
        if rows > 1 {
            return false;
        }
    }
    rows == 1
}

fn embedded_subject(original: &Node, origin: Location) -> Subject {
    Subject::Occurrence(EvidenceRef {
        origin,
        ordinals: match &original.subject {
            Subject::Occurrence(evidence) => evidence.ordinals.clone(),
            _ => Vec::new(),
        },
    })
}

fn null_type(members: &[(String, RawValue)]) -> DataType {
    let mut fields = BTreeMap::new();
    for (key, value) in members {
        fields.entry(key).or_insert_with(|| {
            Field::new(
                key,
                if let RawValue::Object(children) = value {
                    null_type(children)
                } else {
                    DataType::Int64
                },
                true,
            )
        });
    }
    DataType::Struct(fields.into_values().collect::<Vec<_>>().into())
}

fn readable_fields(fields: &[Field], path: &[PathSegment], issues: &[Node]) -> Vec<Field> {
    fields
        .iter()
        .filter_map(|field| {
            let mut path = path.to_vec();
            path.push(PathSegment::Key(field.name().clone()));
            if issues.iter().any(|issue| {
                matches!(issue.fact, Fact::Malformed { .. })
                    && issue.origins().iter().any(|origin| origin.path == path)
            }) {
                return None;
            }
            let mut field = field.clone();
            if let DataType::Struct(children) = field.data_type() {
                field = field.clone().with_data_type(DataType::Struct(
                    readable_fields(
                        &children
                            .iter()
                            .map(|field| field.as_ref().clone())
                            .collect::<Vec<_>>(),
                        &path,
                        issues,
                    )
                    .into(),
                ));
            }
            Some(field)
        })
        .collect()
}

fn raw_at<'a>(mut raw: &'a RawValue, path: &[String]) -> Option<&'a RawValue> {
    for key in path {
        let RawValue::Object(members) = raw else {
            return None;
        };
        let mut matches = members.iter().filter(|(name, _)| name == key);
        raw = &matches.next()?.1;
        if matches.next().is_some() {
            return None;
        }
    }
    Some(raw)
}

fn read_fields(text: &str, fields: &[Field], path: &[String], raw: &RawValue) -> ArrayRef {
    if let Some(array) = read_projection(text, fields, path) {
        return array;
    }
    let mut good = Vec::new();
    let mut columns = Vec::new();
    for field in fields {
        if let Some(array) = read_projection(text, std::slice::from_ref(field), path)
            && let Some(array) = array.as_any().downcast_ref::<StructArray>()
        {
            good.push(Arc::new(field.clone()));
            columns.push(array.column(0).clone());
        } else if let DataType::Struct(children) = field.data_type() {
            let mut child_path = path.to_vec();
            child_path.push(field.name().clone());
            if !matches!(raw_at(raw, &child_path), Some(RawValue::Object(_))) {
                continue;
            }
            let array = read_fields(
                text,
                &children
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect::<Vec<_>>(),
                &child_path,
                raw,
            );
            good.push(Arc::new(
                field.clone().with_data_type(array.data_type().clone()),
            ));
            columns.push(array);
        }
    }
    if good.is_empty() {
        Arc::new(StructArray::new_empty_fields(1, None))
    } else {
        StructArray::try_new(good.into(), columns, None)
            .map(|a| Arc::new(a) as ArrayRef)
            .unwrap_or_else(|_| Arc::new(StructArray::new_empty_fields(1, None)))
    }
}

fn read_projection(text: &str, fields: &[Field], path: &[String]) -> Option<ArrayRef> {
    let mut data_type = DataType::Struct(fields.to_vec().into());
    for name in path.iter().rev() {
        data_type = DataType::Struct(vec![Field::new(name, data_type, true)].into());
    }
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    let mut reader = ReaderBuilder::new(Arc::new(Schema::new(fields)))
        .build(Cursor::new(text.as_bytes()))
        .ok()?;
    let batch = reader.next()?.ok()?;
    let mut array: ArrayRef = Arc::new(StructArray::from(batch));
    for name in path {
        array = array
            .as_any()
            .downcast_ref::<StructArray>()?
            .column_by_name(name)?
            .clone();
    }
    Some(array)
}

fn validate_object(
    raw: &RawValue,
    fields: &[Field],
    origin: &Location,
    subject: &Subject,
    numbers: Option<&super::numbers::Tokens>,
    issues: &mut Vec<Node>,
) {
    let RawValue::Object(members) = raw else {
        issues.push(issue(origin.clone(), subject.clone(), false));
        return;
    };
    let mut counts = BTreeMap::new();
    for (key, _) in members {
        *counts.entry(key.as_str()).or_insert(0usize) += 1;
    }
    for (ordinal, (key, value)) in members.iter().enumerate() {
        let mut origin = origin.clone();
        origin.path.push(PathSegment::Key(key.clone()));
        origin.unique &= counts[key.as_str()] == 1;
        let mut ordinals = match subject {
            Subject::Occurrence(evidence) => evidence.ordinals.clone(),
            _ => Vec::new(),
        };
        ordinals.push(ordinal);
        let subject = Subject::Occurrence(EvidenceRef {
            origin: origin.clone(),
            ordinals,
        });
        if counts[key.as_str()] > 1 {
            issues.push(issue(origin.clone(), subject.clone(), true));
        }
        let Some(field) = fields.iter().find(|field| field.name() == key) else {
            continue;
        };
        if matches!(value, RawValue::Null) {
            continue;
        }
        if let DataType::Struct(children) = field.data_type() {
            validate_object(
                value,
                &children
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect::<Vec<_>>(),
                &origin,
                &subject,
                numbers,
                issues,
            );
        } else {
            let valid = match field.data_type() {
                DataType::Int64 => matches!(value, RawValue::Number(n) if n.as_i64().is_some()),
                DataType::Boolean => matches!(value, RawValue::Bool(_)),
                DataType::Int8 => matches!(value, RawValue::Number(n)
                    if n.as_i64().is_some_and(|n| i8::try_from(n).is_ok())),
                DataType::Int16 => matches!(value, RawValue::Number(n)
                    if n.as_i64().is_some_and(|n| i16::try_from(n).is_ok())),
                DataType::Int32 => matches!(value, RawValue::Number(n)
                    if n.as_i64().is_some_and(|n| i32::try_from(n).is_ok())),
                DataType::Float32 | DataType::Float64 => match value {
                    RawValue::Number(n) => {
                        *field.data_type() != DataType::Float32
                            || n.as_f64().is_some_and(|n| n.abs() <= f64::from(f32::MAX))
                    }
                    RawValue::String(text) => text.parse::<f64>().is_ok_and(|n| !n.is_finite()),
                    _ => false,
                },
                DataType::Decimal128(p, s) => {
                    matches!(value, RawValue::Number(_))
                        && numeric_token(&origin, numbers)
                            .and_then(|token| super::numbers::decimal_fits(token, *p, *s))
                            != Some(false)
                }
                _ => matches!(value, RawValue::String(_)),
            };
            if !valid {
                issues.push(issue(origin, subject, false));
            }
        }
    }
}

fn numeric_token<'a>(
    origin: &Location,
    numbers: Option<&'a super::numbers::Tokens>,
) -> Option<&'a str> {
    let embedded = origin
        .path
        .iter()
        .rposition(|segment| *segment == PathSegment::Embedded)?;
    let path = origin.path[embedded + 1..]
        .iter()
        .map(|segment| {
            if let PathSegment::Key(key) = segment {
                Some(key.clone())
            } else {
                None
            }
        })
        .collect::<Option<Vec<_>>>()?;
    numbers?.get(&path).map(String::as_str)
}

fn issue(origin: Location, subject: Subject, ambiguous: bool) -> Node {
    Node {
        fact: if ambiguous {
            Fact::Ambiguous {
                origins: vec![origin],
            }
        } else {
            Fact::Malformed {
                origins: vec![origin],
            }
        },
        subject,
    }
}

#[cfg(test)]
mod history_binding_tests {
    use std::sync::Arc;

    use crate::lint::metadata::{Node, View};
    use crate::lint::{RawCommit, actions, facts, metadata, stats};

    fn prepared() -> Vec<actions::Commit> {
        let metadata = |kind: &str| {
            format!(
                concat!(
                    r#"{{"metaData":{{"id":"memo","format":{{"provider":"parquet","optio"#,
                    r#"ns":{{}}}},"schemaString":"{{\"type\":\"struct\",\"fields\":[{{\""#,
                    r#"name\":\"p\",\"type\":\"{kind}\",\"nullable\":true,\"metadata\":{"#,
                    r#"{}}}}]}}","partitionColumns":[],"configuration":{{}}}}}}"#,
                ),
                kind = kind
            )
        };
        let add = concat!(
            r#"{"add":{"path":"a","size":1,"modificationTime":0,"partitionValues"#,
            r#"":{},"dataChange":false,"stats":"{\"numRecords\":1,\"minValues\":"#,
            r#"{\"p\":3}}"}}"#,
        );
        let raw = [
            RawCommit::new(0, format!("{}\n{add}\n", metadata("integer"))),
            RawCommit::new(1, format!("{}\n", metadata("long"))),
            RawCommit::new(2, format!("{}\n", metadata("integer"))),
        ];
        let prepared = facts::prepare(&raw, 2);
        let environment = prepared.commits.last().unwrap().environment();
        let typed = metadata::prepare_actions(&environment, &prepared.commits);
        actions::originals(&prepared.commits, &typed.nodes)
    }

    fn projection(node: &Node) -> delta_kernel::arrow::array::ArrayRef {
        match &node.field("stats").embedded().value().unwrap().view {
            View::Arrow { array, .. } => array.clone(),
            _ => panic!("standard stats projection expected"),
        }
    }

    #[test]
    fn dynamic_statistics_reuse_only_the_same_qualified_association() {
        // GIVEN: one original occurrence and independently qualified schema/cohort associations.
        let commits = prepared();
        let file = &commits[0]
            .actions
            .iter()
            .find(|a| a.name == "add")
            .unwrap()
            .node;
        let source = &commits[0].statistics[&file.subject];
        let first = source.bind(file, &commits[0].metadata);

        // WHEN: equal association, changed schema and equal-schema different cohort are bound.
        let same = source.bind(file, &commits[0].metadata);
        let changed = source.bind(file, &commits[1].metadata);
        let cohort = source.bind(file, &commits[2].metadata);

        // THEN: exact reusable projection storage never substitutes another qualified association.
        assert!(Arc::ptr_eq(&projection(&first), &projection(&same)));
        assert!(!Arc::ptr_eq(&projection(&first), &projection(&changed)));
        assert!(!Arc::ptr_eq(&projection(&first), &projection(&cohort)));
        assert_eq!(
            stats::emission_metadata(&changed).unwrap().origins(),
            commits[1].metadata.origins()
        );
    }

    #[test]
    fn reused_statistics_keep_current_physical_and_materialization_contexts() {
        // GIVEN: two branches share a stats association but have different other contexts.
        let commits = prepared();
        let file = &commits[0]
            .actions
            .iter()
            .find(|a| a.name == "add")
            .unwrap()
            .node;
        let source = &commits[0].statistics[&file.subject];
        let first_context = stats::attach_file_metadata(file.clone(), &commits[0].metadata)
            .with_document(
                super::super::materialization_key(file),
                &commits[0].metadata,
            );
        let second_context = stats::attach_file_metadata(file.clone(), &commits[1].metadata)
            .with_document(
                super::super::materialization_key(file),
                &commits[2].metadata,
            );

        // WHEN: the second branch reuses only the previously prepared dynamic stats document.
        let first = source.bind(&first_context, &commits[0].metadata);
        let second = source.bind(&second_context, &commits[0].metadata);

        // THEN: physical origin and materialization stay current, while stats storage is shared.
        assert!(Arc::ptr_eq(&projection(&first), &projection(&second)));
        assert_eq!(
            stats::file_metadata(&second).unwrap().origins(),
            commits[1].metadata.origins()
        );
        assert_eq!(
            second
                .document(&super::super::materialization_key(file))
                .unwrap()
                .origins(),
            commits[2].metadata.origins()
        );
    }

    #[test]
    fn unqualified_associations_never_enter_the_success_cache() {
        // GIVEN: schemas with missing or ambiguous source qualification remain separate.
        let commits = prepared();
        let file = &commits[0]
            .actions
            .iter()
            .find(|a| a.name == "add")
            .unwrap()
            .node;
        let source = &commits[0].statistics[&file.subject];
        for ambiguous in [false, true] {
            let mut metadata = commits[0].metadata.clone();
            if let crate::lint::Fact::Usable { origins, .. } = &mut metadata.fact {
                if ambiguous {
                    for origin in origins {
                        origin.unique = false;
                    }
                } else {
                    origins.clear();
                }
            }
            // WHEN: repeated binds can compute a projection but cannot qualify its association.
            let first = source.bind(file, &metadata);
            let second = source.bind(file, &metadata);
            // THEN: neither incomplete association can reuse a cached success.
            assert!(!Arc::ptr_eq(&projection(&first), &projection(&second)));
            assert!(source.bound.lock().unwrap().is_empty());
        }
        let unknown = crate::lint::artifacts::actions::unavailable(&[], "unknown association");
        let _ = source.bind(file, &unknown);
        assert!(source.bound.lock().unwrap().is_empty());
    }

    #[test]
    fn association_order_and_a_poisoned_memo_do_not_change_typed_values() {
        // GIVEN: the same original occurrence is visited under both qualified associations.
        let commits = prepared();
        let file = &commits[0]
            .actions
            .iter()
            .find(|a| a.name == "add")
            .unwrap()
            .node;
        let source = commits[0].statistics[&file.subject].clone();
        for index in [1, 0, 1, 0] {
            let bound = source.bind(file, &commits[index].metadata);
            assert_eq!(
                bound
                    .field("stats")
                    .embedded()
                    .field("minValues")
                    .field("p")
                    .integer(),
                Some(3)
            );
            assert_eq!(
                stats::emission_metadata(&bound).unwrap().origins(),
                commits[index].metadata.origins()
            );
        }

        // WHEN: an isolated memoization lock is poisoned, preparation must still be available.
        let poison = source.clone();
        assert!(
            std::thread::spawn(move || {
                let _guard = poison.bound.lock().unwrap();
                panic!("poison only this test's memoizer");
            })
            .join()
            .is_err()
        );
        let bound = source.bind(file, &commits[0].metadata);

        // THEN: the uncached path retains the same original values and qualified association.
        assert_eq!(
            bound
                .field("stats")
                .embedded()
                .field("minValues")
                .field("p")
                .integer(),
            Some(3)
        );
        assert_eq!(
            stats::emission_metadata(&bound).unwrap().origins(),
            commits[0].metadata.origins()
        );
    }
}

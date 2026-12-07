//! Constructs canonical actions once from qualified standard-reader cells.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use delta_kernel::actions::visitors::{AddVisitor, RemoveVisitor};
use delta_kernel::actions::{Add, Metadata, Protocol, Remove};
use delta_kernel::arrow::array::{ArrayRef, RecordBatch, StructArray, new_null_array};
use delta_kernel::arrow::compute::{CastOptions, cast_with_options};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine_data::RowVisitor;
use delta_kernel::table_configuration::TableConfiguration;
use url::Url;

use crate::lint::actions::Action;
use crate::lint::actions::CommitView;
use crate::lint::metadata::{Kind, Node, View};
use crate::lint::{Fact, PathSegment, Subject};

/// Inspection-lifetime canonical decodes, keyed by the original occurrence identity.
#[derive(Clone, Default)]
pub(in crate::lint) struct Cache {
    pub adds: Arc<BTreeMap<Subject, Result<Add, String>>>,
    pub removes: Arc<BTreeMap<Subject, Result<Remove, String>>>,
    pub checkpoint_versions: Arc<BTreeMap<Subject, Fact<i64>>>,
}

impl Cache {
    pub fn new<'a>(actions: impl IntoIterator<Item = &'a Action>) -> Self {
        let schema = crate::lint::structure::action_schema().map_err(|e| e.to_string());
        let mut adds = BTreeMap::new();
        let mut removes = BTreeMap::new();
        let mut checkpoint_versions = BTreeMap::<Subject, Fact<i64>>::new();
        for action in actions {
            match action.name.as_str() {
                "add" => {
                    let result = batch(&action.node, "add", &schema).and_then(|data| {
                        let mut visitor = AddVisitor::default();
                        visitor.visit_rows_of(&data).map_err(|e| e.to_string())?;
                        visitor
                            .into_adds()
                            .pop()
                            .ok_or_else(|| "add is absent".into())
                    });
                    adds.insert(action.node.subject.clone(), result);
                }
                "remove" => {
                    let result = batch(&action.node, "remove", &schema).and_then(|data| {
                        let mut visitor = RemoveVisitor::default();
                        visitor.visit_rows_of(&data).map_err(|e| e.to_string())?;
                        visitor
                            .into_removes()
                            .pop()
                            .ok_or_else(|| "remove is absent".into())
                    });
                    removes.insert(action.node.subject.clone(), result);
                }
                "checkpointMetadata" => {
                    let version = action.node.field("version");
                    let value = if action.node.origins().iter().all(|o| o.unique) {
                        version.value().and_then(|value| match &value.view {
                            View::Arrow { array, .. } if array.data_type() == &DataType::Int64 => {
                                version.integer()
                            }
                            _ => None,
                        })
                    } else {
                        None
                    };
                    let ambiguous_origins = action
                        .node
                        .origins()
                        .iter()
                        .filter(|origin| {
                            !origin.unique
                                && matches!(
                                    origin.path.last(),
                                    Some(PathSegment::Key(name)) if name == "version"
                                )
                        })
                        .cloned()
                        .collect::<Vec<_>>();
                    let fact = if !ambiguous_origins.is_empty() {
                        Fact::Ambiguous {
                            origins: ambiguous_origins,
                        }
                    } else {
                        match value {
                            Some(value) => Fact::Usable {
                                value,
                                origins: version.origins().to_vec(),
                            },
                            None => Fact::Unavailable {
                                reason: "checkpoint version lacks its qualified canonical Long"
                                    .into(),
                                origins: version.origins().to_vec(),
                            },
                        }
                    };
                    checkpoint_versions
                        .entry(action.node.subject.clone())
                        .and_modify(|existing| {
                            let origins = existing
                                .origins()
                                .iter()
                                .chain(fact.origins())
                                .cloned()
                                .map(|mut origin| {
                                    origin.unique = false;
                                    origin
                                })
                                .collect();
                            *existing = Fact::Ambiguous { origins };
                        })
                        .or_insert(fact);
                }
                _ => {}
            }
        }
        Self {
            adds: Arc::new(adds),
            removes: Arc::new(removes),
            checkpoint_versions: Arc::new(checkpoint_versions),
        }
    }
}

/// Preserves an independently readable header version when another header field rejects decoding.
pub(in crate::lint) fn checkpoint_version_projection(
    line: &[u8],
    action: &crate::lint::ActionOccurrence,
) -> Option<Node> {
    if action.name != "checkpointMetadata" {
        return None;
    }
    let schema = crate::lint::structure::action_schema().ok()?;
    let header = schema.field_with_name("checkpointMetadata").ok()?;
    let DataType::Struct(fields) = header.data_type() else {
        return None;
    };
    let (_, version) = fields.find("version")?;
    let field = header
        .clone()
        .with_data_type(DataType::Struct(vec![version.clone()].into()));
    let batch = crate::lint::structure::read_line(line, Arc::new(Schema::new(vec![field]))).ok()?;
    Node::from_original(batch.column_by_name(&action.name)?.clone(), 0, action)
}

/// Immutable current frame borrows shared decodes and owns only current provider analyses.
pub(in crate::lint) struct Prepared<'a> {
    pub commit: &'a CommitView<'a>,
    pub(super) original: Option<&'a crate::lint::facts::CommitEvidence<'a>>,
    pub adds: Arc<BTreeMap<Subject, Result<Add, String>>>,
    pub removes: Arc<BTreeMap<Subject, Result<Remove, String>>>,
    pub configuration: Result<TableConfiguration, String>,
    pub claim: Node,
    pub anchor: Node,
    pub info: Result<Option<bool>, String>,
    pub(super) row_tracking: OnceLock<super::row_tracking::Analysis>,
    pub before: Option<&'a crate::lint::artifacts::replay::State>,
    pub(super) after: Option<&'a crate::lint::artifacts::replay::State>,
    pub metadata_history: Option<&'a crate::lint::metadata::advanced::History>,
    pub metadata_domains: Option<&'a BTreeMap<String, Node>>,
}

impl<'a> Prepared<'a> {
    /// Borrows the branch analysis at this original's selected evaluation point.
    pub fn with_metadata_history(
        mut self,
        state: &'a crate::lint::artifacts::replay::State,
    ) -> Self {
        self.metadata_history = state.metadata_history.as_deref();
        self.metadata_domains = Some(&state.domains);
        self
    }

    #[cfg(test)]
    pub fn new(commit: &'a CommitView<'a>, root: Option<&Url>) -> Self {
        Self::with_cache(commit, root, &Cache::new(commit.actions))
    }

    /// Installs only the adjacent BEFORE state supplied before the ordered cursor advances.
    pub fn with_before(
        mut self,
        before: Option<&'a crate::lint::artifacts::replay::State>,
    ) -> Self {
        self.before = before;
        self
    }

    /// Borrows the resulting state after the ordered cursor consumes this original commit.
    pub fn with_after(mut self, after: &'a crate::lint::artifacts::replay::State) -> Self {
        self.after = Some(after);
        self
    }

    /// Borrows the actual original source populations already held by the ordered driver.
    pub fn with_original(
        mut self,
        original: Option<&'a crate::lint::facts::CommitEvidence<'a>>,
    ) -> Self {
        self.original = original;
        self
    }

    pub fn with_cache(commit: &'a CommitView<'a>, root: Option<&Url>, cache: &Cache) -> Self {
        let schema = crate::lint::structure::action_schema().map_err(|e| e.to_string());
        let configuration = (|| {
            let root =
                root.ok_or_else(|| "table URL is unavailable for TableConfiguration".to_owned())?;
            let metadata = batch(commit.metadata, "metaData", &schema)?;
            let protocol = batch(commit.protocol, "protocol", &schema)?;
            let metadata = Metadata::try_new_from_data(&metadata)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "metadata is absent".to_owned())?;
            let protocol = Protocol::try_new_from_data(&protocol)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| "protocol is absent".to_owned())?;
            TableConfiguration::try_new(metadata, protocol, root.clone(), commit.version)
                .map_err(|e| e.to_string())
        })();
        let (claim, info) = commit_info(commit);
        Self {
            commit,
            original: None,
            adds: cache.adds.clone(),
            removes: cache.removes.clone(),
            configuration,
            claim,
            info,
            row_tracking: OnceLock::new(),
            before: None,
            after: None,
            metadata_history: None,
            metadata_domains: None,
            anchor: Node {
                subject: Subject::Commit,
                fact: Fact::Absent {
                    origins: commit
                        .actions
                        .first()
                        .map_or_else(Vec::new, |a| a.node.origins().to_vec()),
                },
            },
        }
    }
}

/// Decodes one qualified protocol occurrence using the shared canonical projection machinery.
pub(in crate::lint) fn protocol(node: &Node) -> Result<Protocol, String> {
    let schema = crate::lint::structure::action_schema().map_err(|e| e.to_string());
    let data = batch(node, "protocol", &schema)?;
    Protocol::try_new_from_data(&data)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "protocol is absent".to_owned())
}

/// Decodes metadata independently of table URL, schema parsing and configuration validation.
pub(in crate::lint) fn metadata(node: &Node) -> Result<Metadata, String> {
    let schema = crate::lint::structure::action_schema().map_err(|e| e.to_string());
    let data = batch(node, "metaData", &schema)?;
    Metadata::try_new_from_data(&data)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "metadata is absent".to_owned())
}

fn commit_info(commit: &CommitView<'_>) -> (Node, Result<Option<bool>, String>) {
    let infos: Vec<_> = commit
        .actions
        .iter()
        .filter(|a| a.name == "commitInfo")
        .collect();
    let parent = Node {
        subject: Subject::MetadataField(vec![PathSegment::Key("commitInfo".into())]),
        fact: Fact::Absent {
            origins: Vec::new(),
        },
    };
    if infos.len() > 1 {
        let node = Node {
            subject: parent.subject,
            fact: Fact::Ambiguous {
                origins: infos
                    .iter()
                    .flat_map(|a| a.node.origins().to_vec())
                    .collect(),
            },
        };
        return (
            node,
            Err("multiple commitInfo occurrences prevent a unique claim".into()),
        );
    }
    let Some(info) = infos.first() else {
        return (
            parent,
            if commit.closed {
                Ok(None)
            } else {
                Err("commitInfo enumeration is incomplete".into())
            },
        );
    };
    if info.node.origins().iter().any(|o| !o.unique)
        && commit.actions.iter().any(|a| {
            a.node.origins().iter().any(|o| {
                info.node
                    .origins()
                    .iter()
                    .any(|i| o.source.occurrence != i.source.occurrence)
            })
        })
    {
        return (
            info.node.clone(),
            Err("alternative original sources do not establish one commit cohort".into()),
        );
    }
    let claim = info.node.field("dataChange");
    let value = if claim.absent() || claim.null() {
        if commit.closed {
            Ok(None)
        } else {
            Err("optional claim absence requires complete commitInfo enumeration".into())
        }
    } else {
        claim
            .boolean()
            .map(Some)
            .ok_or_else(|| "explicit dataChange claim is not an unambiguous typed boolean".into())
    };
    (claim, value)
}

fn batch(
    node: &Node,
    name: &str,
    schema: &Result<Arc<Schema>, String>,
) -> Result<ArrowEngineData, String> {
    let schema = schema.as_ref().map_err(Clone::clone)?;
    let field = schema.field_with_name(name).map_err(|e| e.to_string())?;
    let value = column(node, field)?;
    let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![value])
        .map_err(|e| e.to_string())?;
    Ok(ArrowEngineData::new(batch))
}

fn column(node: &Node, field: &Field) -> Result<ArrayRef, String> {
    if node.absent() || node.null() {
        return if field.is_nullable() {
            Ok(new_null_array(field.data_type(), 1))
        } else {
            Err(format!(
                "required canonical field {} is absent or NULL",
                field.name()
            ))
        };
    }
    let value = node
        .value()
        .ok_or_else(|| format!("{} is not qualified", field.name()))?;
    let View::Arrow { array, row } = &value.view else {
        return Err(format!("{} has no canonical Arrow cell", field.name()));
    };
    match field.data_type() {
        DataType::Struct(fields) => {
            if !node.kind(Kind::Object) {
                return Err("canonical struct is unavailable".into());
            }
            let columns = fields
                .iter()
                .map(|f| column(&node.field(f.name()), f))
                .collect::<Result<Vec<_>, _>>()?;
            return StructArray::try_new(fields.clone(), columns, None)
                .map(|a| Arc::new(a) as ArrayRef)
                .map_err(|e| e.to_string());
        }
        DataType::Map(entries, _) => {
            if !node.kind(Kind::Object) {
                return Err("canonical map is unavailable".into());
            }
            let DataType::Struct(fields) = entries.data_type() else {
                return Err("canonical map entry is not a struct".into());
            };
            let mut keys = BTreeSet::new();
            for (key, member) in node.members() {
                if !keys.insert(key) {
                    return Err("duplicate canonical map key".into());
                }
                let value = fields
                    .get(1)
                    .ok_or_else(|| "canonical map value is absent".to_owned())?;
                column(&member, value)?;
            }
        }
        DataType::List(element) => {
            if !node.kind(Kind::Array) {
                return Err("canonical list is unavailable".into());
            }
            for member in node.elements() {
                column(&member, element)?;
            }
        }
        DataType::Utf8 if node.string().is_some() => {}
        DataType::Int64 if node.integer().is_some() && array.data_type() == &DataType::Int64 => {}
        DataType::Int32 if node.integer().is_some() && array.data_type() == &DataType::Int32 => {}
        DataType::Boolean if node.boolean().is_some() => {}
        _ => return Err(format!("{} lacks its exact canonical type", field.name())),
    }
    cast_with_options(
        &array.slice(*row, 1),
        field.data_type(),
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())
}

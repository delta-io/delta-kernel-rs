//! The logical facts of the winning commits of a conflict.
//!
//! Kernel reads each winning commit file once per call. The facts name the features and the
//! configuration keys that a commit changes. They do not hold the new values.

use std::collections::{BTreeSet, HashMap};
use std::fmt::Display;
use std::slice;
use std::sync::{Arc, LazyLock};

use itertools::izip;

use crate::actions::visitors::{SelectionVectorVisitor, visit_metadata_at, visit_protocol_at};
use crate::actions::{
    ADD_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME, METADATA_NAME,
    Metadata, PROTOCOL_NAME, Protocol, REMOVE_NAME, SET_TRANSACTION_NAME,
};
use crate::committer::{WinningCommit, WinningCommits};
use crate::engine_data::{EngineData, GetData, RowVisitor, TypedGetData as _};
use crate::expressions::Expression;
use crate::path::ParsedLogPath;
use crate::schema::{ColumnName, ColumnNamesAndTypes, DataType, SchemaRef, lazy_schema_ref};
use crate::snapshot::Snapshot;
use crate::table_features::{extract_enabled_reader_features, extract_enabled_writer_features};
use crate::transaction::is_retryable_storage_error;
use crate::utils::require;
use crate::{Engine, KernelError, KernelResult, PredicateEvaluator, Version};

/// The top-level action that marks a manifest commit. It exists in every build, unlike the
/// `checkpoint` constant in `actions`, which needs the `adaptive-metadata-in-dev` feature.
const CHECKPOINT_ACTION: &str = "checkpoint";
/// The `commitInfo.tags` key that marks a commit as identity-only.
pub(super) const IDENTITY_TAG: &str = "delta.identity.schemaUpdate";
/// The only value of [`IDENTITY_TAG`] that marks a commit as identity-only.
pub(super) const IDENTITY_TAG_VALUE: &str = "true";

/// The logical changes that one winning commit makes to the table.
///
/// A connector can use these facts to decide whether the commit conflicts with its transaction.
/// A winning commit that Kernel can't read fails the call, and the error names its version.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WinnerFacts {
    /// The version of the winning commit.
    pub version: Version,
    /// The `operation` of the commit's `commitInfo` action, such as `WRITE`. `None` when the
    /// commit has no `commitInfo` action, or when that action has no operation.
    pub operation: Option<String>,
    /// The `isBlindAppend` flag of the commit's `commitInfo` action. `false` when the action or
    /// the flag is absent.
    pub is_blind_append: bool,
    /// Whether the commit is a manifest commit. A manifest commit has a top-level `checkpoint`
    /// action.
    pub is_manifest_commit: bool,
    /// The application IDs of the commit's `txn` actions, in file order. Empty when the commit
    /// has none.
    pub app_ids: Vec<String>,
    /// One entry for each `domainMetadata` action of the commit, in file order. Empty when the
    /// commit has none. The configuration of a domain is not included.
    pub domains: Vec<DomainChange>,
    /// The protocol change of the commit. `None` when the commit has no `protocol` action. A
    /// `protocol` action that keeps the features of the table gives an empty change.
    pub protocol: Option<ProtocolChange>,
    /// The metadata change of the commit. `None` when the commit has no `metaData` action. A
    /// `metaData` action that keeps the metadata of the table gives an empty change.
    pub metadata: Option<MetadataChange>,
}

/// A `domainMetadata` action of a winning commit.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DomainChange {
    /// The name of the domain.
    pub domain: String,
    /// `true` when the action removes the domain. `false` when the action sets it.
    pub removed: bool,
}

/// The protocol features that one winning commit adds and removes.
///
/// The features are reader and writer features, by name. A feature that is both a reader and a
/// writer feature appears once. A protocol without feature lists counts the features that its
/// versions imply.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProtocolChange {
    /// The features that the table has after the commit and did not have before it. Sorted by
    /// name, without duplicates.
    pub added_features: Vec<String>,
    /// The features that the table had before the commit and does not have after it. Sorted by
    /// name, without duplicates.
    pub removed_features: Vec<String>,
}

/// The schema, partition columns and configuration keys that one winning commit changes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetadataChange {
    /// `true` when the table schema differs from the schema before the commit.
    pub schema_changed: bool,
    /// `true` when the partition columns differ from the partition columns before the commit,
    /// in name and in order.
    pub partition_columns_changed: bool,
    /// The configuration keys whose value the commit adds, removes or changes. Sorted.
    pub changed_property_keys: Vec<String>,
    /// `true` when the commit sets `commitInfo.tags."delta.identity.schemaUpdate"` to exactly
    /// `"true"`. Such a commit updates only the IDENTITY high-water marks of the table. A value
    /// such as `"True"` gives `false`.
    pub identity_only: bool,
}

/// Reads the facts of each winning commit, in version order.
///
/// The first winner is compared with the protocol and metadata of `read_snapshot`. Each later
/// winner is compared with the state that the previous winner leaves.
pub(crate) fn read_winner_facts(
    engine: &dyn Engine,
    read_snapshot: &Snapshot,
    winners: &WinningCommits,
) -> KernelResult<Vec<WinnerFacts>> {
    let table = read_snapshot.table_configuration();
    let mut state = TableState::new(table.protocol().clone(), table.metadata())?;
    let predicates = ActionPredicates::new(engine)?;
    winners
        .commits()
        .iter()
        .map(|winner| read_winner(engine, &predicates, winner, &mut state))
        .collect()
}

/// The protocol and metadata of the table, as the winners read so far leave them.
struct TableState {
    protocol: Protocol,
    metadata: Metadata,
}

impl TableState {
    fn new(protocol: Protocol, metadata: &Metadata) -> KernelResult<Self> {
        // Checks that the schema parses, so `replace_metadata` can parse the current one again.
        metadata
            .parse_schema()
            .map_err(|e| KernelError::Schema(format!("The table schema doesn't parse: {e}")))?;
        Ok(Self {
            protocol,
            metadata: metadata.clone(),
        })
    }

    /// Replaces the protocol and returns the features that the change adds and removes.
    fn replace_protocol(&mut self, protocol: Protocol) -> ProtocolChange {
        let before = enabled_features(&self.protocol);
        let after = enabled_features(&protocol);
        let change = ProtocolChange {
            added_features: missing_from(&after, &before),
            removed_features: missing_from(&before, &after),
        };
        self.protocol = protocol;
        change
    }

    /// Replaces the metadata and returns how the change alters the schema, the partition columns
    /// and the configuration keys.
    fn replace_metadata(
        &mut self,
        version: Version,
        metadata: Metadata,
        identity_only: bool,
    ) -> KernelResult<MetadataChange> {
        let schema = metadata
            .parse_schema()
            .map_err(|e| malformed(version, format!("its schema doesn't parse: {e}")))?;
        let previous_schema = self
            .metadata
            .parse_schema()
            .map_err(|e| KernelError::Schema(format!("The table schema doesn't parse: {e}")))?;
        let change = MetadataChange {
            schema_changed: schema != previous_schema,
            partition_columns_changed: metadata.partition_columns()
                != self.metadata.partition_columns(),
            changed_property_keys: changed_keys(
                self.metadata.configuration(),
                metadata.configuration(),
            ),
            identity_only,
        };
        self.metadata = metadata;
        Ok(change)
    }
}

/// The reader and writer features of a protocol, by name, sorted and without duplicates.
fn enabled_features(protocol: &Protocol) -> Vec<String> {
    let writer_features = extract_enabled_writer_features(protocol);
    let mut names: Vec<String> = extract_enabled_reader_features(protocol)
        .iter()
        .chain(&writer_features)
        .map(|feature| feature.to_string())
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// The names in `names` that `other` does not contain. Keeps the order of `names`.
fn missing_from(names: &[String], other: &[String]) -> Vec<String> {
    names
        .iter()
        .filter(|name| !other.contains(name))
        .cloned()
        .collect()
}

/// The keys whose value differs between `before` and `after`, including keys that only one map
/// has. Sorted.
fn changed_keys(before: &HashMap<String, String>, after: &HashMap<String, String>) -> Vec<String> {
    let keys: BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    keys.into_iter()
        .filter(|key| before.get(*key) != after.get(*key))
        .cloned()
        .collect()
}

fn malformed(version: Version, detail: impl Display) -> KernelError {
    KernelError::InvalidLogSegment(format!(
        "The winning commit at version {version} is malformed: {detail}"
    ))
}

/// The fields that the winner reader reads. Each action is a nullable struct. A non-NULL struct
/// marks an action of that kind. Every leaf is nullable, so a missing field reaches the visitors,
/// which fail the read with the version of the winner.
static WINNER_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable PROTOCOL_NAME: {
        nullable "minReaderVersion": INTEGER,
        nullable "minWriterVersion": INTEGER,
        nullable "readerFeatures": [ nullable STRING ],
        nullable "writerFeatures": [ nullable STRING ],
    },
    nullable METADATA_NAME: {
        nullable "id": STRING,
        nullable "name": STRING,
        nullable "description": STRING,
        nullable "format": {
            nullable "provider": STRING,
            nullable "options": { STRING => nullable STRING },
        },
        nullable "schemaString": STRING,
        nullable "partitionColumns": [ nullable STRING ],
        nullable "createdTime": LONG,
        nullable "configuration": { STRING => nullable STRING },
    },
    nullable ADD_NAME: { nullable "path": STRING },
    nullable REMOVE_NAME: { nullable "path": STRING },
    nullable SET_TRANSACTION_NAME: { nullable "appId": STRING },
    nullable DOMAIN_METADATA_NAME: {
        nullable "domain": STRING,
        nullable "removed": BOOLEAN,
    },
    nullable COMMIT_INFO_NAME: {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
        nullable "tags": {
            nullable (IDENTITY_TAG): STRING,
        },
    },
    nullable (CHECKPOINT_ACTION): [ nullable {
        nullable (CHECKPOINT_METADATA_NAME): { nullable "version": LONG },
    } ],
};

/// The leaves that [`WinnerVisitor`] reads, in schema order: the protocol leaves, the metadata
/// leaves, then the `txn`, `domainMetadata` and `commitInfo` leaves. The visitor reads the
/// protocol and metadata leaves through the same helpers that the log reader uses.
static READ_LEAVES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
    let leaves = WINNER_SCHEMA.leaves(None);
    let (names, types) = leaves.as_ref();
    names
        .iter()
        .zip(types)
        .filter(|(name, _)| {
            !matches!(
                name.path().first().map(String::as_str),
                Some(ADD_NAME | REMOVE_NAME | CHECKPOINT_ACTION)
            )
        })
        .map(|(name, data_type)| (name.clone(), data_type.clone()))
        .unzip::<_, _, Vec<_>, Vec<_>>()
        .into()
});

/// Which actions a row holds. Each flag is set when the action's struct is not NULL.
#[derive(Clone, Copy, Default)]
struct RowActions {
    add: bool,
    remove: bool,
    metadata: bool,
    protocol: bool,
    txn: bool,
    domain: bool,
    commit_info: bool,
    checkpoint: bool,
}

impl RowActions {
    fn any(self) -> bool {
        self.add
            || self.remove
            || self.metadata
            || self.protocol
            || self.txn
            || self.domain
            || self.commit_info
            || self.checkpoint
    }
}

/// Evaluates the actions of each row of a batch.
struct ActionPredicates {
    add: Arc<dyn PredicateEvaluator>,
    remove: Arc<dyn PredicateEvaluator>,
    metadata: Arc<dyn PredicateEvaluator>,
    protocol: Arc<dyn PredicateEvaluator>,
    txn: Arc<dyn PredicateEvaluator>,
    domain: Arc<dyn PredicateEvaluator>,
    commit_info: Arc<dyn PredicateEvaluator>,
    checkpoint: Arc<dyn PredicateEvaluator>,
}

impl ActionPredicates {
    fn new(engine: &dyn Engine) -> KernelResult<Self> {
        let evaluator = |action: &str| {
            engine.evaluation_handler().new_predicate_evaluator(
                WINNER_SCHEMA.clone(),
                Arc::new(Expression::column([action]).is_not_null()),
            )
        };
        Ok(Self {
            add: evaluator(ADD_NAME)?,
            remove: evaluator(REMOVE_NAME)?,
            metadata: evaluator(METADATA_NAME)?,
            protocol: evaluator(PROTOCOL_NAME)?,
            txn: evaluator(SET_TRANSACTION_NAME)?,
            domain: evaluator(DOMAIN_METADATA_NAME)?,
            commit_info: evaluator(COMMIT_INFO_NAME)?,
            checkpoint: evaluator(CHECKPOINT_ACTION)?,
        })
    }

    /// The actions of each row of `batch`, in row order.
    fn row_actions(&self, batch: &dyn EngineData) -> KernelResult<Vec<RowActions>> {
        let select = |predicate: &Arc<dyn PredicateEvaluator>| -> KernelResult<Vec<bool>> {
            let mut rows = SelectionVectorVisitor::default();
            rows.visit_rows_of(predicate.evaluate(batch)?.as_ref())?;
            Ok(rows.selection_vector)
        };
        Ok(izip!(
            select(&self.add)?,
            select(&self.remove)?,
            select(&self.metadata)?,
            select(&self.protocol)?,
            select(&self.txn)?,
            select(&self.domain)?,
            select(&self.commit_info)?,
            select(&self.checkpoint)?,
        )
        .map(
            |(add, remove, metadata, protocol, txn, domain, commit_info, checkpoint)| RowActions {
                add,
                remove,
                metadata,
                protocol,
                txn,
                domain,
                commit_info,
                checkpoint,
            },
        )
        .collect())
    }
}

/// Reads one winner's commit file and compares it with `state`, which it then advances.
fn read_winner(
    engine: &dyn Engine,
    predicates: &ActionPredicates,
    winner: &WinningCommit,
    state: &mut TableState,
) -> KernelResult<WinnerFacts> {
    let version = winner.version;
    let mut visitor = WinnerVisitor {
        version,
        ..Default::default()
    };
    let log_path: ParsedLogPath = winner.log_path.clone().into();
    let files = slice::from_ref(&log_path.location);
    let json = engine.json_handler();
    let batches = json
        .read_json_files(files, WINNER_SCHEMA.clone(), None)
        .map_err(|e| read_error(version, e))?;
    for batch in batches {
        let batch = batch.map_err(|e| read_error(version, e))?;
        visitor.actions = predicates
            .row_actions(batch.as_ref())
            .map_err(|e| read_error(version, e))?;
        visitor.visit_rows_of(batch.as_ref())?;
    }
    visitor.into_facts(state)
}

/// Names the winner's version in an error from reading its commit file. Storage errors pass
/// through unchanged, so a retry can still recognise them.
fn read_error(version: Version, error: KernelError) -> KernelError {
    if is_retryable_storage_error(&error) {
        error
    } else {
        malformed(version, error)
    }
}

/// Collects the facts of one commit file.
#[derive(Default)]
struct WinnerVisitor {
    version: Version,
    /// The actions of each row of the batch that `visit_rows_of` visits next.
    actions: Vec<RowActions>,
    has_action: bool,
    commit_info_count: usize,
    operation: Option<String>,
    is_blind_append: bool,
    identity_only: bool,
    is_manifest_commit: bool,
    app_ids: Vec<String>,
    domains: Vec<DomainChange>,
    /// The last `protocol` action of the file.
    protocol: Option<Protocol>,
    /// The last `metaData` action of the file.
    metadata: Option<Metadata>,
}

impl WinnerVisitor {
    fn into_facts(self, state: &mut TableState) -> KernelResult<WinnerFacts> {
        let version = self.version;
        require!(self.has_action, malformed(version, "it has no action"));
        require!(
            self.commit_info_count <= 1,
            malformed(version, "it has more than one commitInfo action")
        );
        let protocol = self
            .protocol
            .map(|protocol| state.replace_protocol(protocol));
        let metadata = self
            .metadata
            .map(|metadata| state.replace_metadata(version, metadata, self.identity_only))
            .transpose()?;
        Ok(WinnerFacts {
            version,
            operation: self.operation,
            is_blind_append: self.is_blind_append,
            is_manifest_commit: self.is_manifest_commit,
            app_ids: self.app_ids,
            domains: self.domains,
            protocol,
            metadata,
        })
    }
}

impl RowVisitor for WinnerVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        READ_LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        require!(
            getters.len() == READ_LEAVES.as_ref().0.len(),
            KernelError::InternalError(format!(
                "Wrong number of WinnerVisitor getters: {}",
                getters.len()
            ))
        );
        require!(
            self.actions.len() == row_count,
            KernelError::InternalError(format!(
                "WinnerVisitor has {} row actions for {row_count} rows",
                self.actions.len()
            ))
        );
        let version = self.version;
        let [
            app_id,
            domain,
            domain_removed,
            operation,
            is_blind_append,
            identity_tag,
        ] = &getters[13..]
        else {
            return Err(KernelError::InternalError(
                "WinnerVisitor getters do not end with the commit fields".to_string(),
            ));
        };
        for row in 0..row_count {
            let actions = self.actions[row];
            self.has_action |= actions.any();
            self.is_manifest_commit |= actions.checkpoint;
            if actions.protocol {
                let protocol = visit_protocol_at(row, &getters[..4])
                    .map_err(|e| malformed(version, e))?
                    .ok_or_else(|| {
                        malformed(version, "its protocol action has no minReaderVersion")
                    })?;
                self.protocol = Some(protocol);
            }
            if actions.metadata {
                let metadata = visit_metadata_at(row, &getters[4..13])
                    .map_err(|e| malformed(version, e))?
                    .ok_or_else(|| malformed(version, "its metaData action has no id"))?;
                self.metadata = Some(metadata);
            }
            if actions.txn {
                let app_id: String = app_id
                    .get(row, "txn.appId")
                    .map_err(|e| malformed(version, e))?;
                self.app_ids.push(app_id);
            }
            if actions.domain {
                let domain: String = domain
                    .get(row, "domainMetadata.domain")
                    .map_err(|e| malformed(version, e))?;
                let removed: bool = domain_removed
                    .get(row, "domainMetadata.removed")
                    .map_err(|e| malformed(version, e))?;
                self.domains.push(DomainChange { domain, removed });
            }
            if actions.commit_info {
                self.commit_info_count += 1;
                if let Some(value) = operation
                    .get_opt(row, "commitInfo.operation")
                    .map_err(|e| malformed(version, e))?
                {
                    self.operation = Some(value);
                }
                if let Some(value) = is_blind_append
                    .get_opt(row, "commitInfo.isBlindAppend")
                    .map_err(|e| malformed(version, e))?
                {
                    self.is_blind_append = value;
                }
                let tag: Option<String> = identity_tag
                    .get_opt(row, "commitInfo.tags.delta.identity.schemaUpdate")
                    .map_err(|e| malformed(version, e))?;
                self.identity_only |= tag.as_deref() == Some(IDENTITY_TAG_VALUE);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

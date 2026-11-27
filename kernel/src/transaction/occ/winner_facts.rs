//! The facts of each winning commit that a declarative conflict reads.
//!
//! Two plans read the winners. The first groups the action rows of each winner by version, and
//! counts its `commitInfo`, protocol, metadata and checkpoint actions. Its rows are read with a
//! [`RowVisitor`], which keeps the NULL values of the `tags` map. The second returns one row for
//! each `domainMetadata` and `txn` action, because no aggregate collects a list. The driver keeps
//! the values of those rows, in sorted order.
//!
//! A winner has one row for each of its actions, file actions included, so a winner with only file
//! actions still has rows. A winner whose commit file has no action has no row, so it fails the
//! read.
//!
//! [`read_winner_txn_id`] scans one winner with only `commitInfo.txnId`, so only a `txnId` that is
//! an object or an array fails it. A declarative conflict uses it to find a landed attempt when
//! [`read_winner_facts`] fails.

use std::collections::{BTreeMap, HashMap};
use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};
use serde::Deserialize;

use super::{scan_winners, to_version, visit_batches, winner_versions};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::{
    CHECKPOINT_ACTION_NAME, CHECKPOINT_METADATA_NAME, COMMIT_INFO_NAME, DOMAIN_METADATA_NAME,
    METADATA_NAME, PROTOCOL_NAME, SET_TRANSACTION_NAME,
};
use crate::committer::WinningCommit;
use crate::engine_data::{GetData, MapItem, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression, Predicate, col, column_name, lit, null_lit};
use crate::plans::{Plan, PlanExecutorExt, PlanResult, ScopedPlanExecutor};
use crate::row_tracking::ROW_TRACKING_DOMAIN_NAME;
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, ToSchema, lazy_schema_ref};
use crate::{KernelError, KernelResult, Version};

/// A `domainMetadata` action of a winner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WinnerDomain {
    pub(crate) domain: String,
    /// `None` when the action has no configuration.
    pub(crate) configuration: Option<String>,
    pub(crate) removed: bool,
}

/// The facts of one winning commit that a declarative conflict reads.
#[derive(Debug)]
pub(crate) struct WinnerFacts {
    pub(crate) version: Version,
    /// The `commitInfo.txnId`, which names the transaction that wrote the commit. `None` when the
    /// commit has no `commitInfo` or the `commitInfo` has no `txnId`. A number or boolean `txnId`
    /// reads as its JSON text, and an object or array `txnId` fails the scan.
    pub(crate) txn_id: Option<String>,
    /// The `commitInfo.operation`. `None` when the commit has no `commitInfo` or the `commitInfo`
    /// has no `operation`.
    pub(crate) operation: Option<String>,
    /// The `commitInfo.isBlindAppend`. `None` when it is absent.
    pub(crate) is_blind_append: Option<bool>,
    /// The `commitInfo.inCommitTimestamp`. `None` when it is absent.
    pub(crate) in_commit_timestamp: Option<i64>,
    /// The `commitInfo.tags`, as written. A tag with a NULL value maps to `None`. The map is
    /// `None` when the commit has no `commitInfo` or its tags are absent.
    pub(crate) tags: Option<HashMap<String, Option<String>>>,
    pub(crate) has_protocol: bool,
    pub(crate) has_metadata: bool,
    /// The commit has a top-level `checkpoint` action.
    pub(crate) is_manifest_commit: bool,
    /// The `domainMetadata` actions, sorted by domain name.
    pub(crate) domains: Vec<WinnerDomain>,
    /// The `txn` app IDs, sorted.
    pub(crate) app_ids: Vec<String>,
}

const IDENTITY_ONLY_METADATA_UPDATE_TAG: &str = "delta.identity.schemaUpdate";
const IDENTITY_ONLY_METADATA_UPDATE_TAG_VALUE: &str = "true";

impl WinnerFacts {
    /// Whether the winner writes a live `delta.rowTracking` domain.
    pub(crate) fn writes_row_tracking(&self) -> bool {
        self.domains
            .iter()
            .any(|domain| domain.domain == ROW_TRACKING_DOMAIN_NAME && !domain.removed)
    }

    /// Whether the winner removes the `delta.rowTracking` domain.
    pub(crate) fn removes_row_tracking(&self) -> bool {
        self.domains
            .iter()
            .any(|domain| domain.domain == ROW_TRACKING_DOMAIN_NAME && domain.removed)
    }

    /// Returns the `rowIdHighWaterMark` of the live `delta.rowTracking` action. It is `None` when
    /// the commit writes no live `delta.rowTracking` action, or when that action's configuration
    /// has no mark.
    ///
    /// Returns an error when the commit has more than one live `delta.rowTracking` action, or
    /// when that action's configuration is not valid JSON or its mark is not a LONG. The error
    /// names the version of the commit.
    pub(crate) fn row_id_high_water_mark(&self) -> KernelResult<Option<i64>> {
        let mut live = self
            .domains
            .iter()
            .filter(|domain| domain.domain == ROW_TRACKING_DOMAIN_NAME && !domain.removed);
        let Some(domain) = live.next() else {
            return Ok(None);
        };
        if live.next().is_some() {
            return Err(KernelError::generic(format!(
                "The winning commit at version {} writes more than one live \
                 `delta.rowTracking` action",
                self.version
            )));
        }
        let Some(configuration) = domain.configuration.as_deref() else {
            return Ok(None);
        };
        let parsed: RowTrackingConfiguration =
            serde_json::from_str(configuration).map_err(|error| {
                KernelError::generic(format!(
                    "The `delta.rowTracking` configuration of the winning commit at version {} \
                     is malformed: {error}",
                    self.version
                ))
            })?;
        Ok(parsed.row_id_high_water_mark)
    }

    /// Returns whether the `delta.identity.schemaUpdate` tag is exactly `true`. It is `None` when
    /// the tag is absent or has a NULL value.
    pub(crate) fn identity_only_metadata_update(&self) -> Option<bool> {
        self.tags
            .as_ref()
            .and_then(|tags| tags.get(IDENTITY_ONLY_METADATA_UPDATE_TAG))
            .and_then(|value| value.as_deref())
            .map(|value| value == IDENTITY_ONLY_METADATA_UPDATE_TAG_VALUE)
    }
}

/// Reads the facts of each winner, in the order of `winners`.
///
/// Returns an error when a winner has more than one `commitInfo` action, or when a winner has no
/// action at all. An IO error from reading a winner's file is returned as is. The row-tracking
/// configuration is parsed on demand, by [`WinnerFacts::row_id_high_water_mark`].
pub(crate) fn read_winner_facts(
    executor: &dyn ScopedPlanExecutor,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerFacts>> {
    let result: PlanResult = executor.execute_plan(winner_facts_plan(winners)?)?;
    let WinnerActionVisitor { rows: actions } = visit_batches(result)?;
    let domain_rows =
        executor.execute_plan_into::<Vec<WinnerDomainRow>>(winner_domain_plan(winners)?)?;
    group_by_winner(actions, domain_rows, winners)
}

/// The `commitInfo` facts of the winners: for each winner with an action, its number of
/// `commitInfo` actions and its `commitInfo.txnId`.
#[derive(Debug)]
pub(crate) struct WinnerCommitInfos {
    by_version: BTreeMap<Version, (i64, Option<String>)>,
}

/// Reads the `commitInfo` facts of `winner` from a scan of only `commitInfo.txnId`, with no check.
/// A number or boolean `txnId` reads as its JSON text, and an object or array `txnId` fails the
/// scan. An IO error from reading the winner's file is returned as is.
pub(crate) fn read_winner_txn_id(
    executor: &dyn ScopedPlanExecutor,
    winner: &WinningCommit,
) -> KernelResult<WinnerCommitInfos> {
    let plan = commit_info_plan(std::slice::from_ref(winner))?;
    let rows = executor.execute_plan_into::<Vec<CommitInfoRow>>(plan)?;
    let mut by_version = BTreeMap::new();
    for row in rows {
        let version = to_version(row.version)?;
        by_version.insert(version, (row.commit_info_count.unwrap_or(0), row.txn_id));
    }
    Ok(WinnerCommitInfos { by_version })
}

impl WinnerCommitInfos {
    /// Returns the version of the winner whose `txnId` is `txn_id`, with no check on the other
    /// winners. Returns an error when that winner has more than one `commitInfo` action.
    pub(crate) fn landed_version(&self, txn_id: &str) -> KernelResult<Option<Version>> {
        let landed = self
            .by_version
            .iter()
            .find(|(_, (_, winner_txn_id))| winner_txn_id.as_deref() == Some(txn_id));
        let Some((&version, &(commit_info_count, _))) = landed else {
            return Ok(None);
        };
        if commit_info_count > 1 {
            ensure_single_commit_info(vec![version])?;
        }
        Ok(Some(version))
    }
}

/// The action columns that [`read_winner_txn_id`] scans.
static WINNER_COMMIT_INFO_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "txnId": STRING,
    },
};

/// One winner's number of `commitInfo` actions and its `txnId`, as the `commitInfo` plan returns
/// them. The same schema is the input of the aggregate.
#[derive(ToSchema, TryFromStructData)]
struct CommitInfoRow {
    version: i64,
    commit_info_count: Option<i64>,
    txn_id: Option<String>,
}

fn commit_info_plan(winners: &[WinningCommit]) -> KernelResult<Plan> {
    scan_winners(winners, WINNER_COMMIT_INFO_SCHEMA.clone())?
        .project(
            Expression::struct_from([
                col!(VERSION),
                marker(col!(COMMIT_INFO_NAME).is_not_null()),
                col!(COMMIT_INFO_NAME, "txnId"),
            ]),
            CommitInfoRow::schema_ref().clone(),
        )?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.count(column_name!(COMMIT_INFO_COUNT_NAME))
                .first_non_null(column_name!("txnId"))
        })?
        .project(
            Expression::struct_from([col!(VERSION), col!(COMMIT_INFO_COUNT_NAME), col!("txnId")]),
            CommitInfoRow::schema_ref().clone(),
        )?
        .build()
}

/// The action columns that the facts plan reads from each winner.
static WINNER_FACTS_ACTIONS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (COMMIT_INFO_NAME): {
        nullable "operation": STRING,
        nullable "isBlindAppend": BOOLEAN,
        nullable "inCommitTimestamp": LONG,
        nullable "txnId": STRING,
        nullable "tags": { STRING => nullable STRING },
    },
    nullable (PROTOCOL_NAME): {
        nullable "minReaderVersion": INTEGER,
    },
    nullable (METADATA_NAME): {
        nullable "id": STRING,
    },
    nullable (DOMAIN_METADATA_NAME): {
        nullable "domain": STRING,
        nullable "configuration": STRING,
        nullable "removed": BOOLEAN,
    },
    nullable (CHECKPOINT_ACTION_NAME): [ nullable {
        nullable (CHECKPOINT_METADATA_NAME): { nullable "version": LONG },
    } ],
};

/// The action columns that the domain and `txn` plan reads from each winner.
static WINNER_DOMAIN_ACTIONS_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (VERSION): LONG,
    nullable (DOMAIN_METADATA_NAME): {
        nullable "domain": STRING,
        nullable "configuration": STRING,
        nullable "removed": BOOLEAN,
    },
    nullable (SET_TRANSACTION_NAME): {
        nullable "appId": STRING,
    },
};

/// The `commitInfo` count column of the facts plan. Its marker is 1 for each `commitInfo`.
const COMMIT_INFO_COUNT_NAME: &str = "commitInfoCount";
const PROTOCOL_COUNT_NAME: &str = "protocolCount";
const METADATA_COUNT_NAME: &str = "metadataCount";
const CHECKPOINT_COUNT_NAME: &str = "checkpointCount";

/// One winner's aggregated action counts and `commitInfo` fields, as the facts plan returns them.
/// The same schema is the input of the aggregate.
#[derive(ToSchema)]
struct WinnerActionRow {
    version: i64,
    commit_info_count: Option<i64>,
    txn_id: Option<String>,
    operation: Option<String>,
    is_blind_append: Option<bool>,
    in_commit_timestamp: Option<i64>,
    tags: Option<HashMap<String, Option<String>>>,
    protocol_count: Option<i64>,
    metadata_count: Option<i64>,
    checkpoint_count: Option<i64>,
}

/// Reads the rows of the facts plan into [`WinnerActionRow`]s. The typed decoder of a plan result
/// drops the NULL values of a map, so the `tags` map is read here.
#[derive(Default)]
struct WinnerActionVisitor {
    rows: Vec<WinnerActionRow>,
}

impl RowVisitor for WinnerActionVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| WinnerActionRow::schema_ref().leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [
            version,
            commit_info_count,
            txn_id,
            operation,
            is_blind_append,
            in_commit_timestamp,
            tags_getter,
            protocol_count,
            metadata_count,
            checkpoint_count,
        ] = getters
        else {
            return Err(KernelError::internal_error(format!(
                "Unexpected winner facts getter count {}",
                getters.len()
            )));
        };
        for row in 0..row_count {
            let tags: Option<MapItem<'_>> = tags_getter.get_opt(row, "tags")?;
            self.rows.push(WinnerActionRow {
                version: version.get(row, VERSION)?,
                commit_info_count: commit_info_count.get_opt(row, COMMIT_INFO_COUNT_NAME)?,
                txn_id: txn_id.get_opt(row, "txnId")?,
                operation: operation.get_opt(row, "operation")?,
                is_blind_append: is_blind_append.get_opt(row, "isBlindAppend")?,
                in_commit_timestamp: in_commit_timestamp.get_opt(row, "inCommitTimestamp")?,
                tags: tags.map(|tags| {
                    tags.keys()
                        .map(|key| (key.to_string(), tags.get(key).map(str::to_string)))
                        .collect()
                }),
                protocol_count: protocol_count.get_opt(row, PROTOCOL_COUNT_NAME)?,
                metadata_count: metadata_count.get_opt(row, METADATA_COUNT_NAME)?,
                checkpoint_count: checkpoint_count.get_opt(row, CHECKPOINT_COUNT_NAME)?,
            });
        }
        Ok(())
    }
}

/// One `domainMetadata` or `txn` action of a winner, as the domain plan returns it. A row holds
/// the fields of one kind, and the other fields are NULL.
#[derive(ToSchema, TryFromStructData)]
struct WinnerDomainRow {
    version: i64,
    domain: Option<String>,
    configuration: Option<String>,
    removed: Option<bool>,
    app_id: Option<String>,
}

/// The fields of a live `delta.rowTracking` configuration that the facts read.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RowTrackingConfiguration {
    row_id_high_water_mark: Option<i64>,
}

fn winner_facts_plan(winners: &[WinningCommit]) -> KernelResult<Plan> {
    scan_winners(winners, WINNER_FACTS_ACTIONS_SCHEMA.clone())?
        .project(
            winner_action_input_expr(),
            WinnerActionRow::schema_ref().clone(),
        )?
        .aggregate_by([column_name!(VERSION)], |aggs| {
            aggs.count(column_name!(COMMIT_INFO_COUNT_NAME))
                .first_non_null(column_name!("txnId"))
                .first_non_null(column_name!("operation"))
                .first_non_null(column_name!("isBlindAppend"))
                .first_non_null(column_name!("inCommitTimestamp"))
                .first_non_null(column_name!("tags"))
                .count(column_name!(PROTOCOL_COUNT_NAME))
                .count(column_name!(METADATA_COUNT_NAME))
                .count(column_name!(CHECKPOINT_COUNT_NAME))
        })?
        .project(
            Expression::struct_from([
                col!(VERSION),
                col!(COMMIT_INFO_COUNT_NAME),
                col!("txnId"),
                col!("operation"),
                col!("isBlindAppend"),
                col!("inCommitTimestamp"),
                col!("tags"),
                col!(PROTOCOL_COUNT_NAME),
                col!(METADATA_COUNT_NAME),
                col!(CHECKPOINT_COUNT_NAME),
            ]),
            WinnerActionRow::schema_ref().clone(),
        )?
        .build()
}

/// Projects each action row to its version, its `commitInfo` fields and its markers. The
/// `commitInfo` fields are NULL on other rows, so `first_non_null` picks the `commitInfo` value.
fn winner_action_input_expr() -> Expression {
    Expression::struct_from([
        col!(VERSION),
        marker(col!(COMMIT_INFO_NAME).is_not_null()),
        col!(COMMIT_INFO_NAME, "txnId"),
        col!(COMMIT_INFO_NAME, "operation"),
        col!(COMMIT_INFO_NAME, "isBlindAppend"),
        col!(COMMIT_INFO_NAME, "inCommitTimestamp"),
        col!(COMMIT_INFO_NAME, "tags"),
        marker(col!(PROTOCOL_NAME).is_not_null()),
        marker(col!(METADATA_NAME).is_not_null()),
        marker(col!(CHECKPOINT_ACTION_NAME).is_not_null()),
    ])
}

/// Returns one row for each `domainMetadata` and each `txn` action, with the winner's version.
fn winner_domain_plan(winners: &[WinningCommit]) -> KernelResult<Plan> {
    scan_winners(winners, WINNER_DOMAIN_ACTIONS_SCHEMA.clone())?
        .filter(Predicate::or_from([
            col!(DOMAIN_METADATA_NAME).is_not_null(),
            col!(SET_TRANSACTION_NAME).is_not_null(),
        ]))?
        .project(
            Expression::struct_from([
                col!(VERSION),
                col!(DOMAIN_METADATA_NAME, "domain"),
                col!(DOMAIN_METADATA_NAME, "configuration"),
                col!(DOMAIN_METADATA_NAME, "removed"),
                col!(SET_TRANSACTION_NAME, "appId"),
            ]),
            WinnerDomainRow::schema_ref().clone(),
        )?
        .build()
}

/// Returns an error unless `returned` lists exactly the versions of `winners`, in ascending order.
/// A winner with no action gives no group, so it is missing from `returned`.
pub(super) fn ensure_winner_versions(
    returned: &[Version],
    winners: &[WinningCommit],
) -> KernelResult<()> {
    let expected = winner_versions(winners);
    if returned == expected {
        return Ok(());
    }
    if let Some(missing) = expected.iter().find(|version| !returned.contains(version)) {
        return Err(KernelError::generic(format!(
            "Conflict detection read no action from the commit file of version {missing}"
        )));
    }
    Err(KernelError::internal_error(format!(
        "The facts plan returned rows for versions {returned:?}, but the winning commits are at \
         versions {expected:?}"
    )))
}

/// Returns an error when a winner has more than one `commitInfo` action. `versions` lists those
/// winners, in any order.
fn ensure_single_commit_info(mut versions: Vec<Version>) -> KernelResult<()> {
    if versions.is_empty() {
        return Ok(());
    }
    versions.sort_unstable();
    Err(KernelError::generic(format!(
        "Conflict detection can't check the winning commits at versions {versions:?}, because \
         each has more than one `commitInfo` action"
    )))
}

/// 1 when `predicate` holds, NULL otherwise, so `count` over a marker column gives the matches.
fn marker(predicate: Predicate) -> Expression {
    Expression::case_when([(predicate, lit(1i64))], null_lit(DataType::LONG))
}

/// Turns the rows of both plans into one fact set per winner. A winner without a row fails the
/// read, and so does a winner with more than one `commitInfo`.
fn group_by_winner(
    actions: Vec<WinnerActionRow>,
    domain_rows: Vec<WinnerDomainRow>,
    winners: &[WinningCommit],
) -> KernelResult<Vec<WinnerFacts>> {
    let mut by_version: BTreeMap<Version, WinnerActionRow> = BTreeMap::new();
    for row in actions {
        by_version.insert(to_version(row.version)?, row);
    }

    let returned: Vec<Version> = by_version.keys().copied().collect();
    ensure_winner_versions(&returned, winners)?;
    ensure_single_commit_info(
        by_version
            .iter()
            .filter(|(_, row)| row.commit_info_count.unwrap_or(0) > 1)
            .map(|(version, _)| *version)
            .collect(),
    )?;

    let mut domains_by_version: BTreeMap<Version, Vec<WinnerDomain>> = BTreeMap::new();
    let mut app_ids_by_version: BTreeMap<Version, Vec<String>> = BTreeMap::new();
    for row in domain_rows {
        let version = to_version(row.version)?;
        if let Some(domain) = row.domain {
            domains_by_version
                .entry(version)
                .or_default()
                .push(WinnerDomain {
                    domain,
                    configuration: row.configuration,
                    removed: row.removed.unwrap_or(false),
                });
        }
        if let Some(app_id) = row.app_id {
            app_ids_by_version.entry(version).or_default().push(app_id);
        }
    }

    winners
        .iter()
        .map(|winner| {
            let row = by_version.remove(&winner.version).ok_or_else(|| {
                KernelError::internal_error(format!(
                    "The winner at version {} has no facts row",
                    winner.version
                ))
            })?;
            let mut domains = domains_by_version
                .remove(&winner.version)
                .unwrap_or_default();
            domains.sort_by(|a, b| a.domain.cmp(&b.domain));
            let mut app_ids = app_ids_by_version
                .remove(&winner.version)
                .unwrap_or_default();
            app_ids.sort();
            Ok(WinnerFacts {
                version: winner.version,
                txn_id: row.txn_id,
                operation: row.operation,
                is_blind_append: row.is_blind_append,
                in_commit_timestamp: row.in_commit_timestamp,
                tags: row.tags,
                has_protocol: row.protocol_count.unwrap_or(0) > 0,
                has_metadata: row.metadata_count.unwrap_or(0) > 0,
                is_manifest_commit: row.checkpoint_count.unwrap_or(0) > 0,
                domains,
                app_ids,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log_path::LogPath;
    use crate::path::ParsedLogPath;

    fn winner(version: Version) -> WinningCommit {
        let root = url::Url::parse("memory:///").unwrap();
        let commit = ParsedLogPath::create_parsed_published_commit(&root, version);
        WinningCommit {
            version,
            log_path: LogPath::try_new(commit.location).unwrap(),
        }
    }

    fn action_row(version: i64) -> WinnerActionRow {
        WinnerActionRow {
            version,
            commit_info_count: Some(1),
            txn_id: None,
            operation: Some("WRITE".into()),
            is_blind_append: None,
            in_commit_timestamp: None,
            tags: None,
            protocol_count: None,
            metadata_count: None,
            checkpoint_count: None,
        }
    }

    fn domain_row(version: i64, domain: &str) -> WinnerDomainRow {
        WinnerDomainRow {
            version,
            domain: Some(domain.into()),
            configuration: None,
            removed: Some(false),
            app_id: None,
        }
    }

    #[test]
    fn group_by_winner_matches_rows_given_in_any_order() {
        let winners = [winner(7), winner(8)];
        let actions = vec![action_row(8), action_row(7)];
        let domain_rows = vec![domain_row(8, "app.b"), domain_row(7, "app.a")];
        let facts = group_by_winner(actions, domain_rows, &winners).unwrap();
        let domains = Vec::from_iter(facts.iter().map(|winner| {
            let names = Vec::from_iter(winner.domains.iter().map(|d| d.domain.as_str()));
            (winner.version, names)
        }));
        assert_eq!(domains, [(7, vec!["app.a"]), (8, vec!["app.b"])]);
    }
}

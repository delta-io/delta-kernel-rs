//! The `txn` and `domainMetadata` actions of the winning commits, as plans.
//!
//! Each winner's commit file is read with `ScanJson`, as in [`super::file_changes`]. A winner with
//! several actions of one kind gives one row for each action. The rows come in no defined order.
//! These relations read only the top-level actions. See the manifest note on
//! [`ConflictView`](super::ConflictView).

#[cfg(test)]
mod tests;

use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::winner_plan::scan_winner_files;
use crate::KernelResult;
use crate::actions::{DOMAIN_METADATA_NAME, SET_TRANSACTION_NAME};
use crate::expressions::{Expression, col};
use crate::plans::PlanBuilder;
use crate::schema::{SchemaRef, ToSchema as _, lazy_schema_ref};
use crate::winning_commits::WinningCommits;

/// The column names of the `winner_txns` relation.
pub mod winner_txn_columns {
    /// The column names of the relation, in the order of [`super::WinnerTxn`]'s fields.
    pub mod column {
        /// The version of the winner.
        pub const VERSION: &str = "version";
        /// The application ID of the `txn` action.
        pub const APP_ID: &str = "app_id";
    }
}

/// The column names of the `winner_domains` relation.
pub mod winner_domain_columns {
    /// The column names of the relation, in the order of [`super::WinnerDomain`]'s fields.
    pub mod column {
        /// The version of the winner.
        pub const VERSION: &str = "version";
        /// The name of the domain.
        pub const DOMAIN: &str = "domain";
        /// `true` when the action removes the domain.
        pub const REMOVED: &str = "removed";
    }
}

/// One `txn` action of a winning commit.
///
/// See the manifest note on [`ConflictView`](super::ConflictView).
#[derive(Debug, Clone, PartialEq, Eq, ToSchema, TryFromStructData)]
#[schema_snake_case]
#[non_exhaustive]
pub struct WinnerTxn {
    /// The version of the winning commit.
    pub version: i64,
    /// The application ID of the `txn` action. `None` when the action has no `appId`.
    pub app_id: Option<String>,
}

/// One `domainMetadata` action of a winning commit. The configuration of the domain is not
/// included.
///
/// See the manifest note on [`ConflictView`](super::ConflictView).
#[derive(Debug, Clone, PartialEq, Eq, ToSchema, TryFromStructData)]
#[schema_snake_case]
#[non_exhaustive]
pub struct WinnerDomain {
    /// The version of the winning commit.
    pub version: i64,
    /// The name of the domain. `None` when the action has no `domain`.
    pub domain: Option<String>,
    /// `true` when the action removes the domain. `false` when the action sets it. `None` when
    /// the action has no `removed` flag.
    pub removed: Option<bool>,
}

/// Returns the plan of the `txn` actions of the winners, one row for each action.
pub(crate) fn winner_txns_plan(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    scan_winner_files(winners, TXN_SCAN_SCHEMA.clone())?
        .filter(col!(SET_TRANSACTION_NAME).is_not_null())?
        .project(
            Expression::struct_from([col!(TXN_VERSION), col!(SET_TRANSACTION_NAME, APP_ID_FIELD)]),
            WinnerTxn::schema_ref().clone(),
        )
}

/// Returns the plan of the `domainMetadata` actions of the winners, one row for each action.
pub(crate) fn winner_domains_plan(winners: &WinningCommits) -> KernelResult<PlanBuilder> {
    scan_winner_files(winners, DOMAIN_SCAN_SCHEMA.clone())?
        .filter(col!(DOMAIN_METADATA_NAME).is_not_null())?
        .project(
            Expression::struct_from([
                col!(DOMAIN_VERSION),
                col!(DOMAIN_METADATA_NAME, DOMAIN_FIELD),
                col!(DOMAIN_METADATA_NAME, REMOVED_FIELD),
            ]),
            WinnerDomain::schema_ref().clone(),
        )
}

// === Plan internals ===

const TXN_VERSION: &str = winner_txn_columns::column::VERSION;
const DOMAIN_VERSION: &str = winner_domain_columns::column::VERSION;
// The raw field names of the `txn` and `domainMetadata` actions.
const APP_ID_FIELD: &str = "appId";
const DOMAIN_FIELD: &str = "domain";
const REMOVED_FIELD: &str = "removed";

/// The `txn` action of each winner.
static TXN_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (TXN_VERSION): LONG,
    nullable (SET_TRANSACTION_NAME): { nullable (APP_ID_FIELD): STRING },
};

/// The `domainMetadata` action of each winner.
static DOMAIN_SCAN_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    not_null (DOMAIN_VERSION): LONG,
    nullable (DOMAIN_METADATA_NAME): {
        nullable (DOMAIN_FIELD): STRING,
        nullable (REMOVED_FIELD): BOOLEAN,
    },
};

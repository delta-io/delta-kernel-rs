//! Checking-group selection and fixed lint catalog metadata.

use serde::{Deserialize, Serialize};

/// Selects checking groups and whether catalog warnings fail the inspection.
///
/// Disabling both groups requests no checks, performs no I/O and leaves the target unresolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// Check protocol, schema, properties and metadata state.
    pub metadata: bool,
    /// Check file actions, statistics and commit semantics.
    pub content: bool,
    /// Treat catalog Warning diagnostics as errors without changing their basis.
    pub warnings_as_errors: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            metadata: true,
            content: false,
            warnings_as_errors: true,
        }
    }
}

impl Config {
    pub(super) fn has_enabled(self) -> bool {
        self.metadata || self.content
    }

    pub(super) fn selects(self, group: Group) -> bool {
        match group {
            Group::Log => self.has_enabled(),
            Group::Metadata => self.metadata,
            Group::Content => self.content,
        }
    }
}

/// A lint's owning family; Log is shared by either selected checking group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Group {
    /// Shared transaction-log checks.
    Log,
    /// Protocol, schema, configuration, and metadata checks.
    Metadata,
    /// File actions, statistics metadata, and commit semantics.
    Content,
}

/// A warning or error classification; Config controls warning promotion.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// A diagnostic that permits a successful execution outcome.
    Warning,
    /// A diagnostic that fails the lint outcome.
    Error,
}

/// The authority for a lint's assertion, independent of its effective severity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Basis {
    /// An established Delta protocol requirement.
    Protocol,
    /// Advice or an optional writer expectation.
    Recommendation,
    /// A consistency or producer-compatibility requirement established by available evidence.
    Consistency,
}

/// A statically declared lint, including obligations whose checking code is unavailable.
#[derive(Clone, Debug, Serialize)]
pub struct RuleDescriptor {
    /// Stable identifier used by diagnostics and coverage.
    pub id: &'static str,
    /// Family selected by Config.
    pub group: Group,
    /// Fixed catalog severity before warning promotion.
    pub severity: Severity,
    /// Authority retained even when warnings are promoted.
    pub basis: Basis,
    /// Caller-facing explanation of the lint's assertion.
    pub documentation: &'static str,
    /// Whether the inventory has an evaluator for this obligation.
    pub implemented: bool,
}

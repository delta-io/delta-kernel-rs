//! One execution writes checkpoint files and returns only bounded hint inputs to Kernel.

use url::Url;

use super::*;
use crate::checkpoint::{CheckpointNaming, V2CheckpointConfig};
use crate::expressions::TryFromStructRows;
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteParquet};
use crate::plans::{Plan, PlanResult};
use crate::{DeltaError, Engine, Result};

impl CheckpointWriter {
    /// Chooses root naming for declarative checkpoint plans.
    ///
    /// Classic Parquet is the default. UUID roots require V2.
    pub fn with_checkpoint_naming(mut self, naming: CheckpointNaming) -> Self {
        self.checkpoint_naming = naming;
        self
    }

    /// Selects inline file actions or sidecars for declarative V2 writes.
    ///
    /// Inline file actions are the default. Sidecars require a V2 table. The executor chooses
    /// sidecar grouping; a nonzero file-action hint does not constrain those groups.
    pub fn with_v2_checkpoint_config(mut self, config: V2CheckpointConfig) -> Self {
        self.v2_checkpoint_config = config;
        self
    }

    /// Builds one plan that writes a checkpoint and computes all `_last_checkpoint` inputs.
    ///
    /// V1 and V2 default to a single classic-named Parquet file. V2 supports sidecars through
    /// [`Self::with_v2_checkpoint_config`] and UUID-named Parquet roots through
    /// [`Self::with_checkpoint_naming`]. Counts share the rows used by the writes, and byte totals
    /// use completed file descriptors. All output depends on the
    /// successful root write. Execute once and pass the complete result to
    /// [`Self::last_checkpoint_bytes_from_result`], then atomically publish the returned bytes.
    /// Collation-specific bounds remain in JSON stats, without a separate sampling query.

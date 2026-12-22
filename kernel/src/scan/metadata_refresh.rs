//! Plans live-file metadata refreshes from connector-owned relations.

use std::sync::Arc;

use super::scan_plan::MetadataPlanner;
use super::{PartitionValuesOptions, StatsOptions};
use crate::action_reconciliation::plan::VERSION;
use crate::plans::{Plan, RelationRef};
use crate::{Engine, KernelError, Result, Snapshot, Version};

impl Snapshot {
    /// Plans this snapshot's complete live adds using a retained relation and newer commits.
    ///
    /// `relation` must contain complete, reconciled, unfiltered live adds for this table at
    /// `base_version`. Its declared schema describes the actual retained rows, with an `add`
    /// struct using Delta action field names. Statistics may be JSON in `add.stats`, structured
    /// in `add.stats_parsed`, or both. Struct fields are matched recursively by name; extra fields
    /// are omitted and absent optional action fields are filled with NULL. The schema must include
    /// `path`, `size`, `partitionValues`, `modificationTime`, and `dataChange` with their Delta
    /// action types, regardless of their declared nullability.
    ///
    /// The caller guarantees the table/storage context, completeness, and compatible
    /// interpretation of retained parsed values. File paths and deletion-vector identities must
    /// use the same representation as the log tail. A schema cannot establish those guarantees.
    /// The relation may have been produced by any reader; no original scan is needed.
    ///
    /// `stats` and `partitions` specify the current output request. The result uses the same
    /// nested `add` layout as [`crate::scan::Scan::declarative_metadata_scan_plan`], without a row
    /// version. Keep the input relation resolvable until execution completes. The returned plan
    /// can outlive the snapshot, and its retained result can seed another refresh at this
    /// snapshot's version.
    ///
    /// Returns `None` to request a full rebuild when the available log segment cannot cover
    /// `(base_version, self.version()]` or the retained statistics cannot serve this request.
    /// Same-version refresh and typed empty input return `Some(plan)`. Planning does not resolve
    /// the relation or copy its rows into Kernel. An unresolved or evicted relation is an
    /// execution error, rather than a rebuild signal.
    ///
    /// Returns an error for a future base version, invalid relation field types, or unsupported
    /// declarative metadata options/table features. Input rows must be valid Add actions; schema
    /// validation does not validate their values or enforce completeness.
    pub fn plan_metadata_refresh(
        self: Arc<Self>,
        engine: &dyn Engine,
        base_version: Version,
        relation: RelationRef,
        stats: StatsOptions,
        partitions: PartitionValuesOptions,
    ) -> Result<Option<Plan>> {
        if base_version > self.version() {
            return Err(KernelError::generic(format!(
                "metadata relation version {base_version} is newer than snapshot {}",
                self.version(),
            ))
            .into());
        }
        let scan = self
            .scan_builder()
            .with_stats(stats)
            .with_partition_values(partitions)
            .build()?;
        scan.ensure_declarative_metadata_supported(engine)?;
        let mut planner = MetadataPlanner::try_from_scan(&scan)?;
        let Some(base) = planner.relation_adds(base_version, relation)? else {
            return Ok(None);
        };
        let segment = scan.snapshot.log_segment();
        if segment
            .checkpoint_version
            .is_some_and(|version| base_version < version)
            || !segment.has_replay_after(base_version)
        {
            return Ok(None);
        }
        let tail = planner.commit_actions(Some(base_version))?;
        Ok(Some(
            planner
                .replay_actions(tail, base)?
                .project_patch(|patch| patch.drop(VERSION))?
                .build()?,
        ))
    }
}

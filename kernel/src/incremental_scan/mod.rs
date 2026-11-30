//! Streams the file-action diff between two table versions. See
//! [`IncrementalScanBuilder`] for the entry point.

use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use url::Url;

use crate::commit_range::CommitRange;
use crate::engine_data::{FilteredEngineData, GetData, RowVisitor};
use crate::expressions::{ColumnName, column_name};
use crate::log_replay::deduplicator::{Deduplicator, FileActionInfo};
use crate::log_replay::{FileActionDeduplicator, FileActionKey};
use crate::path::ParsedLogPath;
use crate::scan::data_skipping::DataSkippingFilter;
use crate::scan::{
    COMMIT_READ_SCHEMA, PartitionValuesOptions, PhysicalPredicate, map_to_struct_options,
};
use crate::schema::{ColumnNamesAndTypes, DataType};
use crate::snapshot::SnapshotRef;
use crate::table_features::Operation;
use crate::utils::require;
use crate::{
    Engine, EngineData, Error, FileDataReadResultIterator, FileMeta, KernelError, KernelResult,
    PredicateRef, Result, Version,
};

/// Builder for an incremental scan over `(base_version, target_version]`. Construct via
/// [`crate::Snapshot::incremental_scan_builder`] and drive with
/// [`IncrementalScanBuilder::build`].
#[derive(Debug)]
pub struct IncrementalScanBuilder {
    target_snapshot: SnapshotRef,
    base_version: Version,
    predicate: Option<PredicateRef>,
    partition_values_options: PartitionValuesOptions,
    read_commits_across_checkpoints: bool,
}

impl IncrementalScanBuilder {
    /// Create a new builder for the range `(base_version, target_snapshot.version()]`.
    pub(crate) fn new(target_snapshot: impl Into<SnapshotRef>, base_version: Version) -> Self {
        Self {
            target_snapshot: target_snapshot.into(),
            base_version,
            predicate: None,
            partition_values_options: PartitionValuesOptions::default(),
            read_commits_across_checkpoints: false,
        }
    }

    /// Restrict the streamed live `Add` actions to those whose file stats do not provably
    /// exclude `predicate`. `None` (the default) preserves the current behavior: every live
    /// Add is streamed.
    ///
    /// Removes are unaffected: they are never pruned and must all be reported so consumers can
    /// drop stale cached entries. Skipping is best-effort and conservative: a file is dropped
    /// only when its stats prove no row can match, and files without stats are always kept.
    ///
    /// Skipping reuses the same stats-based filter the read path uses: data-column predicates
    /// prune against file stats parsed from `add.stats`, and partition-column predicates prune
    /// against the file's partition values. The surviving Add set matches what a full scan at the
    /// target version with the same predicate would keep among these added files. Skipping never
    /// drops a file a cold scan would keep, so consumers must re-apply the predicate at read time
    /// regardless.
    pub fn with_predicate(mut self, predicate: impl Into<Option<PredicateRef>>) -> Self {
        self.predicate = predicate.into();
        self
    }

    /// Configure how partition values are interpreted when pruning with [`Self::with_predicate`].
    /// The timezone option has no effect without a predicate on partition columns.
    ///
    /// Defaults to [`PartitionValuesOptions::default`].
    ///
    /// Kernel does not yet support [`PartitionValuesOptions::with_struct`] in incremental scans.
    /// Passing it causes [`Self::build`] to return an error.
    pub fn with_partition_values(
        mut self,
        partition_values_options: PartitionValuesOptions,
    ) -> Self {
        self.partition_values_options = partition_values_options;
        self
    }

    /// Also serve ranges that start at or before the target snapshot's checkpoint, by listing
    /// `_delta_log/` for the in-range commits that the target's log segment does not hold.
    ///
    /// This costs one `_delta_log/` listing, and only when the target's log segment does not
    /// cover `(base_version, target_version]`. Without this option, [`Self::build`] returns
    /// `None` for such ranges.
    pub fn read_commits_across_checkpoints(mut self) -> Self {
        self.read_commits_across_checkpoints = true;
        self
    }

    /// Build the incremental scan stream, or `None` if the range cannot be served from commit
    /// JSONs (consumers should fall back to a full scan via [`crate::Snapshot::scan_builder`]).
    /// That happens when the target snapshot's log segment does not cover
    /// `(base_version, target_version]` and either [`Self::read_commits_across_checkpoints`] is
    /// off or `_delta_log/` lacks an in-range commit that the segment does not hold. It also
    /// happens when some commit in the range may record file actions outside its commit JSON
    /// (e.g. adaptiveMetadata manifest commits). TODO(#2866): serve such ranges by reading their
    /// file actions from the metadata tree instead of returning `None`.
    ///
    /// Reads the in-range commits after the target's checkpoint from the target snapshot's
    /// already-validated log segment, without re-listing `_delta_log/`. For catalog-managed
    /// tables that's important: the snapshot's `log_tail` carries staged commits that a fresh
    /// storage listing would miss. Only [`Self::read_commits_across_checkpoints`] lists
    /// `_delta_log/`, and only for the in-range commits at or before the target's checkpoint.
    ///
    /// Validates only the target's reader features via [`Operation::Scan`]. When
    /// [`Self::read_commits_across_checkpoints`] is enabled, commits in the range may predate a
    /// feature drop, so the target's `readerFeatures` need not cover every commit in the range.
    /// Kernel itself decodes only path and `deletionVector.*` from each row. Consumers that
    /// decode pass-through fields (stats, partitionValues, baseRowId) should interpret each row
    /// against the protocol at that row's commit version, not naively against the target snapshot.
    ///
    /// # Errors
    /// - `Err` if `base_version >= target_snapshot.version()` (caller error).
    /// - [`KernelError::Unsupported`] if typed partition value output is requested.
    /// - [`KernelError::MissingColumn`] if a [`with_predicate`](Self::with_predicate) predicate
    ///   references a column absent from the table schema.
    /// - `Err` if the target snapshot's protocol contains an unsupported reader feature.
    /// - `Err` if the engine fails to read the log.
    pub fn build(self, engine: &dyn Engine) -> Result<Option<IncrementalScanStream>> {
        // TODO(#2493): the version validation, the snapshot-commit-list extraction and
        // clipping below, and the "snapshot covers the range" check should all be replaced
        // by a single `CommitRange::builder_from(...).build(engine)` call once it can also
        // list the commits at or before the snapshot's checkpoint.
        // https://github.com/delta-io/delta-kernel-rs/issues/2493
        let target_version = self.target_snapshot.version();
        require!(
            self.base_version < target_version,
            Error::Kernel(KernelError::generic(format!(
                "IncrementalScanBuilder: base_version ({}) must be less than target_version ({})",
                self.base_version, target_version
            )))
        );
        // TODO(#3702): Support returning parsed partition values in incremental scans.
        require!(
            !self.partition_values_options.parsed_struct,
            Error::Kernel(KernelError::unsupported(
                "Kernel does not yet support returning parsed partition values in incremental scans"
            ))
        );
        // Resolve the predicate into an Add-side skipping strategy up front so `build` can
        // fail fast on a malformed predicate (e.g. references to unknown columns), rather
        // than surfacing the error lazily from the stream.
        let add_skipping = self.resolve_add_skipping(engine)?;
        // `base_version < target_version` above guarantees `base_version < u64::MAX`, but use
        // `checked_add` to make the dependency explicit and panic-free.
        let start_version = self.base_version.checked_add(1).ok_or_else(|| {
            KernelError::generic("IncrementalScanBuilder: base_version + 1 overflowed u64")
        })?;

        // TODO(#2552): surface in-range protocol/metadata changes to the consumer.
        self.target_snapshot
            .table_configuration()
            .ensure_operation_supported(Operation::Scan)?;

        // TODO(#2493): replace this block with one `CommitRange::builder_from(...)` call once it
        // can also list the commits at or before the snapshot's checkpoint.
        // The commits after the checkpoint come from the snapshot's already-validated commit
        // list, not from a storage listing. This is correct for catalog-managed tables: the
        // snapshot's log_segment
        // includes any staged/ratified-but-unpublished commits passed in via `with_log_tail`,
        // which a fresh storage listing would silently miss. `CommitRange` will own this
        // listing-and-validation responsibility centrally.
        let snapshot_commits = &self
            .target_snapshot
            .log_segment()
            .listed
            .ascending_commit_files;
        let snapshot_first_version = snapshot_commits.first().map(|c| c.version);

        // TODO(#2493): this "snapshot covers range" check becomes a typed error from
        // `CommitRange::build` (e.g. `KernelError::CommitsUnavailable { missing: Range<Version>
        // }`), pattern-matched here to return `None`.
        let listed_commits = if snapshot_first_version.is_some_and(|v| v <= start_version) {
            Vec::new()
        } else if self.read_commits_across_checkpoints {
            // The segment holds every commit after the target's checkpoint, so the missing
            // commits end at the checkpoint version. A checkpoint exists only for a published
            // version, so a plain listing finds them all without the catalog's log tail. A
            // segment without a checkpoint starts at version 0 and covers every range, so the
            // `else` branch is defensive.
            let Some(end_version) = self.target_snapshot.log_segment().checkpoint_version else {
                return Ok(None);
            };
            match self.list_published_commits(engine, start_version, end_version)? {
                Some(commits) => commits,
                None => return Ok(None),
            }
        } else {
            return Ok(None);
        };

        // TODO(#2866): derive in-range manifest commits' file changes from the metadata tree
        // instead of falling back.
        #[cfg(feature = "adaptive-metadata-in-dev")]
        if self
            .target_snapshot
            .last_manifest_commit(engine)?
            .is_some_and(|last| last.may_have_tree_only_file_actions_after(self.base_version))
        {
            return Ok(None);
        }

        // Collect in-range commit locations in newest-first order. Handing all of them to
        // `read_json_files` in a single call lets the engine's prefetch (e.g.
        // `DefaultEngine`'s `buffered(buffer_size)`) overlap object-store GETs across
        // commits, instead of paying first-byte latency once per commit serially.
        // Newest-first order gives `FileActionDeduplicator` newest-wins semantics across
        // the range.
        let commit_locations: Vec<FileMeta> = listed_commits
            .iter()
            .chain(
                snapshot_commits
                    .iter()
                    .filter(|c| c.version >= start_version && c.version <= target_version),
            )
            .rev()
            .map(|c| c.location.clone())
            .collect();

        let actions = engine.json_handler().read_json_files(
            &commit_locations,
            COMMIT_READ_SCHEMA.clone(),
            None,
        )?;

        Ok(Some(IncrementalScanStream {
            base_version: self.base_version,
            target_version,
            actions,
            add_skipping,
            seen_file_keys: HashSet::new(),
            live_adds: HashSet::new(),
            removes: HashSet::new(),
            errored: false,
            dv_normalization_root: self
                .target_snapshot
                .table_configuration()
                .dv_normalization_root(),
        }))
    }

    /// Lists the published commits in `[start_version, end_version]` from `_delta_log/`, or
    /// returns `None` if any of them is missing.
    fn list_published_commits(
        &self,
        engine: &dyn Engine,
        start_version: Version,
        end_version: Version,
    ) -> Result<Option<Vec<ParsedLogPath>>> {
        let range = match CommitRange::builder_for(self.target_snapshot.table_root(), start_version)
            .with_end_version(end_version)
            .build(engine)
        {
            Ok(range) => range,
            Err(e)
                if matches!(
                    e.without_backtrace(),
                    KernelError::StartVersionNotFound { .. }
                        | KernelError::MissingVersion(_)
                        | KernelError::EmptyLog
                ) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        };
        Ok(Some(range.commit_files()?.collect::<KernelResult<_>>()?))
    }

    /// Lowers `self.predicate` into the per-batch skipping strategy applied to live Adds.
    ///
    /// Returns [`AddSkipping::KeepAll`] when there is no predicate, when the predicate is
    /// useless for data skipping ([`PhysicalPredicate::None`]), or when the filter cannot be
    /// constructed. [`AddSkipping::SkipAll`] when the predicate statically excludes every file
    /// ([`PhysicalPredicate::StaticSkipAll`]); the stream still reports Removes but yields no
    /// live Adds. [`AddSkipping::Filter`] carries the reusable [`DataSkippingFilter`].
    fn resolve_add_skipping(&self, engine: &dyn Engine) -> KernelResult<AddSkipping> {
        let Some(predicate) = self.predicate.as_ref() else {
            return Ok(AddSkipping::KeepAll);
        };

        let table_configuration = self.target_snapshot.table_configuration();
        let logical_schema = table_configuration.logical_schema();
        let column_mapping_mode = table_configuration.column_mapping_mode();
        match PhysicalPredicate::try_new(predicate, &logical_schema, column_mapping_mode)? {
            PhysicalPredicate::StaticSkipAll => Ok(AddSkipping::SkipAll),
            PhysicalPredicate::None => Ok(AddSkipping::KeepAll),
            PhysicalPredicate::Some(physical_predicate, _referenced_schema) => {
                // Reuse the same raw-action-batch filter the change-data-feed path builds:
                // parse stats from `add.stats` JSON and partition values from
                // `add.partitionValues`, then skip against the shared `DataSkippingFilter`.
                // `None` (predicate ineligible for skipping) degrades to keep-all.
                //
                // Here we pass the timezone to MapToStruct unconditionally, even if the predicate
                // does not reference a TIMESTAMP partition column. As a result, data skipping fails
                // for an invalid timezone whenever it evaluates a predicate on any partition
                // column. This is an intentional choice to reduce branches.
                let filter = DataSkippingFilter::for_raw_action_batch(
                    engine,
                    physical_predicate,
                    table_configuration,
                    COMMIT_READ_SCHEMA.clone(),
                    map_to_struct_options(
                        self.partition_values_options.timestamp_timezone.as_deref(),
                    ),
                );
                Ok(filter.map_or(AddSkipping::KeepAll, |f| AddSkipping::Filter(Arc::new(f))))
            }
        }
    }
}

/// How the streamed live `Add` actions are pruned against the builder's predicate.
enum AddSkipping {
    /// No predicate, or a predicate useless for data skipping: every live Add is streamed.
    KeepAll,
    /// The predicate statically excludes every file: no live Add is streamed (Removes are
    /// still reported).
    SkipAll,
    /// Prune each Add batch through the stats-based filter, keeping only Adds the predicate
    /// cannot provably exclude.
    Filter(Arc<DataSkippingFilter>),
}

/// Streaming output of an incremental scan over `(base_version, target_version]`.
/// Yields live Add batches as [`FilteredEngineData`] in newest-first order via
/// [`Iterator::next`]; call [`into_summary`] or [`into_listing`] to terminate and recover
/// the live file-key sets.
///
/// An Add is "live" at the target if, walking commits newest-first and keying by
/// `(path, dv_unique_id)`, it is the first occurrence of that key (first-seen-wins dedup)
/// and no later commit in the range contains a Remove for the same key — i.e. the file is
/// still in the table at `target_version`.
///
/// On error, `next()` yields `Some(Err(_))` once and returns `None` on every subsequent
/// call; the stream's dedup state is incomplete, so terminal methods then return `Err`
/// rather than producing a partial summary.
///
/// [`into_summary`]: Self::into_summary
/// [`into_listing`]: Self::into_listing
pub struct IncrementalScanStream {
    base_version: Version,
    target_version: Version,
    actions: FileDataReadResultIterator,
    add_skipping: AddSkipping,
    seen_file_keys: HashSet<FileActionKey>,
    live_adds: HashSet<FileActionKey>,
    removes: HashSet<FileActionKey>,
    errored: bool,
    /// Table root for normalizing paths. `Some` iff adaptiveMetadata is enabled.
    dv_normalization_root: Option<Url>,
}

impl Iterator for IncrementalScanStream {
    type Item = KernelResult<FilteredEngineData>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.errored {
            return None;
        }
        loop {
            match self.actions.next()? {
                Err(e) => {
                    self.errored = true;
                    return Some(Err(e));
                }
                Ok(batch) => match process_batch(
                    batch,
                    &self.add_skipping,
                    &mut self.seen_file_keys,
                    &mut self.live_adds,
                    &mut self.removes,
                    self.dv_normalization_root.clone(),
                ) {
                    Ok(Some(filtered)) => return Some(Ok(filtered)),
                    Ok(None) => continue,
                    Err(e) => {
                        self.errored = true;
                        return Some(Err(e));
                    }
                },
            }
        }
    }
}

impl IncrementalScanStream {
    /// Drain any unread batches, then return the live file-key sets without applying
    /// cross-snapshot dedup. Consumers can intersect these against whatever base
    /// data structure they prefer.
    ///
    /// # Errors
    /// - [`KernelError::IOError`], [`KernelError::ObjectStore`], or [`KernelError::Reqwest`] on
    ///   transient I/O while reading commit JSONs. Retryable by rebuilding the stream.
    /// - [`KernelError::FileNotFound`] if a commit was vacuumed between
    ///   [`IncrementalScanBuilder::build`] and stream consumption. Rebuilding will likely return
    ///   `Ok(None)` (commits unavailable); fall back to [`crate::Snapshot::scan_builder`].
    /// - [`KernelError::MalformedJson`] or [`KernelError::Arrow`] (default-engine) on commit JSON
    ///   corruption. Not retryable.
    /// - [`KernelError::Generic`] on malformed `deletionVector` fields in a commit row, or on
    ///   "cannot finish a stream that previously errored" when a terminal method is called after a
    ///   prior `next()` returned `Err`. Rebuild to retry the latter; the former indicates table
    ///   corruption.
    pub fn into_summary(mut self) -> KernelResult<IncrementalScanSummary> {
        if self.errored {
            return Err(KernelError::generic(
                "IncrementalScanStream: cannot finish a stream that previously errored",
            ));
        }
        // Drain anything the consumer didn't pull. `self.next()` propagates errors via
        // `Some(Err(_))` and sets `errored`; the `?` below surfaces them.
        for item in self.by_ref() {
            item?;
        }
        Ok(IncrementalScanSummary {
            base_version: self.base_version,
            target_version: self.target_version,
            live_adds: self.live_adds,
            removes: self.removes,
        })
    }

    /// Eager helper: collect every live Add batch into a [`Vec`], then call
    /// [`into_summary`] to recover the file-key sets. Use this when the diff fits in memory
    /// and the consumer prefers the simpler eager shape over the iterator pattern.
    ///
    /// The returned `Vec` may contain multiple batches per source commit: the engine is
    /// free to split a commit's rows across [`ActionsBatch`] yields (e.g. by JSON-reader
    /// batch-size limits). One yielded batch produces at most one `Vec` entry, and a
    /// commit whose Adds were all cancelled by later Removes produces no entry at all.
    ///
    /// # Errors
    /// See [`into_summary`].
    ///
    /// [`into_summary`]: Self::into_summary
    /// [`ActionsBatch`]: crate::log_replay::ActionsBatch
    pub fn into_listing(mut self) -> KernelResult<IncrementalListing> {
        let mut add_files: Vec<FilteredEngineData> = Vec::new();
        for item in self.by_ref() {
            add_files.push(item?);
        }
        let summary = self.into_summary()?;
        Ok(IncrementalListing { summary, add_files })
    }

    /// Drain any unread batches, then intersect `base_keys` against the live-Add file-key
    /// set to compute `duplicate_adds` (file keys in the consumer's base listing that the
    /// range re-adds with new metadata, e.g. OPTIMIZE / liquid clustering re-tag).
    ///
    /// Streaming form: accepts borrowed keys from any source (`&HashSet`, `&Vec`, `&[…]`,
    /// `map.keys()`, custom iterator). Kernel streams `base_keys` once and probes the
    /// live-Add set per element. Work is `O(|base|)` with no call-site clones. Use this
    /// when your cache holds keys in a streamable shape and you don't have a faster
    /// `contains` lookup.
    ///
    /// Prefer [`into_summary_against_base_closure`] when your cache supports
    /// `contains`-style lookup (HashMap, HashSet, BTreeMap, custom index). That form
    /// iterates the (typically much smaller) live-Add set and probes your base via the
    /// supplied closure, dropping work from `O(|base|)` to `O(|live_adds|)`.
    ///
    /// # Errors
    /// See [`into_summary`].
    ///
    /// [`into_summary`]: Self::into_summary
    /// [`into_summary_against_base_closure`]: Self::into_summary_against_base_closure
    pub fn into_summary_against_base_iter<'a>(
        self,
        base_keys: impl IntoIterator<Item = &'a FileActionKey>,
    ) -> KernelResult<IncrementalScanSummaryAgainstBase> {
        let summary = self.into_summary()?;
        let duplicate_adds: HashSet<FileActionKey> = base_keys
            .into_iter()
            .filter(|k| summary.live_adds.contains(*k))
            .cloned()
            .collect();
        Ok(IncrementalScanSummaryAgainstBase {
            base_version: summary.base_version,
            target_version: summary.target_version,
            duplicate_adds,
            removes: summary.removes,
        })
    }

    /// Predicate form of [`into_summary_against_base_iter`]: pass a closure that answers
    /// "is this key in your base?" Iterates the live-Add set (typically much smaller than
    /// the base) and calls `base_contains` once per live-Add key.
    ///
    /// Works with any base shape that supports membership lookup:
    /// - `HashMap<FileActionKey, _>` -> `|k| map.contains_key(k)`
    /// - `HashSet<FileActionKey>` -> `|k| set.contains(k)`
    /// - `BTreeMap<FileActionKey, _>` -> `|k| map.contains_key(k)`
    /// - Sorted `Vec<FileActionKey>` -> `|k| vec.binary_search(k).is_ok()`
    ///
    /// # Errors
    /// See [`into_summary`].
    ///
    /// [`into_summary`]: Self::into_summary
    /// [`into_summary_against_base_iter`]: Self::into_summary_against_base_iter
    pub fn into_summary_against_base_closure(
        self,
        base_contains: impl Fn(&FileActionKey) -> bool,
    ) -> KernelResult<IncrementalScanSummaryAgainstBase> {
        let summary = self.into_summary()?;
        let duplicate_adds: HashSet<FileActionKey> = summary
            .live_adds
            .iter()
            .filter(|k| base_contains(k))
            .cloned()
            .collect();
        Ok(IncrementalScanSummaryAgainstBase {
            base_version: summary.base_version,
            target_version: summary.target_version,
            duplicate_adds,
            removes: summary.removes,
        })
    }

    /// Eager classified helper: collect every live Add batch and call
    /// [`into_summary_against_base_iter`] against `base_keys`. Returns an
    /// [`IncrementalListingAgainstBase`] with the classified summary.
    ///
    /// Prefer [`into_listing_against_base_closure`] when your base supports `contains`-style
    /// lookup — see [`into_summary_against_base_closure`] for the rationale.
    ///
    /// # Errors
    /// See [`into_summary`].
    ///
    /// [`into_summary`]: Self::into_summary
    /// [`into_summary_against_base_iter`]: Self::into_summary_against_base_iter
    /// [`into_summary_against_base_closure`]: Self::into_summary_against_base_closure
    /// [`into_listing_against_base_closure`]: Self::into_listing_against_base_closure
    pub fn into_listing_against_base_iter<'a>(
        mut self,
        base_keys: impl IntoIterator<Item = &'a FileActionKey>,
    ) -> KernelResult<IncrementalListingAgainstBase> {
        let mut add_files: Vec<FilteredEngineData> = Vec::new();
        for item in self.by_ref() {
            add_files.push(item?);
        }
        let summary = self.into_summary_against_base_iter(base_keys)?;
        Ok(IncrementalListingAgainstBase { summary, add_files })
    }

    /// Predicate form of [`into_listing_against_base_iter`]; see
    /// [`into_summary_against_base_closure`] for the rationale.
    ///
    /// # Errors
    /// See [`into_summary`].
    ///
    /// [`into_summary`]: Self::into_summary
    /// [`into_listing_against_base_iter`]: Self::into_listing_against_base_iter
    /// [`into_summary_against_base_closure`]: Self::into_summary_against_base_closure
    pub fn into_listing_against_base_closure(
        mut self,
        base_contains: impl Fn(&FileActionKey) -> bool,
    ) -> KernelResult<IncrementalListingAgainstBase> {
        let mut add_files: Vec<FilteredEngineData> = Vec::new();
        for item in self.by_ref() {
            add_files.push(item?);
        }
        let summary = self.into_summary_against_base_closure(base_contains)?;
        Ok(IncrementalListingAgainstBase { summary, add_files })
    }
}

impl std::fmt::Debug for IncrementalScanStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IncrementalScanStream")
            .field("base_version", &self.base_version)
            .field("target_version", &self.target_version)
            .field("live_adds", &self.live_adds.len())
            .field("removes", &self.removes.len())
            .field("errored", &self.errored)
            .finish()
    }
}

/// Live file-key sets without cross-snapshot classification, returned by
/// [`IncrementalScanStream::into_summary`].
///
/// Each set element is a [`FileActionKey`] of `(path, dv_unique_id)`. Consumers should match
/// on the full key rather than just the path: the same path with different DV ids (e.g. an
/// `add(P, dv=new) + remove(P, dv=old)` DV-replacement pair) refers to distinct logical
/// files, and collapsing to path alone loses that distinction.
///
/// To compare against keys built from a [`DeletionVectorDescriptor`], derive the DV id with
/// [`DeletionVectorDescriptor::unique_id_for`] using the scan's target snapshot.
///
/// [`DeletionVectorDescriptor`]: crate::actions::deletion_vector::DeletionVectorDescriptor
/// [`DeletionVectorDescriptor::unique_id_for`]: crate::actions::deletion_vector::DeletionVectorDescriptor::unique_id_for
#[derive(Debug)]
#[non_exhaustive]
pub struct IncrementalScanSummary {
    /// Exclusive lower bound of the scan range, as supplied to [`IncrementalScanBuilder`].
    pub base_version: Version,
    /// Inclusive upper bound; equals the source snapshot's version.
    pub target_version: Version,
    /// File keys of live Add actions in `(base_version, target_version]` (i.e. Adds whose
    /// `(path, dv_unique_id)` is still present at `target_version`).
    pub live_adds: HashSet<FileActionKey>,
    /// File keys of Remove actions in `(base_version, target_version]`, deduped
    /// first-seen-wins by `(path, dv_unique_id)`.
    pub removes: HashSet<FileActionKey>,
}

/// Eager output of [`IncrementalScanStream::into_listing`]: the buffered Add
/// batches plus the summary (no cross-snapshot classification).
#[non_exhaustive]
pub struct IncrementalListing {
    /// Live Add and Remove file-key sets for the range.
    pub summary: IncrementalScanSummary,
    /// All live Add batches in descending commit-version order. One entry per source
    /// commit batch that produced any live Adds.
    pub add_files: Vec<FilteredEngineData>,
}

impl std::fmt::Debug for IncrementalListing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IncrementalListing")
            .field("summary", &self.summary)
            .field("add_files_batch_count", &self.add_files.len())
            .finish()
    }
}

/// Cross-snapshot-classified file-key sets, returned by
/// [`IncrementalScanStream::into_summary_against_base_iter`] (or its closure variant).
///
/// To advance a delta-on-base file listing cache, append the streamed Add batches to
/// the delta layer and use the union `removes U duplicate_adds` as the remove-mask
/// against the base. Both sets are required: `removes` masks files that left the table;
/// `duplicate_adds` masks the stale base entry of each file the range re-added with new
/// metadata. Matching against the full `(path, dv_unique_id)` key (not path alone) keeps
/// distinct DV-revision entries separate.
#[derive(Debug)]
#[non_exhaustive]
pub struct IncrementalScanSummaryAgainstBase {
    /// Exclusive lower bound of the scan range.
    pub base_version: Version,
    /// Inclusive upper bound; equals the source snapshot's version.
    pub target_version: Version,
    /// File keys from the live Add stream that also appear in the consumer's base
    /// listing (metadata-only re-adds, e.g. OPTIMIZE / liquid clustering re-tag).
    /// The corresponding rows are still in the streamed Adds.
    pub duplicate_adds: HashSet<FileActionKey>,
    /// File keys of Remove actions in the range. Consumers must union this with
    /// `duplicate_adds` when masking the base.
    pub removes: HashSet<FileActionKey>,
}

/// Eager output of [`IncrementalScanStream::into_listing_against_base_iter`] (or its
/// closure variant): the buffered
/// Add batches plus the classified summary.
#[non_exhaustive]
pub struct IncrementalListingAgainstBase {
    /// Classified file-key sets for the range; see [`IncrementalScanSummaryAgainstBase`].
    pub summary: IncrementalScanSummaryAgainstBase,
    /// All live Add batches in descending commit-version order.
    pub add_files: Vec<FilteredEngineData>,
}

impl std::fmt::Debug for IncrementalListingAgainstBase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IncrementalListingAgainstBase")
            .field("summary", &self.summary)
            .field("add_files_batch_count", &self.add_files.len())
            .finish()
    }
}

/// Visit one commit-batch, updating dedup state and accumulators. Returns the filtered Add
/// rows for this batch, or `None` if no Adds survived dedup (and skipping) in this batch.
///
/// When `add_skipping` carries a [`DataSkippingFilter`], a per-row stats mask is computed
/// once for the batch and AND-ed into the live-Add selection: an Add whose stats prove it
/// cannot match the predicate is dropped from both the emitted selection vector and the
/// `live_adds` set, keeping the streamed batches and the summary consistent. A skipped Add
/// still advances dedup state (its `(path, dv_unique_id)` key is recorded as seen) so an
/// older duplicate of the same file cannot leak through, matching newest-wins semantics.
/// Removes are never skipped.
fn process_batch(
    batch: Box<dyn EngineData>,
    add_skipping: &AddSkipping,
    seen_file_keys: &mut HashSet<FileActionKey>,
    live_adds: &mut HashSet<FileActionKey>,
    removes: &mut HashSet<FileActionKey>,
    dv_normalization_root: Option<Url>,
) -> KernelResult<Option<FilteredEngineData>> {
    let row_count = batch.len();
    let mut adds_sel = vec![false; row_count];

    // Per-row "keep this Add" mask derived from the predicate. `true` (the default) keeps the
    // Add; `false` drops it. `SkipAll` drops every Add; `KeepAll` keeps every Add; `Filter`
    // consults the stats-based skipper (which conservatively keeps rows it cannot disprove,
    // including Removes and stats-less files).
    let keep_add: Vec<bool> = match add_skipping {
        AddSkipping::KeepAll => vec![true; row_count],
        AddSkipping::SkipAll => vec![false; row_count],
        AddSkipping::Filter(filter) => filter.apply(batch.as_ref())?,
    };

    let deduplicator = FileActionDeduplicator::new(
        seen_file_keys,
        true, // commit batches always update the seen set
        ADD_PATH_INDEX,
        ADD_SIZE_INDEX,
        REMOVE_PATH_INDEX,
        ADD_DV_START_INDEX,
        REMOVE_DV_START_INDEX,
        dv_normalization_root,
    );
    let mut visitor = IncrementalDedupVisitor {
        deduplicator,
        keep_add: &keep_add,
        adds_sel: &mut adds_sel,
        live_adds,
        removes,
    };
    visitor.visit_rows_of(batch.as_ref())?;

    // No Adds in the batch survived dedup and skipping, e.g. a Removes-only commit, a commit
    // whose Adds were all cancelled by later commits in the range, or one whose Adds were all
    // pruned by the predicate. Skip yielding an empty batch; dedup state has still been
    // advanced by the visit above.
    if !adds_sel.iter().any(|s| *s) {
        return Ok(None);
    }
    Ok(Some(FilteredEngineData::try_new(batch, adds_sel)?))
}

// Indices of the leaf columns visited per row; must match `selected_column_names_and_types`.
const ADD_PATH_INDEX: usize = 0;
const ADD_SIZE_INDEX: usize = 1;
const ADD_DV_START_INDEX: usize = 2; // .storageType, .pathOrInlineDv, .offset
const REMOVE_PATH_INDEX: usize = 5;
const REMOVE_DV_START_INDEX: usize = 6; // .storageType, .pathOrInlineDv, .offset
const NUM_GETTERS: usize = 9; // 5 add + 4 remove columns

// We share `FileActionDeduplicator` with the scan path but not `AddRemoveDedupVisitor`:
// that visitor is wired to scan-only state (`StateInfo`, `ScanMetrics`, per-row transform
// expressions, partition value parsing, base row id) and only outputs Adds. Removes are
// folded into `seen_file_keys` as a side effect and never surfaced to the caller. The
// incremental scan needs both live Adds and Removes exposed (keyed by
// `(path, dv_unique_id)`), and it deliberately skips the scan-only per-row work, so a
// slimmer visitor is the right shape here.
struct IncrementalDedupVisitor<'a, 'seen> {
    deduplicator: FileActionDeduplicator<'seen>,
    /// Per-row predicate mask (`true` = keep the Add). Same length as the batch; indexed by
    /// the visitor's row index. Removes ignore this mask.
    keep_add: &'a [bool],
    adds_sel: &'a mut [bool],
    live_adds: &'a mut HashSet<FileActionKey>,
    removes: &'a mut HashSet<FileActionKey>,
}

impl RowVisitor for IncrementalDedupVisitor<'_, '_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        // The DV columns are needed because [`FileActionDeduplicator`] keys on
        // `(path, dv_unique_id)`, not path alone. Same path with different DVs (e.g. an
        // `add(P, dv=new) + remove(P, dv=old)` DV-replacement pair) are distinct file
        // identities and must be tracked separately so newer-wins dedup is correct.
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            const STRING: DataType = DataType::STRING;
            const INTEGER: DataType = DataType::INTEGER;
            const LONG: DataType = DataType::LONG;
            let columns = vec![
                (STRING, column_name!("add.path")),
                (LONG, column_name!("add.size")),
                (STRING, column_name!("add.deletionVector.storageType")),
                (STRING, column_name!("add.deletionVector.pathOrInlineDv")),
                (INTEGER, column_name!("add.deletionVector.offset")),
                (STRING, column_name!("remove.path")),
                (STRING, column_name!("remove.deletionVector.storageType")),
                (STRING, column_name!("remove.deletionVector.pathOrInlineDv")),
                (INTEGER, column_name!("remove.deletionVector.offset")),
            ];
            let (types, names) = columns.into_iter().unzip();
            (names, types).into()
        });
        let (names, types) = NAMES_AND_TYPES.as_ref();
        (names, types)
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        require!(
            getters.len() == NUM_GETTERS,
            KernelError::InternalError(format!(
                "IncrementalDedupVisitor expected {NUM_GETTERS} getters, got {}",
                getters.len()
            ))
        );

        for i in 0..row_count {
            let Some(FileActionInfo { key, is_add, .. }) =
                self.deduplicator.extract_file_action(i, getters, false)?
            else {
                continue;
            };

            // Both Adds AND Removes update the seen set. A duplicate Add for a file
            // removed earlier in the range (later chronologically, since we read newest
            // first) must not leak through.
            if self.deduplicator.check_and_record_seen(key.clone()) {
                continue;
            }

            if is_add {
                // Record `seen` above regardless of the predicate so an older duplicate of a
                // pruned file stays suppressed (newest-wins). Only inclusion in the output
                // and `live_adds` is gated by the stats mask.
                if self.keep_add[i] {
                    self.adds_sel[i] = true;
                    self.live_adds.insert(key);
                }
            } else {
                self.removes.insert(key);
            }
        }

        Ok(())
    }
}

#[cfg(all(test, feature = "adaptive-metadata-in-dev"))]
mod amt_tests;

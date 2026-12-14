//! Use the `Checkpoint stats projection` event to see which statistics a file listing can read
//! from its Delta log checkpoint. It describes the schema Kernel used to plan the read.
//!
//! # Enabling the event
//!
//! Enable DEBUG for `delta_kernel::checkpoint_stats` in the replay process's tracing subscriber.
//! For a subscriber configured with `EnvFilter::from_default_env()`, set the filter before startup.
//!
//! ```sh
//! export RUST_LOG=info,delta_kernel::checkpoint_stats=debug
//! ```
//!
//! Run a snapshot scan that replays a checkpoint and requests a physical stats schema. For
//! example, a connector can list files with structured stats for `id` and identify that listing
//! in the `checkpoint_replay` span when its subscriber includes span context.
//!
//! ```no_run
//! # fn list(snapshot: std::sync::Arc<delta_kernel::Snapshot>, engine: &dyn delta_kernel::Engine)
//! #     -> delta_kernel::Result<()> {
//! use delta_kernel::{expressions::column_name, scan::StatsOptions};
//!
//! let scan = snapshot.scan_builder()
//!     .with_stats(StatsOptions::struct_columns(vec![column_name!("id")]))
//!     .with_correlation_id("listing-42")
//!     .build()?;
//! let _files = scan.scan_metadata(engine)?;
//! # Ok(())
//! # }
//! ```
//!
//! # Reading the event
//!
//! This listing at snapshot version 2 used a V2 checkpoint at version 1. One event is wrapped
//! here for readability.
//!
//! ```text
//! DEBUG checkpoint_replay{correlation_id="listing-42" kernel_predicate=false}:
//!   delta_kernel::checkpoint_stats: Checkpoint stats projection
//!   snapshot_version=2 checkpoint_version=1 checkpoint_naming="uuid" checkpoint_encoding="json"
//!   checkpoint_spec="v2" checkpoint_spec_source="filename" file_action_layout="sidecars"
//!   schema_source="first_sidecar_footer" stats_source="typed" json_stats="present"
//!   typed_column="present" num_records="present" tight_bounds="present"
//!   requested_paths=1 fully_covered_paths=0 stats_coverage="incomplete"
//!   missing_stats=[(Some(true), Some(false), Some(true))] physical_paths=[["id"]]
//! ```
//!
//! Kernel selected `add.stats_parsed`. The first sidecar's Parquet schema contains
//! `add.stats_parsed.minValues.id` and `nullCount.id`, but lacks `maxValues.id`. Each tuple in
//! `missing_stats` gives (min, max, null count) presence for the same index in `physical_paths`;
//! `None` means that component was not requested. `stats_coverage` summarizes this per-path
//! coverage, while `num_records` and `tight_bounds` report the requested top-level fields.
//! `json_stats="present"` means the schema also contains `add.stats`. A field with a null value
//! for an individual file still counts as present. An unavailable schema yields
//! `stats_coverage="unknown"`.
//!
//! With this target disabled at DEBUG, replay skips the diagnostic schema walk and emits no
//! projection event. When enabled, it reuses the schema already inspected for replay and emits
//! once per qualifying checkpoint stream setup, regardless of the number of files or batches.
//! Only paths missing a requested min, max, or null count are listed, so wide schemas with many
//! gaps can produce a long event. Subscribers can omit `physical_paths` when column names should
//! stay out of logs.

use std::collections::HashSet;

use crate::actions::{
    CHECKPOINT_METADATA_NAME, MAX_VALUES, MIN_VALUES, NULL_COUNT, NUM_RECORDS, STATS_PARSED,
    TIGHT_BOUNDS,
};
use crate::checkpoint::SelectedCheckpointType;
use crate::log_segment::LogSegment;
use crate::path::{LogPathFileType, ParsedLogPath};
use crate::schema::{DataType, StructField, StructType};

impl LogSegment {
    /// Records how a snapshot replay will read Add statistics from the selected checkpoint.
    ///
    /// After checking the DEBUG target, the checkpoint reader passes the selected root, the scan's
    /// requested physical stats schema, and the file-action schema it inspected, if available.
    /// `has_sidecars` describes the layout observed during replay, and `use_typed` records the
    /// reader's projection decision.
    pub(super) fn trace_checkpoint_stats(
        &self,
        root: &ParsedLogPath,
        requested: &StructType,
        inspected: Option<&StructType>,
        has_sidecars: Option<bool>,
        use_typed: bool,
    ) {
        let schema_source = match inspected {
            None => "unavailable",
            Some(_) if has_sidecars == Some(true) => "first_sidecar_footer",
            Some(_) if self.checkpoint_hint_schema().is_some() => "checkpoint_hint",
            Some(_) => "checkpoint_footer",
        };
        let checkpoint_naming = match &root.file_type {
            LogPathFileType::MultiPartCheckpoint { .. } => "multipart",
            LogPathFileType::UuidCheckpoint => "uuid",
            LogPathFileType::ClassicCheckpoint => "classic",
            other => {
                tracing::warn!(
                    target: "delta_kernel::checkpoint_stats",
                    file_type = ?other,
                    "Checkpoint stats projection skipped: selected root is not a checkpoint"
                );
                return;
            }
        };
        let (checkpoint_spec, checkpoint_spec_source) =
            match SelectedCheckpointType::from_filename(root) {
                Some(SelectedCheckpointType::V1) => ("v1", "filename"),
                Some(SelectedCheckpointType::V2) => ("v2", "filename"),
                // Classic roots can be overwritten at the same version. Only this replay's footer
                // can establish their spec, and a nullable checkpointMetadata can be all null.
                None if has_sidecars == Some(false)
                    && inspected.is_some_and(|s| !s.contains(CHECKPOINT_METADATA_NAME)) =>
                {
                    ("v1", "checkpoint_footer")
                }
                None => ("unknown", "unavailable"),
            };
        let file_action_layout = match (&root.file_type, has_sidecars) {
            (LogPathFileType::MultiPartCheckpoint { .. }, _) => "multipart",
            (_, Some(true)) => "sidecars",
            (_, Some(false)) => "inline",
            (_, None) => "unknown",
        };
        let typed = inspected.and_then(|s| Self::get_field_from_add(s, STATS_PARSED));
        let json = inspected.and_then(|s| Self::get_field_from_add(s, "stats"));
        let column_presence = |field: Option<&StructField>| match (inspected, field) {
            (None, _) => "unknown",
            (_, Some(_)) => "present",
            _ => "absent",
        };
        let stats_source = if use_typed { "typed" } else { "json" };
        let presence = StatsColumnPresenceChecker::new(requested, inspected.is_some(), typed);
        tracing::debug!(
            target: "delta_kernel::checkpoint_stats",
            snapshot_version = self.end_version,
            checkpoint_version = root.version,
            checkpoint_naming,
            checkpoint_encoding = root.extension.as_str(),
            checkpoint_spec,
            checkpoint_spec_source,
            file_action_layout,
            schema_source,
            stats_source,
            json_stats = column_presence(json),
            typed_column = column_presence(typed),
            num_records = presence.num_records,
            tight_bounds = presence.tight_bounds,
            requested_paths = presence.requested,
            fully_covered_paths = presence.fully_covered,
            stats_coverage = presence.coverage(),
            missing_stats = ?presence.missing_stats,
            physical_paths = ?presence.physical_paths,
            "Checkpoint stats projection"
        );
    }
}

/// Lets the coverage walk descend into nested Delta stats fields. A leaf has no child schema.
fn as_struct(field: &StructField) -> Option<&StructType> {
    match field.data_type() {
        DataType::Struct(schema) => Some(schema),
        _ => None,
    }
}

/// Checks which requested typed statistics are present in one checkpoint schema.
struct StatsColumnPresenceChecker<'a> {
    /// Paths already counted across the requested stats structs.
    seen: HashSet<Vec<&'a str>>,
    /// Number of leaf paths in the requested min/max/null-count union.
    requested: usize,
    /// Number of leaves with every requested stat, absent when the file-action schema is unknown.
    fully_covered: Option<usize>,
    /// Paths missing a requested stat, kept separate so subscribers can omit the names.
    physical_paths: Vec<Vec<&'a str>>,
    /// Min/max/null-count presence; `None` means the component was not requested.
    missing_stats: Vec<(Option<bool>, Option<bool>, Option<bool>)>,
    /// Presence of the requested top-level row count field.
    num_records: &'static str,
    /// Presence of the requested top-level tight-bounds field.
    tight_bounds: &'static str,
}

impl<'a> StatsColumnPresenceChecker<'a> {
    /// Checks the requested stats schema against the checkpoint's `add.stats_parsed` column.
    fn new(requested: &'a StructType, schema_known: bool, typed: Option<&StructField>) -> Self {
        let typed = typed.and_then(as_struct);
        let mut checker = Self {
            seen: HashSet::new(),
            requested: 0,
            fully_covered: schema_known.then_some(0),
            physical_paths: Vec::new(),
            missing_stats: Vec::new(),
            num_records: requested_column_presence(requested, typed, schema_known, NUM_RECORDS),
            tight_bounds: requested_column_presence(requested, typed, schema_known, TIGHT_BOUNDS),
        };
        let requested_stats = stats_structs(Some(requested));
        let available_stats = stats_structs(typed);
        for requested_stat in requested_stats.into_iter().flatten() {
            checker.collect(
                requested_stat,
                requested_stats,
                available_stats,
                &mut Vec::new(),
            );
        }
        checker
    }

    fn coverage(&self) -> &'static str {
        match self.fully_covered {
            None => "unknown",
            Some(n) if n == self.requested => "complete",
            Some(_) => "incomplete",
        }
    }

    /// Walks one requested stats struct and records each physical leaf once across the union.
    fn collect(
        &mut self,
        requested: &'a StructType,
        requested_stats: [Option<&'a StructType>; 3],
        available_stats: [Option<&StructType>; 3],
        path: &mut Vec<&'a str>,
    ) {
        for field in requested.fields() {
            let name = field.name();
            path.push(name);
            if let Some(children) = as_struct(field) {
                self.collect(children, requested_stats, available_stats, path);
            } else if self.seen.insert(path.clone()) {
                self.requested += 1;
                if let Some(covered) = &mut self.fully_covered {
                    let presence = (
                        component_presence(requested_stats[0], available_stats[0], path),
                        component_presence(requested_stats[1], available_stats[1], path),
                        component_presence(requested_stats[2], available_stats[2], path),
                    );
                    if [presence.0, presence.1, presence.2]
                        .into_iter()
                        .all(|component| component != Some(false))
                    {
                        *covered += 1;
                    } else {
                        self.physical_paths.push(path.clone());
                        self.missing_stats.push(presence);
                    }
                }
            }
            path.pop();
        }
    }
}

fn stats_structs(schema: Option<&StructType>) -> [Option<&StructType>; 3] {
    [MIN_VALUES, MAX_VALUES, NULL_COUNT]
        .map(|name| schema.and_then(|s| s.field(name)).and_then(as_struct))
}

/// Reports an available field only when the same path was requested for this stats component.
fn component_presence(
    requested: Option<&StructType>,
    available: Option<&StructType>,
    path: &[&str],
) -> Option<bool> {
    field_at_path(requested, path).map(|_| field_at_path(available, path).is_some())
}

fn field_at_path<'a>(schema: Option<&'a StructType>, path: &[&str]) -> Option<&'a StructField> {
    let (name, children) = path.split_first()?;
    let field = schema?.field(name)?;
    if children.is_empty() {
        Some(field)
    } else {
        field_at_path(as_struct(field), children)
    }
}

fn requested_column_presence(
    requested: &StructType,
    available: Option<&StructType>,
    schema_known: bool,
    name: &str,
) -> &'static str {
    if requested.field(name).is_none() {
        "not_requested"
    } else if !schema_known {
        "unknown"
    } else if available.is_some_and(|schema| schema.field(name).is_some()) {
        "present"
    } else {
        "absent"
    }
}

#[cfg(test)]
mod tests {
    //! Exercise how checkpoint schema gaps appear to a connector reading the diagnostic.

    use super::*;
    use crate::schema::schema;

    /// A connector must be able to distinguish a nested Delta column from a literal dotted name.
    #[test]
    fn checkpoint_stats_diagnostic_distinguishes_nested_and_dotted_paths() {
        let requested = schema! { nullable "a": { nullable "b": LONG }, nullable "a.b": LONG };
        let min = schema! { nullable "a": { nullable "b": LONG } };
        let max = schema! { nullable "a.b": LONG };
        let requested_stats = schema! {
            nullable MIN_VALUES: (requested.clone()),
            nullable MAX_VALUES: (requested),
        };
        let typed = StructField::nullable(
            STATS_PARSED,
            schema! { nullable MIN_VALUES: (min), nullable MAX_VALUES: (max) },
        );
        let presence = StatsColumnPresenceChecker::new(&requested_stats, true, Some(&typed));

        assert_eq!(presence.requested, 2);
        assert_eq!(presence.fully_covered, Some(0));
        assert_eq!(presence.physical_paths, [vec!["a", "b"], vec!["a.b"]]);
        assert_eq!(
            presence.missing_stats,
            [
                (Some(true), Some(false), None),
                (Some(false), Some(true), None)
            ]
        );
    }

    /// A listing that requests many stats columns must still identify every missing bound pair.
    #[test]
    fn checkpoint_stats_diagnostic_reports_all_missing_paths_in_wide_schema() {
        let fields = |count| {
            StructType::try_new(
                (0..count).map(|i| StructField::nullable(i.to_string(), DataType::LONG)),
            )
            .unwrap()
        };
        let requested = fields(140);
        let typed = fields(70);
        let requested_stats = schema! {
            nullable MIN_VALUES: (requested.clone()),
            nullable MAX_VALUES: (requested),
        };
        let typed = StructField::nullable(
            STATS_PARSED,
            schema! {
                nullable MIN_VALUES: (typed.clone()),
                nullable MAX_VALUES: (typed),
            },
        );
        let presence = StatsColumnPresenceChecker::new(&requested_stats, true, Some(&typed));

        assert_eq!(presence.requested, 140);
        assert_eq!(presence.fully_covered, Some(70));
        let expected_paths: Vec<_> = (70..140).map(|i| vec![i.to_string()]).collect();
        assert_eq!(presence.physical_paths, expected_paths);
        assert_eq!(
            presence.missing_stats,
            vec![(Some(false), Some(false), None); 70]
        );
    }

    #[test]
    fn checkpoint_stats_diagnostic_includes_null_count_only_paths() {
        let bounds = schema! { nullable "id": LONG };
        let null_counts = schema! { nullable "id": LONG, nullable "items": LONG };
        let requested_stats = schema! {
            nullable MIN_VALUES: (bounds.clone()),
            nullable MAX_VALUES: (bounds.clone()),
            nullable NULL_COUNT: (null_counts),
        };
        let typed = StructField::nullable(
            STATS_PARSED,
            schema! {
                nullable MIN_VALUES: (bounds.clone()),
                nullable MAX_VALUES: (bounds.clone()),
                nullable NULL_COUNT: (bounds),
            },
        );
        let presence = StatsColumnPresenceChecker::new(&requested_stats, true, Some(&typed));

        assert_eq!(presence.requested, 2);
        assert_eq!(presence.fully_covered, Some(1));
        assert_eq!(presence.physical_paths, [vec!["items"]]);
        assert_eq!(presence.missing_stats, [(None, None, Some(false))]);
    }
}

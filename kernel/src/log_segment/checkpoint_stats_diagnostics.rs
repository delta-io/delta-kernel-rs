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
//!   typed_column="present" requested_paths=1 fully_covered_paths=0 bounds_coverage="incomplete"
//!   bounds=[(true, false)] physical_paths=[["id"]]
//! ```
//!
//! Kernel selected `add.stats_parsed`. The first sidecar's Parquet schema contains
//! `add.stats_parsed.minValues.id` and lacks `add.stats_parsed.maxValues.id`. Each pair in
//! `bounds` gives (min present, max present) for the same index in `physical_paths`.
//! `json_stats="present"` means the schema also contains `add.stats`. A field with a null value
//! for an individual file still counts as present. An unavailable schema yields
//! `bounds_coverage="unknown"`.
//!
//! With this target disabled at DEBUG, replay skips the diagnostic schema walk and emits no
//! projection event. When enabled, it reuses the schema already inspected for replay and emits
//! once per qualifying checkpoint stream setup, regardless of the number of files or batches.
//! Only requested paths missing a bound are listed, so wide schemas with many gaps can produce a
//! long event. Subscribers can omit `physical_paths` when column names should stay out of logs.

use std::collections::HashSet;

use crate::actions::{CHECKPOINT_METADATA_NAME, MAX_VALUES, MIN_VALUES, STATS_PARSED};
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
        let checkpoint_naming = match root.file_type {
            LogPathFileType::MultiPartCheckpoint { .. } => "multipart",
            LogPathFileType::UuidCheckpoint => "uuid",
            LogPathFileType::ClassicCheckpoint => "classic",
            _ => return,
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
        let mut coverage = BoundCoverage {
            fully_covered: inspected.map(|_| 0),
            ..Default::default()
        };
        let typed_schema = typed.and_then(as_struct);
        let min = typed_schema
            .and_then(|s| s.field(MIN_VALUES))
            .and_then(as_struct);
        let max = typed_schema
            .and_then(|s| s.field(MAX_VALUES))
            .and_then(as_struct);
        for bound in [MIN_VALUES, MAX_VALUES] {
            if let Some(requested_bound) = requested.field(bound).and_then(as_struct) {
                coverage.collect(requested_bound, min, max, &mut Vec::new());
            }
        }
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
            requested_paths = coverage.requested,
            fully_covered_paths = coverage.fully_covered,
            bounds_coverage = match coverage.fully_covered {
                None => "unknown",
                Some(n) if n == coverage.requested => "complete",
                Some(_) => "incomplete",
            },
            bounds = ?coverage.bounds,
            physical_paths = ?coverage.physical_paths,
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

/// Typed min/max coverage of the requested physical leaves in one checkpoint schema.
#[derive(Default)]
struct BoundCoverage<'a> {
    /// Paths already counted across the requested bounds.
    seen: HashSet<Vec<&'a str>>,
    /// Number of leaf paths in the requested min/max projection.
    requested: usize,
    /// Number of leaves with both bounds, absent when the file-action schema is unknown.
    fully_covered: Option<usize>,
    /// Paths missing a bound, kept separate so subscribers can omit the names.
    physical_paths: Vec<Vec<&'a str>>,
    /// Min/max schema presence for the physical path at the same index.
    bounds: Vec<(bool, bool)>,
}

impl<'a> BoundCoverage<'a> {
    /// Compares a scan's requested physical leaves with a checkpoint's typed min/max schemas.
    ///
    /// Start with an empty `path` at the bounds roots under `add.stats_parsed`. A leaf missing
    /// either bound contributes one gap when the checkpoint schema is known. With an unknown
    /// schema, only the requested leaves can be counted.
    fn collect(
        &mut self,
        requested: &'a StructType,
        min: Option<&StructType>,
        max: Option<&StructType>,
        path: &mut Vec<&'a str>,
    ) {
        for field in requested.fields() {
            let name = field.name();
            let min = min.and_then(|s| s.field(name));
            let max = max.and_then(|s| s.field(name));
            path.push(name);
            if let Some(children) = as_struct(field) {
                self.collect(
                    children,
                    min.and_then(as_struct),
                    max.and_then(as_struct),
                    path,
                );
            } else if self.seen.insert(path.clone()) {
                self.requested += 1;
                if let Some(covered) = &mut self.fully_covered {
                    if min.is_some() && max.is_some() {
                        *covered += 1;
                    } else {
                        self.physical_paths.push(path.clone());
                        self.bounds.push((min.is_some(), max.is_some()));
                    }
                }
            }
            path.pop();
        }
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
        let mut coverage = BoundCoverage {
            fully_covered: Some(0),
            ..Default::default()
        };

        coverage.collect(&requested, Some(&min), Some(&max), &mut Vec::new());
        assert_eq!(coverage.requested, 2);
        assert_eq!(coverage.fully_covered, Some(0));
        assert_eq!(coverage.physical_paths, [vec!["a", "b"], vec!["a.b"]]);
        assert_eq!(coverage.bounds, [(true, false), (false, true)]);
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
        let mut coverage = BoundCoverage {
            fully_covered: Some(0),
            ..Default::default()
        };

        coverage.collect(&requested, Some(&typed), Some(&typed), &mut Vec::new());
        assert_eq!(coverage.requested, 140);
        assert_eq!(coverage.fully_covered, Some(70));
        let expected_paths: Vec<_> = (70..140).map(|i| vec![i.to_string()]).collect();
        assert_eq!(coverage.physical_paths, expected_paths);
        assert_eq!(coverage.bounds, vec![(false, false); 70]);
    }
}

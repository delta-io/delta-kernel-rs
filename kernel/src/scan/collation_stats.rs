//! Adds the collation bounds a scan requests to the stats it reads.

use std::sync::Arc;

use super::state_info::resolve_physical_columns;
use super::{PhysicalPredicate, StatsOptions};
use crate::KernelResult;
use crate::actions::{COLLATION_STATS, MAX_VALUES, MIN_VALUES};
use crate::schema::{DataType, SchemaRef, SchemaStructPatchBuilder, StructField, StructType};
use crate::table_configuration::TableConfiguration;

/// Adds to `read` the `statsWithCollation` min/max bounds that `stats` requests, one entry per
/// collation, for the requested non-partition STRING columns.
///
/// Only a predicate reads the bounds, alongside the statistics already in `read`. A scan that
/// reads no other statistics is left unchanged, so that a request never changes which statistics
/// scan metadata returns.
pub(super) fn extend_read_schema(
    table: &TableConfiguration,
    read: Option<SchemaRef>,
    stats: &StatsOptions,
    predicate: &PhysicalPredicate,
) -> KernelResult<Option<SchemaRef>> {
    if stats.collation_stats.is_empty() {
        return Ok(read);
    }
    let (Some(base), PhysicalPredicate::Some(..)) = (&read, predicate) else {
        return Ok(read);
    };
    let data_schema = table.physical_data_schema_without_partition_columns();
    let mut bounds = Vec::with_capacity(stats.collation_stats.len());
    for (collation, columns) in &stats.collation_stats {
        let mut columns = resolve_physical_columns(table, columns);
        columns.retain(|column| {
            data_schema
                .field_at(column)
                .is_ok_and(|field| field.data_type() == &DataType::STRING)
        });
        if columns.is_empty() {
            continue;
        }
        let bounds_schema = table
            .stats_schema_builder()
            .with_required_physical_columns(Some(&columns))
            .with_requested_physical_columns(Some(&columns))
            .build()?;
        // Some STRING columns, such as a file checksum, record no bounds.
        let (Some(min), Some(max)) = (
            bounds_schema.field(MIN_VALUES),
            bounds_schema.field(MAX_VALUES),
        ) else {
            continue;
        };
        let min_max = StructType::try_new([min.clone(), max.clone()])?;
        bounds.push(StructField::nullable(collation, min_max));
    }
    if bounds.is_empty() {
        return Ok(read);
    }
    let collation_stats = StructField::nullable(COLLATION_STATS, StructType::try_new(bounds)?);
    let extended = SchemaStructPatchBuilder::new()
        .append(collation_stats)
        .build(base)?;
    Ok(Some(Arc::new(extended)))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::expressions::{ColumnName, Predicate, col, column_name, lit};
    use crate::scan::state_info::StateInfo;
    use crate::scan::state_info::tests::get_state_info_with_stats;
    use crate::schema::schema_ref;
    use crate::table_features::TableFeature;

    const COLLATION: &str = "test.ASCII_CI.1";

    /// Builds the state of a scan with `stats` over a table whose indexed columns are
    /// `stats_columns`, or its leading columns by default.
    fn state_info(
        partitions: Vec<String>,
        predicate: Option<Predicate>,
        stats: StatsOptions,
        stats_columns: Option<&str>,
    ) -> StateInfo {
        let schema = schema_ref! {
            nullable "id": LONG,
            nullable "name": STRING,
            nullable "nested": { nullable "child": STRING },
            (StructField::nullable("file", DataType::file_type())),
        };
        let properties = stats_columns
            .map(|columns| {
                let key = "delta.dataSkippingStatsColumns".to_string();
                (key, columns.to_string())
            })
            .into_iter()
            .collect();
        get_state_info_with_stats(
            schema,
            partitions,
            predicate.map(Arc::new),
            &[TableFeature::FileType],
            properties,
            vec![],
            stats,
        )
        .unwrap()
    }

    fn id_above_ten() -> Option<Predicate> {
        Some(col!("id").gt(lit(10i64)))
    }

    #[rstest]
    fn scan_reads_the_requested_bounds_of_each_collation(
        #[values(StatsOptions::json_only(), StatsOptions::all_struct())] stats: StatsOptions,
        #[values(None, Some("id"))] stats_columns: Option<&str>,
    ) {
        let stats = stats
            .with_collation_stats(COLLATION, [column_name!("name")])
            .with_collation_stats(COLLATION, [column_name!("nested.child")])
            .with_collation_stats("test.ASCII_CI.2", [column_name!("name")]);
        let state = state_info(vec![], id_above_ten(), stats, stats_columns);
        let read = state.physical_stats_read_schema().unwrap();
        for bound in [MIN_VALUES, MAX_VALUES] {
            assert!(read.contains_col([bound, "id"]));
            assert!(read.contains_col([COLLATION_STATS, COLLATION, bound, "name"]));
            assert!(read.contains_col([COLLATION_STATS, COLLATION, bound, "nested", "child"]));
            assert!(read.contains_col([COLLATION_STATS, "test.ASCII_CI.2", bound, "name"]));
            assert!(!read.contains_col([COLLATION_STATS, "test.ASCII_CI.2", bound, "nested"]));
        }
        let output = state.physical_stats_output_schema();
        assert!(output.is_none_or(|output| output.field(COLLATION_STATS).is_none()));
    }

    #[rstest]
    #[case::non_string(vec![], id_above_ten(), column_name!("id"))]
    #[case::partition(vec!["name".to_string()], id_above_ten(), column_name!("name"))]
    #[case::unknown(vec![], id_above_ten(), column_name!("missing"))]
    #[case::string_without_bounds(vec![], id_above_ten(), column_name!("file.checksum"))]
    #[case::no_predicate(vec![], None, column_name!("name"))]
    // A predicate on a partition column alone reads no statistics.
    #[case::no_other_statistics(vec!["id".to_string()], id_above_ten(), column_name!("name"))]
    fn scan_reads_no_bounds_for_a_request_it_cannot_use(
        #[case] partitions: Vec<String>,
        #[case] predicate: Option<Predicate>,
        #[case] column: ColumnName,
    ) {
        let stats = StatsOptions::json_only().with_collation_stats(COLLATION, [column]);
        let state = state_info(partitions, predicate, stats, None);
        let read = state.physical_stats_read_schema();
        assert!(read.is_none_or(|read| read.field(COLLATION_STATS).is_none()));
    }
}

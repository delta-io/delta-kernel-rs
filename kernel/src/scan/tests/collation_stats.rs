use super::*;
use crate::actions::COLLATION_STATS;
use crate::expressions::{ColumnName, Predicate};
use crate::scan::state_info::StateInfo;
use crate::scan::state_info::tests::get_state_info_with_stats;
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

/// Asserts that `schema` holds the bounds that [`requested`] asks for if `expected`, and no
/// collation bounds otherwise.
fn assert_requested_bounds(schema: Option<&SchemaRef>, expected: bool) {
    if !expected {
        assert!(schema.is_none_or(|schema| schema.field(COLLATION_STATS).is_none()));
        return;
    }
    let schema = schema.unwrap();
    for bound in [MIN_VALUES, MAX_VALUES] {
        assert!(schema.contains_col([COLLATION_STATS, COLLATION, bound, "name"]));
        assert!(schema.contains_col([COLLATION_STATS, COLLATION, bound, "nested", "child"]));
        assert!(schema.contains_col([COLLATION_STATS, "test.ASCII_CI.2", bound, "name"]));
        assert!(!schema.contains_col([COLLATION_STATS, "test.ASCII_CI.2", bound, "nested"]));
    }
}

fn requested(stats: StatsOptions) -> StatsOptions {
    stats
        .with_collation_stats(COLLATION, [column_name!("name")])
        .with_collation_stats(COLLATION, [column_name!("nested.child")])
        .with_collation_stats("test.ASCII_CI.2", [column_name!("name")])
}

#[rstest]
fn scan_reads_requested_bounds_for_a_predicate_and_returns_them_with_struct_stats_alone(
    #[values(
        StatsOptions::json_only(),
        StatsOptions::all_struct(),
        StatsOptions::struct_columns(vec![column_name!("id")]),
        StatsOptions::all()
    )]
    stats: StatsOptions,
    #[values(None, id_above_ten())] predicate: Option<Predicate>,
    #[values(None, Some("id"))] stats_columns: Option<&str>,
) {
    let returns_struct_stats = stats.struct_stats() != &StructStats::None;
    let returns_json_stats = stats.synthesize_json();
    let has_predicate = predicate.is_some();
    // GIVEN: a scan that requests bounds outside the columns whose struct stats it returns.
    let state = state_info(vec![], predicate, requested(stats), stats_columns);
    // THEN: it reads the bounds for a predicate or for struct stats, and returns them in struct
    // stats unless it returns JSON stats too.
    let read = state.physical_stats_read_schema();
    assert_requested_bounds(read, has_predicate || returns_struct_stats);
    let output = state.physical_stats_output_schema();
    assert_requested_bounds(output, returns_struct_stats && !returns_json_stats);
}

#[rstest]
#[case::non_string(vec![], column_name!("id"))]
#[case::partition(vec!["name".to_string()], column_name!("name"))]
#[case::unknown(vec![], column_name!("missing"))]
#[case::string_without_bounds(vec![], column_name!("file.checksum"))]
fn scan_ignores_a_requested_column_that_has_no_collation_bounds(
    #[case] partitions: Vec<String>,
    #[case] column: ColumnName,
    #[values(StatsOptions::json_only(), StatsOptions::all_struct())] stats: StatsOptions,
) {
    let stats = stats.with_collation_stats(COLLATION, [column]);
    let state = state_info(partitions, id_above_ten(), stats, None);
    assert_requested_bounds(state.physical_stats_read_schema(), false);
    assert_requested_bounds(state.physical_stats_output_schema(), false);
}

#[test]
fn scan_reads_no_bounds_for_a_predicate_that_reads_no_other_statistics() {
    // A predicate on a partition column alone reads no statistics.
    let stats = StatsOptions::json_only().with_collation_stats(COLLATION, [column_name!("name")]);
    let state = state_info(vec!["id".to_string()], id_above_ten(), stats, None);
    assert_requested_bounds(state.physical_stats_read_schema(), false);
}

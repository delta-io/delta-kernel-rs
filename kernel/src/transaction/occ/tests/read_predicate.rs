use std::sync::Arc;

use rstest::rstest;

use super::*;
use crate::expressions::{ArrayData, BinaryPredicateOp, Expression, Predicate, Scalar, lit};
use crate::schema::{ArrayType, DataType, StructField, StructType};

/// A non-null string array literal with the values of `values`.
fn string_list(values: &[&str]) -> Scalar {
    let array_type = ArrayType::new(DataType::STRING, false);
    Scalar::Array(ArrayData::try_new(array_type, values.iter().copied()).unwrap())
}

/// A logical partition schema with a nullable string field for each of `names`.
fn partition_columns(names: &[&str]) -> SchemaRef {
    Arc::new(
        StructType::try_new(
            names
                .iter()
                .map(|name| StructField::nullable(*name, DataType::STRING)),
        )
        .unwrap(),
    )
}

fn eq(column: &str, value: &str) -> Predicate {
    Predicate::eq(Expression::column([column]), lit(value))
}

/// The conjunct `eq(column, value)` as the conflict view reads it, from the `partition` struct.
fn eq_partition(column: &str, value: &str) -> Predicate {
    Predicate::eq(Expression::column(["partition", column]), lit(value))
}

#[rstest]
#[case::and_split_keeps_the_partition_conjunct(
    Predicate::and(eq("date", "2026-10-01"), eq("id", "5")),
    &["date"],
    Some(eq_partition("date", "2026-10-01")),
)]
#[case::or_with_a_non_partition_branch_drops_the_conjunct(
    Predicate::or(eq("date", "2026-10-01"), eq("id", "5")),
    &["date"],
    None,
)]
#[case::not_of_a_partition_conjunct_is_kept(
    Predicate::not(eq("date", "2026-10-01")),
    &["date"],
    Some(Predicate::not(eq_partition("date", "2026-10-01"))),
)]
#[case::no_partition_conjunct_gives_none(eq("id", "5"), &["date"], None)]
#[case::every_partition_conjunct_is_kept(
    Predicate::and(eq("date", "2026-10-01"), eq("region", "us")),
    &["date", "region"],
    Some(Predicate::and(
        eq_partition("date", "2026-10-01"),
        eq_partition("region", "us"),
    )),
)]
#[case::nested_column_is_not_a_partition_column(
    Predicate::eq(Expression::column(["date", "year"]), lit("2026")),
    &["date"],
    None,
)]
#[case::literal_in_conjunct_is_dropped(
    Predicate::and(
        eq("date", "2026-10-01"),
        Predicate::binary(BinaryPredicateOp::In, lit("a"), string_list(&["a", "b"])),
    ),
    &["date"],
    Some(eq_partition("date", "2026-10-01")),
)]
#[case::literal_conjunct_is_dropped(
    Predicate::and(eq("date", "2026-10-01"), Predicate::FALSE),
    &["date"],
    Some(eq_partition("date", "2026-10-01")),
)]
#[case::column_name_in_another_case_reads_the_schema_name(
    eq("DATE", "2026-10-01"),
    &["date"],
    Some(eq_partition("date", "2026-10-01")),
)]
#[case::nested_and_keeps_only_its_top_level_partition_conjuncts(
    Predicate::and(
        Predicate::and(eq("date", "2026-10-01"), eq("id", "5")),
        eq("region", "us"),
    ),
    &["date", "region"],
    Some(eq_partition("region", "us")),
)]
#[case::unpartitioned_table_gives_none(Predicate::TRUE, &[], None)]
fn partition_only_conjuncts_selects_partition_conjuncts(
    #[case] predicate: Predicate,
    #[case] partition: &[&str],
    #[case] expected: Option<Predicate>,
) {
    let expected = expected.map(Arc::new);
    assert_eq!(
        partition_only_conjuncts(&predicate, &partition_columns(partition)),
        expected
    );
}

#[test]
fn logical_names_match_and_physical_names_do_not() {
    // On a column-mapped table, the predicate names columns by their logical names. A physical
    // name is an unknown column, so its conjunct is dropped.
    let schema = partition_columns(&["category"]);
    let logical = eq("category", "x");
    assert_eq!(
        partition_only_conjuncts(&logical, &schema),
        Some(Arc::new(eq_partition("category", "x")))
    );
    assert_eq!(
        partition_only_conjuncts(&eq("col-1f3a", "x"), &schema),
        None
    );
}

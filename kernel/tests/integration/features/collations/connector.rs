//! Collation-aware file skipping and predicate pushdown using synthetic ASCII comparisons.
//!
//! Covers exact provider/name/version matching, missing-bound fallback and conservative AND/OR/NOT
//! pushdown followed by the original row filter, per the [collation RFC]'s reader requirements.
//! Skipping is exercised both in the connector, from returned statistics, and in Kernel, from a
//! connector-defined opaque predicate over the collation bounds that the scan requests.
//!
//! [collation RFC]: https://github.com/delta-io/delta/blob/master/protocol_rfcs/collated-string-type.md

use std::cmp::Ordering;
use std::sync::Arc;

use delta_kernel::arrow::array::{
    Array as _, ArrayRef, AsArray as _, BooleanArray, Int32Array, RecordBatch, StringArray,
    StructArray,
};
use delta_kernel::arrow::compute::cast;
use delta_kernel::arrow::datatypes::DataType as ArrowDataType;
use delta_kernel::checkpoint::V2CheckpointOptions;
use delta_kernel::engine::arrow_expression::evaluate_expression::evaluate_expression;
use delta_kernel::engine::arrow_expression::opaque::{
    ArrowOpaquePredicate as _, ArrowOpaquePredicateOp,
};
#[cfg(feature = "declarative-plans")]
use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::expressions::{
    ColumnName, Expression, Predicate, Scalar, ScalarExpressionEvaluator, col, column_name, lit,
};
use delta_kernel::kernel_predicates::{
    DirectDataSkippingPredicateEvaluator, DirectPredicateEvaluator,
    IndirectDataSkippingPredicateEvaluator,
};
#[cfg(feature = "declarative-plans")]
use delta_kernel::plans::Operation as PlanOperation;
use delta_kernel::scan::{Scan, StatsOptions};
use delta_kernel::schema::{DataType, schema_ref};
use delta_kernel::table_changes::TableChanges;
use delta_kernel::{Engine, KernelError, KernelResult, Snapshot, SnapshotRef};
use rstest::rstest;
use serde_json::{Value, json};
use test_utils::delta_kernel_default_engine::DefaultEngine;
use test_utils::delta_kernel_default_engine::executor::TaskExecutor;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, into_record_batch, read_add_infos, read_scan, test_all_txn_modes,
    test_table_setup, test_table_setup_mt,
};

use super::{
    CollationStats, CollationTable, annotated_field, create_fixture, generated_table,
    physical_path, simple_batch,
};
use crate::common::read_utils::collect_scan_paths;

const SYNTHETIC_ID: &str = "test.ASCII_CI.1";

/// A connector-defined `value <ordering> literal` that ignores ASCII case. An equality on a
/// column skips files using the bounds that writers record for that column under `collation`.
#[derive(Debug, PartialEq)]
struct AsciiCaseInsensitive {
    collation: &'static str,
    ordering: Ordering,
}

impl AsciiCaseInsensitive {
    fn predicate(
        collation: &'static str,
        ordering: Ordering,
        value: Expression,
        literal: Expression,
    ) -> Predicate {
        Predicate::arrow_opaque(
            Self {
                collation,
                ordering,
            },
            [value, literal],
        )
    }

    fn matches(&self, value: &str, literal: &str) -> bool {
        ascii_case_insensitive_cmp(value, literal) == self.ordering
    }

    /// Reads the arguments of the comparison: a value and a STRING literal.
    fn value_and_literal(args: &[Expression]) -> KernelResult<(&Expression, &str)> {
        match args {
            [value, Expression::Literal(Scalar::String(literal))] => Ok((value, literal)),
            _ => Err(KernelError::generic(
                "Expected a value and a STRING literal",
            )),
        }
    }
}

fn ascii_case_insensitive_cmp(value: &str, literal: &str) -> Ordering {
    value
        .to_ascii_lowercase()
        .cmp(&literal.to_ascii_lowercase())
}

impl ArrowOpaquePredicateOp for AsciiCaseInsensitive {
    fn name(&self) -> &str {
        "ascii_case_insensitive"
    }

    fn eval_pred(
        &self,
        args: &[Expression],
        batch: &RecordBatch,
        inverted: bool,
    ) -> KernelResult<BooleanArray> {
        let (value, literal) = Self::value_and_literal(args)?;
        let values = evaluate_expression(value, batch, Some(&DataType::STRING))?;
        let values = cast(&values, &ArrowDataType::Utf8)?;
        let matches = |value| self.matches(value, literal) != inverted;
        Ok(values
            .as_string::<i32>()
            .iter()
            .map(|value| value.map(matches))
            .collect())
    }

    fn eval_pred_scalar(
        &self,
        eval_expr: &ScalarExpressionEvaluator<'_>,
        _eval_pred: &DirectPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> KernelResult<Option<bool>> {
        let (value, literal) = Self::value_and_literal(exprs)?;
        Ok(match eval_expr(value) {
            Some(Scalar::String(value)) => Some(self.matches(&value, literal) != inverted),
            _ => None,
        })
    }

    // Parquet footer statistics are ordered by UTF-8 bytes, so they cannot bound this comparison.
    fn eval_as_data_skipping_predicate(
        &self,
        _evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        _exprs: &[Expression],
        _inverted: bool,
    ) -> Option<bool> {
        None
    }

    fn as_data_skipping_predicate(
        &self,
        evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> Option<Predicate> {
        let [Expression::Column(column), literal] = exprs else {
            return None;
        };
        if self.ordering != Ordering::Equal {
            return None;
        }
        let min = evaluator.get_min_stat_with_collation(column, self.collation)?;
        let max = evaluator.get_max_stat_with_collation(column, self.collation)?;
        let compare =
            |ordering, bound| Self::predicate(self.collation, ordering, bound, literal.clone());
        Some(if inverted {
            // `!=` matches a row unless every value equals the literal.
            Predicate::not(Predicate::and(
                compare(Ordering::Equal, min),
                compare(Ordering::Equal, max),
            ))
        } else {
            // `=` matches a row only if the literal lies within the bounds.
            Predicate::and(
                Predicate::not(compare(Ordering::Greater, min)),
                Predicate::not(compare(Ordering::Less, max)),
            )
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Operation {
    Equal,
    Greater,
}

impl Operation {
    fn matches(self, value: &str, literal: &str) -> bool {
        let ordering = ascii_case_insensitive_cmp(value, literal);
        match self {
            Self::Equal => ordering == Ordering::Equal,
            Self::Greater => ordering == Ordering::Greater,
        }
    }

    fn may_match(self, stats: &Value, literal: &str) -> bool {
        let matching = &stats["statsWithCollation"][SYNTHETIC_ID];
        let Some(max) = matching["maxValues"]["name"].as_str() else {
            return true;
        };
        match self {
            Self::Equal => {
                let Some(min) = matching["minValues"]["name"].as_str() else {
                    return true;
                };
                min.to_ascii_lowercase() <= literal.to_ascii_lowercase()
                    && literal.to_ascii_lowercase() <= max.to_ascii_lowercase()
            }
            Self::Greater => self.matches(max, literal),
        }
    }
}

fn synthetic_fixture(stats_id: Option<&'static str>, operation: Operation) -> CollationTable {
    CollationTable {
        schema: schema_ref! {
            nullable "id": INTEGER,
            (annotated_field("name", DataType::STRING, "name", "test.ASCII_CI")),
        },
        files: [(1, "Alice"), (2, "Bob"), (3, "alice"), (4, "Zoe")]
            .into_iter()
            .map(|(id, name)| {
                (
                    simple_batch(vec![id], vec![name]),
                    stats_id.map(|identifier| {
                        let bound = if identifier == SYNTHETIC_ID {
                            name
                        } else {
                            match operation {
                                Operation::Equal => "zzz",
                                Operation::Greater => "aaa",
                            }
                        };
                        CollationStats {
                            identifier,
                            bounds: json!({
                                "minValues": { "name": bound },
                                "maxValues": { "name": bound },
                            }),
                        }
                    }),
                )
            })
            .collect(),
    }
}

fn rows(batches: &[RecordBatch]) -> Vec<(i32, String)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        rows.extend(
            (0..batch.num_rows()).map(|row| (ids.value(row), names.value(row).to_string())),
        );
    }
    rows.sort();
    rows
}

/// Retains files when required bounds are absent (RFC: "Reader Requirements for Collations").
#[test]
fn missing_required_minimum_retains_file() {
    let stats = json!({"statsWithCollation": {
        SYNTHETIC_ID: {"maxValues": {"name": "Alice"}}
    }});
    assert!(Operation::Equal.may_match(&stats, "Zoe"));
}

/// Skips only with the operation's exact collation (RFC: "Reader Requirements for Collations").
#[apply(test_all_txn_modes)]
#[case::matching(Some(SYNTHETIC_ID), true)]
#[case::missing(None, false)]
#[case::version_mismatch(Some("test.ASCII_CI.2"), false)]
#[case::provider_mismatch(Some("other.ASCII_CI.1"), false)]
#[case::name_mismatch(Some("test.ASCII_CS.1"), false)]
#[tokio::test]
async fn connector_uses_only_exact_operation_collation_stats(
    helper: impl TransactionTestHelper,
    #[case] stats_id: Option<&'static str>,
    #[case] matching: bool,
    #[values(Operation::Equal, Operation::Greater)] operation: Operation,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_temp, path, engine) = test_table_setup()?;
    let fixture = synthetic_fixture(stats_id, operation);
    let snapshot = create_fixture(&helper, &path, engine.as_ref(), &fixture, &[]).await?;
    let adds = read_add_infos(&snapshot, engine.as_ref())?;
    let selected: Vec<_> = adds
        .iter()
        .filter_map(|add| {
            let stats = add.stats.as_ref().unwrap();
            operation
                .may_match(stats, "alice")
                .then(|| stats["minValues"]["id"].as_i64().unwrap() as i32)
        })
        .collect();
    assert_eq!(selected.len(), if matching { 2 } else { adds.len() });
    // The ID predicate encodes the connector's selected files for this one-row-per-file fixture.
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Arc::new(Predicate::or_from(
            selected.iter().map(|id| col!("id").eq(lit(*id))),
        )))
        .build()?;
    let actual: Vec<_> = rows(&read_scan(&scan, engine.clone())?)
        .into_iter()
        .filter(|(_, name)| operation.matches(name, "alice"))
        .collect();
    let oracle: Vec<_> = rows(&read_scan(&snapshot.scan_builder().build()?, engine)?)
        .into_iter()
        .filter(|(_, name)| operation.matches(name, "alice"))
        .collect();
    assert_eq!(actual, oracle);
    Ok(())
}

#[derive(Clone, Debug)]
enum Filter {
    CaseInsensitiveEqual(&'static str),
    IdAtLeast(i32),
    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Not(Box<Filter>),
}

impl Filter {
    fn matches(&self, id: i32, name: &str) -> bool {
        match self {
            Self::CaseInsensitiveEqual(literal) => Operation::Equal.matches(name, literal),
            Self::IdAtLeast(min) => id >= *min,
            Self::And(left, right) => left.matches(id, name) && right.matches(id, name),
            Self::Or(left, right) => left.matches(id, name) || right.matches(id, name),
            Self::Not(child) => !child.matches(id, name),
        }
    }

    fn conservative_predicate(&self, negated: bool) -> Predicate {
        match self {
            Self::CaseInsensitiveEqual(_) => Predicate::TRUE,
            Self::IdAtLeast(min) => {
                let predicate = col!("id").ge(lit(*min));
                if negated {
                    Predicate::not(predicate)
                } else {
                    predicate
                }
            }
            Self::Not(child) => child.conservative_predicate(!negated),
            Self::And(left, right) if !negated => Predicate::and(
                left.conservative_predicate(false),
                right.conservative_predicate(false),
            ),
            Self::Or(left, right) if negated => Predicate::and(
                left.conservative_predicate(true),
                right.conservative_predicate(true),
            ),
            Self::And(left, right) | Self::Or(left, right) => Predicate::or(
                left.conservative_predicate(negated),
                right.conservative_predicate(negated),
            ),
        }
    }

    /// The filter as a Kernel predicate with the same structure, whose comparisons of `name` skip
    /// files using its [`SYNTHETIC_ID`] bounds.
    fn kernel_predicate(&self) -> Predicate {
        match self {
            Self::CaseInsensitiveEqual(literal) => AsciiCaseInsensitive::predicate(
                SYNTHETIC_ID,
                Ordering::Equal,
                col!("name"),
                lit(*literal),
            ),
            Self::IdAtLeast(min) => col!("id").ge(lit(*min)),
            Self::And(left, right) => {
                Predicate::and(left.kernel_predicate(), right.kernel_predicate())
            }
            Self::Or(left, right) => {
                Predicate::or(left.kernel_predicate(), right.kernel_predicate())
            }
            Self::Not(child) => Predicate::not(child.kernel_predicate()),
        }
    }
}

fn compound(and: bool) -> Filter {
    let left = Box::new(Filter::CaseInsensitiveEqual("alice"));
    let right = Box::new(Filter::IdAtLeast(3));
    if and {
        Filter::And(left, right)
    } else {
        Filter::Or(left, right)
    }
}

/// Preserves matches through AND/OR/NOT pushdown (RFC: "Reader Requirements for Collations").
#[apply(test_all_txn_modes)]
#[case::comparison(Filter::CaseInsensitiveEqual("alice"), 4)]
#[case::and(compound(true), 2)]
#[case::or(compound(false), 4)]
#[case::not_comparison(Filter::Not(Box::new(Filter::CaseInsensitiveEqual("alice"))), 4)]
#[case::not_and(Filter::Not(Box::new(compound(true))), 4)]
#[case::not_or(Filter::Not(Box::new(compound(false))), 2)]
#[tokio::test]
async fn conservative_predicates_prune_files_without_losing_original_matches(
    helper: impl TransactionTestHelper,
    #[case] original: Filter,
    #[case] expected_candidates: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_temp, path, engine) = test_table_setup()?;
    let fixture = synthetic_fixture(Some(SYNTHETIC_ID), Operation::Equal);
    let snapshot = create_fixture(&helper, &path, engine.as_ref(), &fixture, &[]).await?;
    let safe = original.conservative_predicate(false);
    assert!(!safe.references().contains(&column_name!("name")));
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_predicate(Arc::new(safe))
        .build()?;
    let candidates = rows(&read_scan(&scan, engine.clone())?);
    assert_eq!(candidates.len(), expected_candidates);
    let actual: Vec<_> = candidates
        .iter()
        .filter(|(id, name)| original.matches(*id, name))
        .cloned()
        .collect();
    let oracle: Vec<_> = rows(&read_scan(&snapshot.scan_builder().build()?, engine)?)
        .into_iter()
        .filter(|(id, name)| original.matches(*id, name))
        .collect();
    assert_eq!(actual, oracle);
    Ok(())
}

/// Creates `fixture` with column mapping mode `mapping` and struct or JSON checkpoint stats, then
/// checkpoints it if `checkpoint` is set.
async fn create_checkpointed_fixture(
    helper: &impl TransactionTestHelper,
    path: &str,
    engine: &DefaultEngine<impl TaskExecutor>,
    fixture: &CollationTable,
    mapping: &str,
    checkpoint: Option<&V2CheckpointOptions>,
    struct_stats: bool,
) -> Result<SnapshotRef, Box<dyn std::error::Error>> {
    let (as_struct, as_json) = if struct_stats {
        ("true", "false")
    } else {
        ("false", "true")
    };
    let mut properties = vec![
        ("delta.columnMapping.mode", mapping),
        ("delta.checkpoint.writeStatsAsStruct", as_struct),
        ("delta.checkpoint.writeStatsAsJson", as_json),
    ];
    if checkpoint.is_some_and(|options| options.sidecars.is_some()) {
        properties.push(("delta.checkpointPolicy", "v2"));
    }
    let snapshot = create_fixture(helper, path, engine, fixture, &properties).await?;
    if let Some(checkpoint) = checkpoint {
        snapshot.checkpoint(
            engine,
            &delta_kernel::checkpoint::CheckpointSpec::UseCheckpointPolicy(checkpoint.clone()),
        )?;
    }
    Ok(Snapshot::builder_for(path).build(engine)?)
}

/// Skips only with the predicate's exact collation (RFC: "Reader Requirements for Collations").
#[apply(test_all_txn_modes)]
#[case::commits("none", None, true, SYNTHETIC_ID)]
#[case::json_stats_v1_checkpoint("none", Some(V2CheckpointOptions::default()), false, SYNTHETIC_ID)]
#[case::name_mapped_v1_checkpoint("name", Some(V2CheckpointOptions::default()), true, SYNTHETIC_ID)]
#[case::id_mapped_v2_sidecars(
    "id",
    Some(V2CheckpointOptions::with_sidecars(std::num::NonZeroUsize::new(1))),
    true,
    SYNTHETIC_ID
)]
#[case::bounds_under_another_version("none", None, true, "test.ASCII_CI.2")]
#[case::checkpoint_bounds_under_another_version(
    "none",
    Some(V2CheckpointOptions::default()),
    true,
    "test.ASCII_CI.2"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opaque_predicates_prune_files_by_requested_collation_bounds_without_losing_matches(
    helper: impl TransactionTestHelper,
    #[case] mapping: &str,
    #[case] checkpoint: Option<V2CheckpointOptions>,
    #[case] struct_stats: bool,
    #[case] stats_id: &'static str,
    #[values(
        StatsOptions::json_only(),
        StatsOptions::all_struct(),
        StatsOptions::struct_columns(vec![column_name!("name")]),
        StatsOptions::all()
    )]
    stats: StatsOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: one-row files with bounds under `stats_id`, a file without collation bounds, and a
    // file whose collation bounds include a value that its binary bounds exclude.
    let (_temp, path, engine) = test_table_setup_mt()?;
    let mut fixture = synthetic_fixture(Some(stats_id), Operation::Equal);
    // The file without bounds is the oldest, because a checkpoint samples the collations of its
    // struct stats from the newest.
    fixture
        .files
        .insert(0, (simple_batch(vec![8], vec!["ALICE"]), None));
    // Byte order sorts "carol" last, so this file's binary bounds exclude "Dave".
    fixture.files.push((
        simple_batch(vec![5, 6, 7], vec!["Carol", "carol", "Dave"]),
        Some(CollationStats {
            identifier: stats_id,
            bounds: json!({
                "minValues": { "name": "Carol" },
                "maxValues": { "name": "Dave" },
            }),
        }),
    ));
    let snapshot = create_checkpointed_fixture(
        &helper,
        &path,
        engine.as_ref(),
        &fixture,
        mapping,
        checkpoint.as_ref(),
        struct_stats,
    )
    .await?;
    let all_rows = rows(&read_scan(
        &snapshot.clone().scan_builder().build()?,
        engine.clone(),
    )?);
    let requested = |stats: &StatsOptions| {
        stats
            .clone()
            .with_collation_stats(SYNTHETIC_ID, [column_name!("name")])
    };
    let candidate_rows =
        |stats: StatsOptions, predicate: Predicate| -> Result<_, Box<dyn std::error::Error>> {
            let scan = snapshot
                .clone()
                .scan_builder()
                .with_stats(stats)
                .with_predicate(Arc::new(predicate))
                .build()?;
            Ok(rows(&read_scan(&scan, engine.clone())?))
        };

    // WHEN: stats are disabled, or the scan does not request the bounds.
    // THEN: no file is skipped, whatever bounds it records.
    let alice = || Filter::CaseInsensitiveEqual("alice").kernel_predicate();
    let disabled = requested(&StatsOptions::none());
    assert_eq!(candidate_rows(disabled, alice())?, all_rows);
    assert_eq!(candidate_rows(stats.clone(), alice())?, all_rows);

    let not = |filter| Filter::Not(Box::new(filter));
    for (original, kept_rows) in [
        (Filter::CaseInsensitiveEqual("alice"), 3),
        (Filter::CaseInsensitiveEqual("dave"), 4),
        (compound(true), 2),
        (compound(false), 7),
        (not(Filter::CaseInsensitiveEqual("alice")), 6),
        (not(compound(true)), 7),
        (not(compound(false)), 1),
    ] {
        // WHEN: the scan requests the bounds that the predicate's comparisons read.
        let candidates = candidate_rows(requested(&stats), original.kernel_predicate())?;
        // THEN: it keeps only the files whose bounds admit a match. With bounds under another
        // identifier, only the binary `id` comparison can skip.
        let expected_candidates = if stats_id == SYNTHETIC_ID {
            kept_rows
        } else {
            candidate_rows(stats.clone(), original.conservative_predicate(false))?.len()
        };
        assert_eq!(candidates.len(), expected_candidates, "{original:?}");
        // THEN: every row that matches the original filter is kept.
        let matching = |rows: &[(i32, String)]| -> Vec<_> {
            rows.iter()
                .filter(|(id, name)| original.matches(*id, name))
                .cloned()
                .collect()
        };
        assert_eq!(matching(&candidates), matching(&all_rows), "{original:?}");
    }
    Ok(())
}

/// The `(min, max)` bounds of a file, or `None` if it has none.
type FileBounds = Option<(String, String)>;

/// The sorted bounds of the one column that each row of `stats_parsed` holds under
/// [`SYNTHETIC_ID`].
fn collation_bounds(
    stats_parsed: &[ArrayRef],
) -> Result<Vec<FileBounds>, Box<dyn std::error::Error>> {
    let child = |parent: &StructArray, name: &str| {
        let child = parent.column_by_name(name).ok_or(format!("no {name}"))?;
        Ok::<_, String>(child.as_struct().clone())
    };
    let mut bounds = Vec::new();
    for stats in stats_parsed {
        let collation = child(
            &child(stats.as_struct(), "statsWithCollation")?,
            SYNTHETIC_ID,
        )?;
        let bound = |name: &str| -> Result<StringArray, Box<dyn std::error::Error>> {
            let values = cast(child(&collation, name)?.column(0), &ArrowDataType::Utf8)?;
            Ok(values.as_string::<i32>().clone())
        };
        let (min, max) = (bound("minValues")?, bound("maxValues")?);
        let file_bounds =
            |(min, max): (Option<&str>, Option<&str>)| Some((min?.to_string(), max?.to_string()));
        bounds.extend(min.iter().zip(max.iter()).map(file_bounds));
    }
    bounds.sort();
    Ok(bounds)
}

/// The sorted bounds of `name` that each file's JSON `stats` holds under [`SYNTHETIC_ID`].
fn json_collation_bounds(
    stats: &[ArrayRef],
) -> Result<Vec<FileBounds>, Box<dyn std::error::Error>> {
    let mut bounds = Vec::new();
    for stats in stats {
        for json in cast(stats, &ArrowDataType::Utf8)?.as_string::<i32>() {
            let json: Value = serde_json::from_str(json.ok_or("no stats")?)?;
            let bound = |name: &str| {
                let value = json["statsWithCollation"][SYNTHETIC_ID][name]["name"].as_str();
                value.map(str::to_string)
            };
            bounds.push(bound("minValues").zip(bound("maxValues")));
        }
    }
    bounds.sort();
    Ok(bounds)
}

/// The `column` of the files that `scan` keeps in scan metadata.
fn scan_metadata_column(
    scan: &Scan,
    engine: &dyn Engine,
    column: &str,
) -> Result<Vec<ArrayRef>, Box<dyn std::error::Error>> {
    let mut columns = Vec::new();
    for metadata in scan.scan_metadata(engine)? {
        let batch = into_record_batch(metadata?.scan_files.apply_selection_vector()?);
        let values = batch.column_by_name(column).ok_or(format!("no {column}"))?;
        columns.push(values.clone());
    }
    Ok(columns)
}

/// The `add` field `column` of the files that the declarative metadata plan of `scan` keeps.
#[cfg(feature = "declarative-plans")]
fn declarative_metadata_column(
    scan: &Scan,
    column: &str,
) -> Result<Vec<ArrayRef>, Box<dyn std::error::Error>> {
    let engine = SyncEngine::new();
    let plan = scan
        .declarative_metadata_scan_plan(&engine)?
        .ok_or("no metadata plan")?;
    let executor = engine.plan_executor().ok_or("no plan executor")?;
    let mut columns = Vec::new();
    for batch in executor
        .execute_op(PlanOperation::QueryPlan(plan))?
        .into_data()?
    {
        let batch = into_record_batch(batch?);
        let add = batch.column_by_name("add").ok_or("no add")?.as_struct();
        let values = add.column_by_name(column).ok_or(format!("no {column}"))?;
        columns.push(values.clone());
    }
    Ok(columns)
}

/// A connector that skips files from scan metadata needs the bounds in `stats_parsed`.
#[apply(test_all_txn_modes)]
#[case::commits("none", None, true)]
#[case::json_stats_v1_checkpoint("none", Some(V2CheckpointOptions::default()), false)]
#[case::name_mapped_v1_checkpoint("name", Some(V2CheckpointOptions::default()), true)]
#[case::id_mapped_v2_sidecars(
    "id",
    Some(V2CheckpointOptions::with_sidecars(std::num::NonZeroUsize::new(1))),
    true
)]
#[case::json_stats_v2_sidecars(
    "id",
    Some(V2CheckpointOptions::with_sidecars(std::num::NonZeroUsize::new(1))),
    false
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scan_metadata_returns_requested_collation_bounds_with_struct_stats(
    helper: impl TransactionTestHelper,
    #[case] mapping: &str,
    #[case] checkpoint: Option<V2CheckpointOptions>,
    #[case] struct_stats: bool,
    #[values(
        StatsOptions::all_struct(),
        StatsOptions::struct_columns(vec![column_name!("id")])
    )]
    stats: StatsOptions,
    #[values(false, true)] with_predicate: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: one-row files with bounds under `SYNTHETIC_ID`, and an older file without collation
    // bounds.
    let (_temp, path, engine) = test_table_setup_mt()?;
    let mut fixture = synthetic_fixture(Some(SYNTHETIC_ID), Operation::Equal);
    fixture
        .files
        .insert(0, (simple_batch(vec![8], vec!["ALICE"]), None));
    let snapshot = create_checkpointed_fixture(
        &helper,
        &path,
        engine.as_ref(),
        &fixture,
        mapping,
        checkpoint.as_ref(),
        struct_stats,
    )
    .await?;

    // WHEN: a scan that returns struct stats requests the bounds of `name`, with or without a
    // predicate that skips files with them.
    let name = column_name!("name");
    let stats = stats.with_collation_stats(SYNTHETIC_ID, [name.clone()]);
    let mut builder = snapshot.clone().scan_builder().with_stats(stats);
    if with_predicate {
        let alice = Filter::CaseInsensitiveEqual("alice").kernel_predicate();
        builder = builder.with_predicate(Arc::new(alice));
    }

    // THEN: the output schemas name the bounds logically and physically.
    let schemas = builder.stats_output_schemas()?.ok_or("no stats output")?;
    let physical_name = ColumnName::new(physical_path(&snapshot, &name));
    for bound in ["minValues", "maxValues"] {
        let bounds = ColumnName::new(["statsWithCollation", SYNTHETIC_ID, bound]);
        assert!(schemas.logical.contains_col(bounds.join(&name)));
        assert!(schemas.physical.contains_col(bounds.join(&physical_name)));
    }

    // THEN: every file that the scan keeps returns its bounds, or NULL if it records none.
    let bounds = |name: &str| Some((name.to_string(), name.to_string()));
    let kept = vec![None, bounds("Alice"), bounds("alice")];
    let mut all = kept.clone();
    all.extend([bounds("Bob"), bounds("Zoe")]);
    all.sort();
    let kept = if with_predicate { kept } else { all.clone() };
    let scan = builder.build()?;
    let returned = scan_metadata_column(&scan, engine.as_ref(), "stats_parsed")?;
    assert_eq!(collation_bounds(&returned)?, kept);

    // THEN: a declarative metadata plan returns the bounds too, without skipping files by them.
    #[cfg(feature = "declarative-plans")]
    assert_eq!(
        collation_bounds(&declarative_metadata_column(&scan, "stats_parsed")?)?,
        all
    );
    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::commits(None, SYNTHETIC_ID)]
#[case::checkpoint(Some(V2CheckpointOptions::default()), SYNTHETIC_ID)]
#[case::checkpoint_bounds_under_another_version(
    Some(V2CheckpointOptions::default()),
    "test.ASCII_CI.2"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scan_metadata_returns_collation_bounds_only_in_json_stats_with_json_and_struct_stats(
    helper: impl TransactionTestHelper,
    #[case] checkpoint: Option<V2CheckpointOptions>,
    #[case] stats_id: &'static str,
    #[values(false, true)] with_predicate: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: one-row files with bounds under `stats_id`, in commits or in a checkpoint that holds
    // struct stats only.
    let (_temp, path, engine) = test_table_setup_mt()?;
    let fixture = synthetic_fixture(Some(stats_id), Operation::Equal);
    let snapshot = create_checkpointed_fixture(
        &helper,
        &path,
        engine.as_ref(),
        &fixture,
        "none",
        checkpoint.as_ref(),
        true,
    )
    .await?;

    // WHEN: a scan that returns JSON and struct stats requests the bounds of `name`, with or
    // without a predicate that skips files by ordinary stats.
    let stats = StatsOptions::all().with_collation_stats(SYNTHETIC_ID, [column_name!("name")]);
    let mut builder = snapshot.scan_builder().with_stats(stats);
    if with_predicate {
        builder = builder.with_predicate(Arc::new(Filter::IdAtLeast(0).kernel_predicate()));
    }

    // THEN: neither the output schema nor any file's `stats_parsed` holds collation bounds, in
    // scan metadata and in a declarative metadata plan.
    let schemas = builder.stats_output_schemas()?.ok_or("no stats output")?;
    assert!(!schemas.physical.contains_col(["statsWithCollation"]));
    let scan = builder.build()?;
    let no_bounds = |stats: &[ArrayRef]| {
        stats.iter().all(|stats| {
            stats
                .as_struct()
                .column_by_name("statsWithCollation")
                .is_none()
        })
    };
    let returned = scan_metadata_column(&scan, engine.as_ref(), "stats_parsed")?;
    assert!(no_bounds(&returned));
    #[cfg(feature = "declarative-plans")]
    assert!(no_bounds(&declarative_metadata_column(
        &scan,
        "stats_parsed"
    )?));

    // THEN: each file's JSON stats still hold the requested bounds it records, also when JSON is
    // synthesized from a checkpoint with struct stats only.
    let bounds = |name: &str| Some((name.to_string(), name.to_string()));
    let mut expected: Vec<_> = if stats_id == SYNTHETIC_ID {
        ["Alice", "Bob", "alice", "Zoe"].map(bounds).into()
    } else {
        vec![None; 4]
    };
    expected.sort();
    let json = scan_metadata_column(&scan, engine.as_ref(), "stats")?;
    assert_eq!(json_collation_bounds(&json)?, expected);
    #[cfg(feature = "declarative-plans")]
    assert_eq!(
        json_collation_bounds(&declarative_metadata_column(&scan, "stats")?)?,
        expected
    );
    Ok(())
}

/// Only the first file matches `charlie` ignoring case, and its binary bounds, which end at
/// `Charlie`, would skip it.
#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opaque_predicate_on_a_nested_column_prunes_files_by_its_nested_bounds(
    helper: impl TransactionTestHelper,
    #[values("none", "name", "id")] mapping: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    const LCASE: &str = "spark.UTF8_LCASE.75.1";
    // GIVEN: a table whose nested `name.first` records bounds under `LCASE`.
    let (_temp, path, engine) = test_table_setup_mt()?;
    let fixture = generated_table(true, &["first", "last", "email"]);
    let properties = [("delta.columnMapping.mode", mapping)];
    let snapshot = create_fixture(&helper, &path, engine.as_ref(), &fixture, &properties).await?;
    // WHEN: a scan requests those bounds by the column's logical name.
    let first_name = column_name!("name.first");
    let predicate = AsciiCaseInsensitive::predicate(
        LCASE,
        Ordering::Equal,
        first_name.clone().into(),
        lit("charlie"),
    );
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::json_only().with_collation_stats(LCASE, [first_name]))
        .with_predicate(Arc::new(predicate))
        .build()?;
    // THEN: it keeps only the first file, which holds three rows.
    let batches = read_scan(&scan, engine)?;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opaque_predicates_prune_checkpoint_sidecar_files(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 checkpoint with one sidecar per data file.
    let (_temp, path, engine) = test_table_setup_mt()?;
    let fixture = synthetic_fixture(Some(SYNTHETIC_ID), Operation::Equal);
    let properties = [("delta.checkpointPolicy", "v2")];
    let snapshot = create_fixture(&helper, &path, engine.as_ref(), &fixture, &properties).await?;
    let sidecars = V2CheckpointOptions::with_sidecars(std::num::NonZeroUsize::new(1));
    snapshot.checkpoint(
        engine.as_ref(),
        &delta_kernel::checkpoint::CheckpointSpec::UseCheckpointPolicy(sidecars),
    )?;

    // WHEN: a scan requests collation bounds and filters for a case-insensitive match.
    let stats =
        StatsOptions::json_only().with_collation_stats(SYNTHETIC_ID, [column_name!("name")]);
    let scan = Snapshot::builder_for(&path)
        .build(engine.as_ref())?
        .scan_builder()
        .with_stats(stats)
        .with_predicate(Arc::new(
            Filter::CaseInsensitiveEqual("alice").kernel_predicate(),
        ))
        .build()?;
    let paths = collect_scan_paths(&scan, engine.as_ref())?;

    // THEN: the scan keeps only the two files whose bounds do not rule out a match.
    assert_eq!(paths.len(), 2);
    Ok(())
}

/// These scans read no collation bounds, so the predicate has none to skip files with.
#[apply(test_all_txn_modes)]
#[tokio::test]
async fn opaque_predicate_keeps_every_file_in_table_changes_and_incremental_scans(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let (_temp, path, engine) = test_table_setup()?;
    let fixture = synthetic_fixture(Some(SYNTHETIC_ID), Operation::Equal);
    let properties = [("delta.enableChangeDataFeed", "true")];
    let snapshot = create_fixture(&helper, &path, engine.as_ref(), &fixture, &properties).await?;
    let predicate = Arc::new(Filter::CaseInsensitiveEqual("alice").kernel_predicate());
    // GIVEN: a table scan that requests the bounds skips files for this predicate.
    let stats =
        StatsOptions::json_only().with_collation_stats(SYNTHETIC_ID, [column_name!("name")]);
    let scan = snapshot
        .clone()
        .scan_builder()
        .with_stats(stats)
        .with_predicate(predicate.clone())
        .build()?;
    assert!(collect_scan_paths(&scan, engine.as_ref())?.len() < fixture.files.len());

    // WHEN: table changes and incremental scans run the same predicate.
    // THEN: they read no bounds, so they keep every file.
    let changes = TableChanges::try_new(&path, engine.as_ref(), 0, None)?
        .into_scan_builder()
        .with_predicate(predicate.clone())
        .build()?
        .execute(engine.clone())?;
    let mut changed_rows = 0;
    for batch in changes {
        changed_rows += batch?.len();
    }
    assert_eq!(changed_rows, fixture.files.len());

    let listing = snapshot
        .incremental_scan_builder(0)
        .with_predicate(predicate)
        .build(engine.as_ref())?
        .ok_or("the snapshot does not list every commit")?
        .into_listing()?;
    assert_eq!(listing.summary.live_adds.len(), fixture.files.len());
    Ok(())
}

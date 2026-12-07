//! Finished statistics requirements over independently qualified scalar observations.

use std::cmp::Ordering;
use std::sync::LazyLock;

use crate::lint::Disposition;
use delta_kernel::expressions::Scalar;

use crate::lint::visit::before::EffectiveMetadataProvider;
use crate::lint::visit::statistics::{ResultingFiles, Statistics};
use crate::lint::visit::typed::{CommitRoot, Diagnostics, EndAssertion, Finished, State};

/// Requires clustering statistics on the resulting live files, including inherited files.
pub(in crate::lint) fn clustering() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<ResultingFiles, _, CommitRoot>::new(
            check_clustering,
        ))
    });
    CHECK.as_ref()
}

/// Checks original add counts independently of canonical file-action construction.
pub(in crate::lint) fn record_count() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(check_counts)));
    CHECK.as_ref()
}

/// Checks the source representation of independently prepared optional statistics.
pub(in crate::lint) fn representation() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(
            check_representation,
        ))
    });
    CHECK.as_ref()
}

/// Checks prepared non-bound representation defects without requiring semantic prerequisites.
pub(in crate::lint) fn fields() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(check_fields)));
    CHECK.as_ref()
}

/// Checks the prepared source contract for types.
pub(in crate::lint) fn types() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(check_types)));
    CHECK.as_ref()
}

/// Checks the prepared source contract for tightness.
pub(in crate::lint) fn tightness() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(
            check_tightness,
        ))
    });
    CHECK.as_ref()
}

/// Checks the prepared source contract for schema binding.
pub(in crate::lint) fn schema_binding() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(
            check_schema_binding,
        ))
    });
    CHECK.as_ref()
}

/// Checks the scalar null counts contract on prepared statistics.
pub(in crate::lint) fn null_counts() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(
            check_null_counts,
        ))
    });
    CHECK.as_ref()
}

/// Checks the scalar bounds contract on prepared statistics.
pub(in crate::lint) fn bounds() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<(Statistics, ResultingFiles), _, CommitRoot>::new(check_bounds))
    });
    CHECK.as_ref()
}

/// Checks the cached primitive partition codec result for every original Add.
pub(in crate::lint) fn partition_encoding() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Statistics, _, CommitRoot>::new(
            check_partition_encoding,
        ))
    });
    CHECK.as_ref()
}

/// Checks original Add partition keys against the governing commit's physical schema.
pub(in crate::lint) fn partition_schema() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<
            (Statistics, EffectiveMetadataProvider),
            _,
            CommitRoot,
        >::new(check_partition_schema))
    });
    CHECK.as_ref()
}

/// Checks intrinsic null-count nonnegativity and its independently qualified population bound.
pub(super) fn null_count(
    count: i64,
    population: (Option<i64>, Option<bool>),
    d: &mut Diagnostics<'_, '_>,
) {
    nonnegative(count, d);
    let (limit, tight) = population;
    if count >= 0 && tight == Some(false) && count != 0 && Some(count) != limit {
        d.inapplicable_here();
        return;
    }
    match limit {
        Some(limit) if count > limit => {
            d.violation_here(
                "nullCount does not exceed the applicable row population",
                "nullCount exceeds population",
            );
            d.evaluated_here();
        }
        Some(_) => d.evaluated_here(),
        None => d.gap_here("null count comparison needs a qualified tight/wide population"),
    }
}

fn check_fields(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.fields(d);
}

fn check_types(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.types(d);
}

fn check_tightness(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.tightness(d);
}

fn check_schema_binding(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.schema_binding(d);
}

fn check_null_counts(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.null_counts(null_count, d);
}

fn check_bounds(state: &State<'_, (Statistics, ResultingFiles)>, d: &mut Diagnostics<'_, '_>) {
    state.bounds(ordered_bounds, d);
}

fn check_representation(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.representation(d);
}

fn check_counts(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.counts(nonnegative, deletion_cardinality, d);
}

fn nonnegative(count: i64, d: &mut Diagnostics<'_, '_>) {
    if count < 0 {
        d.violation_here("nonnegative statistic count", "negative count");
    }
}

fn deletion_cardinality(deleted: i64, physical: i64, d: &mut Diagnostics<'_, '_>) {
    if deleted > physical {
        d.violation_here(
            "DV cardinality does not exceed physical numRecords",
            "cardinality exceeds records",
        );
    }
}

fn ordered_bounds(
    min: Option<&Scalar>,
    max: Option<&Scalar>,
    nulls: Option<i64>,
    tight: Option<bool>,
    physical: Option<i64>,
    live: Option<i64>,
    d: &mut Diagnostics<'_, '_>,
) -> Option<Disposition> {
    let all_null = nulls
        .zip(if tight == Some(true) { live } else { physical })
        .is_some_and(|(n, total)| n == total);
    if live == Some(0) || all_null {
        d.inapplicable_here();
        return Some(Disposition::Inapplicable);
    }
    let meaningful = live.is_some_and(|live| live > 0)
        && match tight {
            Some(true) => nulls.zip(live).is_some_and(|(nulls, live)| nulls < live),
            Some(false) => nulls == Some(0),
            None => false,
        };
    let values = min.zip(max);
    if matches!(values, Some((Scalar::String(_), _))) {
        d.gap_here("string bound ordering requires collation and truncation proof");
        return None;
    }
    match values.and_then(|(min, max)| min.logical_partial_cmp(max)) {
        Some(Ordering::Greater) => {
            if !meaningful {
                d.gap_here("bound ordering needs a known non-null live population");
                return None;
            }
            d.violation_here("minimum does not exceed maximum", "minValues > maxValues");
            d.evaluated_here();
            None
        }
        Some(_) => {
            d.evaluated_here();
            Some(Disposition::Evaluated)
        }
        None => {
            d.gap_here(if meaningful {
                "bound ordering requires compatible supported primitive values"
            } else {
                "bound ordering needs a known non-null live population"
            });
            None
        }
    }
}

fn check_partition_encoding(state: &State<'_, Statistics>, d: &mut Diagnostics<'_, '_>) {
    state.partition_encodings(partition_encoding_valid, d);
}

fn partition_encoding_valid(valid: bool, d: &mut Diagnostics<'_, '_>) {
    if !valid {
        d.violation_here(
            "partition string encodes the declared primitive type",
            "invalid partition encoding or range",
        );
    } else {
        d.evaluated_here();
    }
}

fn check_partition_schema(
    state: &State<'_, (Statistics, EffectiveMetadataProvider)>,
    d: &mut Diagnostics<'_, '_>,
) {
    state.partition_keys(partition_key_present, partition_key_expected, d);
}

fn partition_key_present(present: bool, d: &mut Diagnostics<'_, '_>) {
    if present {
        d.evaluated_here();
    } else {
        d.violation_here(
            "partition key is present, including null values",
            "partition key absent",
        );
        d.evaluated_here();
    }
}

fn partition_key_expected(name: &str, expected: bool, d: &mut Diagnostics<'_, '_>) {
    if !expected {
        d.violation_here(
            "key names a physical partition column",
            format!("unexpected partition key {name}"),
        );
        d.evaluated_here();
    }
}

fn check_clustering(state: &State<'_, ResultingFiles>, d: &mut Diagnostics<'_, '_>) {
    state.clustering_statistics(
        required_file_statistics,
        required_record_count,
        column_requirements,
        required_null_count,
        required_bounds,
        d,
    );
}

fn required_file_statistics(present: bool, d: &mut Diagnostics<'_, '_>) {
    if !present {
        d.violation_here(
            "clustering files contain statistics",
            "required file statistics absent",
        );
    }
    d.evaluated_here();
}

fn required_record_count(present: bool, d: &mut Diagnostics<'_, '_>) {
    if !present {
        d.violation_here(
            "clustering statistics contain numRecords",
            "required numRecords absent",
        );
    }
    d.evaluated_here();
}

fn required_null_count(present: bool, d: &mut Diagnostics<'_, '_>) {
    if !present {
        d.violation_here(
            "clustering columns contain nullCount",
            "required nullCount absent",
        );
    }
    d.evaluated_here();
}

fn required_bounds(present: bool, d: &mut Diagnostics<'_, '_>) {
    if !present {
        d.violation_here(
            "clustering columns contain informative bounds",
            "required bound absent",
        );
    }
    d.evaluated_here();
}

fn column_requirements(
    population: (Option<i64>, Option<i64>, Option<bool>, Option<i64>),
) -> (Option<bool>, Option<bool>) {
    let (physical, deleted, tight, nulls) = population;
    let live = live_population(physical, deleted);
    if tight == Some(false) && physical.is_some_and(|n| n >= 0 && nulls == Some(n)) {
        return (live.map(|n| n != 0), Some(false));
    }
    let Some(live) = live else {
        return (None, None);
    };
    if live == 0 {
        return (Some(false), Some(false));
    }
    let bounds = nulls.and_then(|nulls| {
        let valid = match tight {
            Some(true) => nulls <= live,
            Some(false) => physical.is_some_and(|n| nulls <= n),
            None => nulls <= live && physical.is_some_and(|n| nulls <= n),
        };
        if !valid {
            return None;
        }
        match tight {
            Some(true) => Some(nulls != live),
            Some(false) => Some(Some(nulls) != physical),
            None if nulls != live && Some(nulls) != physical => Some(true),
            None => None,
        }
    });
    (Some(true), bounds)
}

fn live_population(physical: Option<i64>, deleted: Option<i64>) -> Option<i64> {
    physical
        .zip(deleted)
        .and_then(|(n, d)| n.checked_sub(d))
        .filter(|n| *n >= 0)
}

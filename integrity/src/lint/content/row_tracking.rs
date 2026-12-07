//! Row-default policies over qualified current operands and adjacent original history.

use std::sync::LazyLock;

use crate::lint::visit::row_tracking::RowTracking;
use crate::lint::visit::statistics::ResultingFiles;
use crate::lint::visit::typed::{CommitRoot, Diagnostics, EndAssertion, Finished, State};

/// Checks optional row-default source fields.
pub(in crate::lint) fn fields() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_fields,
        ))
    });
    CHECK.as_ref()
}

/// Checks disjoint active physical row-ID intervals.
pub(in crate::lint) fn overlap() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_overlap,
        ))
    });
    CHECK.as_ref()
}

/// Checks fresh default versions against their containing original commit.
pub(in crate::lint) fn fresh() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(check_fresh)));
    CHECK.as_ref()
}

/// Checks high-water monotonicity and physical allocation coverage.
pub(in crate::lint) fn high_water() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_high_water,
        ))
    });
    CHECK.as_ref()
}

/// Checks retained defaults against their matched original add.
pub(in crate::lint) fn preservation() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_preservation,
        ))
    });
    CHECK.as_ref()
}

/// Checks scalar defaults and signed physical range limits.
pub(in crate::lint) fn ranges() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_ranges,
        ))
    });
    CHECK.as_ref()
}

/// Checks required defaults under qualified row-tracking activation.
pub(in crate::lint) fn required() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<(RowTracking, ResultingFiles), _, CommitRoot>::new(check_required))
    });
    CHECK.as_ref()
}

/// Checks fresh allocations against qualified prior reservations.
pub(in crate::lint) fn reservation() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_reservation,
        ))
    });
    CHECK.as_ref()
}

/// Recommends avoiding unpreserved assignments during suspension.
pub(in crate::lint) fn suspended() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<RowTracking, _, CommitRoot>::new(
            check_suspended,
        ))
    });
    CHECK.as_ref()
}

fn check_fields(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.source_fields(d);
}

fn check_overlap(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.active_intersections(disjoint, d);
}

fn check_fresh(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.fresh_versions(containing_version, d);
}

fn check_high_water(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.high_water(monotone, covers, d);
}

fn check_preservation(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.preserved_defaults(retained, d);
}

fn check_ranges(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.ranges(nonnegative_base, bounded_version, physical_range, d);
}

fn check_required(state: &State<'_, (RowTracking, ResultingFiles)>, d: &mut Diagnostics<'_, '_>) {
    state.required_defaults(d);
}

fn check_reservation(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.fresh_reservations(reserved, d);
}

fn check_suspended(state: &State<'_, RowTracking>, d: &mut Diagnostics<'_, '_>) {
    state.unpreserved_assignments(avoid_assignment, d);
}

fn nonnegative_base(value: i64, d: &mut Diagnostics<'_, '_>) {
    if value < 0 {
        d.violation_here(
            "nonnegative row default within its commit version",
            value.to_string(),
        );
    }
}

fn bounded_version(value: i64, version: u64, d: &mut Diagnostics<'_, '_>) {
    if u64::try_from(value).is_err() || u64::try_from(value).is_ok_and(|v| v > version) {
        d.violation_here(
            "nonnegative row default within its commit version",
            value.to_string(),
        );
    }
}

fn physical_range(start: i64, records: u64, end: Option<i64>, d: &mut Diagnostics<'_, '_>) {
    if end.is_none() {
        d.violation_here(
            "row-ID range fits a signed 64-bit ID",
            format!("base {start} with {records} physical records"),
        );
    }
}

fn disjoint(start: i64, end: i64, previous_end: i64, d: &mut Diagnostics<'_, '_>) {
    if start <= previous_end {
        d.violation_here(
            "active default row-ID ranges are disjoint",
            format!("range {start}..={end} intersects a range ending at {previous_end}"),
        );
    }
}

fn containing_version(value: i64, version: u64, d: &mut Diagnostics<'_, '_>) {
    if u64::try_from(value).ok() != Some(version) {
        d.violation_here(
            "fresh default row commit version equals the containing commit version",
            format!("{value}, commit {version}"),
        );
    }
}

fn monotone(old: i64, new: i64, d: &mut Diagnostics<'_, '_>) {
    if new < old {
        d.violation_here(
            "row-ID high-water mark does not decrease",
            format!("{old} -> {new}"),
        );
    }
}

fn covers(mark: i64, end: i64, d: &mut Diagnostics<'_, '_>) {
    if mark < end {
        d.violation_here(
            "high-water mark covers every allocated physical row ID",
            format!("mark {:?} below range end {end}", Some(mark)),
        );
    }
}

fn retained(old: i64, new: Option<i64>, d: &mut Diagnostics<'_, '_>) {
    if new != Some(old) {
        d.violation_here(
            "recommitted and removed files preserve the last add's row default",
            format!("previous {old}, current {new:?}"),
        );
    }
}

fn reserved(base: i64, mark: i64, d: &mut Diagnostics<'_, '_>) {
    if base > mark {
        d.evaluated_here();
    } else {
        d.gap_here(
            "earlier range reservation ownership is not recorded; a base at or below the \
             preceding mark cannot prove reuse",
        );
    }
}

fn avoid_assignment(d: &mut Diagnostics<'_, '_>) {
    d.advice_here(
        "suspended writers should avoid assigning row defaults",
        "present assignment without a proved preserved default".into(),
    );
}

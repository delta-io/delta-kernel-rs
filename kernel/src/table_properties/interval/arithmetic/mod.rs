//! Checked arithmetic shared by interval parsing and its Verus proofs.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
mod proofs;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const NANOS_PER_MICROSECOND: i128 = 1_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const NANOS_PER_SECOND: i128 = 1_000_000_000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const NANOS_PER_DAY: i128 = 86_400 * NANOS_PER_SECOND;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MIN_TIME_NANOS: i128 = i64::MIN as i128 * NANOS_PER_MICROSECOND;
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MAX_TIME_NANOS: i128 = i64::MAX as i128 * NANOS_PER_MICROSECOND + 999;

/// Narrows the field after adding a scaled component, allowing cancellation before narrowing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verifier::nonlinear)]
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures proofs::exact_scaled_field(total, component, scale, result),
))]
pub(super) fn checked_add_scaled_field(total: i32, component: i64, scale: i32) -> Option<i32> {
    let total = i128::from(total) + i128::from(component) * i128::from(scale);
    i32::try_from(total).ok()
}

/// Keeps the nanosecond remainder within Spark's signed-microsecond accumulator bounds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures proofs::exact_time_addition(total, component, result),
))]
pub(super) fn checked_add_time_nanos(total: i128, component: i128) -> Option<i128> {
    let total = total.checked_add(component)?;
    if !(MIN_TIME_NANOS..=MAX_TIME_NANOS).contains(&total) {
        None
    } else {
        Some(total)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures proofs::exact_days_and_time(days, time_nanos, result),
))]
pub(super) fn checked_add_days_and_time(days: i32, time_nanos: i128) -> Option<i128> {
    let day_nanos = i128::from(days) * NANOS_PER_DAY;
    day_nanos.checked_add(time_nanos)
}

/// Returns normalized `Duration::new` arguments without discarding nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures proofs::exact_duration_parts(nanos, result),
))]
pub(super) fn duration_parts_from_nanos(nanos: i128) -> Option<(u64, u32)> {
    let seconds = u64::try_from(nanos / NANOS_PER_SECOND).ok()?;
    let remainder = u32::try_from(nanos % NANOS_PER_SECOND).ok()?;
    Some((seconds, remainder))
}

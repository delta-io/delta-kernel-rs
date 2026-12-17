//! Mathematical contracts for the executable interval arithmetic.

use vstd::prelude::*;

verus! {

pub open spec fn time_in_range(nanos: int) -> bool {
    (i64::MIN as int) * 1_000 <= nanos <= (i64::MAX as int) * 1_000 + 999
}

pub open spec fn exact_scaled_field(
    total: i32,
    component: i64,
    scale: i32,
    result: Option<i32>,
) -> bool {
    let sum = total as int + (component as int) * (scale as int);
    match result {
        Some(value) => i32::MIN <= sum <= i32::MAX && value == sum,
        None => sum < i32::MIN || i32::MAX < sum,
    }
}

pub open spec fn exact_time_addition(
    total: i128,
    component: i128,
    result: Option<i128>,
) -> bool {
    let sum = total as int + component as int;
    match result {
        Some(value) => time_in_range(sum) && value == sum,
        None => !time_in_range(sum),
    }
}

pub open spec fn exact_days_and_time(
    days: i32,
    time_nanos: i128,
    result: Option<i128>,
) -> bool {
    let sum = (days as int) * 86_400_000_000_000 + time_nanos as int;
    match result {
        Some(value) => i128::MIN <= sum <= i128::MAX && value == sum,
        None => sum < i128::MIN || i128::MAX < sum,
    }
}

pub open spec fn duration_in_range(nanos: int) -> bool {
    0 <= nanos <= (u64::MAX as int) * 1_000_000_000 + 999_999_999
}

pub open spec fn exact_duration_parts(nanos: i128, result: Option<(u64, u32)>) -> bool {
    match result {
        Some((seconds, remainder)) =>
            duration_in_range(nanos as int)
                && 0 <= remainder < 1_000_000_000
                && (seconds as int) * 1_000_000_000 + remainder as int == nanos as int,
        None => !duration_in_range(nanos as int),
    }
}

/// The explicit nanosecond bounds equal a checked conversion of floor microseconds to i64.
pub proof fn time_bounds_match_microsecond_conversion(nanos: int)
    ensures time_in_range(nanos) <==> i64::MIN <= nanos / 1_000 <= i64::MAX,
{
}

/// Every nonnegative total of bounded day/time fields fits both Duration and i64 milliseconds.
pub proof fn bounded_fields_fit_duration_and_milliseconds(days: i32, time_nanos: i128)
    requires time_in_range(time_nanos as int),
    ensures
        ({
            let nanos = (days as int) * 86_400_000_000_000 + time_nanos as int;
            i128::MIN <= nanos <= i128::MAX
                && (nanos >= 0 ==> duration_in_range(nanos)
                    && nanos / 1_000_000 <= i64::MAX)
        }),
{
}

}

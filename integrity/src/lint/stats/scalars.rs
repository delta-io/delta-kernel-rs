use delta_kernel::expressions::Scalar;

/// Exact supported widening preserves numeric values without an intermediate floating conversion.
pub(super) fn equal(left: &Scalar, right: &Scalar, json_timestamp: bool) -> Option<bool> {
    if left.is_null() || right.is_null() {
        return Some(left.is_null() && right.is_null());
    }
    if let Some((left, right)) = integer(left).zip(integer(right)) {
        return Some(left == right);
    }
    match (left, right) {
        (Scalar::Decimal(left), Scalar::Decimal(right)) => {
            let scale = left.scale().max(right.scale());
            Some(
                left.bits()
                    .checked_mul(10i128.checked_pow((scale - left.scale()).into())?)?
                    == right
                        .bits()
                        .checked_mul(10i128.checked_pow((scale - right.scale()).into())?)?,
            )
        }
        (Scalar::Float(left), Scalar::Double(right)) => {
            Some((left.is_nan() && right.is_nan()) || f64::from(*left) == *right)
        }
        (Scalar::Double(left), Scalar::Float(right)) => {
            Some((left.is_nan() && right.is_nan()) || *left == f64::from(*right))
        }
        (Scalar::Float(left), Scalar::Float(right)) => {
            Some((left.is_nan() && right.is_nan()) || left == right)
        }
        (Scalar::Double(left), Scalar::Double(right)) => {
            Some((left.is_nan() && right.is_nan()) || left == right)
        }
        (Scalar::Timestamp(left), Scalar::Timestamp(right))
        | (Scalar::TimestampNtz(left), Scalar::TimestampNtz(right)) => {
            // JSON bounds truncated down to milliseconds denote this directed interval.
            Some(if json_timestamp && left.rem_euclid(1_000) == 0 {
                right.div_euclid(1_000) == left.div_euclid(1_000)
            } else {
                left == right
            })
        }
        (Scalar::Date(days), Scalar::TimestampNtz(micros)) => {
            Some(i64::from(*days).checked_mul(86_400_000_000)? == *micros)
        }
        (left, right) if left.data_type() == right.data_type() => Some(left == right),
        _ => None,
    }
}

fn integer(value: &Scalar) -> Option<i64> {
    match value {
        Scalar::Byte(n) => Some((*n).into()),
        Scalar::Short(n) => Some((*n).into()),
        Scalar::Integer(n) => Some((*n).into()),
        Scalar::Long(n) => Some(*n),
        _ => None,
    }
}

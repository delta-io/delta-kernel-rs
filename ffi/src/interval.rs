use delta_kernel::schema::IntervalYearToMonthType;
use delta_kernel::{KernelError, KernelResult};

/// Exact year-month interval qualifier passed across the FFI boundary.
///
/// Values sent by the kernel use this C-compatible enum. Inputs accepted as raw `u8` values use
/// the same discriminants: `0` for `IntervalYear`, `1` for `IntervalMonth`, and `2` for
/// `IntervalYearToMonth`.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FfiIntervalYearToMonthType {
    /// The interval is qualified as `INTERVAL YEAR`.
    IntervalYear = 0,
    /// The interval is qualified as `INTERVAL MONTH`.
    IntervalMonth = 1,
    /// The interval is qualified as `INTERVAL YEAR TO MONTH`.
    IntervalYearToMonth = 2,
}

impl From<IntervalYearToMonthType> for FfiIntervalYearToMonthType {
    fn from(value: IntervalYearToMonthType) -> Self {
        match value {
            IntervalYearToMonthType::IntervalYear => Self::IntervalYear,
            IntervalYearToMonthType::IntervalMonth => Self::IntervalMonth,
            IntervalYearToMonthType::IntervalYearToMonth => Self::IntervalYearToMonth,
        }
    }
}

impl From<FfiIntervalYearToMonthType> for IntervalYearToMonthType {
    fn from(value: FfiIntervalYearToMonthType) -> Self {
        match value {
            FfiIntervalYearToMonthType::IntervalYear => Self::IntervalYear,
            FfiIntervalYearToMonthType::IntervalMonth => Self::IntervalMonth,
            FfiIntervalYearToMonthType::IntervalYearToMonth => Self::IntervalYearToMonth,
        }
    }
}

impl TryFrom<u8> for FfiIntervalYearToMonthType {
    type Error = KernelError;

    fn try_from(value: u8) -> KernelResult<Self> {
        match value {
            0 => Ok(Self::IntervalYear),
            1 => Ok(Self::IntervalMonth),
            2 => Ok(Self::IntervalYearToMonth),
            other => Err(KernelError::schema(format!(
                "invalid interval year-month qualifier: {other}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::{FfiIntervalYearToMonthType, KernelError};

    #[rstest]
    #[case::year(FfiIntervalYearToMonthType::IntervalYear, 0)]
    #[case::month(FfiIntervalYearToMonthType::IntervalMonth, 1)]
    #[case::year_to_month(FfiIntervalYearToMonthType::IntervalYearToMonth, 2)]
    fn qualifier_discriminants_round_trip(
        #[case] qualifier: FfiIntervalYearToMonthType,
        #[case] value: u8,
    ) {
        assert_eq!(qualifier as u8, value);
        assert_eq!(
            FfiIntervalYearToMonthType::try_from(value).unwrap(),
            qualifier
        );
    }

    #[rstest]
    #[case::first_invalid(3)]
    #[case::maximum(u8::MAX)]
    fn rejects_unknown_qualifier_discriminant(#[case] value: u8) {
        let error = FfiIntervalYearToMonthType::try_from(value).unwrap_err();
        assert!(matches!(
            error,
            KernelError::Schema(message)
                if message == format!("invalid interval year-month qualifier: {value}")
        ));
    }
}

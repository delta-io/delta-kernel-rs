use delta_kernel::schema::{IntervalDayToSecondType, IntervalYearToMonthType};
use delta_kernel::{KernelError, KernelResult};

/// Exact year-month interval qualifier passed across the FFI boundary.
///
/// The explicit discriminants are part of the C ABI.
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

/// Exact day-time interval qualifier passed across the FFI boundary.
///
/// Values sent by the kernel use this C-compatible enum. Inputs accepted as raw `u8` values use
/// the same discriminants, from `0` for `IntervalDay` through `9` for `IntervalMinuteToSecond`.
///
/// cbindgen:prefix-with-name=true
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FfiIntervalDayToSecondType {
    /// The interval is qualified as `INTERVAL DAY`.
    IntervalDay = 0,
    /// The interval is qualified as `INTERVAL HOUR`.
    IntervalHour = 1,
    /// The interval is qualified as `INTERVAL MINUTE`.
    IntervalMinute = 2,
    /// The interval is qualified as `INTERVAL SECOND`.
    IntervalSecond = 3,
    /// The interval is qualified as `INTERVAL DAY TO HOUR`.
    IntervalDayToHour = 4,
    /// The interval is qualified as `INTERVAL DAY TO MINUTE`.
    IntervalDayToMinute = 5,
    /// The interval is qualified as `INTERVAL DAY TO SECOND`.
    IntervalDayToSecond = 6,
    /// The interval is qualified as `INTERVAL HOUR TO MINUTE`.
    IntervalHourToMinute = 7,
    /// The interval is qualified as `INTERVAL HOUR TO SECOND`.
    IntervalHourToSecond = 8,
    /// The interval is qualified as `INTERVAL MINUTE TO SECOND`.
    IntervalMinuteToSecond = 9,
}

impl From<IntervalDayToSecondType> for FfiIntervalDayToSecondType {
    fn from(value: IntervalDayToSecondType) -> Self {
        match value {
            IntervalDayToSecondType::IntervalDay => Self::IntervalDay,
            IntervalDayToSecondType::IntervalHour => Self::IntervalHour,
            IntervalDayToSecondType::IntervalMinute => Self::IntervalMinute,
            IntervalDayToSecondType::IntervalSecond => Self::IntervalSecond,
            IntervalDayToSecondType::IntervalDayToHour => Self::IntervalDayToHour,
            IntervalDayToSecondType::IntervalDayToMinute => Self::IntervalDayToMinute,
            IntervalDayToSecondType::IntervalDayToSecond => Self::IntervalDayToSecond,
            IntervalDayToSecondType::IntervalHourToMinute => Self::IntervalHourToMinute,
            IntervalDayToSecondType::IntervalHourToSecond => Self::IntervalHourToSecond,
            IntervalDayToSecondType::IntervalMinuteToSecond => Self::IntervalMinuteToSecond,
        }
    }
}

impl From<FfiIntervalDayToSecondType> for IntervalDayToSecondType {
    fn from(value: FfiIntervalDayToSecondType) -> Self {
        match value {
            FfiIntervalDayToSecondType::IntervalDay => Self::IntervalDay,
            FfiIntervalDayToSecondType::IntervalHour => Self::IntervalHour,
            FfiIntervalDayToSecondType::IntervalMinute => Self::IntervalMinute,
            FfiIntervalDayToSecondType::IntervalSecond => Self::IntervalSecond,
            FfiIntervalDayToSecondType::IntervalDayToHour => Self::IntervalDayToHour,
            FfiIntervalDayToSecondType::IntervalDayToMinute => Self::IntervalDayToMinute,
            FfiIntervalDayToSecondType::IntervalDayToSecond => Self::IntervalDayToSecond,
            FfiIntervalDayToSecondType::IntervalHourToMinute => Self::IntervalHourToMinute,
            FfiIntervalDayToSecondType::IntervalHourToSecond => Self::IntervalHourToSecond,
            FfiIntervalDayToSecondType::IntervalMinuteToSecond => Self::IntervalMinuteToSecond,
        }
    }
}

impl TryFrom<u8> for FfiIntervalDayToSecondType {
    type Error = KernelError;

    fn try_from(value: u8) -> KernelResult<Self> {
        match value {
            0 => Ok(Self::IntervalDay),
            1 => Ok(Self::IntervalHour),
            2 => Ok(Self::IntervalMinute),
            3 => Ok(Self::IntervalSecond),
            4 => Ok(Self::IntervalDayToHour),
            5 => Ok(Self::IntervalDayToMinute),
            6 => Ok(Self::IntervalDayToSecond),
            7 => Ok(Self::IntervalHourToMinute),
            8 => Ok(Self::IntervalHourToSecond),
            9 => Ok(Self::IntervalMinuteToSecond),
            other => Err(KernelError::schema(format!(
                "invalid interval day-time qualifier: {other}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::{FfiIntervalDayToSecondType, FfiIntervalYearToMonthType, KernelError};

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

    #[rstest]
    #[case(FfiIntervalDayToSecondType::IntervalDay, 0)]
    #[case(FfiIntervalDayToSecondType::IntervalHour, 1)]
    #[case(FfiIntervalDayToSecondType::IntervalMinute, 2)]
    #[case(FfiIntervalDayToSecondType::IntervalSecond, 3)]
    #[case(FfiIntervalDayToSecondType::IntervalDayToHour, 4)]
    #[case(FfiIntervalDayToSecondType::IntervalDayToMinute, 5)]
    #[case(FfiIntervalDayToSecondType::IntervalDayToSecond, 6)]
    #[case(FfiIntervalDayToSecondType::IntervalHourToMinute, 7)]
    #[case(FfiIntervalDayToSecondType::IntervalHourToSecond, 8)]
    #[case(FfiIntervalDayToSecondType::IntervalMinuteToSecond, 9)]
    fn day_time_qualifier_discriminants_round_trip(
        #[case] qualifier: FfiIntervalDayToSecondType,
        #[case] value: u8,
    ) {
        assert_eq!(qualifier as u8, value);
        assert_eq!(
            FfiIntervalDayToSecondType::try_from(value).unwrap(),
            qualifier
        );
    }

    #[rstest]
    #[case(10)]
    #[case(u8::MAX)]
    fn rejects_unknown_day_time_qualifier_discriminant(#[case] value: u8) {
        let error = FfiIntervalDayToSecondType::try_from(value).unwrap_err();
        assert!(matches!(
            error,
            KernelError::Schema(message)
                if message == format!("invalid interval day-time qualifier: {value}")
        ));
    }
}

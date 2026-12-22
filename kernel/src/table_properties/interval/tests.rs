use rstest::rstest;

use super::*;

#[rstest]
#[case::week("wEeK", Duration::from_secs(604_800))]
#[case::day("dAy", Duration::from_secs(86_400))]
#[case::hour("HouR", Duration::from_secs(3_600))]
#[case::minute("MiNuTe", Duration::from_secs(60))]
#[case::second("SeCoNd", Duration::from_secs(1))]
#[case::millisecond("MilliSecond", Duration::from_millis(1))]
#[case::microsecond("MicroSecond", Duration::from_micros(1))]
fn parses_fixed_units(
    #[values(false, true)] allow_nanos: bool,
    #[case] unit: &str,
    #[case] duration: Duration,
) {
    let input = format!("0007 {unit}");
    assert_eq!(
        parse_interval(&input, allow_nanos).unwrap(),
        duration * 7,
        "{input:?}"
    );
}

#[rstest]
fn parses_interval_spelling(
    #[values(false, true)] allow_nanos: bool,
    #[values("", "interval ", "  InTeRvAl ")] prefix: &str,
    #[values("", "s")] plural: &str,
    #[values("", "+", "+\t")] sign: &str,
) {
    let input = format!("{prefix}{sign}0007 SeCoNd{plural}");
    assert_eq!(
        parse_interval(&input, allow_nanos).unwrap(),
        Duration::from_secs(7),
        "{input:?}"
    );
}

#[rstest]
#[case::week("week")]
#[case::day("day")]
#[case::hour("hour")]
#[case::minute("minute")]
#[case::second("second")]
#[case::millisecond("millisecond")]
#[case::microsecond("microsecond")]
fn signed_fixed_units_cancel(
    #[values(false, true)] allow_nanos: bool,
    #[case] unit: &str,
    #[values("", "\n")] after_sign: &str,
) {
    let input = format!("-2 {unit}s +{after_sign}3 {unit}s -{after_sign}1 {unit}");
    assert_eq!(
        parse_interval(&input, allow_nanos).unwrap(),
        Duration::ZERO,
        "{input:?}"
    );
}

#[rstest]
#[case::single_component("interval 7 days", Duration::from_secs(7 * 86_400))]
#[case::reproduces_seven_days_one_hour("interval 7 days 1 hour", Duration::from_secs(169 * 3_600))]
#[case::week_and_days("4 weeks 2 days", Duration::from_secs(30 * 86_400))]
#[case::all_fixed_units(
    "1 week 2 days 3 hours 4 minutes 5.123456789 seconds 6 milliseconds 7 microseconds",
    Duration::new(9 * 86_400 + 3 * 3_600 + 4 * 60 + 5, 129_463_000)
)]
#[case::repeated_and_out_of_order("2 HOURS 1 day 3 hours", Duration::from_secs(29 * 3_600))]
#[case::signed_and_mixed_case(" INTERVAL 2 HOURS - 45 Minutes +15 minutes ", Duration::from_secs(90 * 60))]
#[case::fractional_cancellation("30 minutes -0.5 seconds -1799.5 seconds", Duration::ZERO)]
#[case::day_cancels_time("-1 day 24 hours", Duration::ZERO)]
#[case::one_microsecond_left(
    "1 day -23 hours -59 minutes -59.999999999 seconds",
    Duration::from_micros(1)
)]
#[case::zero_year_and_month("0 year +0 months", Duration::ZERO)]
#[case::calendar_cancellation("interval 1 year -12 months 1 day", Duration::from_secs(86_400))]
#[case::negative_year("-1 YEAR 3 MONTHS 9 Month 1 day", Duration::from_secs(86_400))]
#[case::unicode_case_fold("1 wee\u{212a}", Duration::from_secs(604_800))]
fn parses_complete_intervals(
    #[values(false, true)] allow_nanos: bool,
    #[case] input: &str,
    #[case] expected: Duration,
) {
    assert_eq!(parse_interval(input, allow_nanos).unwrap(), expected);
}

#[rstest]
fn parses_spark_whitespace(
    #[values(false, true)] allow_nanos: bool,
    #[values(' ', '\t', '\n', '\x0b', '\x0c', '\r', '\x1c', '\x1d', '\x1e', '\x1f')]
    separator: char,
) {
    let input = format!(
        "{separator}interval {separator}+{separator}1{separator}day{separator}2{separator}hours{separator}"
    );
    assert_eq!(
        parse_interval(&input, allow_nanos).unwrap(),
        Duration::from_secs(26 * 3_600)
    );
}

#[rstest]
#[case::leading_nul("\0interval 1 day")]
#[case::leading_escape("\x1b1 day")]
#[case::trailing_del("interval 1 day\x7f")]
#[case::trailing_controls("1 day\x7f\x01\x7f")]
fn trims_interval_edge_controls(#[values(false, true)] allow_nanos: bool, #[case] input: &str) {
    assert_eq!(
        parse_interval(input, allow_nanos).unwrap(),
        Duration::from_secs(86_400)
    );
}

#[rstest]
#[case::tab_after_uppercase_prefix("INTERVAL\t7 DAYS")]
#[case::field_separator_after_prefix("interval\x1c7 days")]
#[case::leading_del_before_prefix("\x7finterval 7 days")]
#[case::leading_del_without_prefix("\x7f7 days")]
#[case::del_after_prefix("interval \x7f7 days")]
fn rejects_invalid_delta_interval_prefixes(
    #[values(false, true)] allow_nanos: bool,
    #[case] input: &str,
) {
    assert!(parse_interval(input, allow_nanos).is_err(), "{input:?}");
}

#[rstest]
fn rejects_other_token_separators(
    #[values(false, true)] allow_nanos: bool,
    #[values(
        "\0", "\x1b", "\x7f", "\u{85}", "\u{a0}", "\u{2003}", "\u{2028}", "\u{202f}", "\u{3000}"
    )]
    separator: &str,
    #[values(("interval", "1 day"), ("1", "day"), ("1 day", "2 hours"), ("+", "1 day"), ("1.25", "seconds"))]
    tokens: (&str, &str),
) {
    let (before, after) = tokens;
    let input = format!("{before}{separator}{after}");
    assert!(parse_interval(&input, allow_nanos).is_err(), "{input:?}");
}

#[rstest]
#[case::empty_fraction("1. seconds", 1_000_000)]
#[case::one_digit("0.1 second", 100_000)]
#[case::two_digits("0.12 seconds", 120_000)]
#[case::three_digits("123.001 seconds", 123_001_000)]
#[case::four_digits("0.1234 seconds", 123_400)]
#[case::five_digits("0.12345 seconds", 123_450)]
#[case::six_digits("1.001001 seconds", 1_001_001)]
#[case::seven_digits("0.1234567 seconds", 123_456)]
#[case::eight_digits("0.12345678 seconds", 123_456)]
#[case::nine_digits("0.123456789 seconds", 123_456)]
#[case::fraction_without_whole(".999999999 seconds", 999_999)]
#[case::positive_fraction_without_whole("+ .25 seconds", 250_000)]
#[case::negative_fraction_without_whole("1 second -.5 seconds", 500_000)]
#[case::positive_bare_point("+. seconds", 0)]
#[case::negative_bare_point("- . seconds", 0)]
#[case::negative_submicrosecond("-0.000000999 seconds", 0)]
#[case::truncates_each_fraction("0.000000999 seconds .000000999 seconds", 0)]
fn parses_fractional_seconds(
    #[values(false, true)] allow_nanos: bool,
    #[case] input: &str,
    #[case] micros: u64,
) {
    assert_eq!(
        parse_interval(input, allow_nanos).unwrap(),
        Duration::from_micros(micros)
    );
}

#[rstest]
fn rejects_fractions_on_other_units(
    #[values(false, true)] allow_nanos: bool,
    #[values(
        "year",
        "month",
        "week",
        "day",
        "hour",
        "minute",
        "millisecond",
        "microsecond",
        "nanosecond"
    )]
    unit: &str,
    #[values("1.", ".1", "0.0", "+.")] fraction: &str,
) {
    let input = format!("{fraction} {unit}s");
    assert!(parse_interval(&input, allow_nanos).is_err(), "{input:?}");
}

#[rstest]
#[case::empty("")]
#[case::only_whitespace(" \r\n\t ")]
#[case::prefix_only("interval")]
#[case::invalid_prefix("interval1 day")]
#[case::no_interval("whatever")]
#[case::repeated_prefix("interval interval 1 day")]
#[case::missing_number("interval two years")]
#[case::missing_fractional_unit("1.2")]
#[case::missing_separator("1day")]
#[case::missing_separator_after_unit("1 days+2 hours")]
#[case::abbreviated_unit("2 ms")]
#[case::extra_unit_suffix("2 hourss")]
#[case::invalid_unit_character("2 hourX")]
#[case::non_ascii_unit("1 micro\u{17f}econd")]
#[case::conjunction("1 day and 2 hours")]
#[case::comma("1 day, 2 hours")]
#[case::typed_interval("INTERVAL '1 02:03:04' DAY TO SECOND")]
#[case::non_decimal_value("0x10 seconds")]
#[case::scientific_notation("1e3 seconds")]
#[case::digit_separator("1_000 seconds")]
#[case::non_ascii_digit("\u{ff11} second")]
#[case::trailing_number("interval 7 days 2")]
#[case::trailing_sign("interval 7 days -")]
#[case::duplicate_sign("interval 7 days - +2 hours")]
#[case::sign_only("+")]
#[case::missing_signed_number("- second")]
#[case::fraction_without_digits(". seconds")]
#[case::duplicate_decimal_point("1..5 seconds")]
#[case::nondigit_in_fraction("1.1a1 seconds")]
#[case::negative("interval -25 hours")]
#[case::negative_total("1 day -25 hours")]
#[case::one_microsecond_negative("1 day -86400.000001 seconds")]
#[case::nonzero_months("interval 2 months")]
#[case::nonzero_months_in_compound("1 day 2 months")]
#[case::nonzero_years("interval 2 years")]
#[case::negative_net_months("1 year -13 months 1 day")]
#[case::overflow_number("9223372036854775808 seconds")]
#[case::overflow_large_component("9223372036854775807 days")]
fn rejects_invalid_intervals(#[values(false, true)] allow_nanos: bool, #[case] input: &str) {
    assert!(parse_interval(input, allow_nanos).is_err(), "{input:?}");
}

#[rstest]
#[case::trailing_garbage("interval 7 days foo", ParseIntervalError::ParseIntError("foo".into()))]
#[case::time_accumulator_overflow(
    "9223372036854775807 microseconds 1 microsecond",
    ParseIntervalError::UnsupportedInterval("9223372036854775807 microseconds 1 microsecond".into())
)]
#[case::unknown_unit("interval 2 fortnight", ParseIntervalError::UnknownUnit("fortnight".into()))]
#[case::nanoseconds("interval 5 nanoseconds", ParseIntervalError::UnknownUnit("nanoseconds".into()))]
#[case::excess_fractional_precision(
    "0.1234567890 seconds",
    ParseIntervalError::ParseIntError("0.1234567890".into())
)]
#[case::negative_total(
    " 1 day -25 hours ",
    ParseIntervalError::NegativeInterval(" 1 day -25 hours ".into())
)]
#[case::missing_unit("interval 2", ParseIntervalError::NotAnInterval("interval 2".into()))]
fn reports_interval_parse_errors(#[case] input: &str, #[case] expected: ParseIntervalError) {
    assert_eq!(parse_interval(input, false).unwrap_err(), expected);
}

#[test]
fn reports_invalid_number_after_separate_sign() {
    let error = parse_interval("interval - two weeks", false).unwrap_err();
    assert!(
        matches!(&error, ParseIntervalError::ParseIntError(digits) if digits == "two"),
        "{error:?}"
    );
}

#[rstest]
#[case::hour("hour", 3_600_000_000)]
#[case::minute("minute", 60_000_000)]
#[case::second("second", 1_000_000)]
#[case::millisecond("millisecond", 1_000)]
#[case::microsecond("microsecond", 1)]
fn checks_each_signed_time_component(
    #[values(false, true)] allow_nanos: bool,
    #[case] unit: &str,
    #[case] micros_per_unit: u64,
    #[values(("+", "-"), ("-", "+"))] signs: (&str, &str),
) {
    let (first, second) = signs;
    let max = i64::MAX as u64 / micros_per_unit;
    let overflow = max + 1;
    let at_limit = format!("{first}{max} {unit}s {second}{max} {unit}s");
    let over_limit = format!("{first}{overflow} {unit}s {second}{overflow} {unit}s");
    assert_eq!(
        parse_interval(&at_limit, allow_nanos).unwrap(),
        Duration::ZERO,
        "{at_limit}"
    );
    assert!(
        parse_interval(&over_limit, allow_nanos).is_err(),
        "{over_limit}"
    );
}

#[rstest]
#[case::time_maximum("9223372036854.775807999 seconds", Duration::from_micros(i64::MAX as u64))]
#[case::time_minimum(
    "-9223372036854.775808 seconds 9223372036854775807 microseconds 1 microsecond",
    Duration::ZERO
)]
#[case::combined_maximum(
    "1 day 9223371950454775807 microseconds",
    Duration::from_micros(i64::MAX as u64)
)]
#[case::large_weeks("interval 100000000 weeks", Duration::from_secs(700_000_000 * 86_400))]
#[case::maximum_days("2147483647 days", Duration::from_secs(2_147_483_647 * 86_400))]
#[case::maximum_weeks_and_day(
    "306783378 weeks 1 day",
    Duration::from_secs(2_147_483_647 * 86_400)
)]
#[case::independent_day_and_time_maxima(
    "2147483647 days 9223372036854775807 microseconds",
    Duration::from_secs(2_147_483_647 * 86_400) + Duration::from_micros(i64::MAX as u64)
)]
#[case::day_after_maximum_time(
    "9223372036854775807 microseconds 1 day",
    Duration::from_micros(i64::MAX as u64) + Duration::from_secs(86_400)
)]
#[case::combined_microseconds_wrap_in_long(
    "213503983 days 1 hour",
    Duration::from_secs(213_503_983 * 86_400 + 3_600)
)]
#[case::maximum_days_and_minimum_time(
    "2147483647 days -9223372036854.775808 seconds",
    Duration::from_secs(2_147_483_647 * 86_400) - Duration::from_micros(1_u64 << 63)
)]
#[case::time_addition_order(
    "9223372036854775807 microseconds -1 microsecond 1 microsecond",
    Duration::from_micros(i64::MAX as u64)
)]
#[case::day_limits("2147483647 days -2147483648 days 1 day", Duration::ZERO)]
#[case::month_limits("2147483647 months -2147483648 months 1 month", Duration::ZERO)]
#[case::scaled_weeks_narrow_after_adding_days(
    "-2147483648 days 306783379 weeks -5 days",
    Duration::ZERO
)]
#[case::scaled_years_narrow_after_adding_months(
    "-5 months 178956971 years -2147483647 months",
    Duration::ZERO
)]
fn accepts_in_range_field_totals(
    #[values(false, true)] allow_nanos: bool,
    #[case] input: &str,
    #[case] expected: Duration,
) {
    assert_eq!(parse_interval(input, allow_nanos).unwrap(), expected);
}

#[rstest]
#[case::day_out_of_range_before_add("-1 day 2147483648 days -2147483647 days")]
#[case::month_out_of_range_before_add("-1 month 2147483648 months -2147483647 months")]
#[case::days_overflow("2147483647 days 1 day -2147483647 days -1 day")]
#[case::days_underflow("-2147483648 days -1 day 2147483647 days 2 days")]
#[case::months_overflow("2147483647 months 1 month -2147483647 months -1 month")]
#[case::months_underflow("-2147483648 months -1 month 2147483647 months 2 months")]
#[case::scaled_weeks_overflow("306783379 weeks -2147483648 days -5 days")]
#[case::scaled_years_overflow("178956971 years -2147483648 months -4 months")]
#[case::time_overflow("9223372036854775807 microseconds 1 microsecond -1 microsecond")]
#[case::time_underflow(
    "-9223372036854775807 microseconds -2 microseconds 9223372036854775807 microseconds 2 microseconds"
)]
#[case::fractional_time_overflow("9223372036854.775808 seconds")]
#[case::fractional_time_underflow(
    "-9223372036854.775809 seconds 9223372036854775807 microseconds 2 microseconds"
)]
fn rejects_out_of_range_field_totals(
    #[values(false, true)] allow_nanos: bool,
    #[case] input: &str,
) {
    assert!(parse_interval(input, allow_nanos).is_err(), "{input:?}");
}

#[rstest]
#[case::singular("interval 5 nanosecond", Duration::from_nanos(5))]
#[case::plural("interval 5 nanoseconds", Duration::from_nanos(5))]
#[case::compound_nanoseconds("interval 1 microsecond 123 nanoseconds", Duration::from_nanos(1_123))]
#[case::compound_day_nanosecond("interval 1 day 1 nanosecond", Duration::new(86_400, 1))]
#[case::signed_nanoseconds("1 microsecond -999 nanoseconds", Duration::from_nanos(1))]
#[case::negative_first_component("-1 nanosecond 1 microsecond", Duration::from_nanos(999))]
#[case::prefixless_nanoseconds("5 nanoseconds", Duration::from_nanos(5))]
#[case::uppercase_nanoseconds("INTERVAL 5 NANOSECONDS", Duration::from_nanos(5))]
#[case::mixed_case("  InTeRvAl 1 DAY + 1 NaNoSeCoNd  ", Duration::new(86_400, 1))]
#[case::nanoseconds_then_microseconds(
    "interval 123 nanoseconds 1 microsecond",
    Duration::from_nanos(1_123)
)]
#[case::zero_nanoseconds("interval 0 nanoseconds", Duration::ZERO)]
#[case::aligned_to_microseconds("interval 1000 nanoseconds", Duration::from_micros(1))]
#[case::cancelled_nanoseconds(
    "interval 1 day 1 nanosecond -1 nanosecond",
    Duration::from_secs(86_400)
)]
#[case::maximum_component("interval 9223372036854775807 nanoseconds", Duration::from_nanos(i64::MAX as u64))]
#[case::maximum_day_and_time_with_remainder(
    "2147483647 days 9223372036854775807 microseconds 999 nanoseconds",
    Duration::from_secs(2_147_483_647 * 86_400)
        + Duration::from_micros(i64::MAX as u64)
        + Duration::from_nanos(999)
)]
#[case::maximum_time_with_remainder(
    "9223372036854775807 microseconds 999 nanoseconds",
    Duration::from_micros(i64::MAX as u64) + Duration::from_nanos(999)
)]
fn parses_nanosecond_components_only_when_allowed(
    #[case] input: &str,
    #[case] expected: Duration,
    #[values(false, true)] allow_nanos: bool,
) {
    let result = parse_interval(input, allow_nanos);
    if allow_nanos {
        assert_eq!(result.unwrap(), expected, "{input:?}");
    } else {
        assert!(
            matches!(result, Err(ParseIntervalError::UnknownUnit(_))),
            "{input:?}: {result:?}"
        );
    }
}

#[rstest]
#[case::tab_after_prefix("interval\t7 days")]
#[case::wide_seconds("interval 9223372036854775807 seconds")]
#[case::wide_minutes("interval 307445734561825860 minutes")]
#[case::unicode_separator("interval 1\u{a0}day")]
#[case::duration_overflow("interval 307445734561825861 minutes")]
#[case::wide_seconds_with_tail("interval 9223372036854775807 seconds 0 seconds")]
#[case::unicode_separator_with_tail("interval 1\u{a0}day 1 hour")]
#[case::trailing_garbage("interval 40 days foo")]
#[case::wide_prefix_with_tail("interval 9223372036854775807 seconds foo")]
#[case::nonzero_months("interval 7 days 1 month")]
#[case::invalid_number("interval two weeks")]
#[case::uppercase_prefix_with_invalid_tail("INTERVAL 7 days foo")]
#[case::negative_prefix_with_invalid_tail("interval -1 days foo")]
#[case::prefixless_with_invalid_tail("40 days foo")]
#[case::component_overflow("interval 9223372036854775807 days")]
#[case::negative_nanoseconds("interval -1 nanosecond")]
#[case::negative_nanosecond_total("interval 1 day -86400000000001 nanoseconds")]
#[case::nanosecond_number_overflow("interval 9223372036854775808 nanoseconds")]
#[case::time_overflow_with_nanoseconds("9223372036854775807 microseconds 1000 nanoseconds")]
#[case::time_underflow_with_nanoseconds(
    "-9223372036854.775808 seconds -1 nanosecond 9223372036854.775808 seconds"
)]
#[case::nanoseconds_with_trailing_garbage("interval 1 day 1 nanosecond foo")]
fn rejects_invalid_interval_forms(#[case] input: &str, #[values(false, true)] allow_nanos: bool) {
    assert!(parse_interval(input, allow_nanos).is_err(), "{input:?}");
}

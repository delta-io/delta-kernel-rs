use rstest::rstest;

use super::*;

#[rstest]
#[case::compound("interval 7 days 1 hour")]
#[case::trailing_garbage("interval 7 days foo")]
#[case::overflow("interval 9223372036854775807 days")]
fn parse_interval_strict_rejects(#[case] value: &str) {
    assert_eq!(parse_interval_strict(value), None);
}

#[test]
fn parse_interval_strict_accepts_single_component() {
    assert_eq!(
        parse_interval_strict("interval 7 days"),
        Some(Duration::from_secs(7 * 86400))
    );
}

#[test]
fn parse_interval_ignores_trailing_tokens_and_rejects_overflow() {
    assert_eq!(
        parse_interval("interval 7 days 1 hour"),
        Some(Duration::from_secs(7 * 86400))
    );
    assert_eq!(parse_interval("interval 9223372036854775807 days"), None);
}

#[test]
fn test_parse_interval() {
    assert_eq!(
        parse_interval("interval 123 nanosecond").unwrap(),
        Duration::from_nanos(123)
    );

    assert_eq!(
        parse_interval("interval 123 nanoseconds").unwrap(),
        Duration::from_nanos(123)
    );

    assert_eq!(
        parse_interval("interval 123 microsecond").unwrap(),
        Duration::from_micros(123)
    );

    assert_eq!(
        parse_interval("interval 123 microseconds").unwrap(),
        Duration::from_micros(123)
    );

    assert_eq!(
        parse_interval("interval 123 millisecond").unwrap(),
        Duration::from_millis(123)
    );

    assert_eq!(
        parse_interval("interval 123 milliseconds").unwrap(),
        Duration::from_millis(123)
    );

    assert_eq!(
        parse_interval("interval 123 second").unwrap(),
        Duration::from_secs(123)
    );

    assert_eq!(
        parse_interval("interval 123 seconds").unwrap(),
        Duration::from_secs(123)
    );

    assert_eq!(
        parse_interval("interval 123 minute").unwrap(),
        Duration::from_secs(123 * 60)
    );

    assert_eq!(
        parse_interval("interval 123 minutes").unwrap(),
        Duration::from_secs(123 * 60)
    );

    assert_eq!(
        parse_interval("interval 123 hour").unwrap(),
        Duration::from_secs(123 * 3600)
    );

    assert_eq!(
        parse_interval("interval 123 hours").unwrap(),
        Duration::from_secs(123 * 3600)
    );

    assert_eq!(
        parse_interval("interval 123 day").unwrap(),
        Duration::from_secs(123 * 86400)
    );

    assert_eq!(
        parse_interval("interval 123 days").unwrap(),
        Duration::from_secs(123 * 86400)
    );

    assert_eq!(
        parse_interval("interval 123 week").unwrap(),
        Duration::from_secs(123 * 604800)
    );

    assert_eq!(
        parse_interval("interval 123 week").unwrap(),
        Duration::from_secs(123 * 604800)
    );
}

#[test]
fn test_invalid_parse_interval() {
    assert_eq!(
        parse_interval_prefix("whatever").err().unwrap().to_string(),
        "'whatever' is not an interval".to_string()
    );

    assert_eq!(
        parse_interval_prefix("interval").err().unwrap().to_string(),
        "'interval' is not an interval".to_string()
    );

    assert_eq!(
        parse_interval_prefix("interval 2")
            .err()
            .unwrap()
            .to_string(),
        "'interval 2' is not an interval".to_string()
    );

    assert_eq!(
        parse_interval_prefix("interval 2 months")
            .err()
            .unwrap()
            .to_string(),
        "Unsupported interval 'months'".to_string()
    );

    assert_eq!(
        parse_interval_prefix("interval 2 years")
            .err()
            .unwrap()
            .to_string(),
        "Unknown interval unit 'years'".to_string()
    );

    assert_eq!(
        parse_interval_prefix("interval two years")
            .err()
            .unwrap()
            .to_string(),
        "Unable to parse 'two' as an integer".to_string()
    );

    assert_eq!(
        parse_interval_prefix("interval -25 hours")
            .err()
            .unwrap()
            .to_string(),
        "Interval 'interval -25 hours' cannot be negative".to_string()
    );
}

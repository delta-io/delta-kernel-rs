use std::option::Option::{
    Some as SomeAlias, Some as ValueConstructorWithANameLongEnoughToForceArgumentsToWrap,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use delta_kernel::last_checkpoint_hint::LastCheckpointHint;
use delta_kernel::metrics::{MetricEvent, MetricsReporter, StorageListCompleted};

fn identity(value: usize) -> usize {
    value
}

fn combine_text(left: &str, right: &str) -> usize {
    left.len() + right.len()
}

fn option_value(value: Option<usize>) -> usize {
    value.unwrap_or_default()
}

fn duration_from_count(value: usize) -> Duration {
    Duration::from_millis(value as u64)
}

fn dur() -> Duration {
    Duration::from_millis(1)
}

fn last_checkpoint_values_only() -> LastCheckpointHint {
    let checkpoint_schema = None;
    LastCheckpointHint::from_parts(
        0,
        2,
        Some(2),
        None,
        None,
        checkpoint_schema,
        None,
        None,
        None,
    )
    .unwrap()
}

fn aliased_value_constructor() -> LastCheckpointHint {
    let checkpoint_schema = None;
    LastCheckpointHint::from_parts(
        0,
        2,
        SomeAlias(2),
        None,
        None,
        checkpoint_schema,
        None,
        None,
        None,
    )
    .unwrap()
}

mod reexport {
    pub(super) use std::option::Option::Some as Wrap;
}

fn reexported_value_constructor() -> LastCheckpointHint {
    let checkpoint_schema = None;
    LastCheckpointHint::from_parts(
        0,
        2,
        reexport::Wrap(2),
        None,
        None,
        checkpoint_schema,
        None,
        None,
        None,
    )
    .unwrap()
}

fn tuple_of_value_constructors_can_shorten() -> (Option<usize>, Option<usize>) {
    // expect-next: kernel_multiline_nested_calls
    (
        ValueConstructorWithANameLongEnoughToForceArgumentsToWrap(1),
        ValueConstructorWithANameLongEnoughToForceArgumentsToWrap(2),
    )
}

fn tuple_of_values_must_not_grow() -> (Option<&'static str>, Option<&'static str>) {
    (
        ValueConstructorWithANameLongEnoughToForceArgumentsToWrap("123456789012345678901234567890"),
        ValueConstructorWithANameLongEnoughToForceArgumentsToWrap("234567890123456789012345678901"),
    )
}

mod function_named_like_constructor {
    use super::{combine_text, identity as Some};

    pub(super) fn value() -> usize {
        // expect-next: kernel_multiline_nested_calls
        Some(combine_text(
            "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
            "second_argument_long_enough_to_keep_the_combined_call_multiline",
        ))
    }
}

fn value_record_boundary(reporter: &impl MetricsReporter) {
    reporter.report(MetricEvent::StorageListCompleted(StorageListCompleted {
        duration: dur(),
        num_files: 10,
    }));
}

fn computation_below_wrapper() -> Option<usize> {
    // expect-next: kernel_multiline_nested_calls
    Some(identity(combine_text(
        "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
        "second_argument_long_enough_to_keep_the_combined_call_multiline",
    )))
}

fn outer_computation_through_wrapper() -> usize {
    // expect-next: kernel_multiline_nested_calls
    option_value(Some(identity(combine_text(
        "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
        "second_argument_long_enough_to_keep_the_combined_call_multiline",
    ))))
}

fn computation_inside_record_boundary(reporter: &impl MetricsReporter) {
    reporter.report(MetricEvent::StorageListCompleted(StorageListCompleted {
        // expect-next: kernel_multiline_nested_calls
        duration: duration_from_count(combine_text(
            "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
            "second_argument_long_enough_to_keep_the_combined_call_multiline",
        )),
        num_files: 10,
    }));
}

struct Callbacks(usize);

impl Callbacks {
    fn new(left: &str, right: &str) -> Self {
        Self(combine_text(left, right))
    }
}

fn actual_new_stays_ordinary() -> Arc<Callbacks> {
    // expect-next: kernel_multiline_nested_calls
    Arc::new(Callbacks::new(
        "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
        "second_argument_long_enough_to_keep_the_combined_call_multiline",
    ))
}

fn pointer_call_below_wrapper(function: fn(&str, &str) -> usize) -> Option<usize> {
    // expect-next: kernel_multiline_nested_calls
    Some(identity(function(
        "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
        "second_argument_long_enough_to_keep_the_combined_call_multiline",
    )))
}

struct ValuePairWithANameLongEnoughToForceTheArgumentsToWrap(usize, usize);

fn positional_constructor_can_shorten(
    left: usize,
    right: usize,
) -> ValuePairWithANameLongEnoughToForceTheArgumentsToWrap {
    // expect-next: kernel_multiline_nested_calls
    ValuePairWithANameLongEnoughToForceTheArgumentsToWrap(
        arrow_convert_to_view_type(left),
        arrow_convert_to_view_type(right),
    )
}

fn arrow_convert_to_view_type(value: usize) -> usize {
    value
}

struct Pair(usize, usize);

impl Pair {
    fn self_constructor_must_not_grow() -> Self {
        Self(
            formatter_sensitive_call("1234567890123456789012345678901234567890123456789012345"),
            identity(2),
        )
    }
}

fn positional_constructor_must_not_grow() -> Pair {
    Pair(
        formatter_sensitive_call("12345678901234567890123456789012345678901234567890123456789"),
        identity(2),
    )
}

fn formatter_sensitive_call(value: &str) -> usize {
    value.len()
}

#[derive(Debug, Default)]
struct Recorder(Mutex<Vec<MetricEvent>>);

impl MetricsReporter for Recorder {
    fn report(&self, event: MetricEvent) {
        self.0.lock().unwrap().push(event);
    }
}

#[test]
fn wrapper_and_record_cases_keep_their_values() {
    assert_eq!(last_checkpoint_values_only().version, 0);
    assert_eq!(aliased_value_constructor().version, 0);
    assert_eq!(reexported_value_constructor().version, 0);
    assert_eq!(
        tuple_of_value_constructors_can_shorten(),
        (Some(1), Some(2))
    );
    assert_eq!(
        tuple_of_values_must_not_grow(),
        (
            Some("123456789012345678901234567890"),
            Some("234567890123456789012345678901")
        )
    );
    let expected = combine_text(
        "first_argument_long_enough_to_force_the_nested_expression_to_wrap",
        "second_argument_long_enough_to_keep_the_combined_call_multiline",
    );
    assert_eq!(computation_below_wrapper(), Some(expected));
    assert_eq!(outer_computation_through_wrapper(), expected);
    assert_eq!(pointer_call_below_wrapper(combine_text), Some(expected));
    assert_eq!(function_named_like_constructor::value(), expected);
    assert_eq!(actual_new_stays_ordinary().0, expected);
    let pair = positional_constructor_can_shorten(3, 7);
    assert_eq!((pair.0, pair.1), (3, 7));
    let pair = positional_constructor_must_not_grow();
    assert_eq!((pair.0, pair.1), (59, 2));
    let pair = Pair::self_constructor_must_not_grow();
    assert_eq!((pair.0, pair.1), (55, 2));
    let reporter = Recorder::default();
    value_record_boundary(&reporter);
    computation_inside_record_boundary(&reporter);
    let events = reporter.0.lock().unwrap();
    let [
        MetricEvent::StorageListCompleted(first),
        MetricEvent::StorageListCompleted(second),
    ] = events.as_slice()
    else {
        panic!("expected storage list events");
    };
    assert_eq!((first.duration, first.num_files), (dur(), 10));
    assert_eq!(
        (second.duration, second.num_files),
        (duration_from_count(expected), 10)
    );
}

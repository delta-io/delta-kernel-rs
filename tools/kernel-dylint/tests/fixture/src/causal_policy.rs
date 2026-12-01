use std::sync::Arc;

use delta_kernel::actions::{Add, LastManifestCommit};
use delta_kernel::crc::Crc;

fn combine_numbers(left: usize, right: usize) -> usize {
    left + right
}

fn outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
    value: usize,
) -> usize {
    value
}

fn borrowed_value_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result(
    value: &usize,
) -> usize {
    *value
}

fn option_value_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line(
    value: Option<usize>,
) -> usize {
    value.unwrap_or_default()
}

fn one_line_child_compacts() -> usize {
    // expect-next: kernel_multiline_nested_calls
    outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
        combine_numbers(123_456, 654_321),
    )
}

fn borrow_compacts() -> usize {
    // expect-next: kernel_multiline_nested_calls
    borrowed_value_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result(
        &Arc::new(combine_numbers(123_456, 654_321)),
    )
}

fn try_numbers(left: usize, right: usize) -> Result<usize, ()> {
    Ok(left + right)
}

fn question_mark_compacts() -> Result<usize, ()> {
    Ok(
        // expect-next: kernel_multiline_nested_calls
        outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
            try_numbers(123_456, 654_321)?,
        ),
    )
}

fn constructor_wrapper_compacts() -> usize {
    // expect-next: kernel_multiline_nested_calls
    option_value_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line(Some(
        combine_numbers(123_456, 654_321),
    ))
}

struct Receiver;

impl Receiver {
    fn accept_value_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line(
        &self,
        value: usize,
    ) -> usize {
        value
    }
}

fn method_compacts() -> usize {
    // expect-next: kernel_multiline_nested_calls
    Receiver.accept_value_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line(
        combine_numbers(123_456, 654_321),
    )
}

fn pointer_compacts(
    function_pointer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line: fn(
        usize,
    ) -> usize,
) -> usize {
    // expect-next: kernel_multiline_nested_calls
    function_pointer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line(
        combine_numbers(123_456, 654_321),
    )
}

#[inline]
fn attributed_compacts() -> usize {
    // expect-next: kernel_multiline_nested_calls
    outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
        combine_numbers(123_456, 654_321),
    )
}

fn comment_outside_invocation() -> usize {
    // outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
    // v
    // )
    // expect-next: kernel_multiline_nested_calls
    outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
        combine_numbers(123_456, 654_321),
    )
}

fn comment_inside_invocation() -> usize {
    outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
        // Keep the comment attached to this argument.
        combine_numbers(123_456, 654_321),
    )
}

macro_rules! forward {
    ($value:expr) => {
        $value
    };
}

fn forwarded_macro() -> usize {
    forward!(
        outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
            combine_numbers(123_456, 654_321),
        )
    )
}

macro_rules! generated {
    () => {
        outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
            combine_numbers(123_456, 654_321),
        )
    };
}

fn generated_macro() -> usize {
    generated!()
}

fn shallow_same_tokens() -> usize {
    let v = 10;
    outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(v)
}

pub(crate) mod deeper {
    pub(crate) mod again {
        pub(crate) mod deepest {
            use super::super::super::{
                combine_numbers,
                outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value,
            };

            pub(crate) fn inherently_multiline_duplicate() -> usize {
                outer_with_a_name_long_enough_that_combining_a_nested_call_wraps_the_line_result_value(
                    combine_numbers(123_456, 654_321),
                )
            }
        }
    }
}

fn crc_with_one_line_computations(crc: &Crc, add: Add, with_manifest: bool) -> Crc {
    Crc::try_from_parts(
        0,
        crc.metadata.clone(),
        crc.protocol.clone(),
        crc.file_stats_state().clone(),
        None,
        crc.set_transaction_state.clone(),
        crc.domain_metadata_state.clone(),
        None,
        Some(vec![add]),
        None,
        None,
        None,
        with_manifest.then(|| LastManifestCommit::new(0, 0).unwrap()),
    )
    .unwrap()
}

fn crc_with_multiline_computation(crc: &Crc, add: Add, with_manifest: bool) -> Crc {
    // expect-next: kernel_multiline_nested_calls
    Crc::try_from_parts(
        0,
        crc.metadata.clone(),
        crc.protocol.clone(),
        crc.file_stats_state().clone(),
        None,
        crc.set_transaction_state.clone(),
        crc.domain_metadata_state.clone(),
        None,
        Some(vec![add]),
        None,
        None,
        None,
        with_manifest.then(|| {
            let version = 0;
            LastManifestCommit::new(version, 0).unwrap()
        }),
    )
    .unwrap()
}

#[test]
fn compacting_cases_keep_values() {
    let expected = 777_777;
    assert_eq!(one_line_child_compacts(), expected);
    assert_eq!(borrow_compacts(), expected);
    assert_eq!(question_mark_compacts(), Ok(expected));
    assert_eq!(constructor_wrapper_compacts(), expected);
    assert_eq!(method_compacts(), expected);
    assert_eq!(pointer_compacts(|value| value), expected);
    assert_eq!(attributed_compacts(), expected);
    assert_eq!(comment_outside_invocation(), expected);
    assert_eq!(comment_inside_invocation(), expected);
    assert_eq!(forwarded_macro(), expected);
    assert_eq!(generated_macro(), expected);
    assert_eq!(shallow_same_tokens(), 10);
    assert_eq!(
        deeper::again::deepest::inherently_multiline_duplicate(),
        expected
    );
}

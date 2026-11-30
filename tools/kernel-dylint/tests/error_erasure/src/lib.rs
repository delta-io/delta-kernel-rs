#![allow(dead_code)]

use std::iter::Iterator as Iter;
use std::path::{Path, PathBuf};
use std::{fs, io};

use itertools::Itertools;

type Outcome<T> = Result<T, &'static str>;

fn direct_tail(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items
        .into_iter()
        // expect-next: kernel_filter_map_error_erasure
        .filter_map(|entry| entry.ok())
        .collect()
}

#[allow(
    clippy::redundant_closure,
    reason = "This fixture preserves the syntax being distinguished"
)]
fn qualified_conversion(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items
        .into_iter()
        // expect-next: kernel_filter_map_error_erasure
        .filter_map(|entry| std::result::Result::ok(entry))
        .collect()
}

fn aliased_result_and_iterator(items: Vec<Outcome<i32>>) -> Vec<i32> {
    Iter::filter_map(items.into_iter(), |entry| {
        // expect-next: kernel_filter_map_error_erasure
        Outcome::ok(entry)
    })
    .collect()
}

fn io_paths(directory: &Path) -> io::Result<Vec<PathBuf>> {
    Ok(fs::read_dir(directory)?
        .filter_map(|entry| {
            // expect-next: kernel_filter_map_error_erasure
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_str()?;
            if name.starts_with('.') || name.starts_with('_') {
                return None;
            }
            (path.extension()?.to_str()? == "parquet").then_some(path)
        })
        .collect())
}

fn other_result_in_callback(items: Vec<i32>) -> Vec<i32> {
    items
        .into_iter()
        .filter_map(|value| {
            // expect-next: kernel_filter_map_error_erasure
            let parsed = value.to_string().parse::<i32>().ok()?;
            Some(parsed)
        })
        .collect()
}

#[cfg_attr(
    dylint_lib = "kernel_dylint",
    allow(
        kernel_filter_map_error_erasure,
        reason = "Best-effort filtering intentionally skips unreadable entries"
    )
)]
fn allowed_function(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items.into_iter().filter_map(|entry| entry.ok()).collect()
}

fn allowed_statement_and_unsuppressed_neighbor(items: Vec<Outcome<i32>>) {
    #[cfg_attr(
        dylint_lib = "kernel_dylint",
        allow(
            kernel_filter_map_error_erasure,
            reason = "Best-effort filtering intentionally skips unreadable entries"
        )
    )]
    let _allowed: Vec<_> = items
        .clone()
        .into_iter()
        .filter_map(|entry| entry.ok())
        .collect();
    let _review: Vec<_> = items
        .into_iter()
        // expect-next: kernel_filter_map_error_erasure
        .filter_map(|entry| entry.ok())
        .collect();
}

fn allowed_local_and_unsuppressed_neighbor(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items
        .into_iter()
        .filter_map(|entry| {
            #[cfg_attr(
                dylint_lib = "kernel_dylint",
                allow(
                    kernel_filter_map_error_erasure,
                    reason = "Best-effort filtering intentionally skips unreadable entries"
                )
            )]
            let first = entry.ok();
            let other: Outcome<i32> = Err("neighbor");
            // expect-next: kernel_filter_map_error_erasure
            let second = other.ok();
            first.or(second)
        })
        .collect()
}

fn allowed_block_and_unsuppressed_neighbor(items: Vec<Outcome<i32>>) {
    #[cfg_attr(
        dylint_lib = "kernel_dylint",
        allow(
            kernel_filter_map_error_erasure,
            reason = "Best-effort filtering intentionally skips unreadable entries"
        )
    )]
    {
        let _allowed: Vec<_> = items
            .clone()
            .into_iter()
            .filter_map(|entry| entry.ok())
            .collect();
    }
    let _review: Vec<_> = items
        .into_iter()
        // expect-next: kernel_filter_map_error_erasure
        .filter_map(|entry| entry.ok())
        .collect();
}

#[cfg_attr(
    dylint_lib = "kernel_dylint",
    expect(
        kernel_filter_map_error_erasure,
        reason = "The fixture checks that native expectations are fulfilled at the conversion"
    )
)]
fn expected_function(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items.into_iter().filter_map(|entry| entry.ok()).collect()
}

fn expected_statement_and_unsuppressed_neighbor(items: Vec<Outcome<i32>>) {
    #[cfg_attr(
        dylint_lib = "kernel_dylint",
        expect(
            kernel_filter_map_error_erasure,
            reason = "Only this statement intentionally erases errors"
        )
    )]
    let _expected: Vec<_> = items
        .clone()
        .into_iter()
        .filter_map(|entry| entry.ok())
        .collect();
    let _review: Vec<_> = items
        .into_iter()
        // expect-next: kernel_filter_map_error_erasure
        .filter_map(|entry| entry.ok())
        .collect();
}

struct SameNames;

impl SameNames {
    fn filter_map(self, callback: impl FnOnce(Outcome<i32>) -> Option<i32>) -> Option<i32> {
        callback(Ok(1))
    }

    fn ok(self) -> Option<i32> {
        Some(1)
    }
}

fn lookalikes() {
    let _custom_filter = SameNames.filter_map(|entry| entry.ok());
    let _custom_ok: Vec<_> = [SameNames]
        .into_iter()
        .filter_map(|entry| entry.ok())
        .collect();
}

#[allow(
    clippy::filter_map_identity,
    reason = "This fixture preserves the syntax being distinguished"
)]
fn other_adapters() {
    let _options: Vec<_> = [Some(1), None]
        .into_iter()
        .filter_map(|entry| entry)
        .collect();
    let _mapped: Vec<_> = [Ok::<_, ()>(1)]
        .into_iter()
        .map(|entry| entry.ok())
        .collect();
    let _mapped_ok: Vec<_> = [Ok::<_, ()>(Ok::<_, ()>(1))]
        .into_iter()
        .map_ok(|entry| entry.ok())
        .collect();
    let _filtered_ok: Vec<_> = [Ok::<_, ()>(Ok::<_, ()>(1))]
        .into_iter()
        .filter_map_ok(|entry| entry.ok())
        .collect();
}

#[allow(
    clippy::filter_map_identity,
    reason = "This fixture preserves the syntax being distinguished"
)]
fn conversion_outside_callback(items: Vec<Option<i32>>, result: Outcome<i32>) {
    let _outside = result.ok();
    let _options: Vec<_> = items.into_iter().filter_map(|entry| entry).collect();
}

fn named_callback_and_function_pointer(items: Vec<Outcome<i32>>) {
    let callback = |entry: Outcome<i32>| entry.ok();
    let _named: Vec<_> = items.clone().into_iter().filter_map(callback).collect();
    let _function: Vec<_> = items.into_iter().filter_map(Result::ok).collect();
}

#[allow(
    clippy::unnecessary_filter_map,
    reason = "This fixture preserves the syntax being distinguished"
)]
fn deferred_closure_and_async_body(items: Vec<Outcome<i32>>) {
    let _closures: Vec<_> = items
        .clone()
        .into_iter()
        .filter_map(|entry| {
            let deferred = move || entry.ok();
            Some(deferred)
        })
        .collect();
    let _futures: Vec<_> = items
        .into_iter()
        .filter_map(|entry| Some(async move { entry.ok() }))
        .collect();
}

fn nested_item(items: Vec<Outcome<i32>>) {
    let _values: Vec<_> = items
        .into_iter()
        .filter_map(|entry| {
            fn helper(entry: Outcome<i32>) -> Option<i32> {
                entry.ok()
            }
            helper(entry)
        })
        .collect();
}

macro_rules! generated_conversion {
    ($entry:expr) => {
        $entry.ok()
    };
}

macro_rules! generated_filter {
    ($items:expr, $callback:expr) => {
        $items.into_iter().filter_map($callback).collect::<Vec<_>>()
    };
}

fn macro_expansions(items: Vec<Outcome<i32>>) {
    let _inner: Vec<_> = items
        .clone()
        .into_iter()
        .filter_map(|entry| generated_conversion!(entry))
        .collect();
    let _outer = generated_filter!(items, |entry| entry.ok());
}

#[test]
fn intentional_filtering_and_error_propagation_have_different_results() {
    let entries = vec![Ok(1), Err("unreadable"), Ok(3)];
    #[cfg_attr(
        dylint_lib = "kernel_dylint",
        allow(
            kernel_filter_map_error_erasure,
            reason = "The test intentionally demonstrates best-effort filtering"
        )
    )]
    let filtered: Vec<_> = entries
        .clone()
        .into_iter()
        .filter_map(|entry| entry.ok())
        .collect();
    let propagated: Result<Vec<_>, _> = entries.into_iter().collect();
    assert_eq!(filtered, [1, 3]);
    assert_eq!(propagated, Err("unreadable"));
}

#[test]
fn intentional_io_error_filtering_keeps_the_successful_paths() {
    let entries = vec![
        Ok(PathBuf::from("a.parquet")),
        Err(io::Error::other("unreadable")),
        Ok(PathBuf::from("b.parquet")),
    ];
    #[cfg_attr(
        dylint_lib = "kernel_dylint",
        allow(
            kernel_filter_map_error_erasure,
            reason = "Best-effort enumeration intentionally skips unreadable entries"
        )
    )]
    let paths: Vec<_> = entries.into_iter().filter_map(|entry| entry.ok()).collect();
    assert_eq!(
        paths,
        [PathBuf::from("a.parquet"), PathBuf::from("b.parquet")]
    );
}

macro_rules! identity {
    ($expression:expr) => {
        $expression
    };
}

fn forwarded_macros(items: Vec<Outcome<i32>>) {
    let _expression: Vec<_> = items
        .clone()
        .into_iter()
        .filter_map(|entry| identity!(entry.ok()))
        .collect();
    let _callback: Vec<_> = items
        .into_iter()
        .filter_map(identity!(|entry: Outcome<i32>| entry.ok()))
        .collect();
}

fn logging_does_not_hide_conversion(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items
        .into_iter()
        .filter_map(|entry| {
            eprintln!("reviewing entry");
            // expect-next: kernel_filter_map_error_erasure
            entry.ok()
        })
        .collect()
}

fn negation_is_not_a_macro(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items
        .into_iter()
        .filter_map(|entry| {
            // expect-next: kernel_filter_map_error_erasure
            if !(entry.ok().is_some()) {
                return None;
            }
            Some(1)
        })
        .collect()
}

fn logged_errors_remain_review_candidates(items: Vec<Outcome<i32>>) -> Vec<i32> {
    items
        .into_iter()
        .filter_map(|entry| {
            // expect-next: kernel_filter_map_error_erasure
            entry.inspect_err(|error| eprintln!("{error}")).ok()
        })
        .collect()
}

fn forwarded_pipeline(items: Vec<Outcome<i32>>) {
    let _values: Vec<_> = identity!(items.into_iter().filter_map(|entry| entry.ok())).collect();
}

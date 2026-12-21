//! Various utility functions/macros used throughout the kernel
use std::borrow::Cow;
use std::fmt::Display;
use std::marker::PhantomData;
use std::ops::Deref;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use delta_kernel_derive::internal_api;
use url::Url;

use crate::{FileSize, KernelError, KernelResult};

/// Phantom type parameter `T`: The containing type mentions but does not own any instance of `T`.
///
/// It is covariant in `T`, and Send+Sync even if `T` is not. Use this instead of [`PhantomData<T>`]
/// when `T` is only a compile-time parameter, because [`PhantomData<T>`] tells the compiler that
/// the containing type owns and may drop a `T`, and additionally makes Send/Sync follow `T`.
///
/// A generic alias cannot be named as a constructor, so construct values with
/// [`PhantomType::default`] instead of `PhantomType`.
pub(crate) type PhantomType<T> = PhantomData<fn() -> *const T>;

/// convenient way to return an error if a condition isn't true
macro_rules! require {
    ( $cond:expr, $err:expr ) => {
        if !($cond) {
            return Err($err);
        }
    };
}

pub(crate) use require;
// Export the logging macro through Kernel so callers do not need a direct tracing dependency.
#[allow(unused_imports)]
#[doc(hidden)]
#[internal_api]
pub(crate) use tracing::error as invariant_error;

/// Formats an optional invariant message without evaluating its arguments more than once.
#[doc(hidden)]
#[internal_api]
macro_rules! invariant_message {
    () => { format_args!("") };
    ($($message:tt)+) => { format_args!(": {}", format_args!($($message)+)) };
}

/// Emits a failed invariant's diagnostic at the invoking assertion's location.
#[doc(hidden)]
#[internal_api]
macro_rules! report_invariant_failure {
    ($invariant:expr, $($message:tt)+) => {{
        // Keep borrowed formatting arguments alive for both emissions without allocating a String.
        match format_args!($($message)+) {
            message => {
                $crate::utils::invariant_error!(invariant = $invariant, "{message}");
                debug_assert!(false, "{message}");
            }
        }
    }};
}

/// Borrows comparison operands and evaluates their comparison once before reporting a failure.
#[doc(hidden)]
#[internal_api]
macro_rules! compare_invariant {
    ($op:tt; $left:expr, $right:expr $(, $($message:tt)*)?) => {{
        match (&$left, &$right) {
            (left, right) => {
                if !(*left $op *right) {
                    $crate::utils::report_invariant_failure!(
                        concat!(stringify!($left), " ", stringify!($op), " ", stringify!($right)),
                        "Invariant violated: {}{}\n  left: {:?}\n right: {:?}",
                        concat!(stringify!($left), " ", stringify!($op), " ", stringify!($right)),
                        $crate::utils::invariant_message!($($($message)*)?),
                        left,
                        right,
                    );
                }
            }
        }
    }};
}

/// Checks an internal invariant, logging an error on failure and also panicking when debug
/// assertions are enabled. Execution continues after the log when debug assertions are disabled.
///
/// The condition is evaluated once. An optional message accepts `format_args!` syntax; its
/// arguments are evaluated once on failure, even when logging is disabled. The log carries the
/// invariant, message and assertion's source location.
///
/// Use this to codify internal assumptions that should always hold within the code's logical
/// model. External input validation and expected runtime failures must return errors instead.
///
/// ```
/// # #[cfg(feature = "internal-api")]
/// # {
/// use delta_kernel::utils::invariant_assert;
///
/// let checkpoint_version = 3;
/// let replay_version = 4;
/// invariant_assert!(replay_version >= checkpoint_version, "replay must cover its checkpoint");
/// # }
/// ```
#[internal_api]
macro_rules! invariant_assert {
    ($condition:expr $(, $($message:tt)*)?) => {{
        if !($condition) {
            $crate::utils::report_invariant_failure!(
                stringify!($condition),
                "Invariant violated: {}{}",
                stringify!($condition),
                $crate::utils::invariant_message!($($($message)*)?),
            );
        }
    }};
}

/// Equality variant of [`invariant_assert!`], with both operand values in failure diagnostics.
/// Each operand is evaluated once and borrowed, and the comparison is performed once.
#[internal_api]
macro_rules! invariant_assert_eq {
    ($($args:tt)*) => { $crate::utils::compare_invariant!(==; $($args)*) };
}

/// Inequality variant of [`invariant_assert!`], with both operand values in failure diagnostics.
/// Each operand is evaluated once and borrowed, and the comparison is performed once.
#[internal_api]
macro_rules! invariant_assert_ne {
    ($($args:tt)*) => { $crate::utils::compare_invariant!(!=; $($args)*) };
}

/// Dual of the `FromIterator` trait, similar to how `Into` is the dual of `From`. It is
/// automatically implemented for any iterable whose items collect into `T`, and can drastically
/// simplify type bounds. For example, `CollectInto` allows to write this:
///
/// ```
/// # use delta_kernel::CollectInto;
/// # struct Foo;
/// fn foo(arg: impl CollectInto<Foo>) -> Foo {
///     arg.collect_into()
/// }
/// ```
///
/// instead of the much more verbose:
///
/// ```
/// # struct Foo;
/// fn foo<T>(arg: impl IntoIterator<Item = T>) -> Foo
/// where
///     Foo: FromIterator<T>,
/// {
///     Foo::from_iter(arg)
/// }
/// ```
pub trait CollectInto<T>: IntoIterator + Sized {
    /// Collects this iterable into a `T`
    fn collect_into(self) -> T;
}

// blanket impl
impl<I: IntoIterator, T: FromIterator<I::Item>> CollectInto<T> for I {
    fn collect_into(self) -> T {
        T::from_iter(self)
    }
}

/// Try to parse string uri into a URL for a table path. This will do it's best to handle things
/// like `/local/paths`, and even `../relative/paths`.
#[allow(unused)]
#[internal_api]
pub(crate) fn try_parse_uri(uri: impl AsRef<str>) -> KernelResult<Url> {
    let uri = uri.as_ref();
    let uri_type = resolve_uri_type(uri)?;
    let url = match uri_type {
        UriType::LocalPath(path) => {
            if !path.exists() {
                // When we support writes, create a directory if we can
                return Err(KernelError::InvalidTableLocation(format!(
                    "Path does not exist: {path:?}"
                )));
            }
            if !path.is_dir() {
                return Err(KernelError::InvalidTableLocation(format!(
                    "{path:?} is not a directory"
                )));
            }
            let path = std::fs::canonicalize(path).map_err(|err| {
                let msg = format!("Invalid table location: {uri} Error: {err:?}");
                KernelError::InvalidTableLocation(msg)
            })?;
            Url::from_directory_path(path.clone()).map_err(|_| {
                let msg = format!(
                    "Could not construct a URL from canonicalized path: {path:?}.\n\
                     Something must be very wrong with the table path."
                );
                KernelError::InvalidTableLocation(msg)
            })?
        }
        UriType::Url(url) => url,
    };
    Ok(url)
}

/// Returns whether `uri` resolves, as in [`try_parse_uri`], to a local path that does not exist.
///
/// Returns `false` for non-local URLs and for paths whose existence cannot be determined, for
/// example because of a permission error: such a failure does not prove that the path is absent.
pub(crate) fn is_absent_local_path(uri: &str) -> bool {
    matches!(
        resolve_uri_type(uri),
        Ok(UriType::LocalPath(path)) if matches!(path.try_exists(), Ok(false))
    )
}

#[allow(unused)]
#[derive(Debug)]
enum UriType {
    LocalPath(PathBuf),
    Url(Url),
}

/// Utility function to figure out whether string representation of the path is either local path or
/// some kind or URL.
///
/// Will return an error if the path is not valid.
#[allow(unused)]
fn resolve_uri_type(table_uri: impl AsRef<str>) -> KernelResult<UriType> {
    let table_uri = table_uri.as_ref();
    let table_uri = if table_uri.ends_with('/') {
        Cow::Borrowed(table_uri)
    } else {
        Cow::Owned(format!("{table_uri}/"))
    };
    if let Ok(url) = Url::parse(&table_uri) {
        let scheme = url.scheme().to_string();
        if url.scheme() == "file" {
            Ok(UriType::LocalPath(url.to_file_path().map_err(|_| {
                KernelError::invalid_table_location(table_uri)
            })?))
        } else if scheme.len() == 1 {
            // NOTE this check is required to support absolute windows paths which may properly
            // parse as url we assume here that a single character scheme is a windows drive letter
            Ok(UriType::LocalPath(PathBuf::from(table_uri.as_ref())))
        } else {
            Ok(UriType::Url(url))
        }
    } else {
        Ok(UriType::LocalPath(table_uri.deref().into()))
    }
}

/// Returns the current time as a Duration since Unix epoch.
pub(crate) fn current_time_duration() -> KernelResult<Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| KernelError::generic(format!("System time before Unix epoch: {e}")))
}

/// Returns the current time in milliseconds since Unix epoch.
pub(crate) fn current_time_ms() -> KernelResult<i64> {
    let duration = current_time_duration()?;
    i64::try_from(duration.as_millis())
        .map_err(|_| KernelError::generic("Current timestamp exceeds i64 millisecond range"))
}

/// Convert an `i64` byte count into a [`FileSize`], erroring with `context` (a short description
/// of the source, e.g. `"sidecar"`) and the offending value when it is negative.
pub(crate) fn to_file_size(bytes: i64, context: impl Display) -> KernelResult<FileSize> {
    bytes.try_into().map_err(|_| {
        KernelError::generic(format!(
            "Failed to convert {context} size {bytes} to FileSize"
        ))
    })
}

/// Extension trait for folding zero or one value from an [`Option`] into a base value.
#[internal_api]
pub(crate) trait FoldWithOption: Sized {
    /// Applies an optional fold operation `f` to `self` if `opt` is [`Some`]; otherwise returns
    /// `self` unchanged.
    ///
    /// Similar to `opt.iter().fold(self, |acc, value| f(acc, value))`, but accepting `FnOnce`
    /// instead of requiring `FnMut`, and with the base value as receiver instead of the option.
    fn fold_with<U>(self, opt: Option<U>, f: impl FnOnce(Self, U) -> Self) -> Self {
        match opt {
            Some(value) => f(self, value),
            None => self,
        }
    }

    /// Fallible [`fold_with`](Self::fold_with): applies `Result`-returning `f` to `self` if `opt`
    /// is [`Some`], otherwise returns `self` unchanged (wrapped in `Ok`).
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    fn try_fold_with<U, E>(
        self,
        opt: Option<U>,
        f: impl FnOnce(Self, U) -> KernelResult<Self, E>,
    ) -> KernelResult<Self, E> {
        match opt {
            Some(value) => f(self, value),
            None => Ok(self),
        }
    }
}

// Blanket impl -- every type can fold_with an Option.
impl<T: Sized> FoldWithOption for T {}

/// Extension trait for adding completion callbacks to iterators.
pub(crate) trait IteratorExt: Iterator + Sized {
    /// Wraps this iterator to call a closure when fully exhausted.
    ///
    /// The closure is called only when `next()` returns `None`. If the iterator
    /// is dropped before exhaustion, a warning is logged but the closure is not called.
    fn on_complete<F: FnOnce()>(self, f: F) -> OnComplete<Self, F> {
        OnComplete {
            inner: self,
            on_complete: Some(f),
        }
    }
}

impl<I: Iterator> IteratorExt for I {}

/// Iterator adaptor that executes a closure when fully exhausted.
pub(crate) struct OnComplete<I, F: FnOnce()> {
    inner: I,
    on_complete: Option<F>,
}

impl<I, F: FnOnce()> Drop for OnComplete<I, F> {
    fn drop(&mut self) {
        if self.on_complete.is_some() {
            tracing::debug!(
                "OnComplete iterator dropped before exhaustion; completion callback not called"
            );
        }
    }
}

impl<I, F> Iterator for OnComplete<I, F>
where
    I: Iterator,
    F: FnOnce(),
{
    type Item = I::Item;

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }

    fn next(&mut self) -> Option<Self::Item> {
        match self.inner.next() {
            Some(item) => Some(item),
            None => {
                if let Some(f) = self.on_complete.take() {
                    f();
                }
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Mutex};

    use rstest::rstest;
    use test_utils::{LogWriter, ensure_metrics_compatible_global_subscriber};
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::filter::LevelFilter;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;

    fn invariant_log_subscriber(
        logs: &Arc<Mutex<Vec<u8>>>,
        logging: bool,
    ) -> impl tracing::Subscriber + Send + Sync {
        ensure_metrics_compatible_global_subscriber();
        tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_writer(Mutex::new(LogWriter(Arc::clone(logs))))
                .with_ansi(false)
                .with_file(true)
                .with_line_number(true)
                .with_filter(if logging {
                    LevelFilter::ERROR
                } else {
                    LevelFilter::OFF
                }),
        )
    }

    #[rstest]
    #[case::condition(|| invariant_assert!(false, "expected invariant failure"))]
    #[case::equal(|| invariant_assert_eq!(1, 2, "expected invariant failure"))]
    #[case::not_equal(|| invariant_assert_ne!(1, 1, "expected invariant failure"))]
    #[cfg_attr(
        debug_assertions,
        should_panic(expected = "expected invariant failure")
    )]
    fn invariant_assert_failure_panics_only_with_debug_assertions(#[case] check: fn()) {
        check();
    }

    #[rstest]
    #[case::condition(InvariantKind::Condition)]
    #[case::equal(InvariantKind::Equal)]
    #[case::not_equal(InvariantKind::NotEqual)]
    fn invariant_assert_evaluates_owned_inputs_once(
        #[case] kind: InvariantKind,
        #[values(true, false)] satisfied: bool,
    ) {
        // GIVEN: A consuming condition, an owned operand and a temporary comparison value.
        let condition_calls = Cell::new(0);
        let temporary_calls = Cell::new(0);
        let message_calls = Cell::new(0);
        let consumed = String::from("condition input");
        let condition = || {
            drop(consumed);
            condition_calls.set(condition_calls.get() + 1);
            satisfied
        };
        let value = String::from("value");
        let temporary = || {
            temporary_calls.set(temporary_calls.get() + 1);
            if satisfied == (kind != InvariantKind::NotEqual) {
                String::from("value")
            } else {
                String::from("other")
            }
        };
        let diagnostic = || {
            message_calls.set(message_calls.get() + 1);
            "owned input invariant"
        };

        // WHEN: The selected invariant succeeds or reports a failure with borrowed diagnostics.
        let result = catch_unwind(AssertUnwindSafe(|| match kind {
            InvariantKind::Condition => {
                invariant_assert!(condition(), "{}: {value}", diagnostic());
            }
            InvariantKind::Equal => {
                invariant_assert_eq!(value, temporary(), "{}: {value}", diagnostic());
            }
            InvariantKind::NotEqual => {
                invariant_assert_ne!(value, temporary(), "{}: {value}", diagnostic());
            }
        }));

        // THEN: Inputs run once, only failures format messages and the owned value remains usable.
        assert_eq!(
            condition_calls.get(),
            usize::from(kind == InvariantKind::Condition)
        );
        assert_eq!(
            temporary_calls.get(),
            usize::from(kind != InvariantKind::Condition)
        );
        assert_eq!(message_calls.get(), usize::from(!satisfied));
        assert_eq!(result.is_err(), !satisfied && cfg!(debug_assertions));
        assert_eq!(value, "value");
    }

    #[derive(Clone, Copy, PartialEq)]
    enum InvariantKind {
        Condition,
        Equal,
        NotEqual,
    }

    #[rstest]
    #[case::condition(InvariantKind::Condition)]
    #[case::equal(InvariantKind::Equal)]
    #[case::not_equal(InvariantKind::NotEqual)]
    fn invariant_assert_diagnostics_preserve_inputs_and_caller_location(
        #[case] kind: InvariantKind,
        #[values(true, false)] satisfied: bool,
        #[values(true, false)] logging: bool,
        #[values(true, false)] custom_message: bool,
    ) {
        // GIVEN: Independent thread-local captures; repeated set_default calls are allowed.
        let logs = Arc::new(Mutex::new(Vec::new()));
        let _guard = tracing::subscriber::set_default(invariant_log_subscriber(&logs, logging));
        let left = String::from("left");
        let right = if satisfied == (kind != InvariantKind::NotEqual) {
            "left"
        } else {
            "right"
        }
        .to_owned();
        let left_calls = Cell::new(0);
        let right_calls = Cell::new(0);
        let message_calls = Cell::new(0);
        let left_operand = || {
            left_calls.set(left_calls.get() + 1);
            &left
        };
        let right_operand = || {
            right_calls.set(right_calls.get() + 1);
            &right
        };
        let diagnostic = || {
            message_calls.set(message_calls.get() + 1);
            "comparison failed"
        };
        let assertion_line = Cell::new(0);

        // WHEN: The invariant runs with failures caught so diagnostics survive a debug panic.
        let result = catch_unwind(AssertUnwindSafe(|| match (kind, custom_message) {
            (InvariantKind::Condition, true) => {
                assertion_line.set(line!() + 1);
                invariant_assert!(
                    left_operand() == right_operand(),
                    "{}: {left:?}",
                    diagnostic()
                );
            }
            (InvariantKind::Condition, false) => {
                assertion_line.set(line!() + 1);
                invariant_assert!(left_operand() == right_operand(),);
            }
            (InvariantKind::Equal, true) => {
                assertion_line.set(line!() + 1);
                invariant_assert_eq!(
                    left_operand(),
                    right_operand(),
                    "{}: {left:?}",
                    diagnostic()
                );
            }
            (InvariantKind::Equal, false) => {
                assertion_line.set(line!() + 1);
                invariant_assert_eq!(left_operand(), right_operand(),);
            }
            (InvariantKind::NotEqual, true) => {
                assertion_line.set(line!() + 1);
                invariant_assert_ne!(
                    left_operand(),
                    right_operand(),
                    "{}: {left:?}",
                    diagnostic()
                );
            }
            (InvariantKind::NotEqual, false) => {
                assertion_line.set(line!() + 1);
                invariant_assert_ne!(left_operand(), right_operand(),);
            }
        }));

        // THEN: Diagnostics preserve the original expression, values and assertion call site.
        assert_eq!(left_calls.get(), 1);
        assert_eq!(right_calls.get(), 1);
        assert_eq!(
            message_calls.get(),
            usize::from(!satisfied && custom_message)
        );
        assert_eq!(result.is_err(), !satisfied && cfg!(debug_assertions));
        let invariant = if kind == InvariantKind::NotEqual {
            "left_operand() != right_operand()"
        } else {
            "left_operand() == right_operand()"
        };
        let output = String::from_utf8(logs.lock().unwrap().clone()).unwrap();
        if let Err(panic) = result {
            let message = panic.downcast_ref::<String>().unwrap();
            assert!(message.starts_with(&format!("Invariant violated: {invariant}")));
            assert!(!message.contains("assertion failed: false"), "{message}");
            if logging {
                assert!(output.contains(message), "{output}");
            }
        }
        if satisfied || !logging {
            assert!(output.is_empty());
            return;
        }
        assert_eq!(output.matches("ERROR").count(), 1, "{output}");
        assert!(
            output.contains(&format!("invariant=\"{invariant}\"")),
            "{output}"
        );
        assert_eq!(
            output.contains("comparison failed"),
            custom_message,
            "{output}"
        );
        if custom_message {
            assert!(
                output.contains(&format!("comparison failed: {left:?}")),
                "{output}"
            );
        }
        if kind != InvariantKind::Condition {
            assert!(output.contains(&format!("left: {left:?}")), "{output}");
            assert!(output.contains(&format!("right: {right:?}")), "{output}");
        }
        assert!(
            output.contains(&format!("{}:{}", file!(), assertion_line.get())),
            "{output}"
        );
    }

    #[rstest]
    fn invariant_assert_comparisons_run_partial_eq_once(
        #[values(true, false)] equality: bool,
        #[values(true, false)] satisfied: bool,
    ) {
        // GIVEN: Equality itself has a side effect, independently of evaluating the operands.
        #[derive(Debug)]
        struct Counted<'a>(&'a Cell<usize>, bool);
        impl PartialEq for Counted<'_> {
            fn eq(&self, other: &Self) -> bool {
                self.0.set(self.0.get() + 1);
                self.1 == other.1
            }
        }
        let comparisons = Cell::new(0);
        let left = Counted(&comparisons, true);
        let right = Counted(&comparisons, equality == satisfied);

        // WHEN: A comparison invariant succeeds or fails, possibly panicking after logging.
        let result = catch_unwind(AssertUnwindSafe(|| {
            if equality {
                invariant_assert_eq!(left, right);
            } else {
                invariant_assert_ne!(left, right);
            }
        }));

        // THEN: Debug failure reporting never repeats even the comparison operation.
        assert_eq!(comparisons.get(), 1);
        assert_eq!(result.is_err(), !satisfied && cfg!(debug_assertions));
    }

    #[test]
    fn test_path_parsing() {
        for x in [
            // windows parsing of file:/// is... odd
            #[cfg(not(windows))]
            "file:///foo/bar",
            #[cfg(not(windows))]
            "file:///foo/bar/",
            "/foo/bar",
            "/foo/bar/",
            "../foo/bar",
            "../foo/bar/",
            "c:/foo/bar",
            "c:/",
            "file:///C:/",
        ] {
            match resolve_uri_type(x) {
                Ok(UriType::LocalPath(_)) => {}
                x => panic!("Should have parsed as a local path {x:?}"),
            }
        }

        for x in [
            "s3://foo/bar",
            "s3a://foo/bar",
            "memory://foo/bar",
            "gs://foo/bar",
            "https://foo/bar/",
            "unknown://foo/bar",
            "s2://foo/bar",
        ] {
            match resolve_uri_type(x) {
                Ok(UriType::Url(_)) => {}
                x => panic!("Should have parsed as a url {x:?}"),
            }
        }

        #[cfg(not(windows))]
        resolve_uri_type("file://foo/bar").expect_err("file://foo/bar should not have parsed");
    }

    #[test]
    fn try_from_uri_without_trailing_slash() {
        let location = "s3://foo/__unitystorage/catalogs/cid/tables/tid";
        let url = try_parse_uri(location).unwrap();

        assert_eq!(
            url.to_string(),
            "s3://foo/__unitystorage/catalogs/cid/tables/tid/"
        );
    }

    mod on_complete_tests {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

        use super::*;

        #[test]
        fn test_calls_on_exhaustion() {
            let called = Arc::new(AtomicBool::new(false));
            let called_clone = called.clone();
            let mut iter = vec![1, 2].into_iter().on_complete(move || {
                called_clone.store(true, Ordering::SeqCst);
            });
            assert_eq!(iter.next(), Some(1));
            assert!(!called.load(Ordering::SeqCst));
            assert_eq!(iter.next(), Some(2));
            assert_eq!(iter.next(), None);
            assert!(called.load(Ordering::SeqCst));
        }

        #[test]
        fn test_does_not_call_on_early_drop() {
            let called = Arc::new(AtomicBool::new(false));
            let called_clone = called.clone();
            {
                let mut iter = vec![1, 2].into_iter().on_complete(move || {
                    called_clone.store(true, Ordering::SeqCst);
                });
                assert_eq!(iter.next(), Some(1));
                // Drop without exhausting - callback should NOT be called
            }
            assert!(!called.load(Ordering::SeqCst));
        }

        #[test]
        fn test_calls_only_once() {
            let count = Arc::new(AtomicU32::new(0));
            let count_clone = count.clone();
            {
                let mut iter = vec![1].into_iter().on_complete(move || {
                    count_clone.fetch_add(1, Ordering::SeqCst);
                });
                assert_eq!(iter.next(), Some(1));
                assert_eq!(iter.next(), None); // triggers callback
                assert_eq!(iter.next(), None); // should not trigger again
            } // drop should not trigger again
            assert_eq!(count.load(Ordering::SeqCst), 1);
        }
    }
}

//! Various utility functions/macros used throughout the kernel
use std::borrow::Cow;
use std::fmt::Display;
use std::marker::PhantomData;
use std::ops::Deref;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use delta_kernel_derive::internal_api;
use serde::de::DeserializeOwned;
use url::Url;

use crate::{FileSize, KernelError, KernelResult};

// Match serde_json's default recursion cap; simd-json defaults to a deeper nesting limit.
const SERDE_JSON_MAX_DEPTH: usize = 127;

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

/// Deserializes owned JSON values with simd-json, falling back to serde_json's errors when needed.
pub(crate) fn simd_json_from_slice<T>(bytes: &[u8]) -> serde_json::Result<T>
where
    T: DeserializeOwned,
{
    let mut buffers = simd_json::Buffers::with_max_depth(bytes.len(), SERDE_JSON_MAX_DEPTH);
    simd_json_from_slice_with_buffers(bytes, &mut buffers)
}

/// Deserializes an owned value using reusable SIMD buffers and serde_json-compatible fallbacks.
pub(crate) fn simd_json_from_slice_with_buffers<T>(
    bytes: &[u8],
    buffers: &mut simd_json::Buffers,
) -> serde_json::Result<T>
where
    T: DeserializeOwned,
{
    let mut input = bytes.to_vec();
    let Ok(tape) = simd_json::to_tape_with_buffers(&mut input, buffers) else {
        return serde_json::from_slice(bytes);
    };

    if !simd_json_tape_has_single_root(&tape)
        || simd_json_contains_negative_zero_integer(bytes, buffers.structural_indexes())
    {
        return serde_json::from_slice(bytes);
    }

    tape.deserialize()
        .or_else(|_| serde_json::from_slice(bytes))
}

/// Returns whether a tape contains exactly one complete JSON root.
pub(crate) fn simd_json_tape_has_single_root(tape: &simd_json::Tape<'_>) -> bool {
    let Some(root) = tape.0.first() else {
        return false;
    };
    let root_node_count = match root {
        simd_json::Node::Object { count, .. } | simd_json::Node::Array { count, .. } => {
            count.saturating_add(1)
        }
        _ => 1,
    };
    tape.0.len() == root_node_count
}

/// Checks number starts from stage-1 indexes, which exclude string interiors.
///
/// The bytes must be the original input corresponding to the supplied parser indexes.
pub(crate) fn simd_json_contains_negative_zero_integer(
    bytes: &[u8],
    structural_indexes: &[u32],
) -> bool {
    if !bytes.contains(&b'-') {
        return false;
    }

    structural_indexes.iter().any(|&index| {
        let Ok(start) = usize::try_from(index) else {
            return false;
        };
        if bytes.get(start) != Some(&b'-') {
            return false;
        }
        let Some(end) = start.checked_add(2) else {
            return false;
        };
        bytes.get(start..end) == Some(&b"-0"[..])
            && bytes.get(end).is_none_or(|next| {
                matches!(next, b',' | b']' | b'}' | b' ' | b'\t' | b'\n' | b'\r')
            })
    })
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
    use std::fmt::Debug;

    use serde::Deserialize;
    use serde::de::DeserializeOwned;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(deny_unknown_fields)]
    struct TestJson {
        id: i64,
        values: Vec<i64>,
    }

    fn assert_matches_serde_json<T>(bytes: &[u8])
    where
        T: Debug + DeserializeOwned + PartialEq,
    {
        let mut buffers = simd_json::Buffers::with_max_depth(bytes.len(), SERDE_JSON_MAX_DEPTH);
        match (
            serde_json::from_slice::<T>(bytes),
            simd_json_from_slice_with_buffers::<T>(bytes, &mut buffers),
        ) {
            (Ok(expected), Ok(actual)) => assert_eq!(actual, expected),
            (Err(expected), Err(actual)) => {
                assert_eq!(actual.classify(), expected.classify());
                assert_eq!(actual.to_string(), expected.to_string());
            }
            (expected, actual) => panic!("parsers disagree: {expected:?} vs {actual:?}"),
        }
    }

    #[test]
    fn simd_json_from_slice_matches_serde_json_values_and_errors() {
        // GIVEN: typed values with duplicate fields, bad numbers, or trailing JSON.
        // WHEN: each parser decodes the value.
        // THEN: successful values and error class/message match.
        for input in [
            &br#"{"id":9223372036854775807,"values":[-9223372036854775808,0,1]}"#[..],
            &b" { \"id\" : 1 , \"values\" : [2, 3] }  \n\t"[..],
            &br#"{"id":1,"id":2,"values":[]}"#[..],
            &br#"{"id":1,"values":[],"extra":true}"#[..],
            &br#"{"id":9223372036854775808,"values":[]}"#[..],
            &br#"{"id":1.5,"values":[]}"#[..],
            &br#"{"id":1,"values":[]} {}"#[..],
            &br#"{"id":1,"values":[]"#[..],
            &b"{\xff}"[..],
        ] {
            assert_matches_serde_json::<TestJson>(input);
        }
        // GIVEN: untyped numbers and duplicate object keys.
        // WHEN: each parser decodes serde_json::Value.
        // THEN: numeric and duplicate-key behavior matches serde_json.
        for input in [
            &b"9007199254740993"[..],
            &b"-9223372036854775809"[..],
            &b"18446744073709551616"[..],
            &b"-0"[..],
            &br#"{"negative_zero":-0}"#[..],
            &br#"{"text":"-0 and \"quoted\" text"}"#[..],
            &b"-0.0"[..],
            &b"-0e0"[..],
            &b"1e100"[..],
            &b"1e400"[..],
            &br#"{"key":1,"key":2}"#[..],
        ] {
            assert_matches_serde_json::<serde_json::Value>(input);
        }
    }

    #[test]
    fn simd_json_from_slice_matches_serde_json_depth_errors() {
        // GIVEN: arrays and objects around serde_json's default recursion limit.
        for depth in 126..=130 {
            let array = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
            let object = format!("{}0{}", "{{\"value\": ".repeat(depth), "}".repeat(depth));
            // WHEN: both parsers deserialize each nested value.
            // THEN: accepted values and recursion errors match serde_json.
            assert_matches_serde_json::<serde_json::Value>(array.as_bytes());
            assert_matches_serde_json::<serde_json::Value>(object.as_bytes());
        }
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

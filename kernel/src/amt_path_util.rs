//! Resolution of AMT paths (relative vs absolute) against a table root, per the Iceberg V4
//! [relative paths specification].
//!
//! [relative paths specification]: https://iceberg.apache.org/spec/#paths-in-metadata

use std::sync::{Arc, LazyLock};

use url::Url;

use crate::content_tree::LOCATION;
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::{ColumnName, Expression, Predicate, UnaryExpressionOp, null_lit};
use crate::path_encoding::{uri_encode_path, with_trailing_slash};
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, StructField, StructType};
use crate::uri_reference::{
    has_uri_safe_prefix, scheme_len, uri_decode_location, uri_encode_location,
};
use crate::utils::{require, to_file_size};
use crate::{
    EngineData, EvaluationHandler, ExpressionEvaluator, FileMeta, KernelError, KernelResult,
};

/// Resolve an AMT `path` (as stored in the log or a manifest) into an absolute [`Url`].
///
/// If `path` has a URI scheme it is absolute; otherwise it is relative and joined onto
/// `table_root` with a single `/` separator, matching Iceberg V4's [relative paths specification].
/// In both cases `path` is a raw (unencoded) string, so its path component is percent-encoded
/// (preserving `/` separators) before parsing.
///
/// # Errors
///
/// Returns an error if `path` contains a `.` or `..` segment, if a relative `path` is empty or
/// begins with `/`, or if the resolved location fails to parse as a [`Url`].
///
/// [relative paths specification]: https://iceberg.apache.org/spec/#paths-in-metadata
pub(crate) fn resolve_amt_location(path: &str, table_root: &Url) -> KernelResult<Url> {
    match parse_absolute_amt_location(path)? {
        Some(url) => Ok(url),
        None => resolve_table_relative(path, table_root),
    }
}

/// Evaluates a STRING AMT `location` to its URI-reference form, as `Add.path` and a `'p'`
/// deletion vector path carry it: the path component is percent-encoded and a relative location
/// stays relative. For a location [`resolve_amt_location`] accepts, joining the result onto the
/// table root gives the same [`Url`], except for a `file:` or `http(s):` location without `//`,
/// which `Url::join` resolves against the root.
// TODO: settle with the Iceberg V4 RFC how a tree location is spelled as an `add.path`. Log replay
// matches add and remove paths as raw strings, and other writers may spell the same file
// differently: non-ASCII left raw (TODO(#2423)), or `//` collapsed. The engine computes this value,
// so its output must match kernel's byte for byte. A `file:`/`http(s):` location without `//`, or a
// relative one with `:` in its first segment, has no portable `add.path` form.
pub(crate) fn encode_amt_location_expression(location: Expression) -> Expression {
    Expression::unary(UnaryExpressionOp::UriEncodeFileLocation, location)
}

/// Parses an absolute AMT `path` into a [`Url`] with its path component percent-encoded, as
/// [`resolve_amt_location`] does, or returns `None` if `path` is relative (has no URI scheme).
pub(crate) fn parse_absolute_amt_location(path: &str) -> KernelResult<Option<Url>> {
    if scheme_len(path).is_none() {
        return Ok(None);
    }
    reject_dot_segments(path)?;
    // TODO: require `has_uri_safe_prefix` here too, so leaf manifest and checkpoint content-root
    // locations reject a prefix `Url` would misread, as data file and deletion vector locations do.
    let url = Url::parse(&uri_encode_location(path)).map_err(|e| {
        KernelError::generic(format!(
            "Failed to parse absolute AMT location {path:?}: {e}"
        ))
    })?;
    Ok(Some(url))
}

/// Converts an absolute, percent-encoded `uri` (such as a Delta `p` deletion vector path) into the
/// raw form AMT locations are stored in: the inverse of [`resolve_amt_location`] for an absolute
/// path. The `scheme:[//authority]` prefix is kept verbatim and the path component is
/// percent-decoded.
pub(crate) fn raw_amt_location_from_uri(uri: &str) -> KernelResult<String> {
    let invalid =
        |reason: &str| KernelError::generic(format!("Invalid absolute URI {uri:?}: {reason}"));
    require!(scheme_len(uri).is_some(), invalid("no URI scheme"));
    // The prefix is stored as written, so reject one the read path would not accept back.
    require!(
        has_uri_safe_prefix(uri),
        invalid("its scheme or authority has characters a URI does not allow there")
    );
    let url = Url::parse(uri).map_err(|e| invalid(&e.to_string()))?;
    require!(
        url.query().is_none() && url.fragment().is_none(),
        invalid("a query or fragment cannot be stored as an AMT location")
    );
    let raw = uri_decode_location(uri).ok_or_else(|| invalid("path is not valid UTF-8"))?;
    Ok(raw.into_owned())
}

/// Builds the [`FileMeta`] of an AMT manifest file referenced by `path` (absolute, or relative to
/// `table_root`) with `size_in_bytes`. AMT references carry no modification time, so
/// `last_modified` is `i64::MAX`.
///
/// # Errors
/// Returns an error if `path` cannot be resolved (see [`resolve_amt_location`]), or if
/// `size_in_bytes` is negative (the error names `context` and `path`).
pub(crate) fn amt_manifest_filemeta(
    path: &str,
    size_in_bytes: i64,
    table_root: &Url,
    context: &str,
) -> KernelResult<FileMeta> {
    Ok(FileMeta {
        location: resolve_amt_location(path, table_root)?,
        last_modified: i64::MAX,
        size: to_file_size(size_in_bytes, format_args!("{context} '{path}'"))?,
    })
}

/// Resolve a strictly table-relative `path` into an absolute [`Url`] under `table_root`.
///
/// Unlike [`resolve_amt_location`], an absolute `path` is rejected rather than used as-is: the
/// `path` must be non-empty, must not begin with `/`, and must not carry a URI scheme. This
/// enforces the invariant for callers (such as unencoded-relative deletion vectors) whose paths
/// are required to be table-relative, including those built without going through a validating
/// constructor.
///
/// # Errors
///
/// Returns an error if `path` is empty, begins with `/`, carries a URI scheme, or if the resolved
/// location fails to parse as a [`Url`].
pub(crate) fn resolve_table_relative(path: &str, table_root: &Url) -> KernelResult<Url> {
    validate_table_relative(path)?;
    encode_and_join(path, table_root)
}

/// Validates that `path` is strictly table-relative: non-empty, no leading `/`, and no URI scheme.
///
/// Shared by [`resolve_table_relative`] and by callers that validate a path at construction time,
/// before a table root is available to resolve against.
///
/// # Errors
///
/// Returns an error if `path` is empty, begins with `/`, or carries a URI scheme.
pub(crate) fn validate_table_relative(path: &str) -> KernelResult<()> {
    require!(
        !path.is_empty(),
        KernelError::generic("table-relative path must not be empty")
    );
    require!(
        !path.starts_with('/'),
        KernelError::generic(format!(
            "table-relative path must not begin with a leading '/': {path}"
        ))
    );
    require!(
        scheme_len(path).is_none(),
        KernelError::generic(format!(
            "table-relative path must not be an absolute URL: {path}"
        ))
    );
    Ok(())
}

/// Resolves a relative `path` against `table_root`: percent-encodes `path` so reserved URI
/// characters survive a round trip through the object store, then concatenates it onto
/// `table_root` with a single `/` separator and parses the result.
///
/// # Errors
///
/// Returns an error if the resolved location fails to parse as a [`Url`].
fn encode_and_join(path: &str, table_root: &Url) -> KernelResult<Url> {
    reject_dot_segments(path)?;
    let base = with_trailing_slash(table_root);
    Url::parse(&format!("{base}{}", uri_encode_path(path))).map_err(|e| {
        KernelError::generic(format!(
            "Failed to resolve relative AMT location {path:?} against table root {base}: {e}"
        ))
    })
}

/// Which location a [`LocationCheck`] checks, naming it in errors and fixing the order its rules
/// are checked in.
#[derive(Clone, Copy)]
pub(crate) enum LocationKind {
    /// An entry's data file location, checked for dot segments first.
    DataFile,
    /// A deletion vector location, checked as table-relative first.
    DeletionVector,
}

impl LocationKind {
    /// Rejects `location` unless it is absolute or table-relative (see
    /// [`validate_table_relative`]) and has no `.` or `..` segment (see [`reject_dot_segments`]),
    /// naming this kind of location in the error.
    pub(crate) fn validate(self, location: &str) -> KernelResult<()> {
        let table_relative = || match scheme_len(location) {
            Some(_) => Ok(()),
            None => validate_table_relative(location),
        };
        let (what, result) = match self {
            Self::DataFile => (
                "data file location",
                reject_dot_segments(location).and_then(|()| table_relative()),
            ),
            Self::DeletionVector => (
                "deletion vector location",
                table_relative().and_then(|()| reject_dot_segments(location)),
            ),
        };
        result.map_err(|e| match e {
            KernelError::Generic(message) => {
                KernelError::generic(format!("Invalid AMT {what}: {message}"))
            }
            e => e,
        })
    }
}

/// Builds the error for an absolute location whose `scheme:[//authority]` prefix is not valid URI
/// syntax.
type UnsafePrefixError = fn(&str) -> KernelError;

/// A location column a [`LocationCheck`] checks.
pub(crate) struct CheckedLocation {
    pub(crate) column: ColumnName,
    /// The rows where the column holds a location.
    pub(crate) present: Predicate,
    pub(crate) kind: LocationKind,
    /// The error for an absolute location whose `scheme:[//authority]` prefix is not valid URI
    /// syntax.
    pub(crate) unsafe_prefix_error: UnsafePrefixError,
}

/// The most location columns one [`LocationCheck`] checks.
const MAX_CHECKED_LOCATIONS: usize = 2;

/// Checks the locations in some columns of entry batches: each must pass its
/// [`LocationKind::validate`], and an absolute one must parse and have a `scheme:[//authority]`
/// prefix, which [`encode_amt_location_expression`] keeps as written, that uses only characters a
/// URI allows there (see [`has_uri_safe_prefix`]): a `?` or `#` would end the authority early, and
/// `Url` would re-encode or strip the others. An expression selects the present locations and Rust
/// checks them.
pub(crate) struct LocationCheck {
    /// Yields, per checked column, whether each row holds a location and, if so, the location.
    locations: Arc<dyn ExpressionEvaluator>,
    /// Per checked column, its kind and [`CheckedLocation::unsafe_prefix_error`].
    kinds: Vec<(LocationKind, UnsafePrefixError)>,
}

impl LocationCheck {
    /// Builds the check of `locations` for entry batches with `input_schema`. Within a row, the
    /// locations are checked in the given order.
    pub(crate) fn try_new(
        handler: &dyn EvaluationHandler,
        input_schema: SchemaRef,
        locations: Vec<CheckedLocation>,
    ) -> KernelResult<Self> {
        require!(
            locations.len() <= MAX_CHECKED_LOCATIONS,
            KernelError::internal_error(format!(
                "Cannot check {} locations, more than the {MAX_CHECKED_LOCATIONS} supported",
                locations.len()
            ))
        );
        let checked = locations.iter().flat_map(|checked| {
            let location = Expression::case_when(
                [(
                    checked.present.clone(),
                    Expression::column(checked.column.clone()),
                )],
                null_lit(DataType::STRING),
            );
            [Expression::from(checked.present.clone()), location]
        });
        let padding = (locations.len()..MAX_CHECKED_LOCATIONS).flat_map(|_| {
            [
                Expression::from(Predicate::FALSE),
                null_lit(DataType::STRING),
            ]
        });
        let projection = handler.new_expression_evaluator(
            input_schema,
            Arc::new(Expression::struct_from(checked.chain(padding))),
            CHECKED_LOCATIONS_SCHEMA.clone().into(),
        )?;
        let kinds = locations
            .iter()
            .map(|checked| (checked.kind, checked.unsafe_prefix_error))
            .collect();
        Ok(Self {
            locations: projection,
            kinds,
        })
    }

    /// Errors for the first row of `entries` with a checked location that fails.
    pub(crate) fn check(&self, entries: &dyn EngineData) -> KernelResult<()> {
        let locations = self.locations.evaluate(entries)?;
        LocationVisitor { kinds: &self.kinds }.visit_rows_of(locations.as_ref())
    }
}

/// Schema of the [`LocationCheck`] projection: per checked column, whether the row holds a
/// location, then the location.
static CHECKED_LOCATIONS_SCHEMA: LazyLock<StructType> = LazyLock::new(|| {
    StructType::new_unchecked((0..MAX_CHECKED_LOCATIONS).flat_map(|i| {
        [
            StructField::not_null(format!("p{i}"), DataType::BOOLEAN),
            StructField::nullable(format!("l{i}"), DataType::STRING),
        ]
    }))
});

/// Visitor behind [`LocationCheck::check`].
struct LocationVisitor<'k> {
    kinds: &'k [(LocationKind, UnsafePrefixError)],
}

impl RowVisitor for LocationVisitor<'_> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES_AND_TYPES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            CHECKED_LOCATIONS_SCHEMA
                .fields()
                .map(|field| (ColumnName::new([field.name()]), field.data_type().clone()))
                .unzip::<_, _, Vec<_>, Vec<_>>()
                .into()
        });
        NAMES_AND_TYPES.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        for row in 0..row_count {
            for (pair, (kind, unsafe_prefix_error)) in getters.chunks(2).zip(self.kinds) {
                if !pair[0].get(row, "present")? {
                    continue;
                }
                let location: &str = pair[1].get(row, LOCATION)?;
                kind.validate(location)?;
                if parse_absolute_amt_location(location)?.is_some() {
                    require!(has_uri_safe_prefix(location), unsafe_prefix_error(location));
                }
            }
        }
        Ok(())
    }
}

/// Rejects a `path` containing a `.` or `..` segment: the Iceberg V4 path spec does not support
/// relative navigation, and URL parsing would otherwise silently collapse such segments.
///
/// An AMT path is raw: kernel percent-encodes it before parsing, so `%` and `\` are data and only
/// a literal `.` or `..` segment navigates. A `file` value's `uri` is already percent-encoded, so
/// `file_uri::check_uri` also rejects `%2e` forms, `\`, and encoded separators.
pub(crate) fn reject_dot_segments(path: &str) -> KernelResult<()> {
    require!(
        !path
            .split('/')
            .any(|segment| segment == "." || segment == ".."),
        KernelError::generic(format!(
            "AMT path {path:?} contains a '.' or '..' segment, which is not supported"
        ))
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use test_utils::assert_result_error_with_message;

    use super::*;
    use crate::Engine as _;
    use crate::arrow::array::AsArray as _;
    use crate::engine::arrow_data::EngineDataArrowExt as _;
    use crate::engine::sync::SyncEngine;
    use crate::expressions::{Scalar, col};
    use crate::schema::{DataType, schema_ref};

    type Resolver = fn(&str, &Url) -> KernelResult<Url>;

    /// Evaluates `expression` over a one-row batch whose `location` column holds `location`.
    fn evaluate_on_location(location: &str, expression: Expression) -> KernelResult<String> {
        let handler = SyncEngine::new().evaluation_handler();
        let schema = schema_ref! { not_null "location": STRING };
        let batch = handler.create_many(schema.clone(), vec![vec![Scalar::from(location)]])?;
        let value = handler
            .new_expression_evaluator(schema, expression.into(), DataType::STRING)?
            .evaluate(batch.as_ref())?
            .try_into_record_batch()?;
        Ok(value.column(0).as_string::<i32>().value(0).to_string())
    }

    /// The encoded location joined onto the table root, as a scan reads `Add.path`.
    fn resolve_with_encoded_location(path: &str, table_root: &Url) -> KernelResult<Url> {
        let encoded = evaluate_on_location(path, encode_amt_location_expression(col!("location")))?;
        let base = format!("{}/", table_root.as_str().trim_end_matches('/'));
        let base = Url::parse(&base).map_err(KernelError::from)?;
        base.join(&encoded).map_err(KernelError::from)
    }

    #[rstest]
    #[case::relative_path(
        "memory:///table/",
        "metadata/root.parquet",
        "memory:///table/metadata/root.parquet"
    )]
    #[case::absolute_path(
        "memory:///table/",
        "s3://bucket/table/metadata/root.parquet",
        "s3://bucket/table/metadata/root.parquet"
    )]
    #[case::table_root_without_trailing_slash_gets_one(
        "memory:///table",
        "metadata/root.parquet",
        "memory:///table/metadata/root.parquet"
    )]
    #[case::absolute_without_authority(
        "memory:///table/",
        "file:/tmp/a b.parquet",
        "file:///tmp/a%20b.parquet"
    )]
    // Scheme edge cases: the encoded-location resolver relies on `Url::join` deciding absolute vs
    // relative the same way `scheme_len` does.
    #[case::single_char_scheme_treated_as_absolute(
        "memory:///table/",
        "c:/foo/root.parquet",
        "c:/foo/root.parquet"
    )]
    #[case::colon_in_relative_segment_stays_relative(
        "memory:///table/",
        "metadata/snap-123:456.parquet",
        "memory:///table/metadata/snap-123:456.parquet"
    )]
    #[case::leading_digit_scheme_treated_as_relative(
        "memory:///table/",
        "3com/root.parquet",
        "memory:///table/3com/root.parquet"
    )]
    #[case::non_ascii_scheme_treated_as_relative(
        "memory:///table/",
        "\u{03b1}scheme/root.parquet",
        "memory:///table/%CE%B1scheme/root.parquet"
    )]
    #[case::compound_scheme_treated_as_absolute(
        "memory:///table/",
        "git+ssh://host/repo/root.parquet",
        "git+ssh://host/repo/root.parquet"
    )]
    // A raw space is percent-encoded, not left to break URL parsing.
    #[case::space_is_encoded(
        "memory:///table/",
        "metadata/leaf a.parquet",
        "memory:///table/metadata/leaf%20a.parquet"
    )]
    // A literal `%` is encoded to `%25` so it is not misread as a percent-escape.
    #[case::percent_is_encoded(
        "memory:///table/",
        "data/test%dv.bin",
        "memory:///table/data/test%25dv.bin"
    )]
    // A `#` is encoded, not interpreted as a URL fragment delimiter.
    #[case::hash_is_encoded("memory:///table/", "data/a#b.bin", "memory:///table/data/a%23b.bin")]
    // A `?` is encoded, not interpreted as a URL query delimiter.
    #[case::question_is_encoded(
        "memory:///table/",
        "data/a?b.bin",
        "memory:///table/data/a%3Fb.bin"
    )]
    // Non-ASCII bytes are percent-encoded per their UTF-8 encoding.
    #[case::non_ascii_is_encoded(
        "memory:///table/",
        "data/M\u{fc}nchen.bin",
        "memory:///table/data/M%C3%BCnchen.bin"
    )]
    // An already-encoded sequence is a literal `%` in a raw path, so it is encoded again.
    #[case::relative_percent_escape_is_literal(
        "memory:///table/",
        "data/a%20b.bin",
        "memory:///table/data/a%2520b.bin"
    )]
    // Dots inside a segment name are not relative navigation.
    #[case::dots_within_segment_name(
        "memory:///table/",
        "a/..b/.c.bin",
        "memory:///table/a/..b/.c.bin"
    )]
    // The path component of an absolute location is also raw and gets the same encoding.
    #[case::absolute_hash_is_encoded(
        "memory:///table/",
        "s3://bucket/data/a#b.parquet",
        "s3://bucket/data/a%23b.parquet"
    )]
    fn test_resolve_amt_location(
        #[case] table_root: &str,
        #[case] path: &str,
        #[case] expected_location: &str,
        #[values(resolve_amt_location, resolve_with_encoded_location)] resolve: Resolver,
    ) {
        let table_root = Url::parse(table_root).unwrap();
        let location = resolve(path, &table_root).unwrap();
        assert_eq!(location.as_str(), expected_location);
    }

    #[rstest]
    #[case::encoded_space("s3://bucket/data/dv%20file.bin", "s3://bucket/data/dv file.bin")]
    #[case::unencoded("s3://bucket/data/dv.bin", "s3://bucket/data/dv.bin")]
    fn test_raw_amt_location_from_uri_round_trips(#[case] uri: &str, #[case] expected_raw: &str) {
        let raw = raw_amt_location_from_uri(uri).unwrap();
        assert_eq!(raw, expected_raw);
        let table_root = Url::parse("memory:///table/").unwrap();
        assert_eq!(
            resolve_amt_location(&raw, &table_root).unwrap().as_str(),
            uri
        );
    }

    #[rstest]
    #[case::relative("data/dv.bin", "no URI scheme")]
    #[case::not_a_url("s3://bucket:port/dv.bin", "Invalid absolute URI")]
    #[case::query("s3://bucket/dv.bin?x=1", "query or fragment")]
    #[case::fragment("s3://bucket/dv.bin#x", "query or fragment")]
    #[case::invalid_utf8("s3://bucket/%FF.bin", "not valid UTF-8")]
    #[case::space_in_userinfo(
        "abfss://my container@acct.dfs.core.windows.net/dv.bin",
        "characters a URI does not allow"
    )]
    fn test_raw_amt_location_from_uri_errors(#[case] uri: &str, #[case] message: &str) {
        assert_result_error_with_message(raw_amt_location_from_uri(uri), message);
    }

    #[rstest]
    #[case::relative_dot_dot("a/../b.bin", "contains a '.' or '..' segment")]
    #[case::relative_leading_dot("./a.bin", "contains a '.' or '..' segment")]
    #[case::relative_trailing_dot("a/.", "contains a '.' or '..' segment")]
    #[case::bare_dot_dot("..", "contains a '.' or '..' segment")]
    #[case::absolute_dot_dot("s3://bucket/x/../y.parquet", "contains a '.' or '..' segment")]
    #[case::empty("", "must not be empty")]
    #[case::leading_slash("/a.parquet", "must not begin with a leading '/'")]
    #[case::network_path("//host/a.parquet", "must not begin with a leading '/'")]
    fn test_resolve_amt_location_rejects_invalid_paths(#[case] path: &str, #[case] message: &str) {
        let table_root = Url::parse("memory:///table/").unwrap();
        assert_result_error_with_message(resolve_amt_location(path, &table_root), message);
    }

    #[rstest]
    #[case::invalid_port("s3://bucket:port/a.parquet")]
    #[case::space_in_authority("s3://my bucket/a.parquet")]
    fn test_resolve_amt_location_rejects_unparseable_absolute(#[case] path: &str) {
        let table_root = Url::parse("memory:///table/").unwrap();
        assert_result_error_with_message(
            resolve_amt_location(path, &table_root),
            "Failed to parse absolute AMT location",
        );
    }
}

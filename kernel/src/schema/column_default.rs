//! A typed wrapper around Delta's `CURRENT_DEFAULT` column metadata.
//!
//! # Invariants
//!
//! The rules Kernel applies to column defaults, and where each comes from. This applies to
//! [`ColumnDefault::new`], [`validate_column_defaults_metadata`], and the IcebergCompatV3 warnings
//! in [`crate::table_features`]. Rules that follow the protocol are stated plainly; only kernel
//! divergences are called out as such.
//!
//! - `CURRENT_DEFAULT` metadata must be a string.
//! - A Variant column must default to NULL; a non-NULL variant default is rejected.
//! - A non-NULL default on an Array, Map, or Struct column is protocol-legal but kernel cannot
//!   materialize it, so it is tolerated and surfaced via raw SQL (`to_scalar` returns `None`).
//! - Defaults may appear on nested struct fields, not just top-level columns, so validation
//!   descends into nested fields. Kernel only *writes* top-level defaults (a kernel limitation),
//!   but *loads* a snapshot of a table authored elsewhere that carries nested defaults.
//! - Parsing is best-effort: unparseable SQL (e.g. `current_date()`) is not an error; the connector
//!   falls back to the raw SQL.
//! - `CURRENT_TIMESTAMP`, `CURRENT_TIMESTAMP()` and `NOW()` on a `TIMESTAMP` column are recognized
//!   but are not literals: `to_scalar` returns `None` for them, and `evaluate` gives them the time
//!   of a caller-supplied [`ColumnDefaultEvaluationContext`].
//! - On an IcebergCompatV3 table, kernel warns when its parser cannot verify that a default is a
//!   literal.

use crate::expressions::{Expression, Scalar, parse_sql};
use crate::schema::{DataType, StructField, StructType};
use crate::transforms::{SchemaTransform, transform_output_type};
use crate::utils::current_time_duration;
use crate::{KernelError, KernelResult, Result};

/// A column-level default parsed from the `CURRENT_DEFAULT` metadata key of a
/// [`StructField`](crate::schema::StructField).
///
/// Holds the raw SQL and the column's declared type. On construction the kernel parses the SQL
/// with its built-in parser and caches the result. [`to_scalar`](Self::to_scalar) returns the
/// parsed literal. [`evaluate`](Self::evaluate) also evaluates `CURRENT_TIMESTAMP`. When neither
/// applies (e.g. `current_date()`), a connector can evaluate [`raw_sql`](Self::raw_sql) itself.
///
/// The declared type is borrowed from the logical schema, which outlives the carrier.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnDefault<'a> {
    raw_sql: String,
    data_type: &'a DataType,
    /// The default in a form kernel can evaluate, or `None` if the kernel's built-in SQL parser
    /// could not parse it.
    parsed: Option<ParsedColumnDefault>,
}

impl<'a> ColumnDefault<'a> {
    /// Build a `ColumnDefault` from a raw SQL string and the column's declared type.
    ///
    /// Parses `raw_sql` with the built-in SQL parser, targeting `data_type`. A parse failure is
    /// not an error: the cached form is left empty and [`to_scalar`](Self::to_scalar) returns
    /// `None` so the connector can handle the raw SQL.
    ///
    /// # Errors
    ///
    /// Returns a [`KernelError::schema`] when `data_type` is a Variant or a File and `raw_sql` is
    /// not `NULL` (case-insensitive). A non-`NULL` default on an Array, Map, or Struct column is
    /// accepted; the kernel cannot parse it, so [`to_scalar`](Self::to_scalar) returns `None`.
    pub(crate) fn new(raw_sql: String, data_type: &'a DataType) -> KernelResult<Self> {
        let is_null = raw_sql.trim().eq_ignore_ascii_case("null");

        if matches!(data_type, DataType::Variant(_)) && !is_null {
            return Err(KernelError::schema(format!(
                "a Variant column's default must be NULL, got {raw_sql:?}"
            )));
        }
        if matches!(data_type, DataType::File(_)) && !is_null {
            return Err(KernelError::schema(format!(
                "a File column's default must be NULL, got {raw_sql:?}"
            )));
        }
        let value = match parse_sql(&raw_sql, data_type) {
            Ok(Expression::Literal(scalar)) => Some(ParsedDefaultValue::Literal(scalar)),
            _ if data_type == &DataType::TIMESTAMP && is_current_timestamp_sql(&raw_sql) => {
                Some(ParsedDefaultValue::CurrentTimestamp)
            }
            _ => None,
        };
        Ok(Self {
            raw_sql,
            data_type,
            parsed: value.map(|value| ParsedColumnDefault { value }),
        })
    }

    /// The raw SQL expression as stored in the column's metadata.
    pub fn raw_sql(&self) -> &str {
        &self.raw_sql
    }

    /// The declared type of the column whose default this is.
    pub fn data_type(&self) -> &DataType {
        self.data_type
    }

    /// The default as a [`Scalar`], or `None` when the default is not a literal.
    ///
    /// On `None` the connector can try [`evaluate`](Self::evaluate), or evaluate
    /// [`raw_sql`](Self::raw_sql) with its own SQL engine.
    pub fn to_scalar(&self) -> KernelResult<Option<Scalar>> {
        Ok(match &self.parsed {
            Some(ParsedColumnDefault {
                value: ParsedDefaultValue::Literal(scalar),
            }) => Some(scalar.clone()),
            _ => None,
        })
    }

    /// The value of the default in `context`, or `None` when kernel cannot evaluate it.
    ///
    /// Defaults evaluated with the same context share one `CURRENT_TIMESTAMP`.
    ///
    /// ```
    /// # use delta_kernel::expressions::Scalar;
    /// # use delta_kernel::schema::{
    /// #     ColumnDefaultEvaluationContext, ColumnMetadataKey, DataType, StructField,
    /// # };
    /// let field = StructField::nullable("created_at", DataType::TIMESTAMP)
    ///     .with_metadata([(ColumnMetadataKey::CurrentDefault.as_ref(), "current_timestamp()")]);
    /// let default = field.column_default()?.expect("the field has a default");
    /// assert_eq!(default.to_scalar()?, None);
    ///
    /// let context = ColumnDefaultEvaluationContext::at(1_700_000_000_000_000);
    /// assert_eq!(
    ///     default.evaluate(&context),
    ///     Some(Scalar::Timestamp(1_700_000_000_000_000))
    /// );
    /// # Ok::<(), delta_kernel::Error>(())
    /// ```
    pub fn evaluate(&self, context: &ColumnDefaultEvaluationContext) -> Option<Scalar> {
        self.parsed.as_ref().map(|parsed| parsed.evaluate(context))
    }

    /// The default in a form that does not borrow the schema, or `None` when kernel cannot
    /// evaluate it.
    pub fn to_parsed(&self) -> Option<ParsedColumnDefault> {
        self.parsed.clone()
    }

    /// Returns `true` iff the default parsed to a literal expression.
    ///
    /// Returns `false` for SQL the kernel could not parse (e.g. arithmetic or function calls) and
    /// for `CURRENT_TIMESTAMP`. Note that NULL parses to a literal, so this is `true` for a NULL
    /// default regardless of the column type.
    pub(crate) fn is_kernel_parsable_literal(&self) -> bool {
        matches!(
            self.parsed,
            Some(ParsedColumnDefault {
                value: ParsedDefaultValue::Literal(_)
            })
        )
    }
}

/// The values that non-literal column defaults evaluate to.
///
/// A connector creates one context for each set of rows that must share a `CURRENT_TIMESTAMP`, and
/// passes it to every default it evaluates for those rows. Evaluation never reads the clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnDefaultEvaluationContext {
    current_timestamp_micros: i64,
}

impl ColumnDefaultEvaluationContext {
    /// A context whose `CURRENT_TIMESTAMP` is the system clock, read once by this call.
    pub fn now() -> Result<Self> {
        let micros = i64::try_from(current_time_duration()?.as_micros())
            .map_err(|_| KernelError::generic("Current timestamp exceeds i64 microsecond range"))?;
        Ok(Self::at(micros))
    }

    /// A context whose `CURRENT_TIMESTAMP` is `current_timestamp_micros`, in microseconds since
    /// the Unix epoch (UTC).
    pub fn at(current_timestamp_micros: i64) -> Self {
        Self {
            current_timestamp_micros,
        }
    }
}

/// A column default that kernel can evaluate, owned so that it outlives the schema it came from.
///
/// Obtained from [`ColumnDefault::to_parsed`].
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedColumnDefault {
    value: ParsedDefaultValue,
}

impl ParsedColumnDefault {
    /// The value of the default in `context`.
    pub fn evaluate(&self, context: &ColumnDefaultEvaluationContext) -> Scalar {
        match &self.value {
            ParsedDefaultValue::Literal(scalar) => scalar.clone(),
            ParsedDefaultValue::CurrentTimestamp => {
                Scalar::Timestamp(context.current_timestamp_micros)
            }
        }
    }

    /// Returns `true` iff the default is the `NULL` literal.
    ///
    /// A connector can reject a `NULL` default for a non-nullable column before it has rows.
    pub fn is_null(&self) -> bool {
        matches!(&self.value, ParsedDefaultValue::Literal(scalar) if scalar.is_null())
    }
}

#[derive(Debug, Clone, PartialEq)]
enum ParsedDefaultValue {
    Literal(Scalar),
    CurrentTimestamp,
}

/// Walks a schema and returns the parsed [`ColumnDefault`] of every field carrying
/// a `CURRENT_DEFAULT`, descending through nested structs, arrays, and maps (see the nesting
/// invariant in the module docs). Each default is paired with a human-readable path.
///
/// The path is a dot-joined string intended only for error messages.
///
/// # Errors
///
/// Propagates any error from
/// [`StructField::column_default`](crate::schema::StructField::column_default): a `CURRENT_DEFAULT`
/// whose value is not a string, or a non-`NULL` default on a Variant column.
pub(crate) fn try_collect_column_defaults(
    schema: &StructType,
) -> KernelResult<Vec<(String, ColumnDefault<'_>)>> {
    let mut collector = ColumnDefaultCollector {
        path: Vec::new(),
        defaults: Vec::new(),
    };
    collector.transform_struct(schema)?;
    Ok(collector.defaults)
}

/// Recursive [`SchemaTransform`] that gathers every field's column default with its display path.
///
/// Container element types have no metadata of their own, so the array/map hooks only push a
/// synthetic path segment before recursing toward any nested struct.
struct ColumnDefaultCollector<'a> {
    path: Vec<String>,
    defaults: Vec<(String, ColumnDefault<'a>)>,
}

impl<'a> ColumnDefaultCollector<'a> {
    /// Recurse into a container element type under a synthetic path `segment`
    /// (`element` for arrays, `key`/`value` for maps).
    fn descend(&mut self, segment: &str, element: &'a DataType) -> KernelResult<()> {
        self.path.push(segment.to_string());
        let result = self.transform(element);
        self.path.pop();
        result
    }
}

impl<'a> SchemaTransform<'a> for ColumnDefaultCollector<'a> {
    transform_output_type!(|'a, T| KernelResult<()>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> KernelResult<()> {
        self.path.push(field.name().clone());
        if let Some(column_default) = field.column_default()? {
            self.defaults.push((self.path.join("."), column_default));
        }
        let result = self.recurse_into_struct_field(field);
        self.path.pop();
        result
    }

    fn transform_array_element(&mut self, etype: &'a DataType) -> KernelResult<()> {
        self.descend("element", etype)
    }

    fn transform_map_key(&mut self, ktype: &'a DataType) -> KernelResult<()> {
        self.descend("key", ktype)
    }

    fn transform_map_value(&mut self, vtype: &'a DataType) -> KernelResult<()> {
        self.descend("value", vtype)
    }

    fn transform_variant(&mut self, _stype: &'a StructType) -> KernelResult<()> {
        Ok(())
    }

    /// The inner fields of a `file` are protocol-defined, not user columns, so they carry no
    /// defaults of their own.
    fn transform_file(&mut self, _stype: &'a StructType) -> KernelResult<()> {
        Ok(())
    }
}

/// Validates the column-default metadata on a table's logical schema and reports whether any
/// field declares a default (see [Errors](#errors)).
///
/// Run eagerly at [`TableConfiguration`] construction so an invalid table is rejected at load.
/// Inspects nested fields as well as top-level columns; see [`try_collect_column_defaults`].
///
/// This does not couple defaults to the `allowColumnDefaults` feature: a `CURRENT_DEFAULT`
/// present without the feature is orphaned metadata, which is allowed (see the module docs).
///
/// [`TableConfiguration`]: crate::table_configuration::TableConfiguration
///
/// # Errors
///
/// Propagates any error from [`try_collect_column_defaults`]: a `CURRENT_DEFAULT` whose value is
/// not a string, or a non-NULL default on a Variant column.
pub(crate) fn validate_column_defaults_metadata(schema: &StructType) -> KernelResult<bool> {
    Ok(!try_collect_column_defaults(schema)?.is_empty())
}

/// Returns `true` iff `sql` is `CURRENT_TIMESTAMP`, `CURRENT_TIMESTAMP()` or `NOW()`, in any case,
/// with optional whitespace around the name and inside the parentheses.
fn is_current_timestamp_sql(sql: &str) -> bool {
    let sql = sql.trim();
    let name_len = sql
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(sql.len());
    let (name, rest) = sql.split_at(name_len);
    let rest = rest.trim_start();
    let has_parentheses = match rest.strip_prefix('(') {
        Some(inside) if inside.trim() == ")" => true,
        Some(_) => return false,
        None if rest.is_empty() => false,
        None => return false,
    };
    name.eq_ignore_ascii_case("current_timestamp")
        || (has_parentheses && name.eq_ignore_ascii_case("now"))
}

/// A nullable field named `name` carrying `raw_sql` as its `CURRENT_DEFAULT` metadata.
///
/// Shared across the crate's column-default unit tests (here, `schema`, and `transaction`).
#[cfg(test)]
pub(crate) fn field_with_default(
    name: &str,
    data_type: impl Into<DataType>,
    raw_sql: &str,
) -> StructField {
    use crate::schema::{ColumnMetadataKey, MetadataValue};
    StructField::nullable(name, data_type).add_metadata([(
        ColumnMetadataKey::CurrentDefault.as_ref().to_string(),
        MetadataValue::String(raw_sql.to_string()),
    )])
}

/// A nullable field named `name` whose `CURRENT_DEFAULT` metadata is a non-string value (corrupt).
#[cfg(test)]
pub(crate) fn field_with_invalid_default(name: &str) -> StructField {
    use crate::schema::{ColumnMetadataKey, MetadataValue};
    StructField::nullable(name, DataType::INTEGER).add_metadata([(
        ColumnMetadataKey::CurrentDefault.as_ref().to_string(),
        MetadataValue::Number(7),
    )])
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, NaiveDate, TimeZone, Utc};
    use rstest::rstest;

    use super::*;
    use crate::schema::{ArrayType, MapType, StructField, schema};

    fn struct_ty() -> DataType {
        DataType::from(schema! { nullable "a": INTEGER })
    }

    /// A struct type whose single field `inner` carries an integer default.
    fn struct_with_inner_default() -> DataType {
        DataType::from(schema! {
            (field_with_default("inner", DataType::INTEGER, "42")),
        })
    }

    fn date_days(year: i32, month: u32, day: u32) -> i32 {
        let nd = NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap();
        Utc.from_utc_datetime(&nd)
            .signed_duration_since(DateTime::UNIX_EPOCH)
            .num_days() as i32
    }

    /// Expected outcome of [`ColumnDefault::new`] for one `(raw_sql, data_type)` pair.
    #[derive(Debug)]
    enum Expect {
        /// `to_scalar` yields `Some(this)`.
        Parsed(Scalar),
        /// `to_scalar` yields `Some(Scalar::Null)` of the column's type.
        ParsedNull,
        /// `to_scalar` yields `None`.
        Unparsable,
        /// `new` fails with an error containing this substring.
        NewErr(&'static str),
    }

    #[rstest]
    #[case::integer("42", DataType::INTEGER, Expect::Parsed(Scalar::Integer(42)))]
    #[case::string("'hello'", DataType::STRING, Expect::Parsed(Scalar::String("hello".into())))]
    #[case::boolean("TRUE", DataType::BOOLEAN, Expect::Parsed(Scalar::Boolean(true)))]
    #[case::date(
        "DATE '2024-01-01'",
        DataType::DATE,
        Expect::Parsed(Scalar::Date(date_days(2024, 1, 1)))
    )]
    #[case::null_primitive("NULL", DataType::INTEGER, Expect::ParsedNull)]
    #[case::null_array(
        "NULL",
        DataType::from(ArrayType::new(DataType::INTEGER, true)),
        Expect::ParsedNull
    )]
    #[case::null_map(
        "NULL",
        DataType::from(MapType::new(DataType::STRING, DataType::INTEGER, true)),
        Expect::ParsedNull
    )]
    #[case::null_struct("NULL", struct_ty(), Expect::ParsedNull)]
    #[case::null_variant("NULL", DataType::unshredded_variant(), Expect::ParsedNull)]
    #[case::null_file("NULL", DataType::file_type(), Expect::ParsedNull)]
    #[case::function_call("current_timestamp()", DataType::TIMESTAMP, Expect::Unparsable)]
    #[case::type_mismatch("'not an int'", DataType::INTEGER, Expect::Unparsable)]
    #[case::arithmetic("1 + 1", DataType::INTEGER, Expect::Unparsable)]
    #[case::non_primitive_array(
        "ARRAY(1)",
        DataType::from(ArrayType::new(DataType::INTEGER, true)),
        Expect::Unparsable
    )]
    #[case::non_primitive_map(
        "MAP('k', 1)",
        DataType::from(MapType::new(DataType::STRING, DataType::INTEGER, true)),
        Expect::Unparsable
    )]
    #[case::non_primitive_struct("STRUCT(1)", struct_ty(), Expect::Unparsable)]
    #[case::non_null_variant("1", DataType::unshredded_variant(), Expect::NewErr("Variant"))]
    #[case::non_null_file("1", DataType::file_type(), Expect::NewErr("File"))]
    fn column_default_from_new(
        #[case] raw_sql: &str,
        #[case] data_type: DataType,
        #[case] expect: Expect,
    ) {
        match (ColumnDefault::new(raw_sql.into(), &data_type), expect) {
            (Ok(d), Expect::Parsed(scalar)) => {
                assert_eq!(d.raw_sql(), raw_sql);
                assert_eq!(d.data_type(), &data_type);
                assert_eq!(d.to_scalar().unwrap(), Some(scalar));
            }
            (Ok(d), Expect::ParsedNull) => {
                assert_eq!(
                    d.to_scalar().unwrap(),
                    Some(Scalar::Null(data_type.clone()))
                );
            }
            (Ok(d), Expect::Unparsable) => {
                assert_eq!(d.to_scalar().unwrap(), None);
                // A parse failure must not drop the raw SQL; connectors fall back to it.
                assert_eq!(d.raw_sql(), raw_sql);
            }
            (Err(e), Expect::NewErr(needle)) => {
                assert!(e.to_string().contains(needle), "got: {e}");
            }
            (result, expect) => {
                panic!("unexpected outcome for {raw_sql:?}: {result:?} vs {expect:?}")
            }
        }
    }

    /// Validation is independent of the `allowColumnDefaults` feature: it checks only that the
    /// metadata is well-formed (string-typed, primitive-or-NULL), never whether the feature is
    /// enabled. `None` expects `Ok`; `Some(needle)` expects an error containing `needle`.
    #[rstest]
    #[case::well_formed_default(
        vec![
            field_with_default("c", DataType::INTEGER, "42"),
            StructField::nullable("no_default", DataType::STRING),
        ],
        true,
        None
    )]
    #[case::no_defaults(vec![StructField::nullable("c", DataType::INTEGER)], false, None)]
    #[case::non_string_metadata(
        vec![field_with_invalid_default("c")],
        false,
        Some("non-string")
    )]
    #[case::non_null_default_on_array_tolerated(
        vec![field_with_default("arr", ArrayType::new(DataType::INTEGER, true), "ARRAY(1)")],
        true,
        None
    )]
    #[case::non_null_default_on_variant_rejected(
        vec![field_with_default("v", DataType::unshredded_variant(), "1")],
        false,
        Some("Variant")
    )]
    #[case::non_null_default_on_file_rejected(
        vec![field_with_default("f", DataType::file_type(), "1")],
        false,
        Some("File")
    )]
    #[case::null_default_on_file_accepted(
        vec![field_with_default("f", DataType::file_type(), "NULL")],
        true,
        None
    )]
    #[case::nested_default(
        vec![StructField::nullable(
            "s",
            schema! {
                (field_with_default("inner", DataType::INTEGER, "42")),
            },
        )],
        true,
        None
    )]
    fn validate_column_defaults_cases(
        #[case] fields: Vec<StructField>,
        #[case] expected_has_default: bool,
        #[case] expected_error: Option<&str>,
    ) {
        let schema = StructType::try_new(fields).unwrap();
        match (validate_column_defaults_metadata(&schema), expected_error) {
            (Ok(has_default), None) => assert_eq!(has_default, expected_has_default),
            (Err(e), Some(needle)) => assert!(e.to_string().contains(needle), "got: {e}"),
            (result, expected) => panic!("unexpected outcome: {result:?} vs {expected:?}"),
        }
    }

    #[rstest]
    #[case::array_element(
        DataType::from(ArrayType::new(struct_with_inner_default(), true)),
        ["arr", "element", "inner"]
    )]
    #[case::map_value(
        DataType::from(MapType::new(DataType::STRING, struct_with_inner_default(), true)),
        ["arr", "value", "inner"]
    )]
    #[case::map_key(
        DataType::from(MapType::new(struct_with_inner_default(), DataType::INTEGER, true)),
        ["arr", "key", "inner"]
    )]
    fn collect_nested_container_default_path(
        #[case] container: DataType,
        #[case] expected_path: [&str; 3],
    ) {
        let schema = schema! { nullable "arr": (container) };
        let defaults = try_collect_column_defaults(&schema).unwrap();
        let [(path, _)] = defaults.try_into().expect("exactly one default");
        assert_eq!(path, expected_path.join("."));
    }

    #[rstest]
    #[case::bare("CURRENT_TIMESTAMP")]
    #[case::call("current_timestamp()")]
    #[case::mixed_case_and_spaces("  Current_Timestamp ( )  ")]
    #[case::now("now()")]
    #[case::now_upper_with_space("NOW( )")]
    fn current_timestamp_evaluates_to_the_context_time(#[case] raw_sql: &str) {
        let d = ColumnDefault::new(raw_sql.into(), &DataType::TIMESTAMP).unwrap();
        assert_eq!(d.to_scalar().unwrap(), None);
        assert!(!d.is_kernel_parsable_literal());
        let context = ColumnDefaultEvaluationContext::at(1_234_567);
        assert_eq!(d.evaluate(&context), Some(Scalar::Timestamp(1_234_567)));
        let parsed = d.to_parsed().unwrap();
        assert!(!parsed.is_null());
        assert_eq!(parsed.evaluate(&context), Scalar::Timestamp(1_234_567));
    }

    #[rstest]
    #[case::timestamp_ntz("current_timestamp()", DataType::TIMESTAMP_NTZ)]
    #[case::date("current_timestamp()", DataType::DATE)]
    #[case::string("current_timestamp()", DataType::STRING)]
    #[case::now_without_parentheses("now", DataType::TIMESTAMP)]
    #[case::argument("current_timestamp(1)", DataType::TIMESTAMP)]
    #[case::arithmetic("current_timestamp() + INTERVAL 1 DAY", DataType::TIMESTAMP)]
    #[case::current_date("current_date()", DataType::TIMESTAMP)]
    fn unrecognized_function_default_is_not_evaluated(
        #[case] raw_sql: &str,
        #[case] data_type: DataType,
    ) {
        let d = ColumnDefault::new(raw_sql.into(), &data_type).unwrap();
        assert_eq!(d.to_parsed(), None);
        assert_eq!(d.evaluate(&ColumnDefaultEvaluationContext::at(1)), None);
    }

    #[rstest]
    #[case::integer("42", DataType::INTEGER, Scalar::Integer(42))]
    #[case::null("NULL", DataType::TIMESTAMP, Scalar::Null(DataType::TIMESTAMP))]
    fn literal_default_ignores_the_context(
        #[case] raw_sql: &str,
        #[case] data_type: DataType,
        #[case] expected: Scalar,
    ) {
        let parsed = ColumnDefault::new(raw_sql.into(), &data_type)
            .unwrap()
            .to_parsed()
            .unwrap();
        assert_eq!(parsed.is_null(), expected.is_null());
        for micros in [0, 1_234_567] {
            let context = ColumnDefaultEvaluationContext::at(micros);
            assert_eq!(parsed.evaluate(&context), expected);
        }
    }

    #[test]
    fn now_reads_the_clock_once() {
        // GIVEN: a CURRENT_TIMESTAMP default and a context created between two clock reads
        let d = ColumnDefault::new("current_timestamp()".into(), &DataType::TIMESTAMP).unwrap();
        let before = current_time_duration().unwrap().as_micros() as i64;
        let context = ColumnDefaultEvaluationContext::now().unwrap();
        let after = current_time_duration().unwrap().as_micros() as i64;

        // WHEN: the default is evaluated twice with that context
        let first = d.evaluate(&context);
        let second = d.evaluate(&context);

        // THEN: both evaluations return the one time read by `now`, inside the read window
        let Some(Scalar::Timestamp(micros)) = first else {
            panic!("expected a timestamp, got {first:?}");
        };
        assert!((before..=after).contains(&micros));
        assert_eq!(first, second);
    }
}

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use proc_macro2::{Ident, Span, TokenStream};
use quote::{format_ident, quote, quote_spanned};
use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{
    Attribute, Data, DataStruct, DeriveInput, Error, Expr, ExprLit, Field, Fields, Item, ItemMacro,
    Lit, Meta, PathArguments, Token, Type, Visibility, parse_macro_input,
};

mod enum_derives;
mod expr_macro;
mod schema_macro;

/// Backend for `delta_kernel::expressions::expr!`. Input is a Kernel crate path, a semicolon,
/// and an expression; invalid syntax or constructors produce a compile error.
#[doc(hidden)]
#[proc_macro]
pub fn expr(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    expr_macro::expand(input.into())
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

// Builds a `StructType`; see `delta_kernel::schema::schema` re-export for details.
#[doc(hidden)]
#[proc_macro]
pub fn schema(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    schema_macro::parse_schema(input, false, |block| block)
}

// Fallible version of `schema!`; see `delta_kernel::schema::try_schema` re-export for details.
#[doc(hidden)]
#[proc_macro]
pub fn try_schema(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    // Wrap the block in a closure that anchors the block's `?` operators
    schema_macro::parse_schema(input, true, |block| {
        quote! { (|| -> delta_kernel::KernelResult<_> #block)() }
    })
}

// `Arc`-wrapped `schema!`; see `delta_kernel::schema::schema_ref` for details.
#[doc(hidden)]
#[proc_macro]
pub fn schema_ref(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    schema_macro::parse_schema(input, false, |block| quote!(::std::sync::Arc::new(#block)))
}

// `LazyLock<SchemaRef>`-wrapped `schema!`; see `delta_kernel::schema::lazy_schema_ref`.
#[doc(hidden)]
#[proc_macro]
pub fn lazy_schema_ref(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    schema_macro::parse_schema(
        input,
        false,
        |block| quote!(::std::sync::LazyLock::new(|| ::std::sync::Arc::new(#block))),
    )
}

/// Builds `&[&str]` from the arguments to `column_name!`. Each **string-literal** argument is a
/// dot-separated path, split into individual segments; every other (constant) argument is taken as
/// a single segment, validated at const-eval time. All segments must match `[a-zA-Z0-9_]+`.
#[proc_macro]
pub fn column_name_segments(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    column_name_segments_impl(input.into())
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn column_name_segments_impl(input: TokenStream) -> Result<TokenStream, Error> {
    // `column_name!` requires at least one argument, so no empty check is needed here.
    let mut emitted = Vec::new();
    for expr in Punctuated::<Expr, Token![,]>::parse_terminated.parse2(input)? {
        // Fragment-forwarding macros (col!, column_name!, joined_column_name!, ...) capture with
        // `:literal`/`:expr` and re-emit, which wraps the argument in an invisible (none-delimited)
        // group. Peel away those groups to recover an underlying string literal.
        let mut inner = &expr;
        while let Expr::Group(group) = inner {
            inner = &group.expr;
        }
        match inner {
            // A string literal is a dot-separated path: split it and validate each segment now.
            Expr::Lit(ExprLit {
                lit: Lit::Str(lit_str),
                ..
            }) => {
                for segment in lit_str.value().split('.') {
                    validate_single_segment(segment, lit_str.span())?;
                    let literal = proc_macro2::Literal::string(segment);
                    emitted.push(quote_spanned! { lit_str.span() => #literal });
                }
            }
            // A string constant's value isn't visible until const-eval (after this macro expands),
            // so wrap the value in a const fn validator with failure as a compile-time panic.
            _ => emitted.push(quote_spanned! { expr.span() =>
                match ::delta_kernel::expressions::__require_valid_simple_column_segment(#expr) {
                    Some(segment) => segment,
                    None => panic!("String constants passed to column_name! must be simple names \
                                    matching [a-zA-Z0-9_]+; use a string literal for dot-separated \
                                    paths, or ColumnName::new() to disambiguate"),
                }
            }),
        }
    }

    Ok(quote! { &[ #(#emitted),* ] })
}

fn validate_single_segment(segment: &str, span: Span) -> Result<(), Error> {
    if segment.is_empty() {
        return Err(Error::new(span, "empty column name segment"));
    }
    if let Some(bad) = segment
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || *c == '_'))
    {
        return Err(Error::new(
            span,
            format!("invalid character {bad:?} in column name segment {segment:?}"),
        ));
    }
    Ok(())
}

/// Derive a `delta_kernel::schemas::ToSchema` implementation for a struct or enum. The actual
/// field names in the schema (and therefore of the struct members) are all mandated by the Delta
/// spec, and so the user of this macro is responsible for ensuring that
/// e.g. `Metadata::schema_string` is the snake_case-ified version of `schemaString` from [Delta's
/// Change Metadata](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#change-metadata)
/// action (this macro allows the use of standard rust snake_case, and will convert to the correct
/// delta schema camelCase version).
///
/// `#[schema_snake_case]` keeps a struct's Rust field names instead of converting them to
/// camelCase. `IntoStructData` and `TryFromStructData` derived on the same struct follow it.
///
/// `#[schema_rename = "name"]` overrides an enum variant's lower-camel field name.
/// Enum variants each wrap one struct, with one nullable schema field per variant.
///
/// Supported field attributes:
/// - `#[field_id = N]`: Sets the Parquet field ID for this field. `N` must be in `0..=i32::MAX`
///   (`0` is a valid reserved Iceberg field ID, e.g. the manifest-entry `status` field).
/// - `#[nested_field_id = N]`: Sets the Parquet field ID for the element of a list field (`Vec<T>`
///   or `Option<Vec<T>>`; rejected on any other type). Stored as `ColumnMappingNestedIds` metadata
///   (`{"fieldName.element": N}`) on the parent `StructField` and propagated to the inner Arrow
///   list element during schema conversion. `N` must be in `0..=i32::MAX`.
/// - `#[allow_null_container_values]`: Marks the value field of a container as nullable, i.e. the
///   underlying data can contain null in the values of the container (a `key` -> `null` in a
///   `HashMap`). Those mappings will be dropped when converting to an actual rust `HashMap`.
///   Currently this can _only_ be set on `HashMap` fields.
/// - `#[skip_schema]`: Excludes this field from the generated schema (and, on a struct that also
///   derives `IntoStructData`, from the produced struct scalar).
///
/// NOTE: `TryFromStructData` rejects skipped fields because it cannot reconstruct them.
#[proc_macro_derive(
    ToSchema,
    attributes(
        allow_null_container_values,
        field_id,
        nested_field_id,
        schema_snake_case,
        skip_schema,
        schema_rename
    )
)]
pub fn derive_to_schema(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    let struct_ident = &input.ident;
    let schema_fields = match &input.data {
        Data::Enum(_) => {
            enum_derives::variants(&input).map(|variants| enum_derives::schema_fields(&variants))
        }
        _ => gen_schema_fields(
            &input.data,
            struct_ident.span(),
            has_schema_snake_case(&input.attrs),
        ),
    };
    let schema_fields = match schema_fields {
        Ok(fields) => fields,
        Err(error) => return error.into_compile_error().into(),
    };
    let output = quote! {
        #[automatically_derived]
        impl delta_kernel::schema::ToSchema for #struct_ident {
            fn schema_ref() -> &'static delta_kernel::schema::SchemaRef {
                static SCHEMA_INFO: ::std::sync::LazyLock<delta_kernel::schema::SchemaRef> =
                    ::std::sync::LazyLock::new(|| {
                        use delta_kernel::schema::derive_macro_utils::{
                            ToDataType as _, GetStructField as _, GetNullableContainerStructField as _,
                        };
                        ::std::sync::Arc::new(delta_kernel::schema::StructType::new_unchecked([
                            #schema_fields
                        ]))
                    });
                &SCHEMA_INFO
            }

            fn leaf_columns() -> &'static delta_kernel::schema::ColumnNamesAndTypes {
                static LEAF_COLUMNS: ::std::sync::LazyLock<delta_kernel::schema::ColumnNamesAndTypes> =
                    ::std::sync::LazyLock::new(|| {
                        <#struct_ident as delta_kernel::schema::ToSchema>::schema_ref().leaves(None)
                    });
                &LEAF_COLUMNS
            }
        }
    };
    proc_macro::TokenStream::from(output)
}

fn schema_field_name(name: &Ident, snake_case: bool) -> Ident {
    if snake_case {
        name.clone()
    } else {
        get_schema_name(name)
    }
}

// Convert Rust snake_case names to Delta schema camelCase names.
fn get_schema_name(name: &Ident) -> Ident {
    let snake_name = name.to_string();
    let mut next_caps = false;
    let ret: String = snake_name
        .chars()
        .filter_map(|c| {
            if c == '_' {
                next_caps = true;
                None
            } else if next_caps {
                next_caps = false;
                // This assumes we're using ascii, should be okay
                Some(c.to_ascii_uppercase())
            } else {
                Some(c)
            }
        })
        .collect();
    Ident::new(&ret, name.span())
}

/// Reads a `#[<attr_name> = N]` field attribute, returning `Ok(None)` if absent. The value must be
/// an integer literal in `1..=i32::MAX` (the valid Parquet field-id range); a bare `#[<attr_name>]`
/// or `#[<attr_name>(..)]` shape, a non-integer, or an out-of-range value is a hard error. If the
/// attribute is repeated, the first occurrence wins.
fn get_named_attr_id(
    field_attributes: &[Attribute],
    attr_name: &str,
) -> Result<Option<i64>, Error> {
    // Match on the attribute path first so a malformed shape (bare path / list form) on the right
    // name is a diagnosable error rather than silently skipped.
    let Some(attr) = field_attributes
        .iter()
        .find(|attr| attr.path().is_ident(attr_name))
    else {
        return Ok(None);
    };
    let Meta::NameValue(nv) = &attr.meta else {
        return Err(Error::new(
            attr.span(),
            format!("{attr_name} error: expected `#[{attr_name} = N]`"),
        ));
    };
    let Expr::Lit(ExprLit {
        lit: Lit::Int(lit_int),
        ..
    }) = &nv.value
    else {
        return Err(Error::new(
            nv.value.span(),
            format!("{attr_name} error: expected an integer"),
        ));
    };
    let value: i64 = lit_int
        .base10_parse()
        .map_err(|e| Error::new(lit_int.span(), format!("{attr_name} error: {e}")))?;
    if !(0..=i64::from(i32::MAX)).contains(&value) {
        return Err(Error::new(
            lit_int.span(),
            format!("{attr_name} error: field id {value} must be in 0..=2147483647"),
        ));
    }
    Ok(Some(value))
}

/// Check if a path segment is `Option<{inner}<..>>` (e.g. `Option<HashMap<K, V>>`), matching on the
/// inner type's last segment identifier.
fn is_option_of(seg: &syn::PathSegment, inner: &str) -> bool {
    if seg.ident != "Option" {
        return false;
    }
    let PathArguments::AngleBracketed(angle_args) = &seg.arguments else {
        return false;
    };
    // Option has exactly one type argument
    let Some(syn::GenericArgument::Type(Type::Path(inner_type))) = angle_args.args.first() else {
        return false;
    };
    inner_type
        .path
        .segments
        .last()
        .is_some_and(|seg| seg.ident == inner)
}

/// Check if a path segment is a list-shaped type: `Vec<T>` or `Option<Vec<T>>`.
fn is_list_segment(seg: &syn::PathSegment) -> bool {
    seg.ident == "Vec" || is_option_of(seg, "Vec")
}

/// Check if any of `attrs` is a bare-path attribute named `name` (e.g. `#[skip_schema]`).
fn has_named_attr(attrs: &[Attribute], name: &str) -> bool {
    attrs.iter().any(|attr| match &attr.meta {
        Meta::Path(path) => path.is_ident(name),
        _ => false,
    })
}

fn gen_schema_field(field: &Field, snake_case: bool) -> TokenStream {
    let name = schema_field_name(field.ident.as_ref().unwrap(), snake_case);
    let have_schema_null = has_named_attr(&field.attrs, "allow_null_container_values");

    match field.ty {
        Type::Path(ref type_path) => {
            let type_path_quoted = type_path.path.segments.iter().map(|segment| {
                let segment_ident = &segment.ident;
                match &segment.arguments {
                    PathArguments::None => quote! { #segment_ident :: },
                    PathArguments::AngleBracketed(angle_args) => {
                        quote! { #segment_ident::#angle_args :: }
                    }
                    _ => Error::new(
                        segment.arguments.span(),
                        "Can only handle <> type path args",
                    )
                    .to_compile_error(),
                }
            });

            let base_call = if have_schema_null {
                if let Some(last_seg) = type_path.path.segments.last() {
                    let is_valid = last_seg.ident == "HashMap" || is_option_of(last_seg, "HashMap");
                    if !is_valid {
                        return Error::new(
                            last_seg.ident.span(),
                            format!(
                                "Can only use allow_null_container_values on HashMap or \
                                 Option<HashMap> fields, not {}",
                                last_seg.ident
                            ),
                        )
                        .to_compile_error();
                    }
                }
                quote_spanned! { field.span() => #(#type_path_quoted)* get_nullable_container_struct_field(stringify!(#name)) }
            } else {
                quote_spanned! { field.span() => #(#type_path_quoted)* get_struct_field(stringify!(#name)) }
            };

            let field_id = match get_named_attr_id(&field.attrs, "field_id") {
                Ok(v) => v,
                Err(e) => return e.to_compile_error(),
            };
            let nested_field_id = match get_named_attr_id(&field.attrs, "nested_field_id") {
                Ok(v) => v,
                Err(e) => return e.to_compile_error(),
            };

            let with_field_id = if let Some(id) = field_id {
                quote_spanned! { field.span() => #base_call.add_metadata([(delta_kernel::schema::ColumnMetadataKey::ParquetFieldId.as_ref(), #id)]) }
            } else {
                quote_spanned! { field.span() => #base_call }
            };

            if let Some(elem_id) = nested_field_id {
                // The `<field>.element` nested id is only meaningful for a list element; reject it
                // on any other type, mirroring the allow_null_container_values guard above.
                let is_list = type_path.path.segments.last().is_some_and(is_list_segment);
                if !is_list {
                    return Error::new(
                        field.span(),
                        format!(
                            "Can only use nested_field_id on Vec or Option<Vec> fields, not {}",
                            type_path.path.segments.last().map_or_else(
                                || "<empty path>".to_string(),
                                |seg| seg.ident.to_string()
                            )
                        ),
                    )
                    .to_compile_error();
                }
                let nested_key = format!("{}.element", name);
                quote_spanned! { field.span() =>
                    #with_field_id.add_metadata([(
                        delta_kernel::schema::ColumnMetadataKey::ColumnMappingNestedIds.as_ref().to_string(),
                        delta_kernel::schema::MetadataValue::Other(
                            ::serde_json::json!({ #nested_key: #elem_id })
                        )
                    )])
                }
            } else {
                with_field_id
            }
        }
        _ => Error::new(field.span(), format!("Can't handle type: {:?}", field.ty))
            .to_compile_error(),
    }
}

fn has_skip_schema(field: &Field) -> bool {
    has_named_attr(&field.attrs, "skip_schema")
}

fn has_schema_snake_case(struct_attrs: &[Attribute]) -> bool {
    has_named_attr(struct_attrs, "schema_snake_case")
}

/// Schema-facing fields of a named struct, in declaration order, with `#[skip_schema]` dropped.
///
/// Shared by all derives that walk a struct's fields, so they cannot disagree on which fields
/// participate (or in what order).
fn schema_fields<'a>(
    data: &'a Data,
    derive_name: &str,
    span: Span,
) -> Result<Vec<&'a Field>, Error> {
    Ok(partition_fields(data, derive_name, span)?.0)
}

/// Splits a named struct's fields into schema-facing fields and `#[skip_schema]` fields, each in
/// declaration order. Derives that must also account for skipped fields use this directly.
fn partition_fields<'a>(
    data: &'a Data,
    derive_name: &str,
    span: Span,
) -> Result<(Vec<&'a Field>, Vec<&'a Field>), Error> {
    let Data::Struct(DataStruct {
        fields: Fields::Named(fields),
        ..
    }) = data
    else {
        return Err(Error::new(
            span,
            format!("{derive_name} can only be derived for structs with named fields"),
        ));
    };
    Ok(fields.named.iter().partition(|f| !has_skip_schema(f)))
}

fn try_from_struct_data_fields<'a>(
    data: &'a Data,
    derive_name: &str,
    span: Span,
) -> Result<Vec<&'a Field>, Error> {
    let (fields, skipped) = partition_fields(data, derive_name, span)?;
    if let Some(field) = skipped.first() {
        return Err(Error::new(
            field.span(),
            "TryFromStructData does not support #[skip_schema] fields",
        ));
    }
    Ok(fields)
}

fn gen_schema_fields(data: &Data, span: Span, snake_case: bool) -> Result<TokenStream, Error> {
    let fields = schema_fields(data, "ToSchema", span)?;
    let fields = fields.iter().map(|f| gen_schema_field(f, snake_case));
    Ok(quote! { #(#fields),* })
}

/// Derive `From` conversions into `StructData` and `Scalar` for a Rust struct or enum.
///
/// Emits both:
/// - `From<Self> for StructData` — field values via `.into()`, schema from `ToSchema`
/// - `From<Self> for Scalar` — `Scalar::Struct(self.into())`
///
/// Honors `#[skip_schema]`, producing the same field set as `ToSchema`, and
/// `#[allow_null_container_values]`, preserving nullable map values in the scalar type. Every
/// schema field type must implement `Into<Scalar>` (and the struct must implement `ToSchema`).
/// Enum variants each wrap one struct; inactive variants become typed nulls.
#[proc_macro_derive(
    IntoStructData,
    attributes(
        allow_null_container_values,
        skip_schema,
        schema_rename,
        schema_snake_case
    )
)]
pub fn into_struct_data_derive(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    if matches!(input.data, Data::Enum(_)) {
        return enum_derives::into_struct_data(&input)
            .unwrap_or_else(Error::into_compile_error)
            .into();
    }
    let struct_name = &input.ident;

    let fields = match schema_fields(&input.data, "IntoStructData", struct_name.span()) {
        Ok(fields) => fields,
        Err(e) => return e.to_compile_error().into(),
    };
    let field_types = fields.iter().map(|field| &field.ty);
    let value = quote! { value };
    let field_values = fields.iter().map(|field| {
        let ident = &field.ident;
        if has_named_attr(&field.attrs, "allow_null_container_values") {
            quote_spanned! { field.span() =>
                delta_kernel::schema::derive_macro_utils::IntoNullableContainerScalar::
                    into_nullable_container_scalar(#value.#ident)
            }
        } else {
            quote_spanned! { field.span() => #value.#ident.into() }
        }
    });

    let bounds = quote! { #(#field_types: Into<delta_kernel::expressions::Scalar>,)* };
    let values = quote! { vec![ #(#field_values),* ] };
    let output = struct_data_encoder(struct_name, bounds, values);
    output.into()
}

fn struct_data_encoder(
    struct_name: &Ident,
    bounds: TokenStream,
    values: TokenStream,
) -> TokenStream {
    quote! {
        #[automatically_derived]
        impl From<#struct_name> for delta_kernel::expressions::StructData
        where
            #struct_name: delta_kernel::schema::ToSchema,
            #bounds
        {
            fn from(value: #struct_name) -> Self {
                let schema = <#struct_name as delta_kernel::schema::ToSchema>::schema_ref().clone();
                let values = #values;
                Self::from_values_unchecked(schema, values)
            }
        }

        #[automatically_derived]
        impl From<#struct_name> for delta_kernel::expressions::Scalar
        where
            #struct_name: Into<delta_kernel::expressions::StructData>,
        {
            fn from(value: #struct_name) -> Self {
                Self::Struct(value.into())
            }
        }
    }
}

/// Derive the inverse of [`IntoStructData`](macro@IntoStructData): `TryFrom` conversions from
/// `StructData` and `Scalar` for a Rust struct or enum.
///
/// Emits both:
/// - `TryFrom<StructData> for Self` — values matched by schema field name and converted via each
///   field's `TryFrom<Scalar>`
/// - `TryFrom<Scalar> for Self` — unwraps `Scalar::Struct`, else errors
///
/// Missing, duplicate, and unknown fields are errors. Every field type must implement
/// `TryFrom<Scalar, Error = KernelError>`. `#[skip_schema]` is rejected because the reverse
/// conversion cannot infer a value or schema for a field omitted by `ToSchema`.
/// `#[allow_null_container_values]` permits nullable map values and drops null entries when
/// constructing the native map, preserving an absent optional map as `None`.
/// Enum variants each wrap one struct, and exactly one variant must be non-null.
#[proc_macro_derive(
    TryFromStructData,
    attributes(
        allow_null_container_values,
        schema_snake_case,
        skip_schema,
        schema_rename
    )
)]
pub fn try_from_struct_data_derive(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    try_from_struct_data_impl(&input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn try_from_struct_data_impl(input: &DeriveInput) -> Result<TokenStream, Error> {
    if matches!(input.data, Data::Enum(_)) {
        let variants = enum_derives::variants(input)?;
        let output = enum_derives::try_from_struct_data(&input.ident, &variants);
        return Ok(output);
    }
    let struct_name = &input.ident;
    let fields = try_from_struct_data_fields(&input.data, "TryFromStructData", struct_name.span())?;
    let snake_case = has_schema_snake_case(&input.attrs);
    let field_idents = fields.iter().map(|field| &field.ident);
    let fields_binding = quote! { fields };
    let (field_types, field_values): (Vec<_>, Vec<_>) = fields
        .iter()
        .map(|field| {
            let name = field
                .ident
                .as_ref()
                .map(|ident| schema_field_name(ident, snake_case));
            let ty = &field.ty;
            let drop_nulls = has_named_attr(&field.attrs, "allow_null_container_values");
            let conversion_type = if drop_nulls {
                quote! { <#ty as delta_kernel::schema::derive_macro_utils::FromNullableContainer>::Nullable }
            } else {
                quote! { #ty }
            };
            let value = quote_spanned! { field.span() =>
                #fields_binding.take_field::<#conversion_type>(stringify!(#name))?
            };
            let value = if drop_nulls {
                quote! {
                    <#ty as delta_kernel::schema::derive_macro_utils::FromNullableContainer>::from_nullable(#value)
                }
            } else {
                value
            };
            (conversion_type, value)
        })
        .unzip();

    let result = quote! { Self { #(#field_idents: #field_values,)* } };
    let output = struct_data_decoder(struct_name, field_types, result);
    Ok(output)
}

/// Derives collection of mixed rows into a struct with named payload fields.
///
/// Field names become camelCase schema names. Each field is collected independently:
/// `T` requires exactly one row, `Option<T>` allows at most one, and `Vec<T>` accepts any count.
/// Every input row must contain exactly one non-null payload.
///
/// The derive generates an internal input row type whose schema is cached through `ToSchema`.
/// Collector structs must use concrete field types. Payload rows need both struct and scalar
/// conversions, as generated by `TryFromStructData`.
#[proc_macro_derive(TryFromStructRows)]
pub fn try_from_struct_rows_derive(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    try_from_struct_rows_impl(&input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn try_from_struct_rows_impl(input: &DeriveInput) -> Result<TokenStream, Error> {
    let name = &input.ident;
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &input.generics,
            "TryFromStructRows requires a concrete collector without generic parameters",
        ));
    }
    let fields = try_from_struct_data_fields(&input.data, "TryFromStructRows", name.span())?;
    let (idents, types): (Vec<_>, Vec<_>) =
        fields.iter().map(|field| (&field.ident, &field.ty)).unzip();
    let names: Vec<_> = fields
        .iter()
        .map(|field| field.ident.as_ref().map(get_schema_name))
        .collect();
    let mut seen = std::collections::HashSet::new();
    for field in names.iter().flatten() {
        if !seen.insert(field.to_string().to_lowercase()) {
            return Err(Error::new(field.span(), "duplicate schema field name"));
        }
    }

    let row_name = format_ident!("__{}Row", name);
    let indices: Vec<_> = (0..fields.len()).map(syn::Index::from).collect();
    let where_clause = &input.generics.where_clause;
    let output = quote! {
        const _: () = {
            #[doc(hidden)]
            #[allow(dead_code)]
            #[derive(
                delta_kernel::delta_kernel_derive::ToSchema,
                delta_kernel::delta_kernel_derive::TryFromStructData,
            )]
            pub struct #row_name {
                #(#idents: ::std::option::Option<
                    <#types as delta_kernel::expressions::TryFromStructRows>::Row
                >,)*
            }

            #[automatically_derived]
            impl delta_kernel::expressions::TryFromStructRows for #name #where_clause {
                type Row = #row_name;
                type State = (#(<#types as delta_kernel::expressions::TryFromStructRows>::State,)*);

                fn new_state() -> Self::State {
                    (#(<#types as delta_kernel::expressions::TryFromStructRows>::new_state(),)*)
                }

                fn push(
                    state: &mut Self::State,
                    row: delta_kernel::expressions::StructData,
                ) -> delta_kernel::KernelResult<()> {
                    let mut fields = delta_kernel::schema::derive_macro_utils::StructDataFields::try_new(
                        row,
                        <Self::Row as delta_kernel::schema::ToSchema>::schema_ref(),
                    )?;
                    let (index, name, value) = fields.take_variant()?;
                    match index {
                        #(#indices => value.try_into().and_then(|row| {
                            <#types as delta_kernel::expressions::TryFromStructRows>::push(
                                &mut state.#indices, row,
                            )
                        }),)*
                        _ => Err(delta_kernel::KernelError::internal_error("Unknown variant field index")),
                    }.map_err(|error| delta_kernel::error::add_scalar_path_context(error, name))?;
                    fields.finish()
                }

                fn finish(state: Self::State) -> delta_kernel::KernelResult<Self> {
                    let (#(#idents,)*) = state;
                    Ok(Self {
                        #(#idents: <#types as delta_kernel::expressions::TryFromStructRows>::finish(#idents)
                            .map_err(|error| delta_kernel::error::add_scalar_path_context(error, stringify!(#names)))?,)*
                    })
                }
            }
        };
    };
    Ok(output)
}

fn struct_data_decoder(
    struct_name: &Ident,
    field_types: impl IntoIterator<Item = impl quote::ToTokens>,
    result: TokenStream,
) -> TokenStream {
    let field_types = field_types.into_iter();
    quote! {
        #[automatically_derived]
        impl TryFrom<delta_kernel::expressions::StructData> for #struct_name
        where
            #struct_name: delta_kernel::schema::ToSchema,
            #(#field_types:
                TryFrom<delta_kernel::expressions::Scalar, Error = delta_kernel::KernelError>,)*
        {
            type Error = delta_kernel::KernelError;

            fn try_from(
                value: delta_kernel::expressions::StructData,
            ) -> delta_kernel::KernelResult<Self> {
                let mut fields =
                    delta_kernel::schema::derive_macro_utils::StructDataFields::try_new(
                        value,
                        <#struct_name as delta_kernel::schema::ToSchema>::schema_ref(),
                    )?;
                let result = #result;
                fields.finish()?;
                Ok(result)
            }
        }

        #[automatically_derived]
        impl TryFrom<delta_kernel::expressions::Scalar> for #struct_name
        where
            #struct_name: TryFrom<
                delta_kernel::expressions::StructData,
                Error = delta_kernel::KernelError,
            >,
        {
            type Error = delta_kernel::KernelError;

            fn try_from(
                value: delta_kernel::expressions::Scalar,
            ) -> delta_kernel::KernelResult<Self> {
                match value {
                    delta_kernel::expressions::Scalar::Struct(data) => data.try_into(),
                    other => Err(other.conversion_error(stringify!(#struct_name))),
                }
            }
        }
    }
}

/// Expose a `macro_rules!` declaration as a public macro at its declaration site.
///
/// The macro's crate-root implementation is exported under a doc-hidden generated name.
/// An explicit `#[doc(hidden)]` also hides the declaration-site re-export.
/// Other item types and macros already marked `#[macro_export]` produce a compile error.
///
/// ```
/// mod first {
///     use delta_kernel_derive::pub_macro;
///
///     #[pub_macro]
///     macro_rules! identity {
///         () => { 1 };
///     }
/// }
///
/// mod second {
///     use delta_kernel_derive::pub_macro;
///
///     #[pub_macro]
///     macro_rules! identity {
///         () => { 2 };
///     }
/// }
///
/// assert_eq!(first::identity!(), 1);
/// assert_eq!(second::identity!(), 2);
/// ```
///
/// Distinct declarations can use the same public name because the hidden name includes a hash of
/// the declaration's tokens. Only token-identical declarations with the same name collide.
///
/// The expansion has this shape:
///
/// ```text
/// #[macro_export]
/// #[doc(hidden)]
/// macro_rules! __identity_<hash> { ... }
///
/// #[allow(unused_imports)]
/// #[doc(inline)]
/// pub use __identity_<hash> as identity;
/// ```
#[proc_macro_attribute]
pub fn pub_macro(
    _attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let input = parse_macro_input!(item as Item);
    expand_attribute(input, pub_macro_impl).into()
}

/// Mark items as `internal_api` to make them public iff the `internal-api` feature is enabled.
///
/// A `macro_rules!` declaration is exposed through a hidden implementation and a re-export at the
/// declaration site. The implementation and re-export are public only when the `internal-api`
/// feature is enabled; otherwise the re-export is crate-visible.
///
/// NOTE: This macro does not support `mod` declarations because of nuances in how the mod expander
/// and proc macro system interact for non-inline modules such as `mod foo;`. Use explicit
/// cfg-gated `pub mod` / `pub(crate) mod` for module visibility control instead.
#[proc_macro_attribute]
pub fn internal_api(
    _attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let input = parse_macro_input!(item as Item);
    expand_attribute(input, internal_api_impl).into()
}

fn expand_attribute(
    input: Item,
    implementation: impl FnOnce(Item) -> Result<TokenStream, Error>,
) -> TokenStream {
    match implementation(input.clone()) {
        Ok(output) => output,
        Err(error) => {
            let error = error.into_compile_error();
            quote!(#input #error)
        }
    }
}

fn internal_api_impl(input: Item) -> Result<TokenStream, Error> {
    let (macro_definition, input) = match input {
        Item::Macro(item) if item.mac.path.is_ident("macro_rules") => {
            let Some(public_name) = item.ident.clone() else {
                return Ok(quote!(#item)); // malformed, let compiler deal with it
            };
            let macro_export =
                syn::parse_quote!(#[cfg_attr(feature = "internal-api", macro_export)]);
            let (definition, reexport) = make_macro_api(item, public_name, macro_export)?;
            (Some(definition), reexport)
        }
        input => (None, input),
    };

    // Create a version with public visibility for the unstable feature
    let public_version = make_public(input.clone())?;

    // The original item stays as-is for the non-unstable case
    Ok(quote! {
        #macro_definition

        #[cfg(feature = "internal-api")]
        #public_version

        #[cfg(not(feature = "internal-api"))]
        #input
    })
}

fn pub_macro_impl(input: Item) -> Result<TokenStream, Error> {
    match input {
        Item::Macro(item) if item.mac.path.is_ident("macro_rules") => {
            let Some(public_name) = item.ident.clone() else {
                return Ok(quote!(#item)); // malformed, let compiler deal with it
            };
            let macro_export = syn::parse_quote!(#[macro_export]);
            let (definition, reexport) = make_macro_api(item, public_name, macro_export)?;
            let reexport = make_public(reexport)?;
            Ok(quote! {
                #definition
                #reexport
            })
        }
        input => Err(Error::new(
            input.span(),
            "macro_rules! declaration expected",
        )),
    }
}

fn make_macro_api(
    mut item: ItemMacro,
    public_name: Ident,
    macro_export: Attribute,
) -> Result<(Item, Item), Error> {
    if item
        .attrs
        .iter()
        .any(|attr| attr.path().is_ident("macro_export"))
    {
        return Err(Error::new(item.span(), "macro is already #[macro_export]"));
    }

    let implementation_name = hidden_macro_name(&item, &public_name);
    let reexport_doc = item
        .attrs
        .iter()
        .find(|attr| {
            matches!(&attr.meta, Meta::List(meta)
                if meta.path.is_ident("doc") && meta.tokens.to_string() == "hidden")
        })
        .cloned()
        .unwrap_or_else(|| syn::parse_quote!(#[doc(inline)]));
    item.ident = Some(implementation_name.clone());
    item.attrs.push(macro_export);
    item.attrs.push(syn::parse_quote!(#[doc(hidden)]));

    // The generated alias may be unused while an internal API's feature is disabled.
    let reexport: Item = syn::parse_quote! {
        #[allow(unused_imports)]
        #reexport_doc
        pub(crate) use #implementation_name as #public_name;
    };

    Ok((Item::Macro(item), reexport))
}

fn hidden_macro_name(item: &ItemMacro, public_name: &Ident) -> Ident {
    let mut hasher = DefaultHasher::new();
    quote!(#item).to_string().hash(&mut hasher);
    format_ident!("__{}_{:016x}", public_name, hasher.finish())
}

fn make_public(mut item: Item) -> Result<Item, Error> {
    /// Transforms the passed visibility to be `pub`. We pass the original span that the visibility
    /// came from, and attach it to the newly created pub token. This means that the compiler treats
    /// it as user-written code and normal lints apply. We want this because it allows us to catch
    /// "private_in_public" violations that are tricky to notice when just slapping
    /// `#[internal_api]` on something.
    fn set_pub(vis: &mut Visibility, span: Span) -> Result<(), syn::Error> {
        if matches!(vis, Visibility::Public(_)) {
            return Err(Error::new(
                vis.span(),
                "ineligible for #[internal_api]: item is already public",
            ));
        }
        *vis = Visibility::Public(syn::token::Pub { span });
        Ok(())
    }

    macro_rules! set_vis {
        ($item:ident) => {{
            let vis_span = $item.vis.span();
            set_pub(&mut $item.vis, vis_span)
        }};
    }

    match &mut item {
        Item::Fn(f) => set_vis!(f),
        Item::Struct(s) => set_vis!(s),
        Item::Enum(e) => set_vis!(e),
        Item::Trait(t) => set_vis!(t),
        Item::Type(t) => set_vis!(t),
        Item::Use(u) => set_vis!(u),
        Item::Static(s) => set_vis!(s),
        Item::Const(c) => set_vis!(c),
        Item::Union(u) => set_vis!(u),
        // foreign mod, impl block, and all others not handled
        _ => Err(Error::new(
            item.span(),
            format!("unsupported item type for #[internal_api]: {item:?}"),
        )),
    }?;
    Ok(item)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use syn::parse_quote;

    use super::*;

    #[rstest]
    #[case::generic(
        "struct Rows<T> { values: Vec<T> }",
        "TryFromStructRows requires a concrete collector without generic parameters"
    )]
    #[case::normalized_casefold_collision(
        "struct Rows { a_b: Vec<i32>, ab: Vec<i32> }",
        "duplicate schema field name"
    )]
    fn try_from_struct_rows_rejects_invalid_collectors(
        #[case] source: &str,
        #[case] expected: &str,
    ) {
        let input = syn::parse_str::<DeriveInput>(source).unwrap();
        let error = try_from_struct_rows_impl(&input).unwrap_err();
        assert_eq!(error.to_string(), expected);
    }

    fn implementation_name(input: &Item) -> Ident {
        let Item::Macro(item) = input else {
            panic!("expected macro item");
        };
        hidden_macro_name(item, item.ident.as_ref().unwrap())
    }

    fn identity_macro(hidden: bool) -> Item {
        let hidden_attr = hidden.then(|| quote!(#[doc(hidden)]));
        parse_quote! {
            #[doc = "Returns its argument."]
            #hidden_attr
            macro_rules! identity {
                ($value:expr) => {
                    $value
                };
            }
        }
    }

    #[test]
    fn internal_api_rejects_public_items() {
        let input = parse_quote!(
            pub fn already_public() {}
        );

        assert!(internal_api_impl(input).is_err());
    }

    #[test]
    fn attribute_errors_preserve_input() {
        let input: Item = parse_quote!(
            pub fn preserved() {}
        );
        let output = expand_attribute(input, |item| {
            Err(Error::new(item.span(), "attribute rejected item"))
        })
        .to_string();

        assert!(output.contains("pub fn preserved"));
        assert!(output.contains("compile_error"));
        assert!(output.contains("attribute rejected item"));
    }

    #[rstest]
    #[case::visible(false)]
    #[case::hidden(true)]
    fn pub_macro_generates_complete_macro_rules_api(#[case] hidden: bool) {
        let input = identity_macro(hidden);
        let implementation_name = implementation_name(&input);
        let hidden_attr = hidden.then(|| quote!(#[doc(hidden)]));
        let reexport_doc = if hidden {
            quote!(#[doc(hidden)])
        } else {
            quote!(#[doc(inline)])
        };
        let expected = quote! {
            #[doc = "Returns its argument."]
            #hidden_attr
            #[macro_export]
            #[doc(hidden)]
            macro_rules! #implementation_name {
                ($value:expr) => {
                    $value
                };
            }

            #[allow(unused_imports)]
            #reexport_doc
            pub use #implementation_name as identity;
        };

        assert_eq!(
            pub_macro_impl(input).unwrap().to_string(),
            expected.to_string()
        );
    }

    #[rstest]
    #[case::visible(false)]
    #[case::hidden(true)]
    fn internal_api_generates_complete_macro_rules_api(#[case] hidden: bool) {
        let input = identity_macro(hidden);
        let implementation_name = implementation_name(&input);
        let hidden_attr = hidden.then(|| quote!(#[doc(hidden)]));
        let reexport_doc = if hidden {
            quote!(#[doc(hidden)])
        } else {
            quote!(#[doc(inline)])
        };
        let expected = quote! {
            #[doc = "Returns its argument."]
            #hidden_attr
            #[cfg_attr(feature = "internal-api", macro_export)]
            #[doc(hidden)]
            macro_rules! #implementation_name {
                ($value:expr) => {
                    $value
                };
            }

            #[cfg(feature = "internal-api")]
            #[allow(unused_imports)]
            #reexport_doc
            pub use #implementation_name as identity;

            #[cfg(not(feature = "internal-api"))]
            #[allow(unused_imports)]
            #reexport_doc
            pub(crate) use #implementation_name as identity;
        };

        assert_eq!(
            internal_api_impl(input).unwrap().to_string(),
            expected.to_string()
        );
    }

    /// Expand `gen_schema_fields` for `input` and return the generated tokens as a string. Macro
    /// errors are embedded as `compile_error!` tokens in that string; `Err` only signals that the
    /// input itself failed to parse as a `DeriveInput`.
    fn schema_fields_tokens(input: &str) -> Result<String, String> {
        let input = syn::parse_str::<DeriveInput>(input).map_err(|e| e.to_string())?;
        let snake_case = has_schema_snake_case(&input.attrs);
        let tokens = gen_schema_fields(&input.data, input.ident.span(), snake_case)
            .unwrap_or_else(|e| e.to_compile_error());
        Ok(tokens.to_string())
    }

    #[test]
    fn test_valid_field_id_parsing() {
        let input = r#"
            struct TestStruct {
                #[field_id = 123]
                valid_field: String,

                #[field_id = 456]
                another_valid_field: i32,

                normal_field: bool,
            }
        "#;

        let tokens = schema_fields_tokens(input).unwrap();
        assert!(tokens.contains("123"));
        assert!(tokens.contains("456"));
        assert!(!tokens.contains("compile_error"));
    }

    #[rstest]
    #[case::zero("0", "0i64")]
    #[case::one("1", "1i64")]
    #[case::max("2147483647", "2147483647i64")]
    fn field_id_in_range_renders_literal(#[case] id: &str, #[case] expected: &str) {
        let input = format!("struct S {{ #[field_id = {id}] f: String }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        let needle = format!(
            "(delta_kernel :: schema :: ColumnMetadataKey :: ParquetFieldId . as_ref () , {expected})"
        );
        assert!(tokens.contains(&needle), "found: {tokens}");
    }

    #[rstest]
    #[case::negative("#[field_id = -1]")]
    #[case::overflow_i32("#[field_id = 2147483648]")]
    #[case::overflow_i64("#[field_id = 9223372036854775808]")]
    #[case::not_an_integer(r#"#[field_id = "x"]"#)]
    #[case::bare_path("#[field_id]")]
    #[case::list_form("#[field_id(1)]")]
    fn field_id_rejected(#[case] attr: &str) {
        let input = format!("struct S {{ {attr} f: String }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        assert!(
            tokens.contains("compile_error"),
            "expected rejection, found: {tokens}"
        );
    }

    #[rstest]
    // With a companion field_id, both metadata keys are emitted.
    #[case::with_field_id("#[field_id = 132]\n#[nested_field_id = 133]", true)]
    // Element id alone emits only the nested id, not ParquetFieldId.
    #[case::without_field_id("#[nested_field_id = 133]", false)]
    fn nested_field_id_on_list(#[case] attrs: &str, #[case] expect_parquet_field_id: bool) {
        let input = format!("struct S {{ {attrs}\nsplit_offsets: Option<Vec<i64>> }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        assert!(!tokens.contains("compile_error"), "found: {tokens}");
        assert!(tokens.contains("ColumnMappingNestedIds"), "found: {tokens}");
        assert!(tokens.contains("splitOffsets.element"), "found: {tokens}");
        assert!(tokens.contains("133i64"), "found: {tokens}");
        assert_eq!(
            tokens.contains("ParquetFieldId . as_ref"),
            expect_parquet_field_id,
            "found: {tokens}"
        );
    }

    #[test]
    fn schema_snake_case_keeps_field_names() {
        let input = "#[schema_snake_case] struct S { \
                     #[nested_field_id = 133] split_offsets: Vec<i64> }";
        let tokens = schema_fields_tokens(input).unwrap();
        assert!(
            tokens.contains("stringify ! (split_offsets)"),
            "found: {tokens}"
        );
        assert!(tokens.contains("split_offsets.element"), "found: {tokens}");
    }

    #[rstest]
    #[case::scalar("f: String")]
    #[case::map("f: std::collections::HashMap<String, i64>")]
    fn nested_field_id_rejected_on_non_list(#[case] field: &str) {
        let input = format!("struct S {{ #[nested_field_id = 5] {field} }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        assert!(
            tokens.contains("compile_error"),
            "expected rejection, found: {tokens}"
        );
    }

    #[test]
    fn skip_schema_excludes_field() {
        let input = r#"
            struct TestStruct {
                #[skip_schema]
                skipped: String,
                kept: i32,
            }
        "#;
        let tokens = schema_fields_tokens(input).unwrap();
        assert!(tokens.contains("kept"), "kept field must remain: {tokens}");
        assert!(
            !tokens.contains("skipped"),
            "skipped field must be absent: {tokens}"
        );
    }

    #[rstest]
    #[case::skipped(
        "#[skip_schema]",
        "TryFromStructData does not support #[skip_schema] fields"
    )]
    fn try_from_struct_data_rejects_unsupported_field(
        #[case] attribute: &str,
        #[case] expected: &str,
    ) {
        let input = format!("struct TestStruct {{ {attribute} field: String }}");
        let input = syn::parse_str::<DeriveInput>(&input).unwrap();
        let error =
            try_from_struct_data_fields(&input.data, "TryFromStructData", input.ident.span())
                .unwrap_err();
        assert_eq!(error.to_string(), expected);
    }

    #[rstest]
    #[case::hashmap("std::collections::HashMap<String, i64>")]
    #[case::option_hashmap("Option<std::collections::HashMap<String, i64>>")]
    fn allow_null_container_values_on_map(#[case] ty: &str) {
        let input = format!("struct S {{ #[allow_null_container_values] f: {ty} }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        assert!(!tokens.contains("compile_error"), "found: {tokens}");
        assert!(
            tokens.contains("get_nullable_container_struct_field"),
            "found: {tokens}"
        );
    }

    #[rstest]
    #[case::scalar("String")]
    #[case::vec("Vec<i64>")]
    fn allow_null_container_values_rejected_on_non_map(#[case] ty: &str) {
        let input = format!("struct S {{ #[allow_null_container_values] f: {ty} }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        assert!(
            tokens.contains("compile_error"),
            "expected rejection, found: {tokens}"
        );
    }

    #[rstest]
    #[case::tuple("f: (i32, i32)")]
    #[case::array("f: [i32; 4]")]
    fn non_path_field_type_rejected(#[case] field: &str) {
        let input = format!("struct S {{ {field} }}");
        let tokens = schema_fields_tokens(&input).unwrap();
        assert!(
            tokens.contains("compile_error"),
            "expected rejection, found: {tokens}"
        );
    }
}

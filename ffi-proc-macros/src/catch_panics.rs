use proc_macro2::{Span, TokenStream};
use quote::{quote, quote_spanned};
use syn::parse::Parser;
use syn::{
    Error, Expr, GenericArgument, Ident, ItemFn, PathArguments, Result, ReturnType, Signature, Type,
};

use super::validate_ffi_signature;

pub(super) fn expand(args: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let mut function: ItemFn = syn::parse2(item)?;
    let signature = &function.sig;
    validate_ffi_signature(signature)?;
    validate_extern_result(signature)?;

    let mut allocator = None;
    syn::meta::parser(|meta| {
        if !meta.path.is_ident("error_allocator") || allocator.is_some() {
            return Err(meta.error("expected one `error_allocator`"));
        }
        allocator = Some(meta.value()?.parse::<Expr>()?);
        Ok(())
    })
    .parse2(args)?;
    let allocator =
        allocator.ok_or_else(|| Error::new_spanned(signature, "missing `error_allocator`"))?;
    let Expr::Unsafe(allocator) = allocator else {
        return Err(Error::new_spanned(
            allocator,
            "expected `error_allocator = unsafe { ... }`",
        ));
    };
    let unsafe_token = allocator.unsafe_token;
    let source = allocator.block;

    let body = &function.block;
    let catch = quote_spanned!(signature.ident.span() => crate::panic::catch_panic(|| #body));
    let source_binding = Ident::new("__ffi_allocator_source", Span::mixed_site());
    let error_allocator = Ident::new("__ffi_allocator", Span::mixed_site());
    let caught = Ident::new("__ffi_result", Span::mixed_site());
    function.block = syn::parse2(quote!({
        let #error_allocator = #unsafe_token {
            let #source_binding = #source;
            crate::error::FfiAllocator::new(#source_binding)
        };
        let #caught = #catch;
        unsafe { crate::error::IntoExternResult::into_extern_result(#caught, &#error_allocator) }
    }))?;
    Ok(quote!(#function))
}

fn validate_extern_result(signature: &Signature) -> Result<()> {
    let ReturnType::Type(_, result) = &signature.output else {
        return Err(Error::new_spanned(signature, "expected `ExternResult<T>`"));
    };
    let Type::Path(path) = result.as_ref() else {
        return Err(Error::new_spanned(result, "expected `ExternResult<T>`"));
    };
    let segment = path
        .path
        .segments
        .last()
        .filter(|segment| segment.ident == "ExternResult")
        .ok_or_else(|| Error::new_spanned(result, "expected `ExternResult<T>`"))?;
    let PathArguments::AngleBracketed(args) = &segment.arguments else {
        return Err(Error::new_spanned(result, "expected `ExternResult<T>`"));
    };
    if !matches!(args.args.first(), Some(GenericArgument::Type(_))) || args.args.len() != 1 {
        return Err(Error::new_spanned(result, "expected `ExternResult<T>`"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const VALID_ALLOCATOR: &str = "error_allocator = unsafe { allocators }";

    #[rstest]
    #[case(VALID_ALLOCATOR, "fn f() -> ExternResult<()> {}", "extern")]
    #[case(
        VALID_ALLOCATOR,
        "unsafe extern \"C-unwind\" fn f() -> ExternResult<()> {}",
        "extern"
    )]
    #[case::wrong_result_name(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f() -> OtherResult<()> {}",
        "ExternResult"
    )]
    #[case(
        VALID_ALLOCATOR,
        "extern \"C\" fn f() -> ExternResult<()> {}",
        "unsafe extern"
    )]
    #[case(
        "",
        "unsafe extern \"C\" fn operation() -> ExternResult<()> {}",
        "missing"
    )]
    #[case(
        "error_allocator = unsafe { allocators }, error_allocator = unsafe { allocators }",
        "unsafe extern \"C\" fn operation() -> ExternResult<()> {}",
        "expected one"
    )]
    #[case(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f<T>() -> ExternResult<()> {}",
        "nongeneric"
    )]
    #[case::rust_fn(
        VALID_ALLOCATOR,
        "fn operation() -> KernelResult<()> { Ok(()) }",
        "extern"
    )]
    #[case(
        VALID_ALLOCATOR,
        "async unsafe extern \"C\" fn operation() -> ExternResult<()> {}",
        "synchronous"
    )]
    #[case(
        VALID_ALLOCATOR,
        "const unsafe extern \"C\" fn operation() -> ExternResult<()> {}",
        "non-const"
    )]
    #[case::variadic(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f(first: usize, ...) -> ExternResult<()> {}",
        "non-variadic"
    )]
    #[case::implicit_abi(
        VALID_ALLOCATOR,
        "unsafe extern fn f() -> ExternResult<()> {}",
        "extern"
    )]
    #[case::unknown_argument(
        "allocator = unsafe { allocators }",
        "unsafe extern \"C\" fn f() -> ExternResult<()> {}",
        "expected one"
    )]
    #[case::missing_result(VALID_ALLOCATOR, "unsafe extern \"C\" fn f() {}", "ExternResult")]
    #[case::non_path_result(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f() -> &'static ExternResult<()> {}",
        "ExternResult"
    )]
    #[case::missing_result_argument(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f() -> ExternResult {}",
        "ExternResult"
    )]
    #[case::extra_result_argument(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f() -> ExternResult<(), ()> {}",
        "ExternResult"
    )]
    #[case::non_type_result_argument(
        VALID_ALLOCATOR,
        "unsafe extern \"C\" fn f() -> ExternResult<0> {}",
        "ExternResult"
    )]
    #[case::missing_unsafe_block(
        "error_allocator = allocators",
        "unsafe extern \"C\" fn f() -> ExternResult<()> {}",
        "expected `error_allocator = unsafe { ... }`"
    )]
    fn rejects_invalid_signatures(
        #[case] args: &str,
        #[case] function: &str,
        #[case] message: &str,
    ) {
        let error = expand(args.parse().unwrap(), function.parse().unwrap()).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

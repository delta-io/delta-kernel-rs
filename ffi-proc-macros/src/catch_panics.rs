use proc_macro2::{Span, TokenStream};
use quote::{quote, quote_spanned};
use syn::parse::Parser;
use syn::{
    Error, Expr, GenericArgument, Ident, ItemFn, PathArguments, Result, ReturnType, Signature, Type,
};

pub(super) fn expand(args: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let mut allocator = None;
    syn::meta::parser(|meta| {
        if !meta.path.is_ident("error_allocator") || allocator.is_some() {
            return Err(meta.error("expected one `error_allocator`"));
        }
        allocator = Some(meta.value()?.parse::<Expr>()?);
        Ok(())
    })
    .parse2(args)?;
    let mut function: ItemFn = syn::parse2(item)?;
    let signature = &function.sig;
    if signature.asyncness.is_some() || signature.constness.is_some() {
        return Err(Error::new_spanned(
            signature,
            "expected a synchronous, non-const function",
        ));
    }

    let body = &function.block;
    let catch = quote_spanned!(signature.ident.span() => crate::panic::catch_panic(|| #body));
    let wrapper = if let Some(allocator) = allocator {
        validate_ffi_signature(signature)?;
        let error_allocator = Ident::new("__ffi_allocator", Span::mixed_site());
        let caught = Ident::new("__ffi_result", Span::mixed_site());
        quote!({
            let #error_allocator = #allocator;
            let #caught = #catch;
            unsafe { crate::error::IntoExternResult::into_extern_result(#caught, &#error_allocator) }
        })
    } else {
        if signature.abi.is_some() {
            return Err(Error::new_spanned(signature, "missing `error_allocator`"));
        }
        if matches!(signature.output, ReturnType::Default) {
            return Err(Error::new_spanned(
                signature,
                "expected a `Result` return type",
            ));
        }
        quote!({ #catch })
    };
    function.block = syn::parse2(wrapper)?;
    Ok(quote!(#function))
}

fn validate_ffi_signature(signature: &Signature) -> Result<()> {
    if signature.unsafety.is_none()
        || signature
            .abi
            .as_ref()
            .and_then(|abi| abi.name.as_ref())
            .map(|name| name.value())
            != Some("C".into())
        || !signature.generics.params.is_empty()
        || signature.variadic.is_some()
    {
        return Err(Error::new_spanned(
            signature,
            "expected a nongeneric `unsafe extern \"C\"` function",
        ));
    }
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

    #[rstest]
    #[case("error_allocator = ()", "fn f() -> ExternResult<()> {}", "extern")]
    #[case(
        "error_allocator = ()",
        "unsafe extern \"C-unwind\" fn f() -> ExternResult<()> {}",
        "extern"
    )]
    #[case(
        "error_allocator = ()",
        "unsafe extern \"C\" fn f() -> usize {}",
        "ExternResult"
    )]
    #[case(
        "error_allocator = ()",
        "extern \"C\" fn f() -> ExternResult<()> {}",
        "unsafe"
    )]
    #[case("", "extern \"C\" fn f() -> ExternResult<()> {}", "missing")]
    #[case(
        "error_allocator = (), error_allocator = ()",
        "extern \"C\" fn f() -> ExternResult<()> {}",
        "one"
    )]
    #[case(
        "error_allocator = ()",
        "unsafe extern \"C\" fn f<T>() -> ExternResult<()> {}",
        "nongeneric"
    )]
    #[case("", "fn operation() {}", "`Result` return type")]
    #[case("", "async fn operation() -> KernelResult<()> {}", "synchronous")]
    #[case("", "const fn operation() -> KernelResult<()> {}", "non-const")]
    fn rejects_invalid_signatures(
        #[case] args: &str,
        #[case] function: &str,
        #[case] message: &str,
    ) {
        let error = expand(args.parse().unwrap(), function.parse().unwrap()).unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

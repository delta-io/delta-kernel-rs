use rustc_hir::def_id::DefId;
use rustc_lexer::{FrontmatterAllowed, TokenKind, tokenize};
use rustc_lint::{LateContext, LintContext};
use rustc_middle::ty;
use rustc_span::{Span, Symbol};

pub(super) fn is_kernel_item(cx: &LateContext<'_>, def_id: DefId, path: &str) -> bool {
    is_crate_item(cx, def_id, "delta_kernel", path)
}

pub(super) fn is_crate_item(
    cx: &LateContext<'_>,
    def_id: DefId,
    crate_name: &str,
    path: &str,
) -> bool {
    if cx.tcx.crate_name(def_id.krate).as_str() != crate_name {
        return false;
    }
    let definition = cx.tcx.def_path(def_id);
    let expected: Vec<_> = path.split("::").collect();
    definition.data.len() == expected.len()
        && definition
            .data
            .iter()
            .zip(expected)
            .all(|(component, expected)| {
                component
                    .data
                    .get_opt_name()
                    .is_some_and(|actual| actual.as_str() == expected)
            })
}

pub(super) fn is_kernel_method(
    cx: &LateContext<'_>,
    def_id: DefId,
    self_type: &str,
    name: &str,
) -> bool {
    if cx
        .tcx
        .opt_item_name(def_id)
        .is_none_or(|item| item.as_str() != name)
    {
        return false;
    }
    let Some(impl_id) = cx.tcx.inherent_impl_of_assoc(def_id) else {
        return false;
    };
    let ty::Adt(adt, _) = cx
        .tcx
        .type_of(impl_id)
        .instantiate_identity()
        .skip_norm_wip()
        .kind()
    else {
        return false;
    };
    is_kernel_item(cx, adt.did(), self_type)
}

// Macro and attribute inputs can keep authored spans without providing statement scope.
pub(super) fn in_macro_argument(
    cx: &LateContext<'_>,
    invocation: Span,
    targets: [Span; 2],
) -> bool {
    let file = cx.sess().source_map().lookup_source_file(invocation.lo());
    let Some(source) = file.src.as_ref() else {
        return true;
    };
    let mut ranges = Vec::new();
    for span in targets {
        let Some(start) = span.lo().0.checked_sub(file.start_pos.0) else {
            return true;
        };
        let Some(end) = span.hi().0.checked_sub(file.start_pos.0) else {
            return true;
        };
        if end as usize > source.len() {
            return true;
        }
        ranges.push((start as usize, end as usize));
    }
    let mut groups = Vec::new();
    let mut offset = 0;
    let mut identifier = false;
    let mut macro_bang = false;
    let mut attribute_prefix = false;
    for token in tokenize(source, FrontmatterAllowed::No) {
        let start = offset;
        offset += token.len as usize;
        if matches!(
            token.kind,
            TokenKind::Whitespace | TokenKind::LineComment { .. } | TokenKind::BlockComment { .. }
        ) {
            continue;
        }
        match token.kind {
            TokenKind::OpenParen | TokenKind::OpenBrace | TokenKind::OpenBracket => {
                let input =
                    macro_bang || (token.kind == TokenKind::OpenBracket && attribute_prefix);
                groups.push((token.kind, input.then_some(offset)));
            }
            TokenKind::CloseParen | TokenKind::CloseBrace | TokenKind::CloseBracket => {
                let Some((opening, macro_start)) = groups.pop() else {
                    return true;
                };
                if !matches!(
                    (opening, token.kind),
                    (TokenKind::OpenParen, TokenKind::CloseParen)
                        | (TokenKind::OpenBrace, TokenKind::CloseBrace)
                        | (TokenKind::OpenBracket, TokenKind::CloseBracket)
                ) {
                    return true;
                }
                if macro_start
                    .is_some_and(|low| ranges.iter().any(|&(a, b)| low <= a && b <= start))
                {
                    return true;
                }
            }
            _ => {}
        }
        macro_bang = token.kind == TokenKind::Bang && identifier;
        attribute_prefix =
            token.kind == TokenKind::Pound || (attribute_prefix && token.kind == TokenKind::Bang);
        identifier = token.kind == TokenKind::RawIdent
            || (token.kind == TokenKind::Ident
                && !Symbol::intern(&source[start..offset]).is_reserved(|| invocation.edition()));
    }
    false
}

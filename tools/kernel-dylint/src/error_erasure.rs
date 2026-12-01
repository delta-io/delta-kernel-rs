use rustc_errors::DiagDecorator;
use rustc_hir::def_id::DefId;
use rustc_hir::{Expr, ExprKind, Node};
use rustc_lexer::{FrontmatterAllowed, TokenKind, tokenize};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::ty;
use rustc_session::{declare_lint, declare_lint_pass};
use rustc_span::{Span, Symbol, sym};

use crate::called_function;

declare_lint! {
    /// Review explicit Result-to-Option conversions inside filter_map callbacks.
    pub KERNEL_FILTER_MAP_ERROR_ERASURE,
    Warn,
    "review whether discarding errors in a filter_map closure is intentional"
}

declare_lint_pass!(KernelErrorErasure => [KERNEL_FILTER_MAP_ERROR_ERASURE]);

pub(super) fn register(store: &mut LintStore) {
    store.register_lints(&[KERNEL_FILTER_MAP_ERROR_ERASURE]);
    store.register_late_lint_pass(Box::new(|_| Box::new(KernelErrorErasure)));
}

impl<'tcx> LateLintPass<'tcx> for KernelErrorErasure {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        if expr.span.from_expansion()
            || !function(cx, expr).is_some_and(|method| result_ok(cx, method))
        {
            return;
        }
        let owner = cx.tcx.hir_enclosing_body_owner(expr.hir_id);
        let Node::Expr(callback) = cx.tcx.hir_node_by_def_id(owner) else {
            return;
        };
        if !matches!(callback.kind, ExprKind::Closure(_)) || callback.span.from_expansion() {
            return;
        }
        let Node::Expr(invocation) = cx.tcx.parent_hir_node(callback.hir_id) else {
            return;
        };
        let (ExprKind::MethodCall(_, _, [argument], _) | ExprKind::Call(_, [_, argument])) =
            invocation.kind
        else {
            return;
        };
        if invocation.span.from_expansion()
            || argument.hir_id != callback.hir_id
            || !function(cx, invocation).is_some_and(|method| iterator_filter_map(cx, method))
            || in_macro_argument(cx, invocation.span, [expr.span, callback.span])
        {
            return;
        }
        let diagnostic = DiagDecorator(|diag| {
            diag.primary_message("Review whether discarding this error is intentional");
            diag.note("Result::ok converts an error to None inside this filter_map callback; intentional best-effort filtering is valid");
            diag.help("handle or propagate errors when needed; for intentional filtering, use a narrow cfg_attr(dylint_lib = \"kernel_dylint\", allow(kernel_filter_map_error_erasure, reason = \"...\")) and register that cfg in Cargo");
        });
        cx.tcx.emit_node_span_lint(
            KERNEL_FILTER_MAP_ERROR_ERASURE,
            expr.hir_id,
            expr.span,
            diagnostic,
        );
    }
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

fn function(cx: &LateContext<'_>, expr: &Expr<'_>) -> Option<DefId> {
    match expr.kind {
        ExprKind::Call(callee, _) => called_function(cx, callee),
        ExprKind::MethodCall(..) => cx.typeck_results().type_dependent_def_id(expr.hir_id),
        _ => None,
    }
}

fn result_ok(cx: &LateContext<'_>, method: DefId) -> bool {
    cx.tcx.opt_item_name(method).is_some_and(|name| name.as_str() == "ok")
        && cx.tcx.inherent_impl_of_assoc(method).is_some_and(|owner| {
            matches!(cx.tcx.type_of(owner).instantiate_identity().skip_norm_wip().kind(), ty::Adt(adt, _) if cx.tcx.is_diagnostic_item(sym::Result, adt.did()))
        })
}

fn iterator_filter_map(cx: &LateContext<'_>, method: DefId) -> bool {
    let method = cx.tcx.trait_item_of(method).unwrap_or(method);
    cx.tcx
        .opt_item_name(method)
        .is_some_and(|name| name.as_str() == "filter_map")
        && cx.tcx.trait_of_assoc(method) == cx.tcx.lang_items().iterator_trait()
}

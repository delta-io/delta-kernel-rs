#![feature(rustc_private)]

extern crate rustc_errors;
extern crate rustc_hir;
extern crate rustc_lint;
extern crate rustc_middle;
extern crate rustc_session;
extern crate rustc_span;

use rustc_errors::DiagDecorator;
use rustc_hir::def_id::DefId;
use rustc_hir::{Expr, ExprKind};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::ty::{self, TyCtxt};
use rustc_session::{Session, declare_lint, declare_lint_pass};
use rustc_span::{Symbol, sym};

dylint_linting::dylint_library!();

declare_lint! {
    /// Preserves an existing KernelError instead of converting it to text.
    pub KERNEL_LOSSY_ERROR_CONVERSION,
    Warn,
    "stringifying a KernelError to construct a generic error"
}

declare_lint_pass!(KernelLossyErrorConversion => [KERNEL_LOSSY_ERROR_CONVERSION]);

/// Registers the opt-in Kernel error lint with the Dylint driver.
#[unsafe(no_mangle)]
pub fn register_lints(_session: &Session, store: &mut LintStore) {
    store.register_lints(&[KERNEL_LOSSY_ERROR_CONVERSION]);
    store.register_late_lint_pass(Box::new(|_| Box::new(KernelLossyErrorConversion)));
}

impl<'tcx> LateLintPass<'tcx> for KernelLossyErrorConversion {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        let ExprKind::Call(callee, [message]) = expr.kind else {
            return;
        };
        let ExprKind::MethodCall(method, source, [], _) = message.kind else {
            return;
        };
        if expr.span.from_expansion() || method.ident.name != sym::to_string {
            return;
        }

        let tcx = cx.tcx;
        let typeck = cx.typeck_results();
        let ty::FnDef(constructor, _) = *typeck.expr_ty(callee).kind() else {
            return;
        };
        if tcx
            .opt_item_name(constructor)
            .is_none_or(|name| name.as_str() != "generic")
        {
            return;
        }
        let Some(implementation) = tcx.inherent_impl_of_assoc(constructor) else {
            return;
        };
        let error_type = tcx
            .type_of(implementation)
            .instantiate_identity()
            .skip_norm_wip();
        let ty::Adt(error, _) = *error_type.kind() else {
            return;
        };
        if typeck.expr_ty(source) != error_type
            || tcx.crate_name(error.did().krate).as_str() != "delta_kernel"
            || !has_path(tcx, error.did(), &["error", "KernelError"])
        {
            return;
        }
        if !typeck
            .type_dependent_def_id(message.hir_id)
            .and_then(|method| tcx.trait_of_assoc(method))
            .is_some_and(|trait_id| tcx.is_diagnostic_item(Symbol::intern("ToString"), trait_id))
        {
            return;
        }

        cx.emit_span_lint(
            KERNEL_LOSSY_ERROR_CONVERSION,
            expr.span,
            DiagDecorator(|diag| {
                diag.primary_message(
                    "KernelError is converted to text and rewrapped as a generic error",
                );
                diag.help("propagate the original KernelError instead");
            }),
        );
    }
}

fn has_path(tcx: TyCtxt<'_>, item: DefId, expected: &[&str]) -> bool {
    let path = tcx.def_path(item);
    path.data.len() == expected.len()
        && path.data.iter().zip(expected).all(|(part, expected)| {
            part.data
                .get_opt_name()
                .is_some_and(|name| name.as_str() == *expected)
        })
}

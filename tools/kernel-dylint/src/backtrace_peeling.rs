use rustc_ast::{BindingMode, LitKind, Mutability};
use rustc_errors::DiagDecorator;
use rustc_hir::def::{DefKind, Res};
use rustc_hir::def_id::{DefId, LocalDefId};
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{
    Block, Expr, ExprKind, HirId, LoopSource, MatchSource, Node, Pat, PatKind, QPath, StmtKind,
    UnOp,
};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::hir::nested_filter;
use rustc_middle::ty::{self, Ty};
use rustc_session::{declare_lint, declare_lint_pass};
use rustc_span::Span;

use crate::error_erasure::in_macro_argument;
use crate::policies::in_test_scope;
use crate::{is_kernel_item, is_kernel_method};

declare_lint! {
    /// Review test-only manual backtrace peeling before borrowed error-kind assertions.
    pub KERNEL_MANUAL_BACKTRACE_PEEL,
    Warn,
    "consider without_backtrace for underlying KernelError classification in tests"
}

declare_lint_pass!(KernelBacktracePeeling => [KERNEL_MANUAL_BACKTRACE_PEEL]);

pub(super) fn register(store: &mut LintStore) {
    store.register_lints(&[KERNEL_MANUAL_BACKTRACE_PEEL]);
    store.register_late_lint_pass(Box::new(|_| Box::new(KernelBacktracePeeling)));
}

impl<'tcx> LateLintPass<'tcx> for KernelBacktracePeeling {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        if !eligible_scope(cx, expr.hir_id) || expr.span.from_expansion() {
            return;
        }
        let ExprKind::Match(value, [wrapped, identity], MatchSource::Normal) = expr.kind else {
            return;
        };
        if wrapped.guard.is_some()
            || identity.guard.is_some()
            || !owned_error(cx, value)
            || local_id(value).is_none()
        {
            return;
        }
        let Some(source) = wrapped_source(cx, wrapped.pat) else {
            return;
        };
        let ExprKind::Unary(UnOp::Deref, unboxed) = pure_expression(wrapped.body).kind else {
            return;
        };
        let Some(other) = plain_binding(identity.pat, BindingMode::NONE) else {
            return;
        };
        if local_id(unboxed) != Some(source)
            || local_id(pure_expression(identity.body)) != Some(other)
        {
            return;
        }
        let Node::LetStmt(local) = cx.tcx.parent_hir_node(expr.hir_id) else {
            return;
        };
        let Some(binding) = plain_binding(local.pat, BindingMode::NONE) else {
            return;
        };
        if local.ty.is_some()
            || local.els.is_some()
            || local.span.from_expansion()
            || in_macro_argument(cx, expr.span, [expr.span, local.pat.span])
            || !only_classifications(cx, binding, None)
        {
            return;
        }
        emit(cx, expr.span);
    }

    fn check_block(&mut self, cx: &LateContext<'tcx>, block: &'tcx Block<'tcx>) {
        if block.span.from_expansion() || !eligible_scope(cx, block.hir_id) {
            return;
        }
        for pair in block.stmts.windows(2) {
            let StmtKind::Let(local) = pair[0].kind else {
                continue;
            };
            let Some(binding) = plain_binding(local.pat, BindingMode::MUT) else {
                continue;
            };
            let Some(initializer) = local.init else {
                continue;
            };
            let ExprKind::AddrOf(_, Mutability::Not, owner) = initializer.kind else {
                continue;
            };
            if local.ty.is_some()
                || local.els.is_some()
                || !owned_error(cx, owner)
                || local_id(owner).is_none()
            {
                continue;
            }
            let (StmtKind::Expr(iteration) | StmtKind::Semi(iteration)) = pair[1].kind else {
                continue;
            };
            if local.span.from_expansion()
                || iteration.span.from_expansion()
                || !peeling_loop(cx, iteration, binding)
                || in_macro_argument(cx, iteration.span, [local.span, iteration.span])
                || !only_classifications(cx, binding, Some(iteration.hir_id))
            {
                continue;
            }
            emit(cx, local.span.to(iteration.span));
        }
    }
}

fn eligible_scope(cx: &LateContext<'_>, id: HirId) -> bool {
    let owner = cx.tcx.hir_enclosing_body_owner(id);
    matches!(cx.tcx.def_kind(owner), DefKind::Fn | DefKind::AssocFn)
        && in_test_scope(cx, id)
        && !is_kernel_method(
            cx,
            owner.to_def_id(),
            "error::KernelError",
            "without_backtrace",
        )
}

fn owned_error(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    kernel_error(cx, cx.typeck_results().expr_ty(expr))
}

fn kernel_error(cx: &LateContext<'_>, ty: Ty<'_>) -> bool {
    matches!(ty.kind(), ty::Adt(adt, _) if is_kernel_item(cx, adt.did(), "error::KernelError"))
}

fn local_id(expr: &Expr<'_>) -> Option<HirId> {
    match expr.kind {
        ExprKind::Path(QPath::Resolved(_, path)) => match path.res {
            Res::Local(id) => Some(id),
            _ => None,
        },
        _ => None,
    }
}

fn plain_binding(pat: &Pat<'_>, expected: BindingMode) -> Option<HirId> {
    match pat.kind {
        PatKind::Binding(mode, id, _, None) if mode == expected => Some(id),
        _ => None,
    }
}

fn variant(cx: &LateContext<'_>, pat: &Pat<'_>) -> Option<DefId> {
    let (PatKind::Struct(path, ..) | PatKind::TupleStruct(path, ..)) = &pat.kind else {
        return None;
    };
    let definition = cx.qpath_res(path, pat.hir_id).opt_def_id()?;
    let variant = match cx.tcx.def_kind(definition) {
        DefKind::Variant => definition,
        DefKind::Ctor(..) => cx.tcx.parent(definition),
        _ => return None,
    };
    is_kernel_item(cx, cx.tcx.parent(variant), "error::KernelError").then_some(variant)
}

fn wrapped_source(cx: &LateContext<'_>, pat: &Pat<'_>) -> Option<HirId> {
    let PatKind::Struct(_, [field], _) = pat.kind else {
        return None;
    };
    if field.ident.name.as_str() != "source"
        || !variant(cx, pat).is_some_and(|id| cx.tcx.item_name(id).as_str() == "Backtraced")
    {
        return None;
    }
    plain_binding(field.pat, BindingMode::NONE)
}

fn pure_expression<'tcx>(mut expr: &'tcx Expr<'tcx>) -> &'tcx Expr<'tcx> {
    while let ExprKind::Block(block, None) = expr.kind
        && block.stmts.is_empty()
        && let Some(tail) = block.expr
    {
        expr = tail;
    }
    expr
}

fn only_expression<'tcx>(block: &'tcx Block<'tcx>) -> Option<&'tcx Expr<'tcx>> {
    match (block.stmts, block.expr) {
        ([], Some(expr)) => Some(expr),
        ([stmt], None) => match stmt.kind {
            StmtKind::Expr(expr) | StmtKind::Semi(expr) => Some(expr),
            _ => None,
        },
        _ => None,
    }
}

fn peeling_loop(cx: &LateContext<'_>, expr: &Expr<'_>, binding: HirId) -> bool {
    let ExprKind::Loop(body, None, LoopSource::While, _) = expr.kind else {
        return false;
    };
    let Some(condition) = only_expression(body) else {
        return false;
    };
    let ExprKind::If(condition, then, Some(otherwise)) = condition.kind else {
        return false;
    };
    let ExprKind::Let(matched) = condition.kind else {
        return false;
    };
    let Some(source) = wrapped_source(cx, matched.pat) else {
        return false;
    };
    let ExprKind::Block(failure, None) = otherwise.kind else {
        return false;
    };
    if local_id(matched.init) != Some(binding)
        || !only_expression(failure).is_some_and(|expr| matches!(expr.kind, ExprKind::Break(..)))
    {
        return false;
    }
    let ExprKind::Block(body, None) = then.kind else {
        return false;
    };
    let Some(assignment) = only_expression(body) else {
        return false;
    };
    matches!(assignment.kind, ExprKind::Assign(target, value, _) if local_id(target) == Some(binding) && local_id(value) == Some(source))
}

fn only_classifications(cx: &LateContext<'_>, binding: HirId, omit: Option<HirId>) -> bool {
    let owner = cx.tcx.hir_enclosing_body_owner(binding);
    let mut uses = Classifications {
        cx,
        owner,
        binding,
        omit,
        safe: true,
        seen: false,
    };
    uses.visit_body(cx.tcx.hir_body_owned_by(owner));
    uses.safe && uses.seen
}

struct Classifications<'a, 'tcx> {
    cx: &'a LateContext<'tcx>,
    owner: LocalDefId,
    binding: HirId,
    omit: Option<HirId>,
    safe: bool,
    seen: bool,
}

impl<'tcx> Visitor<'tcx> for Classifications<'_, 'tcx> {
    type NestedFilter = nested_filter::OnlyBodies;

    fn maybe_tcx(&mut self) -> Self::MaybeTyCtxt {
        self.cx.tcx
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        if self.omit == Some(expr.hir_id) {
            return;
        }
        if local_id(expr) == Some(self.binding) {
            self.seen = true;
            self.safe &= self.cx.tcx.hir_enclosing_body_owner(expr.hir_id) == self.owner
                && kind_classification(self.cx, expr);
        }
        intravisit::walk_expr(self, expr);
    }
}

fn kind_classification(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    let Node::Expr(parent) = cx.tcx.parent_hir_node(expr.hir_id) else {
        return false;
    };
    let ExprKind::Match(value, [kind, fallback], MatchSource::Normal) = parent.kind else {
        return false;
    };
    value.hir_id == expr.hir_id
        && kind.guard.is_none()
        && fallback.guard.is_none()
        && classification_pattern(cx, kind.pat)
        && matches!(fallback.pat.kind, PatKind::Wild)
        && matches!(kind.body.kind, ExprKind::Lit(lit) if lit.node == LitKind::Bool(true))
        && matches!(fallback.body.kind, ExprKind::Lit(lit) if lit.node == LitKind::Bool(false))
}

fn classification_pattern(cx: &LateContext<'_>, pat: &Pat<'_>) -> bool {
    if let PatKind::Or(patterns) = pat.kind {
        return patterns.iter().all(|pat| classification_pattern(cx, pat));
    }
    if !variant(cx, pat).is_some_and(|id| cx.tcx.item_name(id).as_str() != "Backtraced") {
        return false;
    }
    match pat.kind {
        PatKind::TupleStruct(_, fields, _) => {
            fields.iter().all(|pat| matches!(pat.kind, PatKind::Wild))
        }
        PatKind::Struct(_, fields, _) => fields
            .iter()
            .all(|field| matches!(field.pat.kind, PatKind::Wild)),
        _ => false,
    }
}

fn emit(cx: &LateContext<'_>, span: Span) {
    let diagnostic = DiagDecorator(|diag| {
        diag.primary_message("this test manually peels KernelError backtrace wrappers before classifying an error kind");
        diag.help("consider borrowing the original error with without_backtrace() when recursive normalization is intended for classification");
        diag.note("without_backtrace removes every wrapper; deliberate one-layer or wrapper-depth assertions remain valid, and ownership and drop timing still need review");
    });
    cx.emit_span_lint(KERNEL_MANUAL_BACKTRACE_PEEL, span, diagnostic);
}

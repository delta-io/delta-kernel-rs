use rustc_ast::{BindingMode, Mutability};
use rustc_errors::DiagDecorator;
use rustc_hir::def::{DefKind, Res};
use rustc_hir::def_id::DefId;
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{
    Block, Expr, ExprKind, HirId, LoopSource, MatchSource, PatKind, QPath, Stmt, StmtKind,
    StructTailExpr,
};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::hir::nested_filter;
use rustc_middle::ty;
use rustc_session::{declare_lint, declare_lint_pass};
use rustc_span::sym;

use crate::called_function;

declare_lint! {
    /// Review a fresh-vector collection from an existing borrowed iterator before its final move.
    pub KERNEL_MANUAL_BY_REF_COLLECT,
    Warn,
    "consider collect or try_collect for a fresh Vec filled from Iterator::by_ref and then moved"
}

declare_lint_pass!(KernelManualCollect => [KERNEL_MANUAL_BY_REF_COLLECT]);

pub(super) fn register(store: &mut LintStore) {
    store.register_lints(&[KERNEL_MANUAL_BY_REF_COLLECT]);
    store.register_late_lint_pass(Box::new(|_| Box::new(KernelManualCollect)));
}

impl<'tcx> LateLintPass<'tcx> for KernelManualCollect {
    fn check_block(&mut self, cx: &LateContext<'tcx>, block: &'tcx Block<'tcx>) {
        if block.span.from_expansion()
            || block.targeted_by_break
            || !matches!(
                cx.tcx
                    .def_kind(cx.tcx.hir_enclosing_body_owner(block.hir_id)),
                DefKind::Fn | DefKind::AssocFn
            )
        {
            return;
        }
        for (index, pair) in block.stmts.windows(2).enumerate() {
            check_collection(cx, block, index, &pair[0], &pair[1]);
        }
    }
}

fn check_collection<'tcx>(
    cx: &LateContext<'tcx>,
    block: &'tcx Block<'tcx>,
    index: usize,
    declaration: &'tcx Stmt<'tcx>,
    iteration: &'tcx Stmt<'tcx>,
) {
    let StmtKind::Let(local) = declaration.kind else {
        return;
    };
    let PatKind::Binding(BindingMode::MUT, vector, _, None) = local.pat.kind else {
        return;
    };
    // Forwarded macro arguments can retain authored spans, so also omit apparent macro syntax.
    if declaration.span.from_expansion()
        || iteration.span.from_expansion()
        || cx
            .sess()
            .source_map()
            .span_to_snippet(declaration.span.to(iteration.span))
            .ok()
            .is_none_or(|source| {
                source
                    .split('!')
                    .skip(1)
                    .any(|after| after.trim_start().starts_with(['(', '[', '{']))
            })
        || local.els.is_some()
        || local.init.is_none_or(|init| !fresh_vec(cx, init))
        || block
            .expr
            .is_none_or(|tail| !returned_vec(cx, tail, vector))
    {
        return;
    }
    let mut later_uses = LocalUses {
        tcx: cx.tcx,
        binding: vector,
        found: false,
    };
    for statement in &block.stmts[index + 2..] {
        later_uses.visit_stmt(statement);
    }
    if later_uses.found {
        return;
    }
    let StmtKind::Expr(iteration_expr) = iteration.kind else {
        return;
    };
    let Some((item, body)) = by_ref_loop(cx, iteration_expr) else {
        return;
    };
    let Some(push) = only_expression(body) else {
        return;
    };
    let ExprKind::MethodCall(_, receiver, [value], _) = push.kind else {
        return;
    };
    if push.span.from_expansion()
        || !local_path(receiver, vector)
        || !cx
            .typeck_results()
            .type_dependent_def_id(push.hir_id)
            .is_some_and(|method| vec_method(cx, method, "push"))
    {
        return;
    }
    let fallible = result_item(cx, value, item);
    if !fallible
        && !scalar_mapping(cx, value, item).is_some_and(|uses| uses > 0)
        && !local_path(value, item)
    {
        return;
    }
    cx.emit_span_lint(
            KERNEL_MANUAL_BY_REF_COLLECT,
            iteration.span,
            DiagDecorator(|diag| {
                diag.primary_message("this loop only collects an existing borrowed iterator into a fresh Vec before its final move");
                if fallible {
                    diag.help("consider iterator.by_ref().try_collect()? with itertools::Itertools, preserving the original Result error conversion");
                } else if local_path(value, item) {
                    diag.help("consider iterator.by_ref().collect::<Vec<_>>()");
                } else {
                    diag.help("consider iterator.by_ref().map(|item| scalar_expression).collect::<Vec<_>>()");
                }
                diag.note("review borrowing, allocation behavior, evaluation and drop order, and error propagation before rewriting; no automatic edit is provided");
            }),
        );
}

fn fresh_vec(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    if expr.span.from_expansion() || !is_vec(cx, expr) {
        return false;
    }
    let ExprKind::Call(callee, []) = expr.kind else {
        return false;
    };
    let Some(function) = called_function(cx, callee) else {
        return false;
    };
    vec_method(cx, function, "new")
        || (cx
            .tcx
            .opt_item_name(function)
            .is_some_and(|name| name.as_str() == "default")
            && cx
                .tcx
                .trait_of_assoc(cx.tcx.trait_item_of(function).unwrap_or(function))
                .is_some_and(|id| cx.tcx.is_diagnostic_item(sym::Default, id)))
}

fn is_vec(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    let ty::Adt(adt, args) = cx.typeck_results().expr_ty(expr).kind() else {
        return false;
    };
    cx.tcx.is_diagnostic_item(sym::Vec, adt.did())
        && matches!(args.type_at(1).kind(), ty::Adt(allocator, _) if Some(allocator.did()) == cx.tcx.lang_items().global_alloc_ty())
}

fn vec_method(cx: &LateContext<'_>, method: DefId, name: &str) -> bool {
    cx.tcx.opt_item_name(method).is_some_and(|item| item.as_str() == name)
        && cx.tcx.inherent_impl_of_assoc(method).is_some_and(|owner| {
            matches!(cx.tcx.type_of(owner).instantiate_identity().skip_norm_wip().kind(), ty::Adt(adt, _) if cx.tcx.is_diagnostic_item(sym::Vec, adt.did()))
        })
}

fn returned_vec<'tcx>(cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>, vector: HirId) -> bool {
    if expr.span.from_expansion() {
        return false;
    }
    if local_path(expr, vector) {
        return true;
    }
    if let ExprKind::Struct(_, fields, StructTailExpr::None) = expr.kind {
        let mut direct_moves = 0;
        for field in fields {
            if local_path(field.expr, vector) {
                direct_moves += 1;
            } else {
                let mut uses = LocalUses {
                    tcx: cx.tcx,
                    binding: vector,
                    found: false,
                };
                uses.visit_expr(field.expr);
                if uses.found {
                    return false;
                }
            }
        }
        return direct_moves == 1;
    }
    let ExprKind::Call(callee, [value]) = expr.kind else {
        return false;
    };
    returned_vec(cx, value, vector)
        && called_function(cx, callee).is_some_and(|ctor| {
            Some(cx.tcx.parent(ctor)) == cx.tcx.lang_items().result_ok_variant()
        })
}

struct LocalUses<'tcx> {
    tcx: ty::TyCtxt<'tcx>,
    binding: HirId,
    found: bool,
}

impl<'tcx> Visitor<'tcx> for LocalUses<'tcx> {
    type NestedFilter = nested_filter::OnlyBodies;

    fn maybe_tcx(&mut self) -> Self::MaybeTyCtxt {
        self.tcx
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        if matches!(expr.kind, ExprKind::Path(QPath::Resolved(_, path)) if path.res == Res::Local(self.binding))
        {
            self.found = true;
        }
        intravisit::walk_expr(self, expr);
    }
}

fn by_ref_loop<'tcx>(
    cx: &LateContext<'tcx>,
    expr: &'tcx Expr<'tcx>,
) -> Option<(HirId, &'tcx Block<'tcx>)> {
    let ExprKind::DropTemps(expr) = expr.kind else {
        return None;
    };
    let ExprKind::Match(into_iter, [arm], MatchSource::ForLoopDesugar) = expr.kind else {
        return None;
    };
    let ExprKind::Call(callee, [source]) = into_iter.kind else {
        return None;
    };
    if called_function(cx, callee) != cx.tcx.lang_items().into_iter_fn()
        || !borrowed_iterator(cx, source)
    {
        return None;
    }
    let ExprKind::Loop(body, None, LoopSource::ForLoop, _) = arm.body.kind else {
        return None;
    };
    let ExprKind::Match(_, [_, some], MatchSource::ForLoopDesugar) = only_expression(body)?.kind
    else {
        return None;
    };
    let PatKind::Struct(_, [field], _) = some.pat.kind else {
        return None;
    };
    let PatKind::Binding(BindingMode::NONE, item, _, None) = field.pat.kind else {
        return None;
    };
    let ExprKind::Block(body, None) = some.body.kind else {
        return None;
    };
    (!field.pat.span.from_expansion() && !body.targeted_by_break).then_some((item, body))
}

fn borrowed_iterator(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    if expr.span.from_expansion() {
        return false;
    }
    let (method, receiver) = match expr.kind {
        ExprKind::MethodCall(_, receiver, [], _) => (
            cx.typeck_results().type_dependent_def_id(expr.hir_id),
            receiver,
        ),
        ExprKind::Call(callee, [receiver]) => (called_function(cx, callee), receiver),
        _ => return false,
    };
    let receiver = match receiver.kind {
        ExprKind::AddrOf(_, Mutability::Mut, receiver) => receiver,
        _ => receiver,
    };
    matches!(receiver.kind, ExprKind::Path(QPath::Resolved(_, path)) if matches!(path.res, Res::Local(_)))
        && !receiver.span.from_expansion()
        && method.is_some_and(|method| {
            let method = cx.tcx.trait_item_of(method).unwrap_or(method);
            cx.tcx
                .opt_item_name(method)
                .is_some_and(|name| name.as_str() == "by_ref")
                && cx.tcx.trait_of_assoc(method) == cx.tcx.lang_items().iterator_trait()
        })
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

fn local_path(expr: &Expr<'_>, binding: HirId) -> bool {
    !expr.span.from_expansion()
        && matches!(expr.kind, ExprKind::Path(QPath::Resolved(_, path)) if path.res == Res::Local(binding))
}

fn result_item(cx: &LateContext<'_>, expr: &Expr<'_>, item: HirId) -> bool {
    if expr.span.from_expansion() {
        return false;
    }
    let ExprKind::Match(branch, _, MatchSource::TryDesugar(_)) = expr.kind else {
        return false;
    };
    let ExprKind::Call(callee, [value]) = branch.kind else {
        return false;
    };
    local_path(value, item)
        && called_function(cx, callee) == cx.tcx.lang_items().branch_fn()
        && matches!(cx.typeck_results().expr_ty(value).kind(), ty::Adt(adt, _) if cx.tcx.is_diagnostic_item(sym::Result, adt.did()))
}

fn scalar_mapping(cx: &LateContext<'_>, expr: &Expr<'_>, item: HirId) -> Option<usize> {
    if expr.span.from_expansion()
        || !matches!(
            cx.typeck_results().expr_ty(expr).kind(),
            ty::Bool | ty::Char | ty::Int(_) | ty::Uint(_) | ty::Float(_)
        )
    {
        return None;
    }
    match expr.kind {
        ExprKind::Path(_) => local_path(expr, item).then_some(1),
        ExprKind::Lit(_) => Some(0),
        ExprKind::Binary(_, left, right) => {
            Some(scalar_mapping(cx, left, item)? + scalar_mapping(cx, right, item)?)
        }
        ExprKind::Unary(_, value) | ExprKind::Cast(value, _) => scalar_mapping(cx, value, item),
        _ => None,
    }
}

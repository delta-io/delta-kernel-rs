use rustc_errors::DiagDecorator;
use rustc_hir::attrs::CfgEntry;
use rustc_hir::def::Res;
use rustc_hir::def_id::LOCAL_CRATE;
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{Expr, ExprKind, HirId, ItemKind, Node, PatKind, QPath, find_attr};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::hir::nested_filter;
use rustc_middle::ty::{self, Ty, TyCtxt};
use rustc_session::{declare_lint, declare_lint_pass};
use rustc_span::sym;

use crate::{called_function, is_crate_item, is_kernel_item, is_kernel_method};

declare_lint! {
    /// Review an unused named task handle that would detach when its scope ends.
    pub KERNEL_UNUSED_TASK_HANDLE,
    Warn,
    "review unused underscore-named Tokio JoinHandle bindings"
}

declare_lint! {
    /// Keep engine-independent Kernel code independent of concrete Arrow data.
    pub KERNEL_ENGINE_DATA_OPACITY,
    Warn,
    "use EngineData visitors outside the Arrow backend and test modules"
}

declare_lint_pass!(KernelPolicies => [KERNEL_UNUSED_TASK_HANDLE, KERNEL_ENGINE_DATA_OPACITY]);

pub(super) fn register(store: &mut LintStore) {
    store.register_lints(&[KERNEL_UNUSED_TASK_HANDLE, KERNEL_ENGINE_DATA_OPACITY]);
    store.register_late_lint_pass(Box::new(|_| Box::new(KernelPolicies)));
}

impl<'tcx> LateLintPass<'tcx> for KernelPolicies {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        if expr.span.from_expansion() {
            return;
        }
        check_task_handle(cx, expr);
        check_engine_data(cx, expr);
    }
}

fn check_task_handle<'tcx>(cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
    let Node::LetStmt(local) = cx.tcx.parent_hir_node(expr.hir_id) else {
        return;
    };
    let PatKind::Binding(_, binding, name, None) = local.pat.kind else {
        return;
    };
    if !name.name.as_str().starts_with('_') || local.span.from_expansion() {
        return;
    }
    let ty::Adt(adt, _) = cx.typeck_results().expr_ty(expr).kind() else {
        return;
    };
    if !is_crate_item(cx, adt.did(), "tokio", "runtime::task::join::JoinHandle") {
        return;
    }
    let owner = cx.tcx.hir_enclosing_body_owner(expr.hir_id);
    let mut uses = BindingUses {
        tcx: cx.tcx,
        binding,
        used: false,
    };
    uses.visit_body(cx.tcx.hir_body_owned_by(owner));
    if uses.used {
        return;
    }
    let diagnostic = DiagDecorator(|diag| {
        diag.primary_message("this named Tokio task handle is never used");
        diag.help("await, return, store, or pass the handle to its supervisor; use an explicit drop or a narrow allow when detaching is intentional");
        diag.note("dropping a JoinHandle detaches its task; a scope-bound handle does not cancel or join it");
    });
    cx.emit_span_lint(KERNEL_UNUSED_TASK_HANDLE, local.pat.span, diagnostic);
}

struct BindingUses<'tcx> {
    tcx: TyCtxt<'tcx>,
    binding: HirId,
    used: bool,
}

impl<'tcx> Visitor<'tcx> for BindingUses<'tcx> {
    type NestedFilter = nested_filter::OnlyBodies;

    fn maybe_tcx(&mut self) -> Self::MaybeTyCtxt {
        self.tcx
    }

    fn visit_expr(&mut self, expr: &'tcx Expr<'tcx>) {
        if let ExprKind::Path(QPath::Resolved(_, path)) = expr.kind
            && path.res == Res::Local(self.binding)
        {
            self.used = true;
        }
        intravisit::walk_expr(self, expr);
    }
}

fn check_engine_data(cx: &LateContext<'_>, expr: &Expr<'_>) {
    if cx.tcx.crate_name(LOCAL_CRATE).as_str() != "delta_kernel" {
        return;
    }
    let function = match expr.kind {
        ExprKind::Call(callee, _) => called_function(cx, callee),
        ExprKind::MethodCall(..) => cx.typeck_results().type_dependent_def_id(expr.hir_id),
        _ => None,
    };
    let Some(function) = function else { return };
    let conversion = is_kernel_method(
        cx,
        function,
        "engine::arrow_data::ArrowEngineData",
        "try_from_engine_data",
    ) || is_kernel_item(cx, function, "engine::arrow_data::extract_record_batch")
        || cx
            .tcx
            .trait_of_assoc(function)
            .or_else(|| {
                cx.tcx
                    .trait_item_of(function)
                    .and_then(|item| cx.tcx.trait_of_assoc(item))
            })
            .is_some_and(|trait_id| {
                is_kernel_item(cx, trait_id, "engine::arrow_data::EngineDataArrowExt")
            });
    let downcast = matches!(cx.tcx.crate_name(function.krate).as_str(), "core" | "alloc")
        && cx.tcx.opt_item_name(function).is_some_and(|name| {
            matches!(name.as_str(), "downcast" | "downcast_ref" | "downcast_mut")
        })
        && contains_arrow_data(cx, cx.typeck_results().expr_ty(expr));
    if !conversion && !downcast {
        return;
    }
    let owner = cx.tcx.hir_enclosing_body_owner(expr.hir_id).to_def_id();
    let path = cx.tcx.def_path(owner);
    let names: Vec<_> = path
        .data
        .iter()
        .filter_map(|part| part.data.get_opt_name())
        .collect();
    if names.first().is_some_and(|name| name.as_str() == "engine")
        || names
            .iter()
            .any(|name| matches!(name.as_str(), "test_utils" | "unit_test_utils"))
        || in_test_scope(cx, expr.hir_id)
    {
        return;
    }
    let diagnostic = DiagDecorator(|diag| {
        diag.primary_message("engine-independent code converts opaque EngineData to Arrow");
        diag.help("inspect rows through EngineData visitors, or keep the conversion in the engine backend");
        diag.note("review test helpers and deliberate engine adapters before changing this code");
    });
    cx.emit_span_lint(KERNEL_ENGINE_DATA_OPACITY, expr.span, diagnostic);
}

/// Identifies test-gated scopes and functions registered by the Rust test harness.
pub(super) fn in_test_scope(cx: &LateContext<'_>, id: HirId) -> bool {
    if cx.tcx.hir_parent_id_iter(id).any(|parent| {
        find_attr!(cx.tcx, parent, CfgTrace(cfgs) => cfgs)
            .is_some_and(|cfgs| cfgs.iter().any(|(cfg, _)| requires_test(cfg)))
    }) {
        return true;
    }
    let test_names: Vec<_> = cx
        .tcx
        .hir_module_free_items(cx.tcx.parent_module(id))
        .filter_map(|item_id| {
            let item = cx.tcx.hir_item(item_id);
            find_attr!(cx.tcx, item.hir_id(), RustcTestMarker(..))
                .then(|| cx.tcx.item_name(item.owner_id.to_def_id()))
        })
        .collect();
    cx.tcx.hir_parent_iter(id).any(|(_, node)| {
        matches!(node, Node::Item(item) if matches!(item.kind, ItemKind::Fn { ident, .. } if test_names.contains(&ident.name)))
    })
}

fn requires_test(cfg: &CfgEntry) -> bool {
    !possibilities_without_test(cfg).1
}

// Return possible false/true outcomes with test disabled and other predicates unknown.
fn possibilities_without_test(cfg: &CfgEntry) -> (bool, bool) {
    match cfg {
        CfgEntry::NameValue {
            name: sym::test, ..
        } => (true, false),
        CfgEntry::All(conditions, _) => conditions
            .iter()
            .map(possibilities_without_test)
            .fold((false, true), |(no, yes), (child_no, child_yes)| {
                (no || child_no, yes && child_yes)
            }),
        CfgEntry::Any(conditions, _) => conditions
            .iter()
            .map(possibilities_without_test)
            .fold((true, false), |(no, yes), (child_no, child_yes)| {
                (no && child_no, yes || child_yes)
            }),
        CfgEntry::Not(condition, _) => {
            let (no, yes) = possibilities_without_test(condition);
            (yes, no)
        }
        _ => (true, true),
    }
}

fn contains_arrow_data(cx: &LateContext<'_>, ty: Ty<'_>) -> bool {
    match ty.kind() {
        ty::Adt(adt, args) => {
            is_kernel_item(cx, adt.did(), "engine::arrow_data::ArrowEngineData")
                || args.types().any(|ty| contains_arrow_data(cx, ty))
        }
        ty::Ref(_, inner, _) | ty::RawPtr(inner, _) => contains_arrow_data(cx, *inner),
        _ => false,
    }
}

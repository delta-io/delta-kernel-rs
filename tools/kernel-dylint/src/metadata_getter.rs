use rustc_errors::DiagDecorator;
use rustc_hir::def_id::DefId;
use rustc_hir::{Expr, ExprKind};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::ty;
use rustc_session::{declare_lint, declare_lint_pass};

use crate::error_erasure::in_macro_argument;
use crate::{is_crate_item, is_kernel_item, is_kernel_method};

declare_lint! {
    /// Reuse the typed field-metadata lookup instead of exposing its map and string key.
    pub KERNEL_STRUCT_FIELD_METADATA_GETTER,
    Warn,
    "consider StructField::get_config_value for a typed column-metadata lookup"
}

declare_lint_pass!(KernelMetadataGetter => [KERNEL_STRUCT_FIELD_METADATA_GETTER]);

pub(super) fn register(store: &mut LintStore) {
    store.register_lints(&[KERNEL_STRUCT_FIELD_METADATA_GETTER]);
    store.register_late_lint_pass(Box::new(|_| Box::new(KernelMetadataGetter)));
}

impl<'tcx> LateLintPass<'tcx> for KernelMetadataGetter {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        if expr.span.from_expansion() {
            return;
        }
        let ExprKind::MethodCall(_, map, [key], _) = expr.kind else {
            return;
        };
        let ExprKind::Field(field, _) = map.kind else {
            return;
        };
        let ty::Adt(adt, _) = cx.typeck_results().expr_ty(field).peel_refs().kind() else {
            return;
        };
        if !is_kernel_item(cx, adt.did(), "schema::StructField")
            || adt.non_enum_variant().fields[cx.typeck_results().field_index(map.hir_id)]
                .name
                .as_str()
                != "metadata"
            || !cx
                .typeck_results()
                .type_dependent_def_id(expr.hir_id)
                .is_some_and(|method| hashmap_get(cx, method))
            || !typed_key(cx, key)
            || in_macro_argument(cx, expr.span, [expr.span, field.span])
        {
            return;
        }
        let module = cx.tcx.parent_module(expr.hir_id).to_def_id();
        let getter = cx
            .tcx
            .inherent_impls(adt.did())
            .iter()
            .find_map(|&implementation| {
                cx.tcx
                    .associated_items(implementation)
                    .in_definition_order()
                    .find(|item| {
                        is_kernel_method(cx, item.def_id, "schema::StructField", "get_config_value")
                            && cx
                                .tcx
                                .visibility(item.def_id)
                                .is_accessible_from(module, cx.tcx)
                    })
                    .map(|item| item.def_id)
            });
        let Some(getter) = getter else { return };
        if cx.tcx.hir_enclosing_body_owner(expr.hir_id).to_def_id() == getter {
            return;
        }
        let diagnostic = DiagDecorator(|diag| {
            diag.primary_message("this field metadata lookup has a typed accessor");
            diag.help("consider field.get_config_value(&key) to keep the ColumnMetadataKey lookup behind StructField's API");
        });
        cx.emit_span_lint(KERNEL_STRUCT_FIELD_METADATA_GETTER, expr.span, diagnostic);
    }
}

fn typed_key(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    let ExprKind::MethodCall(_, key, [], _) = expr.kind else {
        return false;
    };
    if !matches!(key.kind, ExprKind::Path(_))
        || !matches!(cx.typeck_results().expr_ty(key).peel_refs().kind(), ty::Adt(adt, _) if is_kernel_item(cx, adt.did(), "schema::ColumnMetadataKey"))
        || !matches!(
            cx.typeck_results().expr_ty(expr).peel_refs().kind(),
            ty::Str
        )
    {
        return false;
    }
    cx.typeck_results()
        .type_dependent_def_id(expr.hir_id)
        .map(|method| cx.tcx.trait_item_of(method).unwrap_or(method))
        .is_some_and(|method| {
            cx.tcx.item_name(method).as_str() == "as_ref"
                && cx
                    .tcx
                    .trait_of_assoc(method)
                    .is_some_and(|trait_id| is_crate_item(cx, trait_id, "core", "convert::AsRef"))
        })
}

fn hashmap_get(cx: &LateContext<'_>, method: DefId) -> bool {
    cx.tcx.item_name(method).as_str() == "get"
        && cx.tcx.inherent_impl_of_assoc(method).is_some_and(|implementation| {
            matches!(cx.tcx.type_of(implementation).instantiate_identity().skip_norm_wip().kind(), ty::Adt(adt, _) if is_crate_item(cx, adt.did(), "std", "collections::hash::map::HashMap"))
        })
}

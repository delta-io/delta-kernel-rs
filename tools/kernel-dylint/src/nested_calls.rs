use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use rustc_errors::DiagDecorator;
use rustc_hir::def::DefKind;
use rustc_hir::intravisit::{self, Visitor};
use rustc_hir::{
    BinOpKind, Expr, ExprKind, HirId, MatchSource, Node, Pat, PatKind, StmtKind, StructTailExpr,
};
use rustc_lint::{LateContext, LateLintPass, LintContext, LintStore};
use rustc_middle::hir::nested_filter;
use rustc_middle::ty::TyCtxt;
use rustc_session::{declare_lint, impl_lint_pass};
use rustc_span::{FileName, Symbol, sym};

use crate::called_function;

declare_lint! {
    /// Review wrapped nested calls and aggregate literals worth extracting into named statements.
    pub KERNEL_MULTILINE_NESTED_CALLS,
    Warn,
    "consider named statements for wrapped nested calls and shorter aggregate literal layouts"
}

#[derive(Default)]
struct NestedCalls {
    formatted: HashMap<PathBuf, bool>,
    formatted_lines: HashMap<PathBuf, Option<usize>>,
    extracted: HashSet<HirId>,
}
impl_lint_pass!(NestedCalls => [KERNEL_MULTILINE_NESTED_CALLS]);

pub(super) fn register(store: &mut LintStore) {
    store.register_lints(&[KERNEL_MULTILINE_NESTED_CALLS]);
    store.register_late_lint_pass(Box::new(|_| Box::<NestedCalls>::default()));
}

impl<'tcx> LateLintPass<'tcx> for NestedCalls {
    fn check_expr(&mut self, cx: &LateContext<'tcx>, expr: &'tcx Expr<'tcx>) {
        let aggregate = aggregate(cx, expr);
        let ordinary_call = candidate(cx, expr) && !outer_candidate(cx, expr);
        if cx
            .get_lint_level_spec(KERNEL_MULTILINE_NESTED_CALLS)
            .is_allow()
            || cx
                .tcx
                .hir_parent_id_iter(expr.hir_id)
                .any(|id| self.extracted.contains(&id))
            || (aggregate.is_none() && !ordinary_call)
            || !statement_context(cx, expr)
        {
            return;
        }
        let skip = [sym::rustfmt, Symbol::intern("skip")];
        if std::iter::once(expr.hir_id)
            .chain(cx.tcx.hir_parent_id_iter(expr.hir_id))
            .any(|id| {
                cx.tcx
                    .hir_attrs(id)
                    .iter()
                    .any(|attr| attr.path_matches(&skip))
            })
        {
            return;
        }
        let proposal = aggregate.and_then(|aggregate| aggregate_proposal(cx, expr, aggregate));
        if proposal.is_none() && !ordinary_call {
            return;
        }
        let map = cx.sess().source_map();
        let FileName::Real(name) = map.span_to_filename(expr.span) else {
            return;
        };
        let Some(path) = name.local_path().and_then(|path| path.canonicalize().ok()) else {
            return;
        };
        let formatted = self.formatted.entry(path.clone()).or_insert_with(|| {
            Command::new(cx.sess().opts.sysroot.path().join("bin/rustfmt"))
                .args([
                    "--check",
                    "--edition",
                    &cx.sess().edition().to_string(),
                    "--config",
                    "skip_children=true",
                ])
                .arg(&path)
                .current_dir(path.parent().unwrap())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|status| status.success())
        });
        if !*formatted {
            return;
        }
        if let Some(proposal) = proposal {
            let baseline = self.formatted_lines.entry(path.clone()).or_insert_with(|| {
                let file = map.lookup_source_file(expr.span.lo());
                format_lines(cx, &path, file.src.as_ref()?.as_str())
            });
            if baseline.is_some_and(|before| {
                format_lines(cx, &path, &proposal).is_some_and(|after| after < before)
            }) {
                self.extracted.insert(expr.hir_id);
                cx.emit_span_lint(KERNEL_MULTILINE_NESTED_CALLS, expr.span, DiagDecorator(|diag| {
                    diag.primary_message("named call results can shorten this aggregate's rustfmt layout");
                    diag.help("consider named intermediate statements in the same execution scope");
                    diag.note("the whole-file rustfmt comparison includes the added lets; review type inference, ? propagation timing, and temporary/drop/borrow lifetimes before rewriting; no automatic rewrite is proposed");
                }));
                return;
            }
        }
        if !ordinary_call {
            return;
        }
        cx.emit_span_lint(KERNEL_MULTILINE_NESTED_CALLS, expr.span, DiagDecorator(|diag| {
            diag.primary_message("rustfmt wraps this call containing a nested call argument");
            diag.help("consider named intermediate statements in the same execution scope");
            diag.note("preserve argument evaluation order, ? propagation timing, conditional execution, and temporary/drop/borrow lifetimes; no automatic rewrite is proposed");
        }));
    }
}

fn aggregate<'tcx>(cx: &LateContext<'tcx>, mut expr: &'tcx Expr<'tcx>) -> Option<&'tcx Expr<'tcx>> {
    loop {
        match expr.kind {
            ExprKind::Tup(_) | ExprKind::Struct(..) => return Some(expr),
            ExprKind::Call(callee, [inner])
                if matches!(callee.kind, ExprKind::Path(_))
                    && called_function(cx, callee).is_some() =>
            {
                expr = inner;
            }
            _ => return None,
        }
    }
}

fn aggregate_proposal<'tcx>(
    cx: &LateContext<'tcx>,
    root: &'tcx Expr<'tcx>,
    aggregate: &'tcx Expr<'tcx>,
) -> Option<String> {
    let map = cx.sess().source_map();
    let snippet = map.span_to_snippet(root.span).ok()?;
    if root.span.from_expansion()
        || !map.is_multiline(root.span)
        || snippet.contains("//")
        || snippet.contains("/*")
        || snippet.contains("#[")
        || crate::error_erasure::in_macro_argument(cx, root.span, [root.span, aggregate.span])
    {
        return None;
    }
    let operands: Vec<_> = match aggregate.kind {
        ExprKind::Tup(elements) => elements
            .iter()
            .enumerate()
            .map(|(index, expr)| {
                let name = match index {
                    0 => "first".to_owned(),
                    1 => "second".to_owned(),
                    _ => format!("item{}", index + 1),
                };
                (expr, expr.span, name)
            })
            .collect(),
        ExprKind::Struct(_, fields, StructTailExpr::None) => fields
            .iter()
            .map(|field| {
                Some((
                    field.expr,
                    field.span,
                    map.span_to_snippet(field.ident.span).ok()?,
                ))
            })
            .collect::<Option<_>>()?,
        _ => return None,
    };
    if operands.len() < 2
        || operands.iter().any(|(expr, _, _)| {
            expr.span.from_expansion()
                || peel(expr).span.from_expansion()
                || arguments(peel(expr)).is_none()
                || crate::error_erasure::in_macro_argument(
                    cx,
                    root.span,
                    [expr.span, peel(expr).span],
                )
        })
    {
        return None;
    }
    let mut anchor = root;
    let insertion = loop {
        if !cx.tcx.hir_attrs(anchor.hir_id).is_empty() {
            return None;
        }
        match cx.tcx.parent_hir_node(anchor.hir_id) {
            Node::Block(block) if block.expr.is_some_and(|tail| tail.hir_id == anchor.hir_id) => {
                break anchor.span.lo();
            }
            Node::LetStmt(local) if local.init.is_some_and(|init| init.hir_id == anchor.hir_id) => {
                if !cx.tcx.hir_attrs(local.hir_id).is_empty() {
                    return None;
                }
                break local.span.lo();
            }
            Node::Stmt(stmt) if matches!(stmt.kind, StmtKind::Expr(inner) | StmtKind::Semi(inner) if inner.hir_id == anchor.hir_id) =>
            {
                if !cx.tcx.hir_attrs(stmt.hir_id).is_empty() {
                    return None;
                }
                break stmt.span.lo();
            }
            Node::Expr(parent) if matches!(parent.kind, ExprKind::Ret(Some(inner)) | ExprKind::DropTemps(inner) if inner.hir_id == anchor.hir_id) =>
            {
                anchor = parent;
            }
            _ => return None,
        }
    };
    let file = map.lookup_source_file(root.span.lo());
    let source = file.src.as_ref()?.as_str();
    let offset = |position: rustc_span::BytePos| {
        position.0.checked_sub(file.start_pos.0).map(|x| x as usize)
    };
    let insertion = offset(insertion)?;
    let line_start = source.get(..insertion)?.rfind('\n').map_or(0, |x| x + 1);
    let indent = source.get(line_start..insertion)?;
    if !indent.chars().all(char::is_whitespace) {
        return None;
    }
    let owner = cx.tcx.hir_enclosing_body_owner(root.hir_id);
    let mut names = UsedNames {
        tcx: cx.tcx,
        names: HashSet::new(),
    };
    names.visit_body(cx.tcx.hir_body_owned_by(owner));
    let mut lets = String::new();
    let mut replacements = Vec::new();
    for (expr, field_span, base) in operands {
        let plain = base.strip_prefix("r#").unwrap_or(&base);
        let mut name = base.clone();
        let mut suffix = 0;
        while !names
            .names
            .insert(name.strip_prefix("r#").unwrap_or(&name).to_owned())
        {
            suffix += 1;
            name = if suffix == 1 {
                format!("{plain}_value")
            } else {
                format!("{plain}_value{suffix}")
            };
        }
        lets.push_str(&format!(
            "let {name} = {};\n{indent}",
            map.span_to_snippet(expr.span).ok()?
        ));
        let span = if name == base { field_span } else { expr.span };
        replacements.push((offset(span.lo())?, offset(span.hi())?, name));
    }
    let mut proposal = source.to_owned();
    for (start, end, name) in replacements.into_iter().rev() {
        proposal.get(start..end)?;
        proposal.replace_range(start..end, &name);
    }
    proposal.insert_str(insertion, &lets);
    Some(proposal)
}

struct UsedNames<'tcx> {
    tcx: TyCtxt<'tcx>,
    names: HashSet<String>,
}

impl<'tcx> Visitor<'tcx> for UsedNames<'tcx> {
    type NestedFilter = nested_filter::OnlyBodies;

    fn maybe_tcx(&mut self) -> Self::MaybeTyCtxt {
        self.tcx
    }

    fn visit_pat(&mut self, pat: &'tcx Pat<'tcx>) {
        if let PatKind::Binding(_, _, name, _) = pat.kind {
            self.names.insert(name.name.to_string());
        }
        intravisit::walk_pat(self, pat);
    }

    fn visit_path(&mut self, path: &rustc_hir::Path<'tcx>, _id: HirId) {
        self.names
            .extend(path.segments.iter().map(|x| x.ident.name.to_string()));
        intravisit::walk_path(self, path);
    }
}

fn format_lines(cx: &LateContext<'_>, path: &Path, source: &str) -> Option<usize> {
    let mut child = Command::new(cx.sess().opts.sysroot.path().join("bin/rustfmt"))
        .args([
            "--edition",
            &cx.sess().edition().to_string(),
            "--config",
            "skip_children=true",
            "--emit",
            "stdout",
        ])
        .current_dir(path.parent()?)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    child.stdin.take()?.write_all(source.as_bytes()).ok()?;
    let output = child.wait_with_output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8(output.stdout).ok()?.lines().count())
}

fn arguments<'tcx>(expr: &Expr<'tcx>) -> Option<&'tcx [Expr<'tcx>]> {
    match expr.kind {
        ExprKind::Call(_, args) | ExprKind::MethodCall(_, _, args, _) => Some(args),
        _ => None,
    }
}

fn peel<'tcx>(mut expr: &'tcx Expr<'tcx>) -> &'tcx Expr<'tcx> {
    loop {
        match expr.kind {
            ExprKind::AddrOf(_, _, inner) | ExprKind::DropTemps(inner) => expr = inner,
            ExprKind::Match(branch, _, MatchSource::TryDesugar(_)) => {
                let ExprKind::Call(_, [inner]) = branch.kind else {
                    return expr;
                };
                expr = inner;
            }
            _ => return expr,
        }
    }
}

fn candidate(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    let map = cx.sess().source_map();
    let span = match expr.kind {
        ExprKind::MethodCall(_, _, _, invocation) => invocation,
        ExprKind::Call(callee, _) if map.is_multiline(callee.span) => {
            expr.span.with_lo(callee.span.hi())
        }
        _ => expr.span,
    };
    !expr.span.from_expansion()
        && map.is_valid_span(span).is_ok()
        && map.is_multiline(span)
        && map
            .span_to_snippet(span)
            .is_ok_and(|source| !source.contains("//") && !source.contains("/*"))
        && arguments(expr).is_some_and(|args| {
            args.iter().any(|arg| {
                let nested = peel(arg);
                !nested.span.from_expansion() && arguments(nested).is_some()
            })
        })
}

fn statement_context(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    let owner = cx.tcx.hir_enclosing_body_owner(expr.hir_id);
    if !matches!(cx.tcx.def_kind(owner), DefKind::Fn | DefKind::AssocFn)
        || cx.tcx.hir_body_const_context(owner).is_some()
    {
        return false;
    }
    for (_, node) in cx.tcx.hir_parent_iter(expr.hir_id) {
        match node {
            Node::Block(_) | Node::Stmt(_) => break,
            Node::Expr(parent) => match parent.kind {
                ExprKind::If(..)
                | ExprKind::Closure(_)
                | ExprKind::Match(_, _, MatchSource::Normal)
                | ExprKind::Binary(
                    rustc_hir::BinOp {
                        node: BinOpKind::And | BinOpKind::Or,
                        ..
                    },
                    _,
                    _,
                ) => return false,
                _ if parent.span.from_expansion() && parent.span.desugaring_kind().is_none() => {
                    return false;
                }
                _ => {}
            },
            _ => {}
        }
    }
    true
}

fn outer_candidate(cx: &LateContext<'_>, expr: &Expr<'_>) -> bool {
    for (_, node) in cx.tcx.hir_parent_iter(expr.hir_id) {
        let Node::Expr(parent) = node else {
            return false;
        };
        if candidate(cx, parent)
            && arguments(parent)
                .is_some_and(|args| args.iter().any(|arg| peel(arg).hir_id == expr.hir_id))
        {
            return true;
        }
        if matches!(
            parent.kind,
            ExprKind::AddrOf(..)
                | ExprKind::DropTemps(_)
                | ExprKind::Match(_, _, MatchSource::TryDesugar(_))
        ) || (parent.span.desugaring_kind()
            == Some(rustc_span::hygiene::DesugaringKind::QuestionMark))
        {
            continue;
        }
        return false;
    }
    false
}

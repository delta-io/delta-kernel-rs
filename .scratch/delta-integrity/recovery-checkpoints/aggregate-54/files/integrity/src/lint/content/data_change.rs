//! File flags and the current commitInfo summary assert related original-event invariants.

use std::sync::LazyLock;

use delta_kernel::actions::{Add, Remove};
use delta_kernel::delta_kernel_derive::{ToSchema, TryFromStructData};
use delta_kernel::expressions::{Expression, Predicate, col, column_name, lit};
use delta_kernel::plans::{Plan, PlanBuilder};
use delta_kernel::schema::schema_ref;

use crate::lint::Location;
use crate::lint::actions::Action;
use crate::lint::visit::content::Content;
use crate::lint::visit::typed::{self, Diagnostics, Finished, State};

/// Requires uniform ADD/Remove dataChange flags within each current original source cohort.
pub(in crate::lint) fn data_change() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        let mut check = crate::lint::visit::visit_commits()
            .with_state(Content)
            .aggregate::<FileFlags>(flag_query)
            .on_commit(check_flag_summary)
            .finish_commit();
        check.partial = Some(check_partial_flags);
        Box::new(check)
    });
    CHECK.as_ref()
}

/// The optional summary is one related rule, built with the ordinary author recipe.
pub(in crate::lint) fn commit_info_data_change() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        let mut pass = crate::lint::visit::visit_commits()
            .with_state(typed::commit_info())
            .with_local_state(FileChanges::default)
            .on_add(record_add)
            .on_remove(record_remove)
            .on_commit(check_summary)
            .finish_commit();
        // This source adapter handles only independently readable flags of unconstructible actions.
        pass.partial = Some(partial_file_change);
        Box::new(pass)
    });
    CHECK.as_ref()
}

#[derive(ToSchema, TryFromStructData)]
struct FileFlags {
    cohort: i64,
    minimum: Option<i64>,
    maximum: Option<i64>,
    count: i64,
}

fn flag_query(input: PlanBuilder) -> delta_kernel::KernelResult<Plan> {
    let flag = Expression::coalesce([col!("add.dataChange"), col!("remove.dataChange")]);
    input
        .filter(Predicate::or(
            col!("add").is_not_null(),
            col!("remove").is_not_null(),
        ))?
        .project(
            Expression::struct_from([
                col!("__cohort"),
                Expression::case_when(
                    [(Predicate::BooleanExpression(flag), lit(1_i64))],
                    lit(0_i64),
                ),
            ]),
            schema_ref! { not_null "cohort": LONG, not_null "flag": LONG },
        )?
        .aggregate_by([column_name!("cohort")], |a| {
            a.aggregate_as(
                delta_kernel::plans::ir::nodes::Agg::min(column_name!("flag")),
                "minimum",
            )
            .aggregate_as(
                delta_kernel::plans::ir::nodes::Agg::max(column_name!("flag")),
                "maximum",
            )
            .aggregate_as(delta_kernel::plans::ir::nodes::Agg::count_star(), "count")
        })?
        .build()
}

fn check_flag_summary(
    summary: &FileFlags,
    state: &State<'_, Content>,
    d: &mut Diagnostics<'_, '_>,
) {
    if summary.count > 0 {
        let Some((minimum, maximum)) = summary.minimum.zip(summary.maximum) else {
            d.definition_error("nonempty file-flag aggregate returned NULL extrema".into());
            return;
        };
        let Ok(cohort) = usize::try_from(summary.cohort) else {
            d.definition_error("file-flag aggregate returned an invalid cohort".into());
            return;
        };
        state.file_flag_pairs_for(cohort, Some(minimum != maximum), uniform_flag, d);
    }
}

fn check_partial_flags(
    state: &State<'_, Content>,
    origins: &[crate::lint::Location],
    d: &mut Diagnostics<'_, '_>,
) {
    state.partial_file_flag_pairs(origins, uniform_flag, d);
}

fn uniform_flag(value: bool, other: Option<bool>, d: &mut Diagnostics<'_, '_>) {
    if other.is_some_and(|other| other != value) {
        d.violation_here(
            "all add/remove actions have the same dataChange flag",
            "mixed true/false flags",
        );
    }
    d.evaluated_here();
}

#[derive(Default)]
struct FileChanges {
    witness: Option<Vec<Location>>,
    unknown: bool,
}

fn record_add(
    add: &Add,
    _: &State<'_, typed::CommitInfoProvider>,
    local: &mut FileChanges,
    d: &mut Diagnostics<'_, '_>,
) {
    record(add.data_change(), local, d);
}
fn record_remove(
    remove: &Remove,
    _: &State<'_, typed::CommitInfoProvider>,
    local: &mut FileChanges,
    d: &mut Diagnostics<'_, '_>,
) {
    record(remove.data_change(), local, d);
}
fn record(flag: bool, local: &mut FileChanges, d: &Diagnostics<'_, '_>) {
    if flag && local.witness.is_none() {
        local.witness = Some(d.origins("dataChange"));
    }
}
fn partial_file_change(
    action: &Action,
    _: &State<'_, typed::CommitInfoProvider>,
    local: &mut FileChanges,
    d: &mut Diagnostics<'_, '_>,
) {
    match action.node.field("dataChange").boolean() {
        Some(flag) => record(flag, local, d),
        None => local.unknown = true,
    }
}
fn check_summary(
    state: &State<'_, typed::CommitInfoProvider>,
    local: &mut FileChanges,
    d: &mut Diagnostics<'_, '_>,
) {
    let Some(expected) = state.commit_info_data_change() else {
        d.inapplicable_here();
        return;
    };
    let name = "dataChange equals the OR of original add/remove flags";
    if let Some(witness) = &local.witness {
        if !expected {
            d.violation_related(witness, name, "false summary with a true file action");
        }
    } else if local.unknown || !state.enumeration_closed() {
        d.gap_here("the original add/remove cohort cannot establish a negative OR");
        return;
    } else if expected {
        d.violation_here(name, "true summary with no true file action");
    }
    d.evaluated_here();
}

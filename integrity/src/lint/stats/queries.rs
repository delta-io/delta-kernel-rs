//! Cached statistics qualification and traversals shared by typed rule callbacks.

use crate::lint::actions::Action;
use crate::lint::visit::typed::Diagnostics;
use crate::lint::{Disposition, Fact};
use delta_kernel::expressions::Scalar;

use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;

/// Checks bound-leaf scalar availability after source representation issues are emitted.
pub(in crate::lint) fn typed_leaves(node: &Node, run: &mut RuleRun<'_>) {
    if super::absent(node) {
        node.inapplicable(run);
    } else if node.kind(Kind::Object) {
        for (_, child) in node.members() {
            typed_leaves(&child, run);
        }
    } else if node.scalar().is_some() {
        node.evaluated(run);
    } else {
        node.block(
            run,
            "bound leaf requires a qualified supported emission type and encoding",
        );
    }
}

/// Visits optional null-count leaves with their independently qualified row population.
pub(in crate::lint) fn null_counts(
    actions: &[Action],
    run: &mut RuleRun<'_>,
    check: impl Fn(i64, (Option<i64>, Option<bool>), &mut Diagnostics<'_, '_>),
) {
    for action in actions.iter().filter(|action| action.name == "add") {
        let stats = action.node.field("stats").embedded();
        null_tree(
            &stats.field("nullCount"),
            super::checks::row_population(&action.node, &stats),
            run,
            &check,
        );
    }
}

/// Pairs cached bound leaves without substituting another schema or coercing scalar values.
pub(in crate::lint) fn bounds<'a>(
    files: impl IntoIterator<Item = &'a Node>,
    run: &mut RuleRun<'_>,
    check: impl Fn(
        Option<&Scalar>,
        Option<&Scalar>,
        Option<i64>,
        Option<bool>,
        Option<i64>,
        Option<i64>,
        &mut Diagnostics<'_, '_>,
    ) -> Option<Disposition>,
) {
    for file in files {
        let stats = file.field("stats").embedded();
        let dv = file.field("deletionVector");
        let deleted = if super::absent(&dv) {
            Some(0)
        } else {
            dv.field("cardinality").integer()
        };
        let physical = stats.field("numRecords").integer();
        let live = physical.zip(deleted).and_then(|(n, d)| n.checked_sub(d));
        bound_tree(
            &stats.field("minValues"),
            &stats.field("maxValues"),
            &stats.field("nullCount"),
            (super::checks::tight(&stats), physical, live),
            run,
            &check,
        );
    }
}

/// Visits cached primitive partition codec outcomes, retaining source qualification per key.
pub(in crate::lint) fn partition_encodings(
    actions: &[Action],
    run: &mut RuleRun<'_>,
    check: impl Fn(bool, &mut Diagnostics<'_, '_>),
) {
    for action in actions.iter().filter(|action| action.name == "add") {
        let file = &action.node;
        let values = file.field("partitionValues");
        if !values.usable(Kind::Object, run) {
            continue;
        }
        for (name, value) in values.members() {
            let valid = if value.null() {
                true
            } else if !value.require(Kind::String, true, run) {
                continue;
            } else if let Some(decoded) = file.document(&values.field(&name).subject) {
                !matches!(decoded.fact, Fact::Malformed { .. })
            } else {
                value.block(
                    run,
                    "partition decoding requires a qualified primitive type and writer zone",
                );
                continue;
            };
            check(valid, &mut Diagnostics::from_prepared(&value, &value, run));
        }
    }
}

/// Resolves current mapped partition names and visits required keys before observed extra keys.
pub(in crate::lint) fn partition_keys(
    actions: &[Action],
    metadata: &Node,
    run: &mut RuleRun<'_>,
    required: impl Fn(bool, &mut Diagnostics<'_, '_>),
    member: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
) {
    let Some(schema) = super::prepare::physical_schema(metadata) else {
        metadata.block(run, "mapped partition schema unavailable");
        return;
    };
    let columns = metadata.field("partitionColumns");
    if !columns.usable(Kind::Array, run) {
        return;
    }
    let logical = metadata.field("schemaString").embedded();
    let Some(logical) = logical.struct_type() else {
        return;
    };
    let mut names = Vec::new();
    for column in columns.elements() {
        let Some(name) = column.string() else {
            column.block(run, "partition column name unavailable");
            return;
        };
        let Some((index, _)) = logical.field_with_index(name) else {
            column.block(run, "partition column identity unavailable");
            return;
        };
        let Some(field) = schema.field_at_index(index) else {
            return;
        };
        names.push(field.name().clone());
    }
    for action in actions.iter().filter(|action| action.name == "add") {
        let values = action.node.field("partitionValues");
        if !values.usable(Kind::Object, run) {
            continue;
        }
        for name in &names {
            let value = values.field(name);
            required(
                !value.absent(),
                &mut Diagnostics::from_prepared(&value, &value, run),
            );
        }
        for (name, value) in values.members() {
            member(
                &name,
                names.contains(&name),
                &mut Diagnostics::from_prepared(&value, &value, run),
            );
        }
    }
}

/// Shares null-leaf qualification with retained-artifact self checks.
pub(super) fn null_tree(
    node: &Node,
    limit: (Option<i64>, Option<bool>),
    run: &mut RuleRun<'_>,
    check: &impl Fn(i64, (Option<i64>, Option<bool>), &mut Diagnostics<'_, '_>),
) {
    if super::absent(node) {
        node.inapplicable(run);
    } else if node.kind(Kind::Object) {
        for (_, child) in node.members() {
            null_tree(&child, limit, run, check);
        }
    } else {
        node.require(Kind::Integer, false, run);
        if let Some(value) = node.integer() {
            check(
                value,
                limit,
                &mut Diagnostics::from_prepared(node, node, run),
            );
        } else if !node.uncertain() && node.null() {
            node.inapplicable(run);
        } else {
            node.block(
                run,
                "null count comparison needs a qualified tight/wide population",
            );
        }
    }
}

fn bound_tree(
    min: &Node,
    max: &Node,
    nulls: &Node,
    population: (Option<bool>, Option<i64>, Option<i64>),
    run: &mut RuleRun<'_>,
    check: &impl Fn(
        Option<&Scalar>,
        Option<&Scalar>,
        Option<i64>,
        Option<bool>,
        Option<i64>,
        Option<i64>,
        &mut Diagnostics<'_, '_>,
    ) -> Option<Disposition>,
) {
    if super::absent(min) || super::absent(max) {
        min.inapplicable(run);
        max.inapplicable(run);
    } else if min.kind(Kind::Object) && max.kind(Kind::Object) {
        for (key, child) in min.members() {
            bound_tree(
                &child,
                &max.field(&key),
                &nulls.field(&key),
                population,
                run,
                check,
            );
        }
    } else {
        let left = min.scalar();
        let right = max.scalar();
        let mut d = Diagnostics::from_prepared(min, min, run);
        let completed = check(
            left.as_ref(),
            right.as_ref(),
            nulls.integer(),
            population.0,
            population.1,
            population.2,
            &mut d,
        );
        match completed {
            Some(Disposition::Evaluated) => max.evaluated(run),
            Some(Disposition::Inapplicable) => max.inapplicable(run),
            _ => {}
        }
    }
}

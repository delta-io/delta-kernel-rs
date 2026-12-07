use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{Fact, PathSegment};

use super::absent;

pub(in crate::lint) fn source_issues(file: &Node, bounds: bool, run: &mut RuleRun<'_>) {
    let text = file.field("stats");
    let Some(origin) = text.origins().first() else {
        return;
    };
    for issue in file.documents() {
        let Some(location) = issue.origins().first() else {
            continue;
        };
        if location.source != origin.source || !location.path.starts_with(&origin.path) {
            continue;
        }
        let bound = location.path.iter().any(|segment| {
            matches!(segment,
            PathSegment::Key(key) if key == "minValues" || key == "maxValues")
        });
        if bound != bounds {
            continue;
        }
        match issue.fact {
            Fact::Malformed { .. } => issue.violation(
                run,
                "statistics use the declared representation",
                "malformed statistics field",
            ),
            Fact::Ambiguous { .. } => issue.block(run, "duplicate statistics member occurrences"),
            _ => {}
        }
    }
}

pub(in crate::lint) fn nonnegative(node: &Node, run: &mut RuleRun<'_>) {
    if node.require(Kind::Integer, false, run) && node.integer().is_some_and(|value| value < 0) {
        node.violation(run, "nonnegative statistic count", "negative count");
    }
}

pub(super) fn row_population(file: &Node, stats: &Node) -> (Option<i64>, Option<bool>) {
    let physical = stats.field("numRecords").integer();
    let dv = file.field("deletionVector");
    let deleted = if absent(&dv) {
        Some(0)
    } else {
        dv.field("cardinality").integer()
    };
    let tight = tight(stats);
    let limit = tight.and_then(|tight| {
        if tight {
            physical.zip(deleted).and_then(|(n, d)| n.checked_sub(d))
        } else {
            physical
        }
    });
    (limit, tight)
}

pub(super) fn null_tree(node: &Node, limit: (Option<i64>, Option<bool>), run: &mut RuleRun<'_>) {
    super::queries::null_tree(node, limit, run, &super::visitors::null_count);
}

pub(super) fn tight(stats: &Node) -> Option<bool> {
    let value = stats.field("tightBounds");
    if value.absent() {
        Some(true)
    } else {
        value.boolean()
    }
}

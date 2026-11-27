//! Splits a read predicate into the conjuncts that read only partition columns.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use crate::expressions::{
    ColumnName, JunctionPredicate, JunctionPredicateOp, Predicate, PredicateRef,
};
use crate::schema::SchemaRef;
use crate::transaction::conflict_view::PARTITION;
use crate::transforms::{ExpressionTransform, transform_output_type};

/// Returns the conjuncts of `predicate` that read only partition columns, rewritten to read the
/// `partition` struct of the conflict view.
///
/// Only the top-level `AND` is split. A conjunct is dropped when it reads a column that is not a
/// partition column, or when it reads no column. So the partition filter matches at least every
/// add that the full predicate matches. Partition column names match without regard to case, as
/// they do in a scan predicate. Each kept reference reads the field name of the schema.
///
/// Returns `None` when `partition_columns` has no field, or when no conjunct qualifies.
pub(crate) fn partition_only_conjuncts(
    predicate: &Predicate,
    partition_columns: &SchemaRef,
) -> Option<PredicateRef> {
    if partition_columns.num_fields() == 0 {
        return None;
    }
    let conjuncts: Vec<&Predicate> = match predicate {
        Predicate::Junction(JunctionPredicate {
            op: JunctionPredicateOp::And,
            preds,
        }) => preds.iter().collect(),
        other => vec![other],
    };
    let kept: Vec<Predicate> = conjuncts
        .into_iter()
        .filter_map(|conjunct| partition_conjunct(conjunct, partition_columns))
        .collect();
    if kept.is_empty() {
        return None;
    }
    Some(Arc::new(Predicate::and_from(kept)))
}

/// Returns `conjunct` with each reference rewritten to its `partition` field, or `None` when the
/// conjunct reads no column or reads a column that is not a partition column.
fn partition_conjunct(conjunct: &Predicate, partition_columns: &SchemaRef) -> Option<Predicate> {
    let references = conjunct.references();
    if references.is_empty() {
        return None;
    }
    let mut rewrites = HashMap::new();
    for reference in references {
        let field = partition_field(reference, partition_columns)?;
        rewrites.insert(reference.clone(), ColumnName::new([PARTITION, field]));
    }
    let mut rewriter = PartitionReferences {
        rewrites: &rewrites,
    };
    Some(rewriter.transform_pred(conjunct).into_owned())
}

/// Returns the name of the partition field that `reference` names. A partition column is named by
/// a single path element, and the name matches without regard to case.
fn partition_field<'a>(
    reference: &ColumnName,
    partition_columns: &'a SchemaRef,
) -> Option<&'a str> {
    let [name] = reference.path() else {
        return None;
    };
    let folded = name.to_lowercase();
    partition_columns
        .fields()
        .find(|field| field.name().to_lowercase() == folded)
        .map(|field| field.name().as_str())
}

/// Rewrites each column reference that `rewrites` maps to its `partition` field.
struct PartitionReferences<'r> {
    rewrites: &'r HashMap<ColumnName, ColumnName>,
}

impl<'a> ExpressionTransform<'a> for PartitionReferences<'_> {
    transform_output_type!(|'a, T| Cow<'a, T>);

    fn transform_expr_column(&mut self, name: &'a ColumnName) -> Cow<'a, ColumnName> {
        // Every reference of a conjunct is a key of `rewrites`, so the fallback is not used.
        Cow::Owned(
            self.rewrites
                .get(name)
                .cloned()
                .unwrap_or_else(|| name.clone()),
        )
    }
}

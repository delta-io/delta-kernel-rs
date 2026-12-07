//! Assertions and related commit hooks over shared canonical actions and typed providers.

pub(super) mod aggregate;
pub(super) mod artifacts;
pub(super) mod before;
pub(super) mod canonical;
pub(super) mod compactions;
pub(super) mod content;
pub(super) mod dv;
pub(super) mod history;
pub(super) mod hooks;
pub(super) mod lifecycle;
pub(super) mod metadata;
pub(super) mod metadata_history;
pub(super) mod physical;
pub(super) mod row_tracking;
pub(super) mod schema;
pub(super) mod statistics;
pub(super) mod typed;

use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use delta_kernel::arrow::array::{Array, RecordBatch, RecordBatchOptions, new_null_array};
use delta_kernel::arrow::datatypes::{DataType, Schema, SchemaRef};
use delta_kernel::engine::arrow_expression::evaluate_expression::evaluate_predicate;
use delta_kernel::expressions::{Predicate, col, lit};

use super::actions::CommitView;
use super::metadata::{Kind, View};
use super::rules::RuleRun;
use super::{Disposition, Subject};

/// Begins a scoped assertion or related hook pass over each original commit.
pub(super) fn visit_commits() -> CommitVisitor {
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

/// Declares providers and optional local scratch before a terminal assertion or checking hooks.
#[must_use = "finish the visitor before registration"]
pub(super) struct CommitVisitor<
    P = (),
    I = (),
    A = (),
    R = (),
    C = (),
    H = (),
    K = typed::CommitRoot,
> {
    init: I,
    adds: A,
    removes: R,
    commits: C,
    marker: PhantomData<fn() -> (P, H)>,
    root: PhantomData<fn() -> K>,
}

impl<P: typed::Provider<K>, K: aggregate::InputRoot> CommitVisitor<P, (), (), (), (), (), K> {
    /// Declares a query over this entire root before choosing its summary assertion.
    pub(in crate::lint) fn aggregate<T>(
        self,
        query: aggregate::BuildQuery,
    ) -> aggregate::AggregateVisitor<P, T, K>
    where
        T: delta_kernel::schema::ToSchema
            + TryFrom<delta_kernel::expressions::StructData, Error = delta_kernel::KernelError>,
    {
        aggregate::AggregateVisitor::new(query)
    }
}

/// A finished requirement has no methods for adding assertions or installing hooks.
pub(super) struct Assertion {
    action: &'static str,
    predicate: Predicate,
    name: String,
    schema: Result<SchemaRef, String>,
}

impl<I, K: typed::Root> CommitVisitor<(), I, (), (), (), (), K> {
    /// Installs a shared immutable provider before finishing a typed assertion.
    pub(super) fn with_state<P: typed::Provider<K>>(
        self,
        _: P,
    ) -> CommitVisitor<P, I, (), (), (), (), K> {
        CommitVisitor {
            init: self.init,
            adds: (),
            removes: (),
            commits: (),
            marker: PhantomData,
            root: PhantomData,
        }
    }
}

impl CommitVisitor {
    /// Finishes one predicate applied to every observed add.
    pub(super) fn assert_add_expr(
        self,
        predicate: Predicate,
        name: impl Into<String>,
    ) -> Assertion {
        self.finish("add", predicate, name)
    }

    /// Finishes one predicate applied to every observed remove.
    pub(super) fn assert_remove_expr(
        self,
        predicate: Predicate,
        name: impl Into<String>,
    ) -> Assertion {
        self.finish("remove", predicate, name)
    }

    /// Finishes one predicate applied to every observed CDC action.
    pub(super) fn assert_cdc_expr(
        self,
        predicate: Predicate,
        name: impl Into<String>,
    ) -> Assertion {
        self.finish("cdc", predicate, name)
    }

    fn finish(
        self,
        action: &'static str,
        predicate: Predicate,
        name: impl Into<String>,
    ) -> Assertion {
        let schema = (|| {
            let schema = super::structure::action_schema().map_err(|e| e.to_string())?;
            let field = schema.field_with_name(action).map_err(|e| e.to_string())?;
            let DataType::Struct(fields) = field.data_type() else {
                return Err("action schema is not a struct".into());
            };
            let mut paths: Vec<_> = predicate.references().into_iter().collect();
            paths.sort();
            let inputs = paths
                .into_iter()
                .map(|path| {
                    let [key] = path.path() else {
                        return Err("nested assertion operands are unsupported".into());
                    };
                    let field = fields
                        .find(key)
                        .map(|(_, field)| field.clone())
                        .ok_or_else(|| format!("unknown canonical operand {path}"))?;
                    Ok(field)
                })
                .collect::<Result<Vec<_>, String>>()?;
            Ok(Arc::new(Schema::new(inputs)))
        })();
        Assertion {
            action,
            predicate,
            name: name.into(),
            schema,
        }
    }
}

impl Assertion {
    /// Evaluates every selected action, retaining independent failures beside operand gaps.
    pub(super) fn check(&self, commit: &CommitView<'_>, run: &mut RuleRun<'_>) {
        for action in commit.actions.iter().filter(|a| a.name == self.action) {
            if !action.node.kind(Kind::Object) {
                action
                    .node
                    .block(run, "assertion requires an unambiguous action object");
                continue;
            }
            let schema = match &self.schema {
                Ok(schema) => schema,
                Err(reason) => {
                    action.node.block(run, reason.clone());
                    continue;
                }
            };
            let mut columns = Vec::new();
            let mut operands = Vec::new();
            let mut unknown = false;
            for field in schema.fields() {
                let operand = action.node.field(field.name());
                let column = match operand.value().map(|value| &value.view) {
                    Some(View::Arrow { array, row }) if array.data_type() == field.data_type() => {
                        Some(array.slice(*row, 1))
                    }
                    None if operand.absent() && field.is_nullable() => {
                        Some(new_null_array(field.data_type(), 1))
                    }
                    _ => None,
                };
                if let Some(column) = column
                    && (field.is_nullable() || !column.is_null(0))
                {
                    columns.push(column);
                } else {
                    operand.block(
                        run,
                        "assertion operand lacks its qualified canonical type/value",
                    );
                    unknown = true;
                }
                operands.push(operand);
            }
            if unknown {
                continue;
            }
            let result = RecordBatch::try_new_with_options(
                schema.clone(),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(1)),
            )
            .map_err(|e| e.to_string())
            .and_then(|batch| {
                evaluate_predicate(&self.predicate, &batch, false).map_err(|e| e.to_string())
            });
            let primary = operands.first().unwrap_or(&action.node);
            match result {
                Ok(values) if values.len() == 1 && !values.is_null(0) => {
                    if !values.value(0) {
                        let origins: Vec<_> = if operands.is_empty() {
                            action.node.origins().to_vec()
                        } else {
                            operands.iter().flat_map(|n| n.origins().to_vec()).collect()
                        };
                        let observed = schema
                            .fields()
                            .iter()
                            .zip(&operands)
                            .map(|(field, node)| {
                                let observed = node.scalar().map_or_else(
                                    || "absent optional operand".into(),
                                    |scalar| scalar.to_string(),
                                );
                                format!("{} = {observed}", field.name())
                            })
                            .collect::<Vec<_>>()
                            .join(", ");
                        let observed = if operands.is_empty() {
                            "predicate = false (no referenced operands)".into()
                        } else {
                            observed
                        };
                        run.violation(primary.subject.clone(), &origins, &self.name, observed);
                    }
                    primary.evaluated(run);
                }
                Ok(_) => primary.block(run, "assertion result is NULL or not one Boolean row"),
                Err(error) => {
                    primary.block(run, format!("assertion evaluation unavailable: {error}"))
                }
            }
        }
        if !commit.closed {
            run.block(
                Subject::Commit,
                &[],
                format!(
                    "{} assertion action enumeration is incomplete or ambiguous",
                    self.action
                ),
            );
        }
    }
}

/// One size requirement independently covers each file-action scope.
pub(super) fn ranges(commit: &CommitView<'_>, run: &mut RuleRun<'_>) {
    static CHECKS: LazyLock<[Assertion; 3]> = LazyLock::new(|| {
        let size = col!("size").ge(lit(0_i64));
        let name = "file size is nonnegative";
        [
            visit_commits().assert_add_expr(size.clone(), name),
            visit_commits()
                .assert_remove_expr(Predicate::or(col!("size").is_null(), size.clone()), name),
            visit_commits().assert_cdc_expr(size, name),
        ]
    });
    for check in CHECKS.iter() {
        check.check(commit, run);
    }
    if commit.closed
        && !commit
            .actions
            .iter()
            .any(|a| matches!(a.name.as_str(), "add" | "remove" | "cdc"))
    {
        run.finish_subject(Subject::Commit, Disposition::Inapplicable);
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod schema_tests;

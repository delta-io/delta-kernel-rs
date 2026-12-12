//! Pre-commit inputs and checks for retained deletion-vector replacement pairs.

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CheckResults, StagedDataCheck};
use crate::expressions::{
    Expression, Predicate, UnaryPredicateOp, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::Agg;
use crate::plans::{PlanBuilder, RelationRef};
use crate::schema::{DataType, schema_ref};
use crate::{KernelError, KernelResult};

pub(in crate::transaction::declarative) struct DvInput<'a> {
    pub(in crate::transaction::declarative) relation: &'a RelationRef,
    pub(in crate::transaction::declarative) dedup: bool,
    pub(in crate::transaction::declarative) row_tracking: bool,
}

impl DvInput<'_> {
    pub(super) fn extend_input(
        &self,
        ordinary: PlanBuilder,
        adds: &[RelationRef],
        removes: &[RelationRef],
    ) -> KernelResult<PlanBuilder> {
        let schema = ordinary.schema().clone();
        let pairs = PlanBuilder::relation_source(self.relation.clone());
        let add = Expression::struct_with_nullability_from(
            [
                col!("add.path"),
                col!("add.partitionValues"),
                col!("add.size"),
                col!("add.modificationTime"),
                col!("stats"),
            ],
            Expression::from(col!("add").is_not_null()),
        );
        let remove = Expression::struct_with_nullability_from(
            [col!("remove.path"), col!("remove.size")],
            Expression::from(col!("remove").is_not_null()),
        );
        let mut errors = vec![
            (col!("matchError").is_not_null(), col!("matchError")),
            (
                Predicate::not(Predicate::unary(
                    UnaryPredicateOp::IsValidDeletionVector,
                    col!("add.deletionVector"),
                )),
                lit("Invalid deletion vector descriptor or path"),
            ),
            (
                Predicate::or(
                    col!("stats.numRecords").is_null(),
                    col!("stats.numRecords").lt(lit(0i64)),
                ),
                lit("Deletion vector updates require non-negative numRecords"),
            ),
        ];
        if self.row_tracking {
            let invalid = ["baseRowId", "defaultRowCommitVersion"]
                .into_iter()
                .flat_map(|name| {
                    let value = Expression::column(["add", name]);
                    [value.clone().is_null(), value.lt(lit(0i64))]
                });
            errors.push((
                Predicate::or_from(invalid),
                lit("Invalid row-tracking metadata for DV update"),
            ));
        }
        if self.dedup {
            let different =
                ["storageType", "pathOrInlineDv", "offset"].map(|name| {
                    Expression::column(["add", "deletionVector", name])
                        .distinct(Expression::column(["remove", "deletionVector", name]))
                });
            errors.push((
                Predicate::not(Predicate::or_from(different)),
                lit("Invalid unchanged deletion vector for DV update"),
            ));
        }
        let paired_input = pairs.clone().project(
            Expression::struct_from([
                add,
                remove,
                super::remove_dv_has_path(
                    col!("remove.deletionVector.storageType"),
                    col!("remove.deletionVector.pathOrInlineDv"),
                ),
                col!("add.clusteringProvider"),
                col!("remove.baseRowId"),
                col!("remove.defaultRowCommitVersion"),
                Expression::case_when(errors, null_lit(DataType::STRING)),
                col!("add.size"),
            ]),
            schema.clone(),
        )?;
        let mut inputs = vec![ordinary, paired_input];
        if self.dedup {
            let duplicates = duplicate_actions(pairs, adds, removes)?;
            let error = Expression::struct_from(schema.fields().map(|field| {
                if field.name() == "dvMessage" {
                    lit("Duplicate file action in deletion vector transaction")
                } else {
                    null_lit(field.data_type().clone())
                }
            }));
            inputs.push(duplicates.project(error, schema)?);
        }
        PlanBuilder::union_all(inputs)
    }
}

fn duplicate_actions(
    pairs: PlanBuilder,
    adds: &[RelationRef],
    removes: &[RelationRef],
) -> KernelResult<PlanBuilder> {
    let schema = schema_ref! { nullable "path": STRING, nullable "add": LONG, nullable "remove": LONG, nullable "withoutDv": LONG };
    let absent = || null_lit(DataType::LONG);
    let one = || lit(1i64);
    let project = |input: PlanBuilder, fields: [Expression; 4]| {
        input.project(Expression::struct_from(fields), schema.clone())
    };
    let mut inputs = vec![project(
        pairs.filter(col!("add").is_not_null())?,
        [col!("add.path"), one(), one(), absent()],
    )?];
    for add in adds {
        inputs.push(project(
            PlanBuilder::relation_source(add.clone()),
            [col!("path"), one(), absent(), one()],
        )?);
    }
    for remove in removes {
        let without_dv =
            Expression::case_when([(col!("deletionVector").is_null(), one())], absent());
        inputs.push(project(
            PlanBuilder::relation_source(remove.clone()),
            [col!("path"), absent(), one(), without_dv],
        )?);
    }
    PlanBuilder::union_all(inputs)?
        .aggregate_by([column_name!("path")], |agg| {
            agg.aggregate_as(Agg::count(column_name!("add")), "adds")
                .aggregate_as(Agg::count(column_name!("remove")), "removes")
                .aggregate_as(Agg::count(column_name!("withoutDv")), "withoutDv")
        })?
        .filter(Predicate::or_from([
            col!("adds").gt(one()),
            col!("removes").gt(one()),
            col!("withoutDv").gt(one()),
        ]))
}

pub(in crate::transaction::declarative) struct DvUpdateCheck;

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct DvIssue {
    message: Option<String>,
}

impl StagedDataCheck for DvUpdateCheck {
    type ErrorInfo = DvIssue;
    const NAME: &'static str = "dvIssue";
    fn project_error(&self) -> Expression {
        Expression::struct_with_nullability_from(
            [col!("dvMessage")],
            Expression::from(col!("dvMessage").is_not_null()),
        )
    }
    fn build_error(sample: &DvIssue) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(
            sample
                .message
                .as_deref()
                .ok_or_else(|| KernelError::internal_error("Missing DV validation message"))?,
        ))
    }
    fn slot(results: &CheckResults) -> Option<&DvIssue> {
        results.dv_issue.as_ref()
    }
}

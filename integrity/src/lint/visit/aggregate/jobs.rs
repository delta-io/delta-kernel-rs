//! Preflight declarations, then fuse compatible Kernel aggregate nodes over one retained input.
//!
//! Providers and source scopes qualify dependencies before execution. Prefixes and grouping
//! determine compatibility. Identical computations
//! share output columns while each consumer keeps its exact result mapping. Preparation emits no
//! lint diagnostics; static capability gaps stay distinct from operational execution failures.

use std::sync::Arc;

use delta_kernel::arrow::datatypes::Schema;
use delta_kernel::engine::arrow_conversion::TryIntoArrow;
use delta_kernel::engine::plans::query::SyncQueryExecutor;
use delta_kernel::expressions::{col, lit};
use delta_kernel::plans::ir::nodes::{Agg, Aggregate, Operator};
use delta_kernel::plans::ir::plan::PlanNode;
use delta_kernel::plans::{Plan, PlanBuilder, PlanExecutor, RelationRef};
use delta_kernel::schema::{SchemaRef, StructType};
use delta_kernel::{KernelError, KernelResult};

use super::input::qualification;
use super::output::ColumnMapping;
use super::{Input, Output, Query};
use crate::lint::Location;
use crate::lint::visit::typed::{Finished, Root};

/// Ordered declarations and shared query results live only as long as the root invocation.
pub(in crate::lint) struct PreparedQueries<'a, K: Root> {
    outputs: Vec<(&'a Query<K>, Output)>,
}

impl<'a, K: Root> PreparedQueries<'a, K> {
    /// Prepares all registered aggregate dependencies without emitting lint diagnostics.
    pub(in crate::lint) fn new(
        checks: &[(&'static str, &'a dyn Finished<K>)],
        frame: &K::Frame<'_>,
    ) -> KernelResult<Self> {
        Self::prepare(
            checks
                .iter()
                .filter_map(|(_, check)| check.aggregate_query())
                .collect(),
            frame,
        )
    }

    /// Uses the same planner for explicit single-check invocation outside registry batching.
    pub(super) fn one(query: &'a Query<K>, frame: &K::Frame<'_>) -> KernelResult<Self> {
        Self::prepare(vec![query], frame)
    }

    pub(in crate::lint) fn get(&self, query: &Query<K>) -> Option<&Output> {
        self.outputs
            .iter()
            .find_map(|(declared, output)| std::ptr::eq(*declared, query).then_some(output))
    }

    fn prepare(queries: Vec<&'a Query<K>>, frame: &K::Frame<'_>) -> KernelResult<Self> {
        if queries.is_empty() {
            return Ok(Self {
                outputs: Vec::new(),
            });
        }
        for query in &queries {
            if let Some(predicate) = &query.terminal {
                for reference in predicate.references() {
                    query.schema.field_at(reference)?;
                }
            }
        }
        let input = match (queries[0].input)(frame) {
            Ok(input) => input,
            Err(error) => {
                if let KernelError::Unsupported(reason) = error.without_backtrace() {
                    return Ok(Self {
                        outputs: queries
                            .into_iter()
                            .map(|query| {
                                (
                                    query,
                                    Output {
                                        provider: (query.ready)(frame),
                                        batches: Vec::new(),
                                        unknown: Vec::new(),
                                        incomplete: false,
                                        unsupported: Some(reason.clone()),
                                        closed: false,
                                        action_input: false,
                                    },
                                )
                            })
                            .collect(),
                    });
                }
                return Err(error);
            }
        };
        let source = RelationRef::new("integrity-aggregate-input", input.schema.clone());
        let (jobs, prepared) = plan_jobs(queries, &input, &source, frame)?;
        execute_jobs(jobs, prepared, &input, &source)
    }
}

fn plan_jobs<'a, K: Root>(
    queries: Vec<&'a Query<K>>,
    input: &Input,
    source: &RelationRef,
    frame: &K::Frame<'_>,
) -> KernelResult<(Vec<Job>, PreparedQueries<'a, K>)> {
    let mut jobs: Vec<Job> = Vec::new();
    let mut outputs = Vec::new();
    for query in queries {
        let output_index = outputs.len();
        let mut output = Output {
            provider: (query.ready)(frame),
            batches: Vec::new(),
            unknown: Vec::new(),
            incomplete: false,
            unsupported: None,
            closed: input.closed,
            action_input: input.action_input,
        };
        for (cohort, population_closed, population_origins) in &input.scopes {
            let base = PlanBuilder::relation_source(source.clone());
            let scoped =
                if input.action_input {
                    base.filter(col!("__cohort").eq(lit(i64::try_from(*cohort).map_err(
                        |_| KernelError::unsupported("aggregate cohort exceeds LONG"),
                    )?)))?
                } else {
                    base
                };
            let plan = (query.build)(scoped)?;
            if !same_schema(&plan.schema, &query.schema) {
                return Err(KernelError::invalid_struct_data(format!(
                    "aggregate query output does not exactly match its derived result schema\n\
                         expected: {}\nactual: {}",
                    query.schema, plan.schema
                )));
            }
            let Some(PlanNode {
                op: Operator::Aggregate(aggregate),
                inputs,
            }) = plan.nodes.last()
            else {
                output.unsupported =
                    Some("aggregate query requires a terminal Kernel Aggregate".into());
                continue;
            };
            let arrow: Schema = query.schema.as_ref().try_into_arrow()?;
            if let Err(error) = (query.validate_decode)()
                .and_then(|()| crate::lint::structure::validate_query_schema(&arrow))
            {
                if let KernelError::Unsupported(reason) = error.without_backtrace() {
                    output.unsupported = Some(reason.clone());
                    continue;
                }
                return Err(error);
            }
            if let Err(error) = SyncQueryExecutor::validate_plan(&plan) {
                if let KernelError::Unsupported(reason) = error.without_backtrace() {
                    output.unsupported = Some(reason.clone());
                    continue;
                }
                return Err(error);
            }
            if output.provider.is_err() {
                continue;
            }
            if !population_closed {
                output.incomplete = true;
                output.unknown.extend_from_slice(population_origins);
                continue;
            }
            let (selection, unknown) = match qualification(input, &plan, source) {
                Ok(qualified) => qualified,
                Err(error) => {
                    if let KernelError::Unsupported(reason) = error.without_backtrace() {
                        output.unsupported = Some(reason.clone());
                        continue;
                    }
                    return Err(error);
                }
            };
            let scope_rows: Vec<_> = input
                .cohorts
                .iter()
                .enumerate()
                .filter_map(|(row, current)| (*current == *cohort).then_some(row))
                .collect();
            if scope_rows.iter().any(|row| !selection[*row]) {
                output.incomplete = true;
                output.unknown.extend(unknown.into_iter().filter(|origin| {
                    scope_rows.iter().any(|row| {
                        input.witnesses[*row].origins().iter().any(|actual| {
                            (origin.unique && actual.unique)
                                || (origin.source.source == actual.source.source
                                    && origin.source.occurrence == actual.source.occurrence)
                        })
                    })
                }));
                continue;
            }
            let prefix = plan.nodes[..plan.nodes.len() - 1].to_vec();
            let job = if let Some(index) = jobs.iter().position(|job| {
                job.aggregate.group_by == aggregate.group_by
                    && job.aggregate_inputs == *inputs
                    && same_prefix(&job.prefix, &prefix)
            }) {
                &mut jobs[index]
            } else {
                jobs.push(Job {
                    prefix,
                    aggregate: Aggregate {
                        group_by: aggregate.group_by.clone(),
                        aggs: Vec::new(),
                        schema: Arc::new(StructType::try_new(
                            aggregate
                                .schema
                                .fields()
                                .take(aggregate.group_by.len())
                                .cloned(),
                        )?),
                    },
                    aggregate_inputs: inputs.clone(),
                    consumers: Vec::new(),
                });
                let index = jobs.len() - 1;
                &mut jobs[index]
            };
            let mut mapping = aggregate
                .schema
                .fields()
                .take(aggregate.group_by.len())
                .map(|field| (field.name().clone(), field.name().clone()))
                .collect::<Vec<_>>();
            let mut fields = job.aggregate.schema.fields().cloned().collect::<Vec<_>>();
            for (agg, field) in aggregate
                .aggs
                .iter()
                .zip(aggregate.schema.fields().skip(aggregate.group_by.len()))
            {
                let actual = if let Some(index) = job
                    .aggregate
                    .aggs
                    .iter()
                    .position(|other| same_agg(agg, other))
                {
                    fields
                        .get(job.aggregate.group_by.len() + index)
                        .ok_or_else(|| {
                            KernelError::internal_error("aggregate field mapping is absent")
                        })?
                        .name()
                        .clone()
                } else {
                    let mut suffix = job.aggregate.aggs.len();
                    let mut alias = format!("__aggregate_{suffix}");
                    while fields
                        .iter()
                        .any(|field| field.name().eq_ignore_ascii_case(&alias))
                    {
                        suffix = suffix.checked_add(1).ok_or_else(|| {
                            KernelError::internal_error("aggregate field namespace exhausted")
                        })?;
                        alias = format!("__aggregate_{suffix}");
                    }
                    job.aggregate.aggs.push(agg.clone());
                    fields.push(field.with_name(alias.clone()));
                    alias
                };
                mapping.push((field.name().clone(), actual));
            }
            job.aggregate.schema = Arc::new(StructType::try_new(fields)?);
            let origins = scope_rows
                .iter()
                .flat_map(|row| input.witnesses[*row].origins().iter().cloned())
                .collect();
            job.consumers.push((output_index, mapping, origins));
        }
        outputs.push((query, output));
    }
    Ok((jobs, PreparedQueries { outputs }))
}

fn execute_jobs<'a, K: Root>(
    jobs: Vec<Job>,
    mut prepared: PreparedQueries<'a, K>,
    input: &Input,
    source: &RelationRef,
) -> KernelResult<PreparedQueries<'a, K>> {
    let executor = SyncQueryExecutor::new();
    if jobs.is_empty() {
        return Ok(prepared);
    }
    #[cfg(test)]
    super::observations::record(|counts| counts.retained += 1);
    let retained = executor.create_ref("integrity", input.schema.clone(), input.batch.clone())?;
    for mut job in jobs {
        for node in &mut job.prefix {
            if let Operator::RelationSource(declared) = &mut node.op {
                if declared.id() != source.id() || !same_schema(declared.schema(), source.schema())
                {
                    return Err(KernelError::generic(
                        "aggregate query used an undeclared retained relation",
                    ));
                }
                *declared = retained.clone();
            }
        }
        let schema = job.aggregate.schema.clone();
        #[cfg(test)]
        super::observations::record(|counts| {
            counts.executed_aggregates.push(job.aggregate.aggs.len())
        });
        job.prefix
            .push(PlanNode::new(job.aggregate, job.aggregate_inputs));
        let result = executor
            .execute_plan(Plan {
                schema: schema.clone(),
                nodes: job.prefix,
            })?
            .into_data()?;
        let arrow: Schema = schema.as_ref().try_into_arrow()?;
        let mut batches = Vec::new();
        for data in result {
            let data = data?;
            batches.push(crate::lint::structure::query_to_arrow(
                data.as_ref(),
                Arc::new(arrow.clone()),
            )?);
        }
        for (index, mapping, origins) in job.consumers {
            prepared.outputs[index].1.batches.extend(
                batches
                    .iter()
                    .cloned()
                    .map(|batch| (batch, mapping.clone(), origins.clone())),
            );
        }
    }
    Ok(prepared)
}

struct Job {
    prefix: Vec<PlanNode>,
    aggregate: Aggregate,
    aggregate_inputs: Vec<usize>,
    consumers: Vec<(usize, ColumnMapping, Vec<Location>)>,
}

fn same_schema(left: &SchemaRef, right: &SchemaRef) -> bool {
    if left != right {
        return false;
    }
    let left: Result<Schema, _> = left.as_ref().try_into_arrow();
    let right: Result<Schema, _> = right.as_ref().try_into_arrow();
    matches!((left, right), (Ok(left), Ok(right)) if left == right)
}

fn same_prefix(left: &[PlanNode], right: &[PlanNode]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(a, b)| {
            a.inputs == b.inputs
                && match (&a.op, &b.op) {
                    (Operator::RelationSource(a), Operator::RelationSource(b)) => {
                        a.id() == b.id() && same_schema(a.schema(), b.schema())
                    }
                    (Operator::Values(a), Operator::Values(b)) => {
                        same_schema(&a.schema, &b.schema) && a.rows == b.rows
                    }
                    (Operator::Project(a), Operator::Project(b)) => {
                        same_schema(&a.schema, &b.schema) && a.expr == b.expr
                    }
                    (Operator::Filter(a), Operator::Filter(b)) => a.predicate == b.predicate,
                    (Operator::UnionAll(_), Operator::UnionAll(_)) => true,
                    (Operator::SemiJoin(a), Operator::SemiJoin(b)) => {
                        a.inverted == b.inverted && a.keys == b.keys
                    }
                    (Operator::PrefixSum(a), Operator::PrefixSum(b)) => {
                        a.input == b.input
                            && a.output == b.output
                            && same_schema(&a.schema, &b.schema)
                    }
                    _ => false,
                }
        })
}

fn same_agg(left: &Agg, right: &Agg) -> bool {
    match (left, right) {
        (Agg::Min(a), Agg::Min(b))
        | (Agg::Max(a), Agg::Max(b))
        | (Agg::Sum(a), Agg::Sum(b))
        | (Agg::Count(a), Agg::Count(b))
        | (Agg::FirstNonNull(a), Agg::FirstNonNull(b)) => a == b,
        (Agg::CountStar, Agg::CountStar) => true,
        (Agg::MinNonNullBy(a), Agg::MinNonNullBy(b))
        | (Agg::MaxNonNullBy(a), Agg::MaxNonNullBy(b)) => {
            a.value == b.value && a.null_sentinel == b.null_sentinel && a.key == b.key
        }
        _ => false,
    }
}

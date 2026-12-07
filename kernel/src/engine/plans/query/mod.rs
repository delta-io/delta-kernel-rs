//! Eager in-memory execution of Kernel relational plans.
//!
//! [`SyncQueryExecutor`] owns retained Arrow batches and evaluates every plan node in
//! topological order. It performs no file or storage I/O.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use itertools::Itertools;

use self::aggs::eval_aggregate;
use self::prefix_sum::eval_prefix_sum;
use crate::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, ListArray, RecordBatch};
use crate::arrow::compute::filter_record_batch;
use crate::arrow::datatypes::Schema as ArrowSchema;
use crate::arrow::row::{OwnedRow, RowConverter, SortField};
use crate::engine::arrow_conversion::{TryFromArrow as _, TryIntoArrow as _};
use crate::engine::arrow_data::{ArrowEngineData, EngineDataArrowExt};
use crate::engine::arrow_expression::evaluate_expression::extract_column_ref;
use crate::engine::arrow_expression::{ArrowEvaluationHandler, extract_column};
use crate::engine::arrow_utils::fix_record_batch_nested_null_masks;
use crate::expressions::{ArrayData, ColumnName, PredicateRef, Scalar};
use crate::plans::ir::nodes::{Operator, Project, RelationId, RelationRef, SemiJoin, Values};
use crate::plans::ir::plan::{Plan, PlanNode};
use crate::plans::{Operation, PlanExecutor, PlanResult, ScopedPlanExecutor};
use crate::schema::{ArrayType, SchemaRef, StructType};
use crate::{EvaluationHandler as _, KernelError, KernelResult};

pub(in crate::engine) mod aggs;
mod prefix_sum;

/// An eager query executor whose retained relations live until the executor is dropped.
///
/// Supports Values, RelationSource, Project, Filter, UnionAll, Aggregate, PrefixSum and SemiJoin.
/// All I/O operations and scan/write nodes are rejected, including disconnected nodes.
/// This executor is for explicit in-memory queries; it provides no acquisition or Engine fallback.
///
/// All intermediate results are materialized together; there is no spilling or memory bound.
/// Aggregate group order is unspecified. Min, Max and Sum accept LONG operands; PrefixSum also
/// requires LONG. Arithmetic overflow returns an error without a partial query result.
///
/// A retained reference can only be read through this executor. Dropping the executor releases
/// its retained batches; batches already returned to the caller can keep their arrays alive.
///
/// ```
/// use delta_kernel::engine::plans::query::SyncQueryExecutor;
/// use delta_kernel::plans::{PlanBuilder, PlanExecutor, ScopedPlanExecutor};
/// use delta_kernel::schema::schema_ref;
///
/// let scope = SyncQueryExecutor::new();
/// let input = PlanBuilder::values(
///     schema_ref! { not_null "value": LONG },
///     vec![vec![7i64.into()]],
/// )?.build()?;
/// let retained = scope.execute_and_retain("input", input)?;
/// let foreign = PlanBuilder::relation_source(retained).build()?;
/// assert!(SyncQueryExecutor::new().execute_plan(foreign).is_err());
/// # Ok::<(), delta_kernel::KernelError>(())
/// ```
#[derive(Default)]
pub struct SyncQueryExecutor {
    relation_store: RelationStore,
}

impl SyncQueryExecutor {
    /// Creates an empty relation scope.
    pub fn new() -> Self {
        Self::default()
    }

    /// Retains one Arrow batch in this scope; `name` is a debug hint in the returned reference.
    ///
    /// The batch must exactly match the declared schema, including order, nullability and metadata.
    /// The returned reference remains readable through this executor until it is dropped.
    pub fn create_ref(
        &self,
        name: &str,
        schema: SchemaRef,
        record_batch: RecordBatch,
    ) -> KernelResult<RelationRef> {
        retain_relation(&self.relation_store, name, schema, vec![record_batch])
    }

    /// Checks known operator and aggregate/key type capabilities without evaluating rows.
    ///
    /// Inspects every node, including disconnected nodes. Unsupported I/O, aggregate operand or
    /// output types, grouping keys and prefix-sum operands return an error before execution.
    /// No retained relation is resolved and no expression, aggregate state or input row is
    /// evaluated.
    ///
    /// Success does not rule out value-dependent failures, including arithmetic overflow, or
    /// unsupported expression evaluation. These remain execution errors. Declared schemas and
    /// references must still describe valid plans; this is not a complete plan type checker.
    pub fn validate_plan(plan: &Plan) -> KernelResult<()> {
        let mut schemas: Vec<&SchemaRef> = Vec::with_capacity(plan.nodes.len());
        for node in &plan.nodes {
            if matches!(
                node.op,
                Operator::ScanJson(_)
                    | Operator::ScanParquet(_)
                    | Operator::DynamicScan(_)
                    | Operator::WriteJson(_)
                    | Operator::WriteParquet(_)
            ) {
                return Err(forbidden_operator(&node.op));
            }
            validate_inputs(node, schemas.len())?;
            let schema = match &node.op {
                Operator::Values(values) => &values.schema,
                Operator::RelationSource(source) => source.schema(),
                Operator::Project(project) => &project.schema,
                Operator::Filter(_) | Operator::SemiJoin(_) => schemas[node.inputs[0]],
                Operator::UnionAll(_) => {
                    let first = node
                        .inputs
                        .first()
                        .ok_or_else(|| KernelError::schema("UnionAll requires an input schema"))?;
                    schemas[*first]
                }
                Operator::Aggregate(aggregate) => {
                    aggs::validate_aggregate(aggregate, schemas[node.inputs[0]])?;
                    &aggregate.schema
                }
                Operator::PrefixSum(prefix) => {
                    require_long_column(schemas[node.inputs[0]], &prefix.input)?;
                    &prefix.schema
                }
                op => return Err(forbidden_operator(op)),
            };
            let _: ArrowSchema = schema.as_ref().try_into_arrow()?;
            schemas.push(schema);
        }
        if schemas.is_empty() {
            return Err(KernelError::generic("plan has no nodes"));
        }
        Ok(())
    }

    fn eval_plan(&self, plan: Plan) -> KernelResult<Vec<RecordBatch>> {
        Self::validate_plan(&plan)?;
        eval_plan(plan, Some(&self.relation_store), |op, _, _| {
            Err(forbidden_operator(&op))
        })
    }
}

impl PlanExecutor for SyncQueryExecutor {
    fn execute_op(&self, op: Operation) -> KernelResult<PlanResult> {
        match op {
            Operation::IoOperation(_) => Err(KernelError::unsupported(
                "SyncQueryExecutor does not support I/O operations",
            )),
            Operation::QueryPlan(plan) => Ok(data_result(self.eval_plan(plan)?)),
        }
    }
}

impl ScopedPlanExecutor for SyncQueryExecutor {
    fn execute_and_retain(&self, name: &str, plan: Plan) -> KernelResult<RelationRef> {
        let schema = plan.schema.clone();
        let batches = self.eval_plan(plan)?;
        retain_relation(&self.relation_store, name, schema, batches)
    }
}

// Distinct IDs prevent a ref from another scope from resolving to a local relation.
static NEXT_RELATION_ID: AtomicU64 = AtomicU64::new(0);

pub(in crate::engine) type RelationStore = Mutex<HashMap<RelationId, RetainedRelation>>;

pub(in crate::engine) struct RetainedRelation {
    schema: SchemaRef,
    pub(in crate::engine) batches: Vec<RecordBatch>,
}

pub(in crate::engine) fn data_result(terminal: Vec<RecordBatch>) -> PlanResult {
    let batches = terminal
        .into_iter()
        .map(|batch| Ok(Box::new(ArrowEngineData::new(batch)) as _));
    PlanResult::Data(Box::new(batches))
}

pub(in crate::engine) fn eval_plan(
    plan: Plan,
    relation_store: Option<&RelationStore>,
    mut leaf: impl FnMut(Operator, &[usize], &[Vec<RecordBatch>]) -> KernelResult<Vec<RecordBatch>>,
) -> KernelResult<Vec<RecordBatch>> {
    let mut outputs: Vec<Vec<RecordBatch>> = Vec::with_capacity(plan.nodes.len());
    for node in plan.nodes {
        validate_inputs(&node, outputs.len())?;
        let PlanNode { op, inputs } = node;
        let output = match op {
            Operator::Values(values) => Ok(vec![values_to_record_batch(values)?]),
            Operator::RelationSource(relation_ref) => {
                eval_relation_source(&relation_ref, relation_store)
            }
            Operator::UnionAll(_) => Ok(Vec::from_iter(
                inputs.iter().flat_map(|&i| outputs[i].iter().cloned()),
            )),
            Operator::Project(project) => eval_project(project, &outputs[inputs[0]]),
            Operator::Filter(filter) => eval_filter(filter.predicate, &outputs[inputs[0]]),
            Operator::Aggregate(aggregate) => eval_aggregate(&aggregate, &outputs[inputs[0]]),
            Operator::PrefixSum(prefix_sum) => eval_prefix_sum(&prefix_sum, &outputs[inputs[0]]),
            Operator::SemiJoin(join) => {
                eval_semi_join(join, &outputs[inputs[0]], &outputs[inputs[1]])
            }
            op => leaf(op, &inputs, &outputs),
        }?;
        // Consumers see child null masks combined with all ancestors, including new structs.
        outputs.push(
            output
                .into_iter()
                .map(fix_record_batch_nested_null_masks)
                .try_collect()?,
        );
    }
    outputs
        .pop()
        .ok_or_else(|| KernelError::generic("plan has no nodes"))
}

pub(in crate::engine) fn retain_relation(
    relation_store: &RelationStore,
    name: &str,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> KernelResult<RelationRef> {
    validate_relation_batches(&schema, &batches)?;
    let counter = NEXT_RELATION_ID
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .map_err(|_| KernelError::internal_error("relation id space exhausted"))?;
    let id = format!("{name}-{counter}");
    relation_store
        .lock()
        .map_err(|_| KernelError::internal_error("retained relations mutex poisoned"))?
        .insert(
            id.clone(),
            RetainedRelation {
                schema: schema.clone(),
                batches,
            },
        );
    Ok(RelationRef::new(id, schema))
}

/// Encodes `columns` of `batch` as one comparable/hashable [`OwnedRow`] key per input row.
///
/// Empty `columns` (e.g. ungrouped aggregation) yields a vec of empty keys that self-compare equal
pub(in crate::engine) fn encode_keys_as_rows(
    batch: &RecordBatch,
    columns: &[ColumnName],
) -> KernelResult<Vec<OwnedRow>> {
    if columns.is_empty() {
        let key = RowConverter::new(vec![])?.parser().parse(&[]).owned();
        return Ok(vec![key; batch.num_rows()]);
    }
    let arrays: Vec<_> = columns
        .iter()
        .map(|name| extract_column(batch, name))
        .try_collect()?;
    // Constructing RowConverter requires a `SortField`. We initialize default, unsorted field for
    // each column.
    let sort_fields = arrays
        .iter()
        .map(|array| SortField::new(array.data_type().clone()))
        .collect();
    let converter = RowConverter::new(sort_fields)?;
    let rows = converter.convert_columns(&arrays)?;
    Ok(rows.iter().map(|row| row.owned()).collect())
}

/// Materialize a [`Values`] node's literal rows into a [`RecordBatch`]. An empty relation (the
/// [`PlanBuilder::build`] output for an absent input) yields zero-row data.
///
/// [`PlanBuilder::build`]: crate::plans::PlanBuilder::build
pub(in crate::engine) fn values_to_record_batch(values: Values) -> KernelResult<RecordBatch> {
    let Values { schema, rows } = values;
    if rows.iter().any(|row| row.len() != schema.num_fields()) {
        return Err(KernelError::generic(
            "Values row width does not match schema",
        ));
    }
    let columns: Vec<ArrayRef> = schema
        .fields()
        .enumerate()
        .map(|(col, field)| -> KernelResult<ArrayRef> {
            let element_type = ArrayType::new(field.data_type().clone(), true);
            let column = ArrayData::try_new(element_type, rows.iter().map(|row| row[col].clone()))?;
            // This produces a single array row. The array contains n elements, one for each
            // attribute of the column.
            let list = Scalar::Array(column).to_array(1)?;
            let list = list.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                KernelError::generic("Values: Scalar::Array did not lower to a ListArray")
            })?;
            let (_field, _offsets, values, _nulls) = list.clone().into_parts();
            Ok(values)
        })
        .try_collect()?;
    let schema = Arc::new(schema.as_ref().try_into_arrow()?);
    Ok(RecordBatch::try_new_with_options(
        schema,
        columns,
        &crate::arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )?)
}

fn validate_inputs(node: &PlanNode, prior_nodes: usize) -> KernelResult<()> {
    let arity = match node.op {
        Operator::Values(_)
        | Operator::RelationSource(_)
        | Operator::ScanJson(_)
        | Operator::ScanParquet(_) => Some(0),
        Operator::Project(_)
        | Operator::Filter(_)
        | Operator::Aggregate(_)
        | Operator::PrefixSum(_)
        | Operator::DynamicScan(_) => Some(1),
        Operator::SemiJoin(_) => Some(2),
        Operator::UnionAll(_) | Operator::WriteJson(_) | Operator::WriteParquet(_) => None,
    };
    if arity.is_some_and(|n| node.inputs.len() != n)
        || node.inputs.iter().any(|&i| i >= prior_nodes)
    {
        return Err(KernelError::generic(
            "plan node has invalid input indices or arity",
        ));
    }
    Ok(())
}

fn forbidden_operator(op: &Operator) -> KernelError {
    KernelError::unsupported(format!("SyncQueryExecutor does not support {op}"))
}

fn eval_relation_source(
    relation_ref: &RelationRef,
    relation_store: Option<&RelationStore>,
) -> KernelResult<Vec<RecordBatch>> {
    let relation_store = relation_store.ok_or_else(|| {
        KernelError::unsupported("RelationSource requires an executor that can store relations")
    })?;
    let retained_relations = relation_store
        .lock()
        .map_err(|_| KernelError::internal_error("retained relations mutex poisoned"))?;
    let retained = retained_relations.get(relation_ref.id()).ok_or_else(|| {
        KernelError::generic(format!(
            "RelationSource references unknown relation id {}",
            relation_ref.id()
        ))
    })?;
    let retained_schema: ArrowSchema = retained.schema.as_ref().try_into_arrow()?;
    let reference_schema: ArrowSchema = relation_ref.schema().as_ref().try_into_arrow()?;
    if &retained.schema != relation_ref.schema() || retained_schema != reference_schema {
        return Err(KernelError::generic(format!(
            "RelationSource schema does not match retained relation id {}",
            relation_ref.id()
        )));
    }
    // RecordBatch clones share their Arrow arrays and is relatively cheap.
    Ok(retained.batches.clone())
}

fn validate_relation_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> KernelResult<()> {
    let arrow_schema: ArrowSchema = schema.as_ref().try_into_arrow()?;
    for batch in batches {
        if batch.schema().as_ref() != &arrow_schema {
            return Err(KernelError::generic(
                "record batch schema does not match relation schema",
            ));
        }
    }
    Ok(())
}

fn eval_project(project: Project, input: &[RecordBatch]) -> KernelResult<Vec<RecordBatch>> {
    let Some(first_batch) = input.first() else {
        return Ok(vec![]);
    };
    let input_schema = Arc::new(StructType::try_from_arrow(first_batch.schema().as_ref())?);
    let evaluator = ArrowEvaluationHandler.new_expression_evaluator(
        input_schema,
        project.expr,
        project.schema.as_ref().clone().into(),
    )?;
    input
        .iter()
        .map(|batch| {
            evaluator
                .evaluate(&ArrowEngineData::new(batch.clone()))?
                .try_into_record_batch()
        })
        .collect()
}

fn eval_filter(predicate: PredicateRef, input: &[RecordBatch]) -> KernelResult<Vec<RecordBatch>> {
    let Some(first_batch) = input.first() else {
        return Ok(vec![]);
    };
    let input_schema = Arc::new(StructType::try_from_arrow(first_batch.schema().as_ref())?);
    let evaluator = ArrowEvaluationHandler.new_predicate_evaluator(input_schema, predicate)?;
    input
        .iter()
        .map(|batch| {
            let mask = evaluator
                .evaluate(&ArrowEngineData::new(batch.clone()))?
                .try_into_record_batch()?;
            let mask = mask
                .column(0)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    KernelError::generic("Filter predicate did not produce a boolean array")
                })?;
            Ok(filter_record_batch(batch, mask)?)
        })
        .collect()
}

fn eval_semi_join(
    join: SemiJoin,
    probe: &[RecordBatch],
    build: &[RecordBatch],
) -> KernelResult<Vec<RecordBatch>> {
    let probe_columns = Vec::from_iter(join.keys.iter().map(|key| key.probe().clone()));
    let build_columns = Vec::from_iter(join.keys.iter().map(|key| key.build().clone()));
    let mut build_keys = HashSet::new();
    for batch in build {
        build_keys.extend(encode_keys_as_rows(batch, &build_columns)?);
    }

    probe
        .iter()
        .map(|batch| {
            let keep = encode_keys_as_rows(batch, &probe_columns)?
                .into_iter()
                .map(|key| join.inverted != build_keys.contains(&key));
            Ok(filter_record_batch(batch, &BooleanArray::from_iter(keep))?)
        })
        .collect()
}

fn require_long_column(schema: &StructType, name: &ColumnName) -> KernelResult<()> {
    if schema.field_at(name)?.data_type() != &crate::schema::DataType::LONG {
        return Err(KernelError::unsupported(format!(
            "SyncQueryExecutor operand `{name}` has non-LONG type"
        )));
    }
    Ok(())
}

/// Extracts `name` from `batch` as a LONG column.
///
/// # Errors
///
/// Returns an error if the column is missing or is not LONG.
fn extract_long_column<'a>(
    batch: &'a RecordBatch,
    name: &ColumnName,
) -> KernelResult<&'a Int64Array> {
    let array = extract_column_ref(batch, name)?;
    array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
        KernelError::unsupported(format!(
            "SyncPlanExecutor operand `{name}` has non-LONG type"
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use url::Url;

    use super::SyncQueryExecutor;
    use crate::KernelResult;
    use crate::arrow::array::{ArrayRef, Int64Array, RecordBatch, StructArray};
    use crate::arrow::buffer::NullBuffer;
    use crate::arrow::datatypes::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use crate::engine::arrow_conversion::TryIntoArrow as _;
    use crate::engine::arrow_data::EngineDataArrowExt;
    use crate::expressions::{Expression, Predicate, col, column_name, expr};
    use crate::plans::ir::nodes::{
        Agg, DynamicScan, FileType, Filter, Operator, ScanJson, ScanParquet, Values, WriteJson,
        WriteParquet,
    };
    use crate::plans::ir::plan::{Plan, PlanNode};
    use crate::plans::{IoOperation, Operation, PlanBuilder, PlanExecutor, ScopedPlanExecutor};
    use crate::schema::{DataType, SchemaRef, StructField, StructType, schema_ref};

    #[test]
    fn production_executor_aggregates_literal_rows() -> KernelResult<()> {
        // GIVEN: a pure query with three exact LONG contributions.
        let plan = PlanBuilder::values(
            schema_ref! { nullable "value": LONG },
            vec![vec![2i64.into()], vec![3i64.into()], vec![7i64.into()]],
        )?
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::sum(column_name!("value")), "sum"))?
        .build()?;

        // WHEN: the production executor evaluates the query through its public interface.
        let batches = SyncQueryExecutor::new()
            .execute_plan(plan)?
            .into_data()?
            .map(|b| b?.try_into_record_batch())
            .collect::<KernelResult<Vec<_>>>()?;

        // THEN: every contribution appears in one exact aggregate result.
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            12
        );
        Ok(())
    }

    #[rstest]
    #[case::global(false)]
    #[case::grouped(true)]
    fn empty_input_preserves_global_and_grouped_semantics(
        #[case] grouped: bool,
    ) -> KernelResult<()> {
        // GIVEN: an empty retained relation with a qualified nullable LONG column.
        let schema = schema_ref! { nullable "value": LONG };
        let scope = SyncQueryExecutor::new();
        let batch = RecordBatch::new_empty(Arc::new(schema.as_ref().try_into_arrow()?));
        let source = scope.create_ref("empty", schema, batch)?;
        let input = PlanBuilder::relation_source(source);
        let keys = if grouped {
            vec![column_name!("value")]
        } else {
            vec![]
        };
        let plan = input
            .aggregate_by(keys, |a| {
                a.aggregate_as(Agg::count_star(), "count")
                    .aggregate_as(Agg::sum(column_name!("value")), "sum")
            })?
            .build()?;

        // WHEN: the empty relation is aggregated.
        let batches = collect(&scope, plan)?;

        // THEN: grouping emits no rows; a global query emits COUNT zero and SUM NULL.
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            usize::from(!grouped)
        );
        if !grouped {
            assert_eq!(longs(&batches[0], 0), vec![Some(0)]);
            assert_eq!(longs(&batches[0], 1), vec![None]);
        }
        Ok(())
    }

    #[test]
    fn retained_multibatch_aggregates_all_groups_and_nulls() -> KernelResult<()> {
        // GIVEN: groups span two retained batches, with one NULL value and one NULL key.
        let schema = schema_ref! { nullable "key": LONG, nullable "value": LONG };
        let scope = SyncQueryExecutor::new();
        let mut sources = vec![];
        for (keys, values) in [
            (vec![Some(1), Some(2), None], vec![Some(3), None, Some(11)]),
            (vec![Some(1), Some(2), None], vec![Some(7), Some(5), None]),
        ] {
            let batch = RecordBatch::try_new(
                Arc::new(schema.as_ref().try_into_arrow()?),
                vec![
                    Arc::new(Int64Array::from(keys)),
                    Arc::new(Int64Array::from(values)),
                ],
            )?;
            sources.push(PlanBuilder::relation_source(scope.create_ref(
                "groups",
                schema.clone(),
                batch,
            )?));
        }
        let source = scope.execute_and_retain("all", PlanBuilder::union_all(sources)?.build()?)?;
        let plan = PlanBuilder::relation_source(source)
            .aggregate_by([column_name!("key")], |a| {
                a.aggregate_as(Agg::sum(column_name!("value")), "sum")
                    .aggregate_as(Agg::count(column_name!("value")), "count")
            })?
            .build()?;

        // WHEN: the retained multi-batch relation is grouped without sorting its inputs.
        let batches = collect(&scope, plan)?;
        let mut rows = vec![];
        for b in batches {
            rows.extend(longs(&b, 0).into_iter().zip(longs(&b, 1)).zip(longs(&b, 2)));
        }
        rows.sort();

        // THEN: every group includes its exact cross-batch contributions, excluding NULL values.
        assert_eq!(
            rows,
            vec![
                ((None, Some(11)), Some(1)),
                ((Some(1), Some(10)), Some(2)),
                ((Some(2), Some(5)), Some(1))
            ]
        );
        Ok(())
    }

    #[rstest]
    #[case::sum(false)]
    #[case::prefix(true)]
    fn checked_overflow_fails_the_query(#[case] prefix: bool) -> KernelResult<()> {
        // GIVEN: each contribution fits LONG but their sum does not.
        let input = PlanBuilder::values(
            schema_ref! { not_null "value": LONG },
            vec![vec![i64::MAX.into()], vec![1i64.into()]],
        )?;
        let plan = if prefix {
            input.prefix_sum(column_name!("value"), "offset")?
        } else {
            input.aggregate_ungrouped(|a| a.aggregate_as(Agg::sum(column_name!("value")), "sum"))?
        }
        .build()?;

        // WHEN: the production executor evaluates every intermediate eagerly.
        let error = SyncQueryExecutor::new().execute_plan(plan).err().unwrap();

        // THEN: overflow is an execution failure, with no returned partial stream.
        assert!(error.to_string().contains("overflowed i64"), "{error}");
        Ok(())
    }

    #[test]
    fn scope_owns_inputs_and_returned_results_outlive_the_scope() -> KernelResult<()> {
        // GIVEN: an Arrow array has no remaining owner except its retained relation.
        let array = Arc::new(Int64Array::from(vec![Some(4), None]));
        let weak = Arc::downgrade(&array);
        let schema = schema_ref! { nullable "value": LONG };
        let scope = SyncQueryExecutor::new();
        let batch = RecordBatch::try_new(Arc::new(schema.as_ref().try_into_arrow()?), vec![array])?;
        let source = scope.create_ref("lifetime", schema, batch)?;
        assert!(weak.upgrade().is_some());

        // WHEN: a result is returned, and its relation scope is then dropped.
        let result = collect(
            &scope,
            PlanBuilder::relation_source(source.clone()).build()?,
        )?;
        drop(scope);

        // THEN: the result keeps its original arrays alive; a new scope cannot resolve the ref.
        assert_eq!(longs(&result[0], 0), vec![Some(4), None]);
        assert!(weak.upgrade().is_some());
        let foreign =
            SyncQueryExecutor::new().execute_plan(PlanBuilder::relation_source(source).build()?);
        assert!(
            foreign
                .err()
                .unwrap()
                .to_string()
                .contains("unknown relation id")
        );
        drop(result);
        assert!(weak.upgrade().is_none());
        Ok(())
    }

    #[test]
    fn simultaneous_scopes_cannot_resolve_each_others_references() -> KernelResult<()> {
        // GIVEN: two active scopes retain relations with the same name and schema.
        let schema = schema_ref! { not_null "value": LONG };
        let a = SyncQueryExecutor::new();
        let b = SyncQueryExecutor::new();
        let batch = RecordBatch::new_empty(Arc::new(schema.as_ref().try_into_arrow()?));
        let foreign = a.create_ref("same", schema.clone(), batch.clone())?;
        let local = b.create_ref("same", schema, batch)?;

        // WHEN: the second scope reads the first scope's ref.
        let error = b
            .execute_plan(PlanBuilder::relation_source(foreign).build()?)
            .err()
            .unwrap();

        // THEN: global ID allocation prevents accidental resolution to the local relation.
        assert!(error.to_string().contains("unknown relation id"));
        assert_eq!(
            collect(&b, PlanBuilder::relation_source(local).build()?)?[0].num_rows(),
            0
        );
        Ok(())
    }

    #[rstest]
    #[case::data_type(schema_ref! { not_null "value": STRING })]
    #[case::name(schema_ref! { not_null "other": LONG })]
    #[case::nullability(schema_ref! { nullable "value": LONG })]
    fn retention_rejects_schema_mismatch(#[case] declared: SchemaRef) -> KernelResult<()> {
        // GIVEN: an exact non-null LONG batch and a conflicting relation declaration.
        let actual = schema_ref! { not_null "value": LONG };
        let batch = RecordBatch::try_new(
            Arc::new(actual.as_ref().try_into_arrow()?),
            vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef],
        )?;

        // WHEN: the conflicting schema is supplied to the retention interface.
        let result = SyncQueryExecutor::new().create_ref("invalid", declared, batch);

        // THEN: no ref is returned for a differently typed, named, or nullable relation.
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("schema does not match")
        );
        Ok(())
    }

    #[rstest]
    #[case::empty(vec![])]
    #[case::future_input(vec![PlanNode::new(
        Filter { predicate: Arc::new(Predicate::TRUE) }, vec![0]
    )])]
    #[case::missing_input(vec![PlanNode::new(
        Filter { predicate: Arc::new(Predicate::TRUE) }, vec![]
    )])]
    #[case::extra_input(vec![PlanNode::new(
        Values::new(schema_ref! { not_null "value": LONG }, vec![]), vec![0]
    )])]
    #[case::short_values(vec![PlanNode::new(
        Values::new(schema_ref! { not_null "value": LONG }, vec![vec![]]), vec![]
    )])]
    fn malformed_handbuilt_plans_return_errors(#[case] nodes: Vec<PlanNode>) {
        // GIVEN: a plan bypasses builder validation and violates a basic structural invariant.
        let plan = Plan {
            schema: schema_ref! { not_null "value": LONG },
            nodes,
        };

        // WHEN: it reaches the production execution interface.
        let result = SyncQueryExecutor::new().execute_plan(plan);

        // THEN: execution returns an error instead of indexing unvalidated input or rows.
        assert!(result.is_err());
    }

    #[rstest]
    #[case::listing(0)]
    #[case::read(1)]
    #[case::write(2)]
    #[case::head(3)]
    #[case::copy(4)]
    #[case::footer(5)]
    fn rejects_all_io_operations(#[case] kind: usize) -> KernelResult<()> {
        // GIVEN: an explicit I/O operation, even though test-utils also exposes an I/O executor.
        let url = Url::parse("memory:///never-read-or-written")?;
        let op = match kind {
            0 => IoOperation::file_listing(url, None),
            1 => IoOperation::read_bytes(vec![]),
            2 => IoOperation::write_bytes(url, bytes::Bytes::new(), false),
            3 => IoOperation::head_file(url),
            4 => IoOperation::AtomicCopy {
                source: url.clone(),
                destination: url,
            },
            _ => IoOperation::parquet_footer(crate::FileMeta {
                location: url,
                last_modified: 0,
                size: 1,
            }),
        };

        // WHEN: the query executor receives the operation.
        let result = SyncQueryExecutor::new().execute_op(Operation::IoOperation(op));

        // THEN: it rejects the operation independently of enabled test features.
        assert!(
            result
                .err()
                .unwrap()
                .to_string()
                .contains("does not support I/O")
        );
        Ok(())
    }

    #[rstest]
    #[case::json_scan(0)]
    #[case::parquet_scan(1)]
    #[case::dynamic_scan(2)]
    #[case::json_write(3)]
    #[case::parquet_write(4)]
    fn rejects_forbidden_operators_even_when_disconnected(
        #[case] kind: usize,
        #[values(false, true)] disconnected: bool,
    ) -> KernelResult<()> {
        // GIVEN: a forbidden node is disconnected from the valid terminal Values node.
        let schema = schema_ref! { not_null "value": LONG };
        let url = Url::parse("memory:///never-read-or-written")?;
        let op = match kind {
            0 => Operator::ScanJson(ScanJson {
                files: vec![],
                file_constant_columns: vec![],
                schema: schema.clone(),
            }),
            1 => Operator::ScanParquet(ScanParquet {
                files: vec![],
                file_constant_columns: vec![],
                schema: schema.clone(),
            }),
            2 => Operator::DynamicScan(DynamicScan {
                schema: schema.clone(),
                file_type: FileType::Json,
                base_url: url,
                file_constant_columns: vec![],
                path_column: column_name!("path"),
                file_size_column: column_name!("size"),
                last_modified_column: column_name!("mtime"),
                dv_column: None,
            }),
            3 => Operator::WriteJson(WriteJson {
                schema: schema.clone(),
                file_path: url,
                overwrite: false,
                ordered: true,
            }),
            _ => Operator::WriteParquet(WriteParquet::new(schema.clone(), url)),
        };
        let forbidden = PlanNode::new(op, vec![]);
        let terminal = PlanNode::new(Values::new(schema.clone(), vec![vec![1i64.into()]]), vec![]);
        let nodes = if disconnected {
            vec![forbidden, terminal]
        } else {
            vec![forbidden]
        };
        let plan = Plan { schema, nodes };
        let scope = SyncQueryExecutor::new();

        // WHEN: either public query entry point receives the full plan.
        let error = scope.execute_plan(plan.clone()).err().unwrap();
        let retain_error = scope.execute_and_retain("blocked", plan).err().unwrap();

        // THEN: disconnected forbidden work cannot be pruned into a successful pure result.
        assert!(error.to_string().contains("does not support"));
        assert!(retain_error.to_string().contains("does not support"));
        Ok(())
    }

    #[test]
    fn disconnected_pure_overflow_is_still_evaluated() -> KernelResult<()> {
        // GIVEN: an overflowing aggregate precedes an independent valid terminal relation.
        let mut plan = PlanBuilder::values(
            schema_ref! { not_null "value": LONG },
            vec![vec![i64::MAX.into()], vec![1i64.into()]],
        )?
        .aggregate_ungrouped(|a| a.aggregate_as(Agg::sum(column_name!("value")), "sum"))?
        .build()?;
        plan.nodes.push(PlanNode::new(
            Values::new(plan.schema.clone(), vec![vec![1i64.into()]]),
            vec![],
        ));

        // WHEN: the complete eager query is evaluated.
        let error = SyncQueryExecutor::new().execute_plan(plan).err().unwrap();

        // THEN: an unused intermediate failure cannot be hidden by its unrelated terminal.
        assert!(error.to_string().contains("overflowed i64"));
        Ok(())
    }

    #[test]
    fn sync_and_production_scopes_do_not_reuse_relation_ids() -> KernelResult<()> {
        // GIVEN: both adapters retain different batches under the same debug name.
        let sync = crate::engine::sync::plan::SyncPlanExecutor::default().get_scoped();
        let scope = SyncQueryExecutor::new();
        let schema = schema_ref! { not_null "value": LONG };
        let batch = RecordBatch::new_empty(Arc::new(schema.as_ref().try_into_arrow()?));
        let from_sync = sync.create_ref("same", schema.clone(), batch.clone())?;
        let from_production = scope.create_ref("same", schema, batch)?;

        // WHEN: each adapter attempts to read the other's reference.
        let first = scope.execute_plan(PlanBuilder::relation_source(from_sync).build()?);
        let second = sync.execute_plan(PlanBuilder::relation_source(from_production).build()?);

        // THEN: both reject foreign references even with feature unification and identical names.
        assert!(
            first
                .err()
                .unwrap()
                .to_string()
                .contains("unknown relation id")
        );
        assert!(
            second
                .err()
                .unwrap()
                .to_string()
                .contains("unknown relation id")
        );
        Ok(())
    }

    #[test]
    fn unsupported_aggregate_preflight_precedes_runtime_overflow() -> KernelResult<()> {
        // GIVEN: an overflowing pure aggregate precedes an unsupported independent INTEGER MIN.
        let mut plan = PlanBuilder::values(
            schema_ref! { not_null "value": LONG },
            vec![vec![i64::MAX.into()], vec![1i64.into()]],
        )?
        .aggregate_ungrouped(|a| a.sum(column_name!("value")))?
        .build()?;
        let mut unsupported = PlanBuilder::values(
            schema_ref! { not_null "value": INTEGER },
            vec![vec![1i32.into()]],
        )?
        .aggregate_ungrouped(|a| a.min(column_name!("value")))?
        .build()?;
        let offset = plan.nodes.len();
        for node in &mut unsupported.nodes {
            for input in &mut node.inputs {
                *input += offset;
            }
        }
        plan.schema = unsupported.schema;
        plan.nodes.extend(unsupported.nodes);

        // WHEN: the production scope is asked to execute the entire declaration.
        let error = SyncQueryExecutor::new().execute_plan(plan).err().unwrap();

        // THEN: unsupported static capabilities are known before any unrelated overflow can run.
        assert!(
            matches!(
                error.without_backtrace(),
                crate::KernelError::Unsupported(_)
            ),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn static_preflight_does_not_evaluate_valid_long_overflow() -> KernelResult<()> {
        // GIVEN: all declared types are supported, although evaluating their values overflows.
        let plan = PlanBuilder::values(
            schema_ref! { not_null "value": LONG },
            vec![vec![i64::MAX.into()], vec![1i64.into()]],
        )?
        .aggregate_ungrouped(|a| a.sum(column_name!("value")))?
        .build()?;

        // WHEN: capability validation runs before the actual query.
        SyncQueryExecutor::validate_plan(&plan)?;
        let error = SyncQueryExecutor::new().execute_plan(plan).err().unwrap();

        // THEN: preflight does not execute or downgrade value-dependent failures to unsupported.
        assert!(error.to_string().contains("overflowed i64"));
        assert!(!matches!(
            error.without_backtrace(),
            crate::KernelError::Unsupported(_)
        ));
        Ok(())
    }

    #[test]
    fn static_preflight_does_not_resolve_retained_relations() -> KernelResult<()> {
        // GIVEN: a declared relation has no backing scope or retained data.
        let source = crate::plans::RelationRef::new(
            "not-retained-anywhere",
            schema_ref! { not_null "value": LONG },
        );
        let plan = PlanBuilder::relation_source(source).build()?;

        // WHEN: only static capabilities are checked, followed by actual execution.
        SyncQueryExecutor::validate_plan(&plan)?;
        let error = SyncQueryExecutor::new().execute_plan(plan).err().unwrap();

        // THEN: relation lookup remains an execution failure rather than a preflight data read.
        assert!(error.to_string().contains("unknown relation id"));
        Ok(())
    }

    #[rstest]
    #[case::integer_min(false)]
    #[case::integer_max(true)]
    fn static_preflight_reuses_exact_long_extrema_policy(
        #[case] maximum: bool,
    ) -> KernelResult<()> {
        // GIVEN: valid Kernel IR declares an INTEGER minimum or maximum, even over empty input.
        let plan = PlanBuilder::values(schema_ref! { not_null "value": INTEGER }, vec![])?
            .aggregate_ungrouped(|a| {
                if maximum {
                    a.max(column_name!("value"))
                } else {
                    a.min(column_name!("value"))
                }
            })?
            .build()?;

        // WHEN: the eager backend's concrete aggregate binder is consulted without any rows.
        let error = SyncQueryExecutor::validate_plan(&plan).unwrap_err();

        // THEN: no widening is inferred for this backend's LONG-only extrema implementation.
        assert!(
            matches!(
                error.without_backtrace(),
                crate::KernelError::Unsupported(_)
            ),
            "{error}"
        );
        Ok(())
    }

    #[rstest]
    #[case::minimum(false)]
    #[case::maximum(true)]
    fn static_preflight_rejects_non_long_selector_keys(#[case] maximum: bool) -> KernelResult<()> {
        // GIVEN: a selector's value and sentinel are supported, but its key is INTEGER.
        let plan = PlanBuilder::values(
            schema_ref! {
                nullable "value": STRING, nullable "sentinel": STRING, nullable "key": INTEGER,
            },
            vec![],
        )?
        .aggregate_ungrouped(|a| {
            let op = if maximum {
                Agg::max_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                )
            } else {
                Agg::min_non_null_by(
                    column_name!("value"),
                    column_name!("sentinel"),
                    column_name!("key"),
                )
            };
            a.aggregate_as(op, "selected")
        })?
        .build()?;

        // WHEN: the selector is preflighted independently of group populations or input values.
        let error = SyncQueryExecutor::validate_plan(&plan).unwrap_err();

        // THEN: the existing LONG key restriction is known before preparing real batch updaters.
        assert!(
            matches!(
                error.without_backtrace(),
                crate::KernelError::Unsupported(_)
            ),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn static_preflight_rejects_unsupported_aggregate_output_type() -> KernelResult<()> {
        // GIVEN: a hand-built declaration asks the COUNT implementation for STRING output.
        let mut plan = PlanBuilder::values(schema_ref! { nullable "value": LONG }, vec![])?
            .aggregate_ungrouped(|a| a.count_star())?
            .build()?;
        let output = schema_ref! { not_null "count": STRING };
        if let Operator::Aggregate(aggregate) = &mut plan.nodes.last_mut().unwrap().op {
            aggregate.schema = output.clone();
        } else {
            panic!("builder did not preserve a global aggregate");
        }
        plan.schema = output;

        // WHEN: the same COUNT binder checks its declared output capability.
        let error = SyncQueryExecutor::validate_plan(&plan).unwrap_err();

        // THEN: an unsupported output cannot evade validation just because there are no rows.
        assert!(
            matches!(
                error.without_backtrace(),
                crate::KernelError::Unsupported(_)
            ),
            "{error}"
        );
        Ok(())
    }

    #[test]
    fn static_preflight_accepts_broader_count_and_first_non_null_operands() -> KernelResult<()> {
        // GIVEN: BOOLEAN operands are valid for COUNT and FIRST_NON_NULL despite narrow extrema.
        let plan = PlanBuilder::values(
            schema_ref! { nullable "flag": BOOLEAN },
            vec![vec![true.into()], vec![false.into()]],
        )?
        .aggregate_ungrouped(|a| {
            a.aggregate_as(Agg::count(column_name!("flag")), "count")
                .aggregate_as(Agg::first_non_null(column_name!("flag")), "first")
        })?
        .build()?;

        // WHEN: capability validation and then actual execution run through the production seam.
        SyncQueryExecutor::validate_plan(&plan)?;
        let batches = collect(&SyncQueryExecutor::new(), plan)?;

        // THEN: the static gate preserves the existing broader aggregate policies.
        assert_eq!(longs(&batches[0], 0), vec![Some(2)]);
        assert!(
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<crate::arrow::array::BooleanArray>()
                .unwrap()
                .value(0)
        );
        Ok(())
    }

    #[rstest]
    fn review_zero_column_values_preserve_count(#[values(0, 2)] rows: usize) -> KernelResult<()> {
        // GIVEN: each empty tuple is a real row in a zero-column literal relation.
        let schema = Arc::new(crate::schema::StructType::try_new([])?);
        let plan = PlanBuilder::values(schema, vec![vec![]; rows])?
            .aggregate_ungrouped(|a| a.count_star())?
            .build()?;

        // WHEN: the production executor counts the literal relation.
        let result = collect(&SyncQueryExecutor::new(), plan)?;

        // THEN: zero rows count as zero and two empty tuples count as two.
        assert_eq!(longs(&result[0], 0), vec![Some(rows as i64)]);
        Ok(())
    }

    #[rstest]
    #[case::top(
        schema_ref! { nullable "a": LONG, nullable "b": LONG },
        schema_ref! { nullable "b": LONG, nullable "a": LONG },
    )]
    #[case::nested(
        schema_ref! { nullable "nested": { nullable "a": LONG, nullable "b": LONG } },
        schema_ref! { nullable "nested": { nullable "b": LONG, nullable "a": LONG } },
    )]
    fn review_reference_schema_order_is_exact(
        #[case] original: SchemaRef,
        #[case] reordered: SchemaRef,
    ) -> KernelResult<()> {
        // GIVEN: one scope retains a batch in its original top-level or nested field order.
        let scope = SyncQueryExecutor::new();
        let expected_schema: Arc<ArrowSchema> = Arc::new(original.as_ref().try_into_arrow()?);
        let source = scope.create_ref(
            "ordered",
            original,
            RecordBatch::new_empty(expected_schema.clone()),
        )?;
        let matching = collect(
            &scope,
            PlanBuilder::relation_source(source.clone()).build()?,
        )?;
        assert_eq!(matching[0].schema(), expected_schema);
        let altered = crate::plans::RelationRef::new(source.id(), reordered);

        // WHEN: a caller reuses that ID with a different declared field order.
        let result = scope.execute_plan(PlanBuilder::relation_source(altered).build()?);

        // THEN: the conflicting declaration errors, while the exact original remains readable.
        assert!(
            result.is_err(),
            "a reordered relation declaration was accepted"
        );
        let matching = collect(&scope, PlanBuilder::relation_source(source).build()?)?;
        assert_eq!(matching[0].schema(), expected_schema);
        Ok(())
    }

    #[rstest]
    fn review_zero_column_aggregate_preserves_global_group(
        #[values(0, 2)] rows: usize,
    ) -> KernelResult<()> {
        // GIVEN: a global aggregate has no keys or output aggregates, over zero or two rows.
        let values = vec![vec![1i64.into()]; rows];
        let plan = PlanBuilder::values(schema_ref! { not_null "value": LONG }, values)?
            .aggregate_ungrouped(|a| a)?
            .aggregate_ungrouped(|a| a.count_star())?
            .build()?;

        // WHEN: another aggregate counts the empty tuples emitted by the first aggregate.
        let result = collect(&SyncQueryExecutor::new(), plan)?;

        // THEN: the global aggregate represents exactly one group, even without output columns.
        assert_eq!(longs(&result[0], 0), vec![Some(1)]);
        Ok(())
    }

    #[rstest]
    fn review_zero_column_project_preserves_input_rows(
        #[values(0, 2)] rows: usize,
    ) -> KernelResult<()> {
        // GIVEN: a scalar projection removes all fields without removing any input rows.
        let values = vec![vec![1i64.into()]; rows];
        let schema = Arc::new(crate::schema::StructType::try_new([])?);
        let plan = PlanBuilder::values(schema_ref! { not_null "value": LONG }, values)?
            .project(Expression::struct_from(Vec::<Expression>::new()), schema)?
            .aggregate_ungrouped(|a| a.count_star())?
            .build()?;

        // WHEN: the public executor counts the projection's zero-column result.
        let result = collect(&SyncQueryExecutor::new(), plan)?;

        // THEN: the existing Arrow expression path keeps the input cardinality.
        assert_eq!(longs(&result[0], 0), vec![Some(rows as i64)]);
        Ok(())
    }

    #[rstest]
    #[case::interval(false)]
    #[case::file(true)]
    fn review_reference_logical_identity(
        #[case] file: bool,
        #[values(false, true)] nested: bool,
    ) -> KernelResult<()> {
        // GIVEN: different Kernel logical types have identical Arrow physical representations.
        let (logical, physical) = if file {
            let logical = DataType::file_type();
            let DataType::File(fields) = logical.clone() else {
                panic!("canonical file type was not a File");
            };
            (logical, DataType::from(*fields))
        } else {
            (DataType::INTERVAL_DAY, DataType::LONG)
        };
        let make_schema = |data_type: DataType| -> KernelResult<SchemaRef> {
            let field = StructField::nullable("value", data_type);
            let field = if nested {
                StructField::nullable("nested", StructType::try_new([field])?)
            } else {
                field
            };
            Ok(Arc::new(StructType::try_new([field])?))
        };
        let original = make_schema(logical.clone())?;
        let alias = make_schema(physical)?;
        assert_ne!(original, alias);
        let arrow_original: Arc<ArrowSchema> = Arc::new(original.as_ref().try_into_arrow()?);
        let arrow_alias: ArrowSchema = alias.as_ref().try_into_arrow()?;
        assert_eq!(arrow_original.as_ref(), &arrow_alias);
        let scope = SyncQueryExecutor::new();
        let source = scope.create_ref(
            "logical",
            original,
            RecordBatch::new_empty(arrow_original.clone()),
        )?;
        let same_logical = crate::plans::RelationRef::new(source.id(), make_schema(logical)?);
        let matching = collect(
            &scope,
            PlanBuilder::relation_source(same_logical.clone()).build()?,
        )?;
        assert_eq!(matching[0].schema(), arrow_original);

        // WHEN: that ID is reused with the physically identical but logically different schema.
        let alias = crate::plans::RelationRef::new(source.id(), alias);
        let result = scope.execute_plan(PlanBuilder::relation_source(alias).build()?);

        // THEN: logical identity remains required, and a fresh same-logical ref remains readable.
        assert!(
            result.is_err(),
            "a different Kernel logical schema was accepted"
        );
        let matching = collect(&scope, PlanBuilder::relation_source(same_logical).build()?)?;
        assert_eq!(matching[0].schema(), arrow_original);
        Ok(())
    }

    fn collect(scope: &SyncQueryExecutor, plan: Plan) -> KernelResult<Vec<RecordBatch>> {
        scope
            .execute_plan(plan)?
            .into_data()?
            .map(|b| b?.try_into_record_batch())
            .collect()
    }

    fn longs(batch: &RecordBatch, column: usize) -> Vec<Option<i64>> {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn pure_filter_projection_join_and_prefix_compose() -> KernelResult<()> {
        // GIVEN: a literal relation and a second relation selecting one of its keys.
        let schema = schema_ref! { not_null "key": LONG, not_null "value": LONG };
        let input = PlanBuilder::values(
            schema,
            vec![
                vec![1i64.into(), 4i64.into()],
                vec![2i64.into(), 5i64.into()],
                vec![3i64.into(), 6i64.into()],
            ],
        )?;
        let selected = PlanBuilder::values(
            schema_ref! { not_null "key": LONG },
            vec![vec![2i64.into()]],
        )?;
        let plan = input
            .filter(Predicate::from_expr(expr!(col("value") > 4i64)))?
            .semi_join(selected, [column_name!("key")], [column_name!("key")])?
            .project(
                Expression::struct_from([col!("value")]),
                schema_ref! { not_null "answer": LONG },
            )?
            .prefix_sum(column_name!("answer"), "offset")?
            .build()?;

        // WHEN: all supported pure transforms execute through the production scope.
        let batches = collect(&SyncQueryExecutor::new(), plan)?;

        // THEN: the join's one surviving value is projected and receives an exclusive zero prefix.
        assert_eq!(batches.len(), 1);
        assert_eq!(longs(&batches[0], 0), vec![Some(5)]);
        assert_eq!(longs(&batches[0], 1), vec![Some(0)]);
        Ok(())
    }

    #[test]
    fn nested_parent_nulls_mask_aggregate_contributions() -> KernelResult<()> {
        // GIVEN: a NULL parent contains an otherwise valid value which must remain invisible.
        let schema = schema_ref! { nullable "nested": { nullable "value": LONG } };
        let child = StructArray::new(
            vec![Arc::new(Field::new("value", ArrowDataType::Int64, true))].into(),
            vec![Arc::new(Int64Array::from(vec![99, 7]))],
            Some(NullBuffer::from(vec![false, true])),
        );
        let batch = RecordBatch::try_new(
            Arc::new(schema.as_ref().try_into_arrow()?),
            vec![Arc::new(child)],
        )?;
        let scope = SyncQueryExecutor::new();
        let source = scope.create_ref("nested", schema, batch)?;
        let plan = PlanBuilder::relation_source(source)
            .aggregate_ungrouped(|a| {
                a.aggregate_as(Agg::sum(column_name!("nested.value")), "sum")
                    .aggregate_as(Agg::count(column_name!("nested.value")), "count")
            })?
            .build()?;

        // WHEN: aggregation reads the normalized nested column.
        let batches = collect(&scope, plan)?;

        // THEN: the hidden value cannot contribute to either sum or non-null population.
        assert_eq!(longs(&batches[0], 0), vec![Some(7)]);
        assert_eq!(longs(&batches[0], 1), vec![Some(1)]);
        Ok(())
    }
}

//! Retain canonical input once, with actual source scopes and per-column qualification witnesses.
//!
//! Unknown cells gate only queries that reference them. Missing original populations gate execution
//! before zero or NULL could be mistaken for a complete result; history bounds never add bootstrap
//! or reconstructed actions to the whole-graph source population.

use std::sync::Arc;

use delta_kernel::arrow::array::{
    ArrayRef, Int64Array, RecordBatch, StringArray, StructArray, new_null_array,
};
use delta_kernel::arrow::compute::concat_batches;
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine::arrow_conversion::TryFromArrow;
use delta_kernel::expressions::{
    ColumnName, Expression, ExpressionStructPatch, UnaryPredicate, UnaryPredicateOp,
};
use delta_kernel::plans::ir::nodes::{Agg, Operator};
use delta_kernel::plans::{Plan, RelationRef};
use delta_kernel::schema::{DataType as KernelDataType, SchemaRef, StructType};
use delta_kernel::transforms::ExpressionTransform;
use delta_kernel::{KernelError, KernelResult};
use std::collections::BTreeSet;

use crate::lint::actions::{Action, action_cohorts};
use crate::lint::artifacts::history::Graph;
use crate::lint::metadata::{Kind, Node, View};
use crate::lint::{Fact, Location, Subject};

/// One root's retained arrays and the original observations qualifying their cells.
pub(in crate::lint) struct Input {
    pub(super) schema: SchemaRef,
    pub(super) batch: RecordBatch,
    pub(super) witnesses: Vec<Node>,
    pub(super) cohorts: Vec<usize>,
    pub(super) scopes: Vec<(usize, bool, Vec<Location>)>,
    pub(super) unknown: Vec<(usize, ColumnName, Node)>,
    pub(super) closed: bool,
    pub(super) action_input: bool,
}

impl Input {
    /// Retains every action occurrence without requiring an unrelated complete canonical action.
    pub(in crate::lint) fn actions(actions: &[Action], closed: bool) -> KernelResult<Self> {
        let canonical = crate::lint::structure::action_schema().map_err(KernelError::from)?;
        let nullable = crate::lint::structure::nullable_schema(&canonical);
        let mut fields = nullable.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new("__cohort", DataType::Int64, false)));
        let arrow_schema = Arc::new(Schema::new(fields));
        let cohorts = action_cohorts(actions);
        let mut unknown = Vec::new();
        let mut rows = Vec::new();
        for (index, action) in actions.iter().enumerate() {
            let mut arrays = Vec::new();
            for (field, nullable) in canonical.fields().iter().zip(nullable.fields()) {
                let array = if field.name() == &action.name {
                    cell(
                        &action.node,
                        &field.as_ref().clone().with_nullable(false),
                        nullable,
                        &mut vec![action.name.clone()],
                        index,
                        &mut unknown,
                    )?
                } else {
                    new_null_array(nullable.data_type(), 1)
                };
                arrays.push(array);
            }
            arrays.push(Arc::new(Int64Array::from(vec![
                i64::try_from(cohorts[index])
                    .map_err(|_| KernelError::unsupported("aggregate cohort exceeds LONG"))?,
            ])));
            rows.push(RecordBatch::try_new(arrow_schema.clone(), arrays)?);
        }
        let batch = if rows.is_empty() {
            RecordBatch::new_empty(arrow_schema.clone())
        } else {
            concat_batches(&arrow_schema, &rows)?
        };
        Ok(Self {
            schema: Arc::new(delta_kernel::schema::StructType::try_from_arrow(
                arrow_schema.as_ref(),
            )?),
            batch,
            witnesses: actions.iter().map(|a| a.node.clone()).collect(),
            scopes: {
                let distinct: std::collections::BTreeSet<_> = cohorts.iter().copied().collect();
                if distinct.is_empty() {
                    vec![(0, closed, Vec::new())]
                } else {
                    distinct
                        .into_iter()
                        .map(|cohort| {
                            let origins = actions
                                .iter()
                                .zip(&cohorts)
                                .filter(|(_, current)| **current == cohort)
                                .flat_map(|(action, _)| action.node.origins().iter().cloned())
                                .collect();
                            (cohort, closed, origins)
                        })
                        .collect()
                }
            },
            cohorts,
            unknown,
            closed,
            action_input: true,
        })
    }

    /// Counts actual original sources in the complete bounded Graph, not reconstructed paths.
    pub(in crate::lint) fn history(graph: &Graph<'_>) -> KernelResult<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("version", DataType::Int64, false),
            Field::new("source", DataType::Utf8, false),
            Field::new("occurrence", DataType::Int64, false),
        ]));
        let mut versions = Vec::new();
        let mut sources = Vec::new();
        let mut occurrences = Vec::new();
        let mut witnesses = Vec::new();
        let mut expected = Some(*graph.bounds.start());
        let mut closed = graph.sources.originals && !graph.bounds.is_empty();
        for commit in graph.commits {
            closed &= expected == Some(commit.version);
            expected = commit.version.checked_add(1);
            for (occurrence, source) in commit.sources.iter().enumerate() {
                versions.push(i64::try_from(commit.version).map_err(|_| {
                    KernelError::unsupported("history version exceeds exact LONG representation")
                })?);
                sources.push(source.raw.source.clone());
                occurrences.push(i64::try_from(occurrence).map_err(|_| {
                    KernelError::unsupported("source occurrence exceeds exact LONG representation")
                })?);
                witnesses.push(Node {
                    subject: Subject::Commit,
                    fact: Fact::Absent {
                        origins: source.origins.clone(),
                    },
                });
            }
        }
        closed &= graph
            .commits
            .last()
            .is_some_and(|commit| commit.version == *graph.bounds.end());
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(versions)),
                Arc::new(StringArray::from(sources)),
                Arc::new(Int64Array::from(occurrences)),
            ],
        )?;
        Ok(Self {
            schema: Arc::new(delta_kernel::schema::StructType::try_from_arrow(
                schema.as_ref(),
            )?),
            scopes: vec![(
                0,
                closed,
                witnesses
                    .iter()
                    .flat_map(|node| node.origins().iter().cloned())
                    .collect(),
            )],
            cohorts: vec![0; witnesses.len()],
            batch,
            witnesses,
            unknown: Vec::new(),
            closed,
            action_input: false,
        })
    }

    /// Separates source ambiguity from each actual source's independently closed population.
    pub(super) fn with_original(
        mut self,
        version: u64,
        original: Option<&crate::lint::facts::CommitEvidence<'_>>,
    ) -> KernelResult<Self> {
        let Some(original) = original else {
            return Ok(self);
        };
        if original.version != version {
            return Err(KernelError::internal_error(
                "aggregate source does not match its commit version",
            ));
        }
        self.scopes.clear();
        let mut next = self.cohorts.iter().copied().max().map_or(0, |id| id + 1);
        for (occurrence, source) in original.sources.iter().enumerate() {
            let cohort = self
                .witnesses
                .iter()
                .enumerate()
                .find_map(|(row, node)| {
                    node.origins()
                        .iter()
                        .any(|origin| {
                            origin.source.version == version
                                && origin.source.source == source.raw.source
                                && origin.source.occurrence == occurrence
                        })
                        .then_some(self.cohorts[row])
                })
                .unwrap_or_else(|| {
                    let id = next;
                    next += 1;
                    id
                });
            self.scopes
                .push((cohort, source.enumeration_closed, source.origins.clone()));
        }
        Ok(self)
    }
}

pub(super) fn qualification(
    input: &Input,
    plan: &Plan,
    source: &RelationRef,
) -> KernelResult<(Vec<bool>, Vec<Location>)> {
    let references = source_reads(plan, source)?;
    let mut blocked = BTreeSet::new();
    let mut unknown = Vec::new();
    for (row, path, node) in &input.unknown {
        if references.iter().any(|(reference, value)| {
            reference.path().starts_with(path.path())
                || (*value && path.path().starts_with(reference.path()))
        }) {
            blocked.insert(input.cohorts[*row]);
            unknown.extend_from_slice(node.origins());
        }
    }
    Ok((
        input
            .cohorts
            .iter()
            .map(|cohort| !blocked.contains(cohort))
            .collect(),
        unknown,
    ))
}

// A value read includes descendants; a presence read requires only its own classified null mask.
type ColumnReads = BTreeSet<(ColumnName, bool)>;

fn source_reads(plan: &Plan, source: &RelationRef) -> KernelResult<ColumnReads> {
    let mut pending = vec![ColumnReads::new(); plan.nodes.len()];
    let terminal = pending
        .last_mut()
        .ok_or_else(|| KernelError::generic("empty aggregate plan"))?;
    terminal.extend(
        plan.schema
            .fields()
            .map(|field| (ColumnName::new([field.name()]), true)),
    );
    let mut original = ColumnReads::new();
    for (index, node) in plan.nodes.iter().enumerate().rev() {
        let mut reads = std::mem::take(&mut pending[index]);
        match &node.op {
            Operator::Values(_) => {}
            Operator::RelationSource(declared) => {
                if declared.id() != source.id() {
                    return Err(KernelError::generic(
                        "aggregate query used an undeclared retained relation",
                    ));
                }
                original.extend(reads);
            }
            Operator::Project(project) => {
                let mut upstream = ColumnReads::new();
                executed_project_reads(&project.expr, &mut upstream);
                for (path, value) in &reads {
                    project_reads(
                        &project.expr,
                        Some(&project.schema),
                        path.path(),
                        *value,
                        &mut upstream,
                    )?;
                }
                forward_reads(&mut pending, &node.inputs, &upstream)?;
            }
            Operator::Filter(filter) => {
                References(&mut reads).transform_pred(&filter.predicate);
                forward_reads(&mut pending, &node.inputs, &reads)?;
            }
            Operator::Aggregate(aggregate) => {
                reads.clear();
                reads.extend(
                    aggregate
                        .group_by
                        .iter()
                        .cloned()
                        .map(|column| (column, true)),
                );
                for agg in &aggregate.aggs {
                    match agg {
                        Agg::Min(column)
                        | Agg::Max(column)
                        | Agg::Sum(column)
                        | Agg::FirstNonNull(column) => {
                            reads.insert((column.clone(), true));
                        }
                        Agg::Count(column) => {
                            reads.insert((column.clone(), false));
                        }
                        Agg::MinNonNullBy(ops) | Agg::MaxNonNullBy(ops) => {
                            reads.extend(
                                [ops.value.clone(), ops.key.clone()]
                                    .into_iter()
                                    .map(|column| (column, true)),
                            );
                            reads.insert((ops.null_sentinel.clone(), false));
                        }
                        Agg::CountStar => {}
                    }
                }
                forward_reads(&mut pending, &node.inputs, &reads)?;
            }
            Operator::PrefixSum(prefix) => {
                reads.retain(|(path, _)| path.path().first() != Some(&prefix.output));
                // PrefixSum evaluates this operand even when only downstream row count is read.
                reads.insert((prefix.input.clone(), true));
                forward_reads(&mut pending, &node.inputs, &reads)?;
            }
            Operator::SemiJoin(join) => {
                let [probe, build] = node.inputs.as_slice() else {
                    return Err(KernelError::generic(
                        "aggregate SemiJoin requires two inputs",
                    ));
                };
                reads.extend(join.keys.iter().map(|key| (key.probe().clone(), true)));
                forward_reads(&mut pending, &[*probe], &reads)?;
                let keys = join
                    .keys
                    .iter()
                    .map(|key| (key.build().clone(), true))
                    .collect();
                forward_reads(&mut pending, &[*build], &keys)?;
            }
            Operator::UnionAll(_) => forward_reads(&mut pending, &node.inputs, &reads)?,
            _ => {
                return Err(KernelError::unsupported(
                    "aggregate input dependencies for this operator",
                ));
            }
        }
    }
    Ok(original)
}

fn forward_reads(
    pending: &mut [ColumnReads],
    inputs: &[usize],
    reads: &ColumnReads,
) -> KernelResult<()> {
    for input in inputs {
        pending
            .get_mut(*input)
            .ok_or_else(|| KernelError::generic("unbound aggregate plan input"))?
            .extend(reads.iter().cloned());
    }
    Ok(())
}

// Eager scalar computations still run when downstream consumers discard their output columns.
fn executed_project_reads(expr: &Expression, reads: &mut ColumnReads) {
    match expr {
        Expression::Column(_) | Expression::Literal(_) => {}
        Expression::Struct(fields, guard) => {
            if let Some(guard) = guard {
                References(reads).transform_expr(guard);
            }
            for field in fields {
                executed_project_reads(field, reads);
            }
        }
        Expression::StructPatch(patch) => {
            for expr in patch
                .prepended_fields
                .iter()
                .chain(&patch.appended_fields)
                .chain(
                    patch
                        .field_patches
                        .values()
                        .flat_map(|field| &field.insertions),
                )
            {
                executed_project_reads(expr, reads);
            }
        }
        _ => References(reads).transform_expr(expr),
    }
}

fn project_reads(
    expr: &Expression,
    schema: Option<&StructType>,
    path: &[String],
    value: bool,
    reads: &mut ColumnReads,
) -> KernelResult<()> {
    match expr {
        Expression::Column(column) => {
            reads.insert((
                ColumnName::new(column.path().iter().chain(path).cloned()),
                value,
            ));
        }
        Expression::Struct(fields, guard) => {
            if let Some(guard) = guard {
                References(reads).transform_expr(guard);
            }
            if path.is_empty() && !value {
                return Ok(());
            }
            let schema = schema
                .ok_or_else(|| KernelError::unsupported("aggregate struct projection lineage"))?;
            for (index, field) in schema.fields().enumerate() {
                if !path.is_empty() && path.first() != Some(field.name()) {
                    continue;
                }
                let expr = fields
                    .get(index)
                    .ok_or_else(|| KernelError::generic("aggregate projection field absent"))?;
                let nested = match field.data_type() {
                    KernelDataType::Struct(schema) | KernelDataType::File(schema) => {
                        Some(schema.as_ref())
                    }
                    _ => None,
                };
                let tail = if path.is_empty() { path } else { &path[1..] };
                project_reads(expr, nested, tail, value, reads)?;
            }
        }
        _ => References(reads).transform_expr(expr),
    }
    Ok(())
}

struct References<'a>(&'a mut ColumnReads);

impl<'a> ExpressionTransform<'a> for References<'_> {
    type Output<T: ToOwned + ?Sized + 'a> = ();
    type Residual = ();

    fn transform_expr_column(&mut self, column: &'a ColumnName) {
        self.0.insert((column.clone(), true));
    }

    fn transform_pred_unary(&mut self, pred: &'a UnaryPredicate) {
        if pred.op == UnaryPredicateOp::IsNull {
            match pred.expr.as_ref() {
                Expression::Column(column) => {
                    self.0.insert((column.clone(), false));
                }
                Expression::Struct(_, guard) => {
                    if let Some(guard) = guard {
                        self.transform_expr(guard);
                    }
                }
                _ => self.recurse_into_pred_unary(pred),
            }
        } else {
            self.recurse_into_pred_unary(pred);
        }
    }

    fn transform_expr_struct_patch(&mut self, patch: &'a ExpressionStructPatch) {
        // Patches can pass through unnamed fields; include that input as well as inserted values.
        self.0.insert((
            patch
                .input_path
                .clone()
                .unwrap_or_else(|| ColumnName::new(Vec::<String>::new())),
            true,
        ));
        for expr in patch
            .prepended_fields
            .iter()
            .chain(&patch.appended_fields)
            .chain(
                patch
                    .field_patches
                    .values()
                    .flat_map(|field| &field.insertions),
            )
        {
            self.transform_expr(expr);
        }
    }
}

fn cell(
    node: &Node,
    canonical: &Field,
    field: &Field,
    path: &mut Vec<String>,
    row: usize,
    unknown: &mut Vec<(usize, ColumnName, Node)>,
) -> KernelResult<ArrayRef> {
    if (node.absent() || node.null()) && canonical.is_nullable() {
        return Ok(new_null_array(field.data_type(), 1));
    }
    if let DataType::Struct(fields) = field.data_type()
        && node.kind(Kind::Object)
    {
        let DataType::Struct(canonical) = canonical.data_type() else {
            return Err(KernelError::internal_error(
                "canonical struct lost its structure",
            ));
        };
        let arrays = canonical
            .iter()
            .zip(fields)
            .map(|(canonical, field)| {
                path.push(field.name().clone());
                let result = cell(
                    &node.field(field.name()),
                    canonical,
                    field,
                    path,
                    row,
                    unknown,
                );
                path.pop();
                result
            })
            .collect::<KernelResult<Vec<_>>>()?;
        return Ok(Arc::new(StructArray::try_new(
            fields.clone(),
            arrays,
            None,
        )?));
    }
    if let Some(value) = node.value()
        && let View::Arrow { array, row } = &value.view
        && array.data_type() == field.data_type()
        && (canonical.is_nullable() || !node.null())
    {
        return Ok(array.slice(*row, 1));
    }
    unknown.push((row, ColumnName::new(path.clone()), node.clone()));
    // The qualification barrier excludes this entire source cohort before any query sees it.
    Ok(new_null_array(field.data_type(), 1))
}

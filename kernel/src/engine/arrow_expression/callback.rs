//! Callback-backed opaque predicates shared by engine bindings.
use std::sync::Arc;

use crate::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch, StructArray};
use crate::arrow::datatypes::{Field, Fields, Schema};
use crate::engine::arrow_expression::evaluate_expression::evaluate_expression;
use crate::engine::arrow_expression::opaque::{ArrowOpaquePredicate as _, ArrowOpaquePredicateOp};
use crate::expressions::{Expression, ExpressionRef, ScalarExpressionEvaluator, null_lit};
use crate::kernel_predicates::{
    DirectDataSkippingPredicateEvaluator, DirectPredicateEvaluator,
    IndirectDataSkippingPredicateEvaluator, KernelPredicateEvaluator,
};
use crate::schema::DataType;
use crate::{KernelError, KernelResult, Predicate};

/// Receives pre-evaluated arguments and returns an owned verdict array.
///
/// In stats mode, column arguments are positional structs containing min, max, null count and
/// row count. Missing values are null. False skips the file; true and null retain it. Inversion
/// means evaluate the negated operator, rather than negate a file-skipping verdict.
pub trait PredicateCallback: std::fmt::Debug + Send + Sync + 'static {
    /// Evaluates the named operator in the requested mode, preserving one verdict per input row.
    fn evaluate(
        &self,
        name: &str,
        args: RecordBatch,
        mode: EvalMode,
        inverted: bool,
    ) -> KernelResult<ArrayRef>;
}

/// Which engine callback an opaque op dispatches to (set by the stats rewrite; internal to the
/// callback adapter).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalMode {
    /// Row-time evaluation -> `eval_pred_rows`.
    RowMode,
    /// Stats-based evaluation (file data skipping) -> `eval_pred_stats`.
    StatsMode,
}

/// Engine-defined opaque predicate identified by a name (e.g. `STARTS_WITH`, `LIKE`). Kernel
/// routes evaluation through the engine's [`PredicateCallback`]: the engine receives
/// pre-evaluated args as Arrow arrays and returns one verdict per row (or per file, in stats
/// mode).
///
/// # Data skipping
///
/// `as_data_skipping_predicate` rewrites each `Column` arg into a
/// `Struct[min, max, nullcount, rowcount]` and tags the op with `EvalMode::StatsMode`. Literals
/// pass through; `Predicate` children recurse. This is the only mode that prunes files -- RowMode
/// evaluates per data row and never drops files, and the scalar / partition-pruning paths always
/// abstain.
///
/// Inverted predicates (`NOT op`) are rewritten too: the inversion is recorded on the op and
/// forwarded to the engine callback's `inverted` flag, which must reason about the negated op.
/// The StatsMode rewrite abstains (keeps all files) when a `Column` arg has
/// no sibling literal to infer its type from, or an arg is some kind other than `Column`,
/// `Literal`, or `Predicate`.
///
#[derive(Debug, Clone)]
pub struct CallbackPredicateOp {
    name: String,
    callbacks: Arc<dyn PredicateCallback>,
    /// Which engine callback eval dispatches to.
    mode: EvalMode,
    /// Stats rewrite inversion, XORed with the evaluation-time inversion.
    inverted: bool,
}

impl CallbackPredicateOp {
    /// Build a RowMode, non-inverted op identified by `name`, evaluated via `callbacks`.
    pub fn new(name: impl Into<String>, callbacks: Arc<dyn PredicateCallback>) -> Self {
        Self {
            name: name.into(),
            callbacks,
            mode: EvalMode::RowMode,
            inverted: false,
        }
    }

    /// Consume `self` and return it with `mode` overridden.
    pub fn with_mode(mut self, mode: EvalMode) -> Self {
        self.mode = mode;
        self
    }

    /// Consume `self` and return it with `inverted` overridden.
    pub fn with_inverted(mut self, inverted: bool) -> Self {
        self.inverted = inverted;
        self
    }
}

impl PartialEq for CallbackPredicateOp {
    fn eq(&self, other: &Self) -> bool {
        // Mode, inversion, and callbacks all change how the op evaluates, so equality includes
        // them. Callbacks compare by `Arc` pointer identity (not otherwise comparable).
        self.name == other.name
            && self.mode == other.mode
            && self.inverted == other.inverted
            && Arc::ptr_eq(&self.callbacks, &other.callbacks)
    }
}

impl Eq for CallbackPredicateOp {}

/// Pre-evaluate each arg into an `ArrayRef`, bundle them as a `RecordBatch` keyed `arg0..argN`.
///
/// `Expression::Struct` args (produced by the stats-mode rewrite) get a dedicated path because
/// kernel's evaluator needs a `DataType::Struct` result type to name fields, which we don't have.
fn evaluate_args(args: &[Expression], batch: &RecordBatch) -> KernelResult<RecordBatch> {
    // Zero-arg ops (e.g. NOW(), RAND()): empty-schema batch with explicit row count so the
    // engine knows how many rows to emit.
    if args.is_empty() {
        let n_rows = batch.num_rows();
        return RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &crate::arrow::array::RecordBatchOptions::new().with_row_count(Some(n_rows)),
        )
        .map_err(|e| {
            KernelError::Generic(format!("zero-arg opaque eval batch construction: {e}"))
        });
    }

    let arrays: Vec<ArrayRef> = args
        .iter()
        .map(|arg| match arg {
            Expression::Struct(fields, _nullability) => evaluate_struct_arg(fields, batch),
            _ => evaluate_expression(arg, batch, None),
        })
        .collect::<KernelResult<_>>()?;

    let fields: Vec<Field> = arrays
        .iter()
        .enumerate()
        .map(|(i, a)| Field::new(format!("arg{i}"), a.data_type().clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));

    RecordBatch::try_new(schema, arrays)
        .map_err(|e| KernelError::Generic(format!("opaque eval batch construction: {e}")))
}

/// Lift a column type hint from the first `Literal` arg (kernel-native lifts the same way from
/// the right-hand `Scalar` in `col < val`). Returns `None` when there's no literal to borrow.
///
/// The hint can be wrong: an opaque op's literal need not match the column's type (e.g.
/// `STR_LEN_GT(5, col("string_field"))` lifts `INTEGER` for a string column). The type only gates
/// min/max eligibility and the ref resolves to the real column type, so a wrong hint loses min/max
/// only when that type is itself min/max-ineligible.
fn pick_column_type_hint(exprs: &[Expression]) -> Option<DataType> {
    exprs.iter().find_map(|e| match e {
        Expression::Literal(scalar) => Some(scalar.data_type()),
        _ => None,
    })
}

/// Rewrite a single opaque-predicate arg into its stats-mode form. `Column` -> a positional
/// `Struct[min, max, nullcount, rowcount]`; `Literal` passes through unchanged; `Predicate`
/// recurses through kernel's standard data-skipping evaluator.
///
/// Returns `None` (abstaining the whole predicate) when the arg can't be expressed against stats:
/// an unsupported expression kind, or a `Column` with no sibling literal to infer its type.
fn rewrite_stat_arg(
    evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
    arg: &Expression,
    type_hint: Option<&DataType>,
) -> Option<Expression> {
    let null_long = || null_lit(DataType::LONG);
    match arg {
        Expression::Column(col) => {
            // The two column kinds go through the same call: a partition column resolves to its
            // exact value (the type is ignored), a data column to its min/max refs. The data
            // case needs the type, so abstain when no sibling literal supplies one.
            let ty = type_hint?;
            let min = evaluator.get_min_stat(col, ty).unwrap_or_else(null_long);
            let max = evaluator.get_max_stat(col, ty).unwrap_or_else(null_long);
            let nullcount = evaluator.get_nullcount_stat(col).unwrap_or_else(null_long);
            let rowcount = evaluator.get_rowcount_stat().unwrap_or_else(null_long);
            Some(Expression::struct_from([min, max, nullcount, rowcount]))
        }
        Expression::Literal(_) => Some(arg.clone()),
        Expression::Predicate(p) => Some(Expression::Predicate(Box::new(
            evaluator.eval_pred(p, false)?,
        ))),
        _ => None,
    }
}

/// Materialize a stats-mode struct arg. Its children are the stat references the rewrite produced
/// (`minValues.<col>`, `maxValues.<col>`, nullcount, rowcount); evaluating them against the stats
/// batch resolves each to the actual per-file values. The results are packed into a `StructArray`
/// with positional field names (`f0`, `f1`, ...) since the engine reads the struct by index.
fn evaluate_struct_arg(fields: &[ExpressionRef], batch: &RecordBatch) -> KernelResult<ArrayRef> {
    let arrays: Vec<ArrayRef> = fields
        .iter()
        .map(|f| evaluate_expression(f, batch, None))
        .collect::<KernelResult<_>>()?;
    let arrow_fields: Fields = arrays
        .iter()
        .enumerate()
        .map(|(i, a)| Field::new(format!("f{i}"), a.data_type().clone(), true))
        .collect();
    StructArray::try_new(arrow_fields, arrays, None)
        .map(|sa| Arc::new(sa) as ArrayRef)
        .map_err(|e| KernelError::Generic(format!("struct arg construction: {e}")))
}

fn require_boolean_array(arr: ArrayRef, expected_rows: usize) -> KernelResult<BooleanArray> {
    if arr.len() != expected_rows {
        return Err(KernelError::Generic(format!(
            "opaque predicate eval_pred returned {} rows, expected {expected_rows}",
            arr.len()
        )));
    }
    arr.as_any()
        .downcast_ref::<BooleanArray>()
        .cloned()
        .ok_or_else(|| {
            KernelError::Generic(format!(
                "opaque predicate eval_pred returned non-boolean array of type {:?}",
                arr.data_type()
            ))
        })
}

impl ArrowOpaquePredicateOp for CallbackPredicateOp {
    fn name(&self) -> &str {
        &self.name
    }

    fn eval_pred(
        &self,
        args: &[Expression],
        batch: &RecordBatch,
        inverted: bool,
    ) -> KernelResult<BooleanArray> {
        // Materialize the args batch. StatsMode pruning is best-effort: if the rewrite referenced a
        // stats column the batch doesn't carry, abstain (keep every file) rather than abort the
        // scan. RowMode has no safe abstain, so its errors propagate.
        let args_batch = match evaluate_args(args, batch) {
            Ok(args_batch) => args_batch,
            Err(e) if self.mode == EvalMode::StatsMode => {
                tracing::warn!(
                    "opaque predicate `{}`: cannot materialize stats args ({e}); keeping all files",
                    self.name
                );
                return Ok(BooleanArray::from(vec![true; batch.num_rows()]));
            }
            Err(e) => return Err(e),
        };
        // The StatsMode rewrite records inversion on the op (the stats predicate is then evaluated
        // non-inverted by kernel); RowMode carries it via the eval-time flag. XOR composes both.
        let inverted = inverted ^ self.inverted;
        let result = self
            .callbacks
            .evaluate(&self.name, args_batch, self.mode, inverted)?;
        require_boolean_array(result, batch.num_rows())
    }

    fn eval_pred_scalar(
        &self,
        _eval_expr: &ScalarExpressionEvaluator<'_>,
        _eval_pred: &DirectPredicateEvaluator<'_>,
        _exprs: &[Expression],
        _inverted: bool,
    ) -> KernelResult<Option<bool>> {
        // Abstains from scalar evaluation (e.g. partition pruning).
        // TODO: support it by invoking the engine callback with a one-row stats batch.
        Ok(None)
    }

    fn eval_as_data_skipping_predicate(
        &self,
        _evaluator: &DirectDataSkippingPredicateEvaluator<'_>,
        _exprs: &[Expression],
        _inverted: bool,
    ) -> Option<bool> {
        // Row-group skipping: abstain. Opaque predicates prune at the file level instead -- via the
        // `as_data_skipping_predicate` rewrite, then `evaluate_predicate` -> `eval_pred`.
        // TODO: support row-group skipping by invoking the engine callback with a one-row stats
        // batch.
        None
    }

    fn as_data_skipping_predicate(
        &self,
        evaluator: &IndirectDataSkippingPredicateEvaluator<'_>,
        exprs: &[Expression],
        inverted: bool,
    ) -> Option<Predicate> {
        // Each `Column` arg becomes a `Struct[min, max, nullcount, rowcount]`; literals pass
        // through; `Predicate` children recurse. If any arg can't be rewritten (e.g. a data
        // column with no type hint), the whole predicate abstains and kernel keeps every file.
        let type_hint = pick_column_type_hint(exprs);
        let rewritten = exprs
            .iter()
            .map(|arg| rewrite_stat_arg(evaluator, arg, type_hint.as_ref()))
            .collect::<Option<Vec<_>>>()?;

        // Record inversion on the op, not as a surrounding `Predicate::not` (kernel would flip the
        // verdict, unsound for stats). Use arrow_opaque so dispatch reaches our callback.
        let stats_op = self
            .clone()
            .with_mode(EvalMode::StatsMode)
            .with_inverted(inverted);
        Some(Predicate::arrow_opaque(stats_op, rewritten))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::{col, lit};

    #[test]
    fn type_hint_picks_first_literal_when_multiple_present() {
        let exprs = [col!("c"), lit("s"), lit(1i64)];
        assert_eq!(pick_column_type_hint(&exprs), Some(DataType::STRING));
    }
}

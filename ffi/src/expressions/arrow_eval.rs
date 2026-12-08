//! Arrow C Data transport for the shared callback-backed predicate evaluator.
use delta_kernel::arrow::array::ffi::from_ffi;
use delta_kernel::arrow::array::{ArrayRef, RecordBatch, make_array};
pub(crate) use delta_kernel::engine::arrow_expression::callback::CallbackPredicateOp as FfiOpaquePredicateOp;
use delta_kernel::engine::arrow_expression::callback::{EvalMode, PredicateCallback};
use delta_kernel::{KernelError, KernelResult};

use super::opaque_eval::{COpaqueEvalCallbacks, FfiOpaqueEvalCallbacks};
use crate::engine_data::ArrowFFIData;
use crate::error::EngineExecResult;
use crate::kernel_string_slice;

/// Import an engine-produced `ArrowFFIData` into an `ArrayRef`, consuming the Arrow C Data
/// Interface handles.
fn import_ffi_array(ffi: ArrowFFIData) -> KernelResult<ArrayRef> {
    // A released (empty) array means the engine reported success without populating the result
    // slot. This check is load-bearing: `from_ffi` asserts on the empty structs' null pointers,
    // and kernel must never panic -- so reject the unpopulated case with an error up front.
    if ffi.array.is_released() {
        return Err(KernelError::Generic(
            "engine callback returned success but no result array".into(),
        ));
    }

    let ArrowFFIData { array, schema } = ffi;

    // SAFETY: the engine promised these structs are valid Arrow C Data
    // Interface payloads it produced and handed to us.
    let array_data = unsafe { from_ffi(array, &schema) }
        .map_err(|e| KernelError::Generic(format!("from_ffi: {e}")))?;
    Ok(make_array(array_data))
}

fn call_eval_pred(
    cb: &COpaqueEvalCallbacks,
    op_name: &str,
    args_batch: RecordBatch,
    mode: EvalMode,
    inverted: bool,
) -> KernelResult<ArrayRef> {
    let args_ffi = ArrowFFIData::try_from_record_batch(args_batch)?;

    // The args batch transfers to the engine by value; the engine owns it and must release it (by
    // importing via `from_ffi`, or otherwise) on every path. The result uses the out-pointer
    // convention: kernel pre-initializes the slot to Uninit, and the engine writes Success(result)
    // -- transferring ownership of the written Arrow C Data Interface structs -- or Failure(err).
    let mut result = EngineExecResult::Uninit;

    let name = kernel_string_slice!(op_name);
    let eval = match mode {
        EvalMode::RowMode => cb.eval_pred_rows,
        EvalMode::StatsMode => cb.eval_pred_stats,
    };
    // SAFETY: callback was supplied by the engine. `args_ffi` is moved into the call (engine owns
    // it now), and `result` is a writable slot valid for the duration of the call.
    unsafe { eval(cb.engine_state, name, args_ffi, inverted, &mut result) };
    let result_ffi = match result {
        EngineExecResult::Success(result_ffi) => result_ffi,
        EngineExecResult::Failure(err) => return Err(err.into()),
        EngineExecResult::Uninit => {
            return Err(KernelError::Generic(format!(
                "engine opaque-eval callback for `{op_name}` returned without writing a result"
            )));
        }
    };

    import_ffi_array(result_ffi)
}

impl PredicateCallback for FfiOpaqueEvalCallbacks {
    fn evaluate(
        &self,
        name: &str,
        args: RecordBatch,
        mode: EvalMode,
        inverted: bool,
    ) -> KernelResult<ArrayRef> {
        call_eval_pred(&self.inner, name, args, mode, inverted)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]

    use std::ffi::c_void;
    use std::ptr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use delta_kernel::arrow::array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
    use delta_kernel::arrow::array::{
        Array, ArrayRef, BooleanArray, Int32Array, RecordBatch, StringArray, StructArray,
    };
    use delta_kernel::arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use delta_kernel::engine::arrow_expression::evaluate_expression::evaluate_predicate;
    use delta_kernel::engine::arrow_expression::opaque::{
        ArrowOpaquePredicate as _, ArrowOpaquePredicateOp,
    };
    use delta_kernel::expressions::{Expression, Predicate, col, expr, lit, null_lit};

    use super::*;
    use crate::KernelStringSlice;
    use crate::expressions::opaque_eval::EngineEvalRowsFn;

    // === Engine-side test stubs ===================================================
    //
    // Tiny "engine" written in Rust that demonstrates composite opaque predicates.
    // `STARTS_WITH_LOWER(col, prefix)` folds the LOWER step into the predicate
    // callback, so no `Expression::Opaque` ever appears in the tree.

    /// Import the by-value args batch, consuming its FFI handles (their release callbacks fire
    /// when the imported data drops).
    unsafe fn take_ffi_record_batch(args_in: ArrowFFIData) -> RecordBatch {
        let ArrowFFIData { array, schema } = args_in;
        let array_data = unsafe { from_ffi(array, &schema) }.unwrap();
        let sa = StructArray::from(array_data);
        sa.into()
    }

    /// Write an `ArrayRef` into kernel's result slot as Arrow C Data Interface structs, the way a
    /// real engine returns its result from `eval_pred` (out-pointer convention).
    unsafe fn write_result(out: *mut EngineExecResult<ArrowFFIData>, arr: ArrayRef) {
        let array_data = arr.to_data();
        let ffi = ArrowFFIData {
            array: FFI_ArrowArray::new(&array_data),
            schema: FFI_ArrowSchema::try_from(array_data.data_type()).unwrap(),
        };
        unsafe { *out = EngineExecResult::Success(ffi) };
    }

    /// Composite opaque predicate: `STARTS_WITH(LOWER(args[0]), args[1])`. Both
    /// args arrive as pre-evaluated String columns; the engine applies LOWER
    /// then prefix-match per row.
    unsafe extern "C" fn engine_starts_with_lower(
        _state: *mut c_void,
        _op_name: KernelStringSlice,
        args_in: ArrowFFIData,
        inverted: bool,
        out: *mut EngineExecResult<ArrowFFIData>,
    ) {
        let batch = unsafe { take_ffi_record_batch(args_in) };
        assert_eq!(batch.num_columns(), 2);
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("arg0 should be StringArray");
        let prefix = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("arg1 should be StringArray");
        let verdicts: BooleanArray = (0..batch.num_rows())
            .map(|i| match (col.is_valid(i), prefix.is_valid(i)) {
                (true, true) => {
                    let m = col.value(i).to_lowercase().starts_with(prefix.value(i));
                    Some(if inverted { !m } else { m })
                }
                _ => None,
            })
            .collect();
        unsafe { write_result(out, Arc::new(verdicts)) }
    }

    /// Simpler opaque predicate: `STARTS_WITH(args[0], args[1])` with no LOWER.
    /// Used by the composition test where we need two ops sharing the same op
    /// name function.
    unsafe extern "C" fn engine_starts_with(
        _state: *mut c_void,
        _op_name: KernelStringSlice,
        args_in: ArrowFFIData,
        inverted: bool,
        out: *mut EngineExecResult<ArrowFFIData>,
    ) {
        let batch = unsafe { take_ffi_record_batch(args_in) };
        let lhs = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("arg0 should be StringArray");
        let rhs = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("arg1 should be StringArray");
        let verdicts: BooleanArray = (0..batch.num_rows())
            .map(|i| match (lhs.is_valid(i), rhs.is_valid(i)) {
                (true, true) => {
                    let m = lhs.value(i).starts_with(rhs.value(i));
                    Some(if inverted { !m } else { m })
                }
                _ => None,
            })
            .collect();
        unsafe { write_result(out, Arc::new(verdicts)) }
    }

    unsafe extern "C" fn noop_free(_state: *mut c_void) {}

    fn callbacks_for(eval_pred: EngineEvalRowsFn) -> Arc<FfiOpaqueEvalCallbacks> {
        // Each test exercises one mode; the unused slot is never invoked, so wire the same stub to
        // both row and stats callbacks.
        Arc::new(FfiOpaqueEvalCallbacks::new(COpaqueEvalCallbacks {
            engine_state: ptr::null_mut(),
            eval_pred_rows: eval_pred,
            eval_pred_stats: eval_pred,
            free_state: noop_free,
        }))
    }

    fn batch_with_col(values: Vec<Option<&str>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col",
            ArrowDataType::Utf8,
            true,
        )]));
        let arr: ArrayRef = Arc::new(StringArray::from(values));
        RecordBatch::try_new(schema, vec![arr]).unwrap()
    }

    // === Op identity =============================================================

    #[test]
    fn op_equality_includes_name_mode_inversion_and_callback_identity() {
        let cb = callbacks_for(engine_starts_with);
        let op = FfiOpaquePredicateOp::new("LIKE", cb.clone());

        // Same name + same callbacks Arc -> equal.
        assert_eq!(op, FfiOpaquePredicateOp::new("LIKE", cb.clone()));
        // Different name -> not equal.
        assert_ne!(op, FfiOpaquePredicateOp::new("OTHER", cb.clone()));
        // Mode and inversion change how the op evaluates -> not equal.
        assert_ne!(
            op,
            FfiOpaquePredicateOp::new("LIKE", cb.clone()).with_mode(EvalMode::StatsMode)
        );
        assert_ne!(
            op,
            FfiOpaquePredicateOp::new("LIKE", cb).with_inverted(true)
        );
        // Distinct callback Arcs -> not equal (pointer identity).
        assert_ne!(
            op,
            FfiOpaquePredicateOp::new("LIKE", callbacks_for(engine_starts_with))
        );
    }

    // === End-to-end: STARTS_WITH(LOWER(col), "foo") as one composite op =========

    #[test]
    fn composite_starts_with_lower_predicate_round_trips() {
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("STARTS_WITH_LOWER", callbacks_for(engine_starts_with_lower)),
            [col!("col"), lit("foo")],
        );

        let batch = batch_with_col(vec![Some("FOOBAR"), Some("Apple"), None, Some("foozzz")]);
        let result = evaluate_predicate(&pred, &batch, false).unwrap();

        assert_eq!(result.len(), 4);
        assert!(result.value(0), "FOOBAR -> foobar starts_with foo");
        assert!(!result.value(1), "Apple -> apple does not start_with foo");
        assert!(result.is_null(2), "null col -> null verdict");
        assert!(result.value(3), "foozzz starts_with foo");
    }

    #[test]
    fn starts_with_is_case_sensitive() {
        // Plain op (no LOWER) matches exactly, so case matters here -- unlike the LOWER variant.
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("STARTS_WITH", callbacks_for(engine_starts_with)),
            [col!("col"), lit("foo")],
        );
        let batch = batch_with_col(vec![Some("foobar"), Some("FOOBAR")]);
        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        assert!(result.value(0), "foobar starts with foo");
        assert!(!result.value(1), "FOOBAR does not start with foo");
    }

    #[test]
    fn inversion_flips_verdicts() {
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("STARTS_WITH_LOWER", callbacks_for(engine_starts_with_lower)),
            [col!("col"), lit("foo")],
        );
        let batch = batch_with_col(vec![Some("FOOBAR"), Some("Apple")]);
        let result = evaluate_predicate(&pred, &batch, true).unwrap();
        assert!(!result.value(0), "inverted: FOOBAR no longer matches");
        assert!(result.value(1), "inverted: Apple now matches");
    }

    // === Composition: AND of two opaque predicates ==============================

    #[test]
    fn composition_and_of_two_opaque_predicates() {
        let cb = callbacks_for(engine_starts_with);
        let lhs = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("STARTS_WITH", cb.clone()),
            [col!("col"), lit("F")],
        );
        let rhs = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("STARTS_WITH", cb),
            [col!("col"), lit("FO")],
        );
        let and_pred = Predicate::and_from([lhs, rhs]);

        let batch = batch_with_col(vec![Some("FOOBAR"), Some("FBAR"), Some("BAR")]);
        let result = evaluate_predicate(&and_pred, &batch, false).unwrap();
        assert!(result.value(0), "FOOBAR starts with F AND FO");
        assert!(!result.value(1), "FBAR starts with F but not FO");
        assert!(!result.value(2), "BAR starts with neither");
    }

    // === Negative paths ==========================================================

    #[test]
    fn engine_leaving_result_uninit_surfaces_error() {
        unsafe extern "C" fn engine_noop(
            _state: *mut c_void,
            _op_name: KernelStringSlice,
            _args_in: ArrowFFIData,
            _inverted: bool,
            _out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            // Leave *out as the pre-initialized `Uninit`: the engine returned without writing.
        }
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("WRITES_NOTHING", callbacks_for(engine_noop)),
            [col!("col")],
        );
        let batch = batch_with_col(vec![Some("x")]);
        let err = evaluate_predicate(&pred, &batch, false).unwrap_err();
        assert!(
            format!("{err}").contains("returned without writing a result"),
            "got: {err}"
        );
    }

    #[test]
    fn engine_failure_surfaces_engine_error_message() {
        unsafe extern "C" fn engine_fail(
            _state: *mut c_void,
            _op_name: KernelStringSlice,
            args_in: ArrowFFIData,
            _inverted: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            let _ = unsafe { take_ffi_record_batch(args_in) };
            let err = crate::error::EngineExecError {
                etype: crate::error::FFIKernelError::GenericError,
                message: Box::new("boom from engine".to_string()).into(),
            };
            unsafe { *out = EngineExecResult::Failure(err) };
        }
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("FAILS", callbacks_for(engine_fail)),
            [col!("col")],
        );
        let batch = batch_with_col(vec![Some("x")]);
        let err = evaluate_predicate(&pred, &batch, false).unwrap_err();
        assert!(
            format!("{err}").contains("boom from engine"),
            "engine-provided message should surface; got: {err}"
        );
    }

    #[test]
    fn engine_returning_non_boolean_array_errors() {
        unsafe extern "C" fn engine_int(
            _state: *mut c_void,
            _op_name: KernelStringSlice,
            args_in: ArrowFFIData,
            _inverted: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            let _ = unsafe { take_ffi_record_batch(args_in) };
            let arr: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
            unsafe { write_result(out, arr) }
        }
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("RETURNS_INT", callbacks_for(engine_int)),
            [col!("col")],
        );
        let batch = batch_with_col(vec![Some("x"), Some("y"), Some("z")]);
        let err = evaluate_predicate(&pred, &batch, false).unwrap_err();
        assert!(format!("{err}").contains("non-boolean array"), "got: {err}");
    }

    #[test]
    fn engine_returning_wrong_length_array_errors() {
        unsafe extern "C" fn engine_short(
            _state: *mut c_void,
            _op_name: KernelStringSlice,
            args_in: ArrowFFIData,
            _inverted: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            let _ = unsafe { take_ffi_record_batch(args_in) };
            let arr: ArrayRef = Arc::new(BooleanArray::from(vec![true]));
            unsafe { write_result(out, arr) }
        }
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("RETURNS_SHORT", callbacks_for(engine_short)),
            [col!("col")],
        );
        let batch = batch_with_col(vec![Some("x"), Some("y"), Some("z")]);
        let err = evaluate_predicate(&pred, &batch, false).unwrap_err();
        assert!(
            format!("{err}").contains("returned 1 rows, expected 3"),
            "got: {err}"
        );
    }

    #[test]
    fn engine_returning_success_without_result_errors() {
        unsafe extern "C" fn engine_empty(
            _state: *mut c_void,
            _op_name: KernelStringSlice,
            args_in: ArrowFFIData,
            _inverted: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            // Consume args but hand back an empty (unpopulated) result.
            let _ = unsafe { take_ffi_record_batch(args_in) };
            unsafe { *out = EngineExecResult::Success(ArrowFFIData::empty()) };
        }
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("EMPTY", callbacks_for(engine_empty)),
            [col!("col")],
        );
        let batch = batch_with_col(vec![Some("x")]);
        let err = evaluate_predicate(&pred, &batch, false).unwrap_err();
        assert!(format!("{err}").contains("no result array"), "got: {err}");
    }

    // === Zero-arg opaque predicate ===============================================

    #[test]
    fn zero_arg_opaque_predicate_propagates_row_count() {
        unsafe extern "C" fn engine_always_true(
            _state: *mut c_void,
            _op_name: KernelStringSlice,
            args_in: ArrowFFIData,
            _inverted: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            let batch = unsafe { take_ffi_record_batch(args_in) };
            assert_eq!(batch.num_columns(), 0, "zero-arg => no columns");
            let n = batch.num_rows();
            let arr: ArrayRef = Arc::new(BooleanArray::from(vec![true; n]));
            unsafe { write_result(out, arr) }
        }
        let pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("ZERO_ARG", callbacks_for(engine_always_true)),
            [] as [Expression; 0],
        );
        let batch = batch_with_col(vec![Some("a"); 5]);
        let result = evaluate_predicate(&pred, &batch, false).unwrap();
        assert_eq!(result.len(), 5);
        assert!((0..5).all(|i| result.value(i)));
    }

    /// `call_eval_pred` must route by mode: a RowMode op hits `eval_pred_rows`, a StatsMode op hits
    /// `eval_pred_stats`. Every other test wires the same stub into both slots, so a swapped match
    /// arm would pass them -- this pins the routing with two distinct stubs.
    #[test]
    fn dispatch_routes_each_mode_to_its_callback() {
        static ROWS: AtomicUsize = AtomicUsize::new(0);
        static STATS: AtomicUsize = AtomicUsize::new(0);

        unsafe extern "C" fn rows(
            _: *mut c_void,
            _: KernelStringSlice,
            args_in: ArrowFFIData,
            _: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            ROWS.fetch_add(1, AtomicOrdering::SeqCst);
            let batch = unsafe { take_ffi_record_batch(args_in) };
            unsafe {
                write_result(
                    out,
                    Arc::new(BooleanArray::from(vec![true; batch.num_rows()])),
                )
            }
        }
        unsafe extern "C" fn stats(
            _: *mut c_void,
            _: KernelStringSlice,
            args_in: ArrowFFIData,
            _: bool,
            out: *mut EngineExecResult<ArrowFFIData>,
        ) {
            STATS.fetch_add(1, AtomicOrdering::SeqCst);
            let batch = unsafe { take_ffi_record_batch(args_in) };
            unsafe {
                write_result(
                    out,
                    Arc::new(BooleanArray::from(vec![true; batch.num_rows()])),
                )
            }
        }
        let callbacks = || {
            Arc::new(FfiOpaqueEvalCallbacks::new(COpaqueEvalCallbacks {
                engine_state: ptr::null_mut(),
                eval_pred_rows: rows,
                eval_pred_stats: stats,
                free_state: noop_free,
            }))
        };
        let batch = batch_with_col(vec![Some("x")]);

        // RowMode (default) routes to eval_pred_rows only.
        let row_pred =
            Predicate::arrow_opaque(FfiOpaquePredicateOp::new("OP", callbacks()), [col!("col")]);
        evaluate_predicate(&row_pred, &batch, false).unwrap();
        assert_eq!(ROWS.load(AtomicOrdering::SeqCst), 1);
        assert_eq!(
            STATS.load(AtomicOrdering::SeqCst),
            0,
            "row mode must not hit the stats slot"
        );

        // StatsMode routes to eval_pred_stats only.
        let stats_pred = Predicate::arrow_opaque(
            FfiOpaquePredicateOp::new("OP", callbacks()).with_mode(EvalMode::StatsMode),
            [col!("col")],
        );
        evaluate_predicate(&stats_pred, &batch, false).unwrap();
        assert_eq!(
            ROWS.load(AtomicOrdering::SeqCst),
            1,
            "stats mode must not hit the rows slot"
        );
        assert_eq!(STATS.load(AtomicOrdering::SeqCst), 1);
    }

    // === Data-skipping rewrite ==================================================

    mod rewrite {
        use std::cmp::Ordering;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        use delta_kernel::Predicate;
        use delta_kernel::arrow::array::Int64Array;
        use delta_kernel::arrow::datatypes::DataType as ArrowDataType;
        use delta_kernel::expressions::{
            BinaryExpressionOp, BinaryPredicateOp, ColumnName, Expression, JunctionPredicateOp,
            OpaquePredicateOpRef, Scalar, col, column_name, joined_column_expr, lit,
        };
        use delta_kernel::kernel_predicates::DataSkippingPredicateEvaluator;
        use delta_kernel::schema::DataType;

        use super::*;

        /// Stub evaluator mirroring `DataSkippingPredicateCreator`: data columns produce
        /// `stats_parsed.{min,max}Values.<col>` refs, partition columns produce
        /// `partitionValues_parsed.<col>`.
        struct StatsRewriter {
            has_stats: bool,
            partition: bool,
        }

        fn stats_col(prefix: &str, col: &ColumnName) -> Expression {
            Expression::from(
                column_name!("stats_parsed")
                    .join(&ColumnName::new([prefix]))
                    .join(col),
            )
        }

        fn partition_col(col: &ColumnName) -> Expression {
            joined_column_expr!("partitionValues_parsed", col)
        }

        fn stats_col_numrecords() -> Expression {
            col!("stats_parsed.numRecords")
        }

        /// Single-file stats batch: `stats_parsed { minValues.col=1, maxValues.col=10,
        /// numRecords=1 }`. Shared by the rewrite-dispatch tests below.
        fn single_col_int64_stats_batch() -> RecordBatch {
            let col_field = Arc::new(Field::new("col", ArrowDataType::Int64, true));
            let min_struct = StructArray::from(vec![(
                col_field.clone(),
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            )]);
            let max_struct = StructArray::from(vec![(
                col_field,
                Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            )]);
            let num_records: ArrayRef = Arc::new(Int64Array::from(vec![1i64]));
            let stats_parsed = StructArray::from(vec![
                (
                    Arc::new(Field::new(
                        "minValues",
                        min_struct.data_type().clone(),
                        true,
                    )),
                    Arc::new(min_struct) as ArrayRef,
                ),
                (
                    Arc::new(Field::new(
                        "maxValues",
                        max_struct.data_type().clone(),
                        true,
                    )),
                    Arc::new(max_struct) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("numRecords", ArrowDataType::Int64, true)),
                    num_records,
                ),
            ]);
            let schema = Arc::new(Schema::new(vec![Field::new(
                "stats_parsed",
                stats_parsed.data_type().clone(),
                true,
            )]));
            RecordBatch::try_new(schema, vec![Arc::new(stats_parsed) as ArrayRef]).unwrap()
        }

        impl DataSkippingPredicateEvaluator for StatsRewriter {
            type Output = Predicate;
            type ColumnStat = Expression;

            fn get_min_stat(&self, col: &ColumnName, _: &DataType) -> Option<Expression> {
                if self.partition {
                    return Some(partition_col(col));
                }
                self.has_stats.then(|| stats_col("minValues", col))
            }
            fn get_max_stat(&self, col: &ColumnName, _: &DataType) -> Option<Expression> {
                if self.partition {
                    return Some(partition_col(col));
                }
                self.has_stats.then(|| stats_col("maxValues", col))
            }
            fn get_nullcount_stat(&self, _: &ColumnName) -> Option<Expression> {
                None
            }
            fn get_rowcount_stat(&self) -> Option<Expression> {
                Some(stats_col_numrecords())
            }
            fn eval_pred_scalar(&self, val: &Scalar, inverted: bool) -> Option<Predicate> {
                if let Scalar::Boolean(b) = val {
                    Some(Predicate::literal(*b != inverted))
                } else {
                    None
                }
            }
            fn eval_pred_scalar_is_null(&self, _: &Scalar, _: bool) -> Option<Predicate> {
                None
            }
            fn eval_pred_is_null(&self, _: &ColumnName, _: bool) -> Option<Predicate> {
                None
            }
            fn eval_pred_binary_scalars(
                &self,
                _: BinaryPredicateOp,
                _: &Scalar,
                _: &Scalar,
                _: bool,
            ) -> Option<Predicate> {
                None
            }
            fn eval_pred_cast(
                &self,
                _: BinaryPredicateOp,
                _: &ColumnName,
                _: &DataType,
                _: &Scalar,
                _: bool,
            ) -> Option<Predicate> {
                None
            }
            fn eval_pred_opaque(
                &self,
                _: &OpaquePredicateOpRef,
                _: &[Expression],
                _: bool,
            ) -> Option<Predicate> {
                None
            }
            fn finish_eval_pred_junction(
                &self,
                op: JunctionPredicateOp,
                preds: &mut dyn Iterator<Item = Option<Predicate>>,
                inverted: bool,
            ) -> Option<Predicate> {
                let collected: Vec<Predicate> = preds.collect::<Option<Vec<_>>>()?;
                let pred = Predicate::junction(op, collected);
                Some(if inverted { Predicate::not(pred) } else { pred })
            }
            fn eval_partial_cmp(
                &self,
                ord: Ordering,
                col: Expression,
                val: &Scalar,
                inverted: bool,
            ) -> Option<Predicate> {
                let base_op = match ord {
                    Ordering::Less => BinaryPredicateOp::LessThan,
                    Ordering::Greater => BinaryPredicateOp::GreaterThan,
                    Ordering::Equal => BinaryPredicateOp::Equal,
                };
                let pred = Predicate::binary(base_op, col, lit(val.clone()));
                Some(if inverted { Predicate::not(pred) } else { pred })
            }
        }

        fn rewriter() -> StatsRewriter {
            StatsRewriter {
                has_stats: true,
                partition: false,
            }
        }

        fn no_stats_rewriter() -> StatsRewriter {
            StatsRewriter {
                has_stats: false,
                partition: false,
            }
        }

        fn partition_rewriter() -> StatsRewriter {
            StatsRewriter {
                has_stats: true,
                partition: true,
            }
        }

        fn op_with_callbacks(name: &str) -> FfiOpaquePredicateOp {
            FfiOpaquePredicateOp::new(name, callbacks_for(engine_starts_with))
        }

        fn rewrite(
            op: &FfiOpaquePredicateOp,
            args: &[Expression],
            rewriter: &StatsRewriter,
            inverted: bool,
        ) -> Option<Predicate> {
            op.as_data_skipping_predicate(
                rewriter
                    as &dyn DataSkippingPredicateEvaluator<
                        Output = Predicate,
                        ColumnStat = Expression,
                    >,
                args,
                inverted,
            )
        }

        #[test]
        fn inverted_range_op_prunes_complement() {
            // Range op `GE(col, t)`: non-inverted keeps a file iff some value could be `>= t`
            // (max >= t); inverted (`col < t`) keeps iff some value could be `< t` (min < t).
            // Same stats, different computation -- not a verdict flip.
            unsafe extern "C" fn engine_ge(
                _state: *mut c_void,
                _op_name: KernelStringSlice,
                args_in: ArrowFFIData,
                inverted: bool,
                out: *mut EngineExecResult<ArrowFFIData>,
            ) {
                let batch = unsafe { take_ffi_record_batch(args_in) };
                let stats = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                let min = stats
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let max = stats
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let target = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let keep: BooleanArray = (0..batch.num_rows())
                    .map(|i| {
                        let t = target.value(i);
                        Some(if inverted {
                            min.value(i) < t
                        } else {
                            max.value(i) >= t
                        })
                    })
                    .collect();
                unsafe { write_result(out, Arc::new(keep)) }
            }

            // Stats batch: a single file with id in [1, 10]. Target 11 is above the whole range.
            let op = FfiOpaquePredicateOp::new("GE", callbacks_for(engine_ge));
            let args = [col!("col"), lit(11i64)];
            let stats_batch = single_col_int64_stats_batch();

            // GE(col, 11): max 10 < 11 -> prune.
            let non_inverted =
                rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");
            let r = evaluate_predicate(&non_inverted, &stats_batch, false).unwrap();
            assert!(!r.value(0), "GE(col,11): max 10 < 11 prunes the file");

            // NOT GE(col, 11) == col < 11: min 1 < 11 -> keep. Inverted is forwarded, not
            // abstained.
            let inverted =
                rewrite(&op, &args, &rewriter(), true).expect("inverted rewrite should succeed");
            let r = evaluate_predicate(&inverted, &stats_batch, false).unwrap();
            assert!(
                r.value(0),
                "NOT GE(col,11) == col < 11: min 1 < 11 keeps the file"
            );
        }

        #[test]
        fn wraps_column_in_min_max_nullcount_rowcount_struct() {
            let op = op_with_callbacks("STARTS_WITH");
            let args = [col!("col"), lit("foo")];
            let pred = rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");

            let Predicate::Opaque(opaque) = pred else {
                panic!("expected Opaque, got {pred:?}");
            };
            assert_eq!(opaque.exprs.len(), 2);
            let Expression::Struct(fields, _) = &opaque.exprs[0] else {
                panic!("expected Struct arg, got {:?}", opaque.exprs[0]);
            };
            assert_eq!(fields.len(), 4);
            assert_eq!(*fields[0], stats_col("minValues", &column_name!("col")));
            assert_eq!(*fields[1], stats_col("maxValues", &column_name!("col")));
            assert_eq!(*fields[2], null_lit(DataType::LONG));
            assert_eq!(*fields[3], stats_col_numrecords());
            assert_eq!(opaque.exprs[1], lit("foo"));
        }

        /// A data column with no sibling literal gives no type hint, so min/max stats can't be
        /// read. We abstain for the whole predicate rather than emit a partial wrapper.
        #[test]
        fn abstains_when_data_column_has_no_type_hint() {
            let op = op_with_callbacks("IS_DEFINED");
            let args = [col!("col")];
            assert!(rewrite(&op, &args, &rewriter(), false).is_none());
        }

        #[test]
        fn passes_literals_through_unchanged() {
            let op = op_with_callbacks("OP");
            let args = [lit("foo")];
            let pred = rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");
            let Predicate::Opaque(opaque) = pred else {
                panic!("expected Opaque");
            };
            assert_eq!(opaque.exprs.len(), 1, "arity preserved");
            assert_eq!(opaque.exprs[0], lit("foo"));
        }

        #[test]
        fn recursively_rewrites_predicate_child() {
            let op = op_with_callbacks("OP");
            let inner = Predicate::from_expr(expr!(col("col") < 5i64));
            let args = [Expression::Predicate(Box::new(inner))];

            let pred = rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");
            let Predicate::Opaque(opaque) = pred else {
                panic!("expected Opaque");
            };
            let Expression::Predicate(rewritten) = &opaque.exprs[0] else {
                panic!("expected Predicate arg, got {:?}", opaque.exprs[0]);
            };
            // The inner `col < 5` rewrites through `eval_partial_cmp` to a stats column ref.
            let serialized = format!("{rewritten:?}");
            assert!(
                serialized.contains("minValues") || serialized.contains("maxValues"),
                "predicate child should reference stats columns; got: {serialized}"
            );
        }

        #[test]
        fn abstains_on_unsupported_expr_kinds() {
            let op = op_with_callbacks("OP");
            let args = [Expression::binary(
                BinaryExpressionOp::Plus,
                col!("col"),
                lit(1i64),
            )];
            assert!(rewrite(&op, &args, &rewriter(), false).is_none());
        }

        /// Column with no min/max stats still produces a wrapper -- the engine sees nulls for
        /// min/max but can still reason about rowcount (e.g. small-file filtering).
        #[test]
        fn column_without_stats_falls_back_to_rowcount_only() {
            let op = op_with_callbacks("OP");
            let args = [col!("col"), lit(1i64)];
            let pred =
                rewrite(&op, &args, &no_stats_rewriter(), false).expect("rewrite should succeed");
            let Predicate::Opaque(opaque) = pred else {
                panic!("expected Opaque");
            };
            let Expression::Struct(fields, _) = &opaque.exprs[0] else {
                panic!("expected Struct arg");
            };
            assert_eq!(*fields[0], null_lit(DataType::LONG));
            assert_eq!(*fields[1], null_lit(DataType::LONG));
            assert_eq!(*fields[2], null_lit(DataType::LONG));
            assert_eq!(*fields[3], stats_col_numrecords());
        }

        #[test]
        fn preserves_arity_for_mixed_args() {
            let op = op_with_callbacks("OP");
            let inner = Predicate::from_expr(expr!(col("y") < 5i64));
            let args = [
                col!("col"),
                lit(1i64),
                Expression::Predicate(Box::new(inner)),
            ];

            let pred = rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");
            let Predicate::Opaque(opaque) = pred else {
                panic!("expected Opaque");
            };
            assert_eq!(
                opaque.exprs.len(),
                3,
                "arity should be preserved (3 in, 3 out)"
            );
            assert!(matches!(opaque.exprs[0], Expression::Struct(_, _)));
            assert!(matches!(opaque.exprs[1], Expression::Literal(_)));
            assert!(matches!(opaque.exprs[2], Expression::Predicate(_)));
        }

        /// End-to-end: rewrite -> evaluate against a synthesized stats batch -> callback fires.
        /// Bare `Predicate::opaque` would fail the adapter downcast and silently skip the callback.
        #[test]
        fn rewritten_predicate_dispatches_to_engine_callback() {
            static CALL_COUNT: AtomicUsize = AtomicUsize::new(0);

            unsafe extern "C" fn engine_count(
                _state: *mut c_void,
                _op_name: KernelStringSlice,
                args_in: ArrowFFIData,
                _inverted: bool,
                out: *mut EngineExecResult<ArrowFFIData>,
            ) {
                let batch = unsafe { take_ffi_record_batch(args_in) };
                CALL_COUNT.fetch_add(1, AtomicOrdering::SeqCst);
                let arr: ArrayRef = Arc::new(BooleanArray::from(vec![true; batch.num_rows()]));
                unsafe { write_result(out, arr) }
            }

            let op = FfiOpaquePredicateOp::new("OP", callbacks_for(engine_count));
            let args = [col!("col"), lit(5i64)];
            let rewritten =
                rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");

            let stats_batch = single_col_int64_stats_batch();

            CALL_COUNT.store(0, AtomicOrdering::SeqCst);
            let result = evaluate_predicate(&rewritten, &stats_batch, false).unwrap();
            assert_eq!(result.len(), 1);
            assert!(result.value(0));
            assert_eq!(
                CALL_COUNT.load(AtomicOrdering::SeqCst),
                1,
                "callback must fire exactly once"
            );
        }

        /// Engine inspects slot 2 (nullcount), sees all-null (stub returns None),
        /// and falls back to keep-the-file.
        #[test]
        fn engine_handles_missing_nullcount_via_null_placeholder() {
            static SAW_NULLCOUNT: AtomicUsize = AtomicUsize::new(0);

            unsafe extern "C" fn engine_check_nullcount(
                _state: *mut c_void,
                _op_name: KernelStringSlice,
                args_in: ArrowFFIData,
                _inverted: bool,
                out: *mut EngineExecResult<ArrowFFIData>,
            ) {
                let batch = unsafe { take_ffi_record_batch(args_in) };
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("arg0 should be StructArray");
                assert_eq!(
                    col.num_columns(),
                    4,
                    "wrapper must be [min, max, nullcount, rowcount]"
                );
                let nullcount = col.column(2);
                let usable = (0..nullcount.len()).any(|i| !nullcount.is_null(i));
                if !usable {
                    SAW_NULLCOUNT.fetch_add(1, AtomicOrdering::SeqCst);
                }
                // Without nullcount, we can't prune -- keep every file.
                let arr: ArrayRef = Arc::new(BooleanArray::from(vec![true; batch.num_rows()]));
                unsafe { write_result(out, arr) }
            }

            let op =
                FfiOpaquePredicateOp::new("NEEDS_NULLCOUNT", callbacks_for(engine_check_nullcount));
            let args = [col!("col"), lit(5i64)];
            let rewritten =
                rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");

            // Stats batch carries only min/max; the rewriter's literal-null nullcount/rowcount
            // resolve in-expression without needing schema columns for them.
            let stats_batch = single_col_int64_stats_batch();

            SAW_NULLCOUNT.store(0, AtomicOrdering::SeqCst);
            let result = evaluate_predicate(&rewritten, &stats_batch, false).unwrap();
            assert!(result.value(0));
            assert_eq!(
                SAW_NULLCOUNT.load(AtomicOrdering::SeqCst),
                1,
                "engine should observe nullcount as all-null and fall back to keep"
            );
        }

        /// A row with no collected stats rewrites to null min/max, and a conservative engine
        /// keeps it -- pins the keep-on-null-bounds contract that pruning accuracy relies on.
        /// Log-replay safety does not depend on it: kernel's `OR(NOT is_add, ...)` guard keeps
        /// Remove rows regardless of the verdict (see
        /// `misbehaving_stats_callback_cannot_resurrect_removed_file`).
        #[test]
        fn null_bounds_keep_file_for_remove_row_safety() {
            unsafe extern "C" fn engine_keep_on_null_bounds(
                _state: *mut c_void,
                _op_name: KernelStringSlice,
                args_in: ArrowFFIData,
                _inverted: bool,
                out: *mut EngineExecResult<ArrowFFIData>,
            ) {
                let batch = unsafe { take_ffi_record_batch(args_in) };
                let stats = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("arg0 should be StructArray");
                let (min, max) = (stats.column(0), stats.column(1));
                let keep: BooleanArray = (0..batch.num_rows())
                    // Null bounds can't prove the predicate impossible, so keep the file (true).
                    .map(|i| Some(min.is_null(i) || max.is_null(i)))
                    .collect();
                unsafe { write_result(out, Arc::new(keep)) }
            }

            let op = FfiOpaquePredicateOp::new("OP", callbacks_for(engine_keep_on_null_bounds));
            let args = [col!("col"), lit(5i64)];
            // `no_stats_rewriter` models a row with no collected stats (e.g. a Remove): null
            // min/max.
            let rewritten = rewrite(&op, &args, &no_stats_rewriter(), false)
                .expect("rewrite should succeed with a type hint");
            let stats_batch = single_col_int64_stats_batch();
            let result = evaluate_predicate(&rewritten, &stats_batch, false).unwrap();
            assert!(
                result.value(0),
                "row with null bounds must be kept, not pruned"
            );
        }

        /// A partition column goes through the same path as a data column: it resolves to its
        /// exact value as both min and max, with the uniform `numRecords` rowcount ref (no
        /// partition special-case).
        #[test]
        fn partition_column_rewrites_to_exact_value_bounds() {
            let op = op_with_callbacks("OP");
            let args = [col!("part_col"), lit("X")];
            let pred = rewrite(&op, &args, &partition_rewriter(), false)
                .expect("rewrite should succeed for partition column");
            let Predicate::Opaque(opaque) = pred else {
                panic!("expected Opaque");
            };
            let Expression::Struct(fields, _) = &opaque.exprs[0] else {
                panic!("expected Struct arg, got {:?}", opaque.exprs[0]);
            };
            assert_eq!(fields.len(), 4);
            // Exact partition value serves as both bounds.
            assert_eq!(*fields[0], partition_col(&column_name!("part_col")));
            assert_eq!(*fields[1], partition_col(&column_name!("part_col")));
            // Rowcount is the same `numRecords` ref as for data columns.
            assert_eq!(*fields[3], stats_col_numrecords());
        }

        /// A min/max-ineligible column paired with an eligible literal makes the rewrite emit a
        /// min/max stats ref the batch doesn't carry. Materializing the args fails, so StatsMode
        /// abstains (keeps every file) instead of aborting the scan -- and the engine callback
        /// never fires.
        #[test]
        fn stats_eval_abstains_when_min_max_ref_is_unbacked() {
            static CALLS: AtomicUsize = AtomicUsize::new(0);

            unsafe extern "C" fn engine_count(
                _state: *mut c_void,
                _op_name: KernelStringSlice,
                args_in: ArrowFFIData,
                _inverted: bool,
                out: *mut EngineExecResult<ArrowFFIData>,
            ) {
                let batch = unsafe { take_ffi_record_batch(args_in) };
                CALLS.fetch_add(1, AtomicOrdering::SeqCst);
                unsafe {
                    write_result(
                        out,
                        Arc::new(BooleanArray::from(vec![true; batch.num_rows()])),
                    )
                }
            }

            let op = FfiOpaquePredicateOp::new("OP", callbacks_for(engine_count));
            let args = [col!("col"), lit(5i64)];
            let rewritten =
                rewrite(&op, &args, &rewriter(), false).expect("rewrite should succeed");

            // Stats batch carries only numRecords -- no minValues/maxValues -- so materializing the
            // rewritten min/max refs fails and StatsMode abstains.
            let num_records: ArrayRef = Arc::new(Int64Array::from(vec![1i64]));
            let stats_parsed = StructArray::from(vec![(
                Arc::new(Field::new("numRecords", ArrowDataType::Int64, true)),
                num_records,
            )]);
            let schema = Arc::new(Schema::new(vec![Field::new(
                "stats_parsed",
                stats_parsed.data_type().clone(),
                true,
            )]));
            let stats_batch =
                RecordBatch::try_new(schema, vec![Arc::new(stats_parsed) as ArrayRef]).unwrap();

            CALLS.store(0, AtomicOrdering::SeqCst);
            let result = evaluate_predicate(&rewritten, &stats_batch, false).unwrap();
            assert!(result.value(0), "abstain keeps the file");
            assert_eq!(
                CALLS.load(AtomicOrdering::SeqCst),
                0,
                "callback must not fire when the args can't be materialized"
            );
        }
    }
}

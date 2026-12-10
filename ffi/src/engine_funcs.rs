//! Generate functions to perform the "normal" engine operations

use std::sync::Arc;

use delta_kernel::schema::{DataType, Schema, SchemaRef};
use delta_kernel::{
    EngineData, Expression, ExpressionEvaluator, ExpressionRef, FileDataReadResultIterator,
    KernelError, KernelResult,
};
use delta_kernel_ffi_macros::{catch_panics, handle_descriptor};
use tracing::trace;
use url::Url;

use super::handle::Handle;
use crate::{
    ExclusiveEngineData, ExternEngine, ExternResult, KernelStringSlice, NullableCvoid,
    SharedExternEngine, SharedSchema, TryFromStringSlice,
};

#[repr(C)]
pub struct FileMeta {
    pub path: KernelStringSlice,
    pub last_modified: i64,
    pub size: usize,
}

// Intentionally opaque to the engine.
pub struct FileReadResultIterator {
    // Box -> Wrap its unsized content this struct is fixed-size with thin pointers.
    // Item = Box<dyn EngineData>, see above, Vec<bool> -> can become a KernelBoolSlice
    data: FileDataReadResultIterator,
    retired: bool,

    // Also keep a reference to the external engine for its error allocator.
    // Parquet and Json handlers don't hold any reference to the tokio reactor, so the iterator
    // terminates early if the last engine goes out of scope.
    engine: Arc<dyn ExternEngine>,
}

#[handle_descriptor(target=FileReadResultIterator, mutable=true, sized=true)]
pub struct ExclusiveFileReadResultIterator;

impl Drop for FileReadResultIterator {
    fn drop(&mut self) {
        trace!("dropping FileReadResultIterator");
    }
}

impl FileReadResultIterator {
    /// Wrap a kernel `EngineData` iterator (paired with the engine that produced it) into a handle
    /// the engine can drain via [`read_result_next`] and release with [`free_read_result_iter`].
    pub(crate) fn into_handle(
        data: FileDataReadResultIterator,
        engine: Arc<dyn ExternEngine>,
    ) -> Handle<ExclusiveFileReadResultIterator> {
        Box::new(Self {
            data,
            retired: false,
            engine,
        })
        .into()
    }
}

/// Call the engine back with the next `EngineData` batch read by Parquet/Json handler. The
/// _engine_ "owns" the data that is passed into the `engine_visitor`, since it is allocated by the
/// `Engine` being used for log-replay. If the engine wants the kernel to free this data, it _must_
/// call [`free_engine_data`] on it.
///
/// # Errors
///
/// If advancing the iterator panics, this call returns an internal error and retires the iterator.
/// Subsequent calls return an internal error without advancing it or invoking the visitor. Free a
/// retired iterator with [`free_read_result_iter`]. An ordinary error does not retire the iterator.
///
/// # Safety
///
/// The iterator must be valid (returned by [`read_parquet_file`]) and not yet freed by
/// [`free_read_result_iter`]. The caller must prevent concurrent or re-entrant access to the
/// iterator during this call. The visitor function pointer must be non-null.
///
/// [`free_engine_data`]: crate::free_engine_data
#[catch_panics(error_allocator = unsafe { data.as_ref() }.engine.clone())]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn read_result_next(
    mut data: Handle<ExclusiveFileReadResultIterator>,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(
        engine_context: NullableCvoid,
        engine_data: Handle<ExclusiveEngineData>,
    ),
) -> ExternResult<bool> {
    let iter = unsafe { data.as_mut() };
    if std::mem::replace(&mut iter.retired, true) {
        return Err(KernelError::internal_error("file-read iterator is retired"));
    }
    let result = read_result_next_impl(iter, engine_context, engine_visitor);
    iter.retired = false;
    result
}

fn read_result_next_impl(
    iter: &mut FileReadResultIterator,
    engine_context: NullableCvoid,
    engine_visitor: extern "C" fn(
        engine_context: NullableCvoid,
        engine_data: Handle<ExclusiveEngineData>,
    ),
) -> KernelResult<bool> {
    if let Some(data) = iter.data.next().transpose()? {
        (engine_visitor)(engine_context, data.into());
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Free the memory from the passed read result iterator
/// # Safety
///
/// Caller is responsible for (at most once) passing a valid pointer returned by a call to
/// [`read_parquet_file`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_read_result_iter(data: Handle<ExclusiveFileReadResultIterator>) {
    unsafe { data.drop_handle() }
}

/// Use the specified engine's [`delta_kernel::ParquetHandler`] to read the specified file.
///
/// # Safety
/// Caller is responsible for calling with a valid `ExternEngineHandle` and `FileMeta`
#[catch_panics(error_allocator = unsafe { engine.as_ref() })]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn read_parquet_file(
    engine: Handle<SharedExternEngine>, // TODO Does this cause a free?
    file: &FileMeta,
    physical_schema: Handle<SharedSchema>,
) -> ExternResult<Handle<ExclusiveFileReadResultIterator>> {
    let engine = unsafe { engine.clone_as_arc() };
    let physical_schema = unsafe { physical_schema.clone_as_arc() };
    let path = unsafe { TryFromStringSlice::try_from_slice(&file.path) };
    read_parquet_file_impl(engine, path, file, physical_schema)
}

fn read_parquet_file_impl(
    extern_engine: Arc<dyn ExternEngine>,
    path: KernelResult<&str>,
    file: &FileMeta,
    physical_schema: Arc<Schema>,
) -> KernelResult<Handle<ExclusiveFileReadResultIterator>> {
    let engine = extern_engine.engine();
    let parquet_handler = engine.parquet_handler();
    let location = Url::parse(path?)?;
    let delta_fm = delta_kernel::FileMeta {
        location,
        last_modified: file.last_modified,
        size: file
            .size
            .try_into()
            .map_err(|_| KernelError::generic_err("unable to convert to FileSize"))?,
    };
    // TODO: Plumb the predicate through the FFI?
    let data = parquet_handler.read_parquet_files(&[delta_fm], physical_schema, None)?;
    Ok(FileReadResultIterator::into_handle(data, extern_engine))
}

// Expression Eval

#[handle_descriptor(target=dyn ExpressionEvaluator, mutable=false)]
pub struct SharedExpressionEvaluator;

/// Creates a new expression evaluator as provided by the passed engines `EvaluationHandler`.
///
/// # Safety
/// Caller is responsible for calling with a valid `Engine`, `Expression`, and `SharedSchema`s
#[catch_panics(error_allocator = unsafe { engine.as_ref() })]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn new_expression_evaluator(
    engine: Handle<SharedExternEngine>,
    input_schema: Handle<SharedSchema>,
    expression: &Expression,
    // TODO: Make this a data_type, and give a way for c code to go between schema <-> datatype
    output_type: Handle<SharedSchema>,
) -> ExternResult<Handle<SharedExpressionEvaluator>> {
    let engine = unsafe { engine.clone_as_arc() };
    let input_schema = unsafe { input_schema.clone_as_arc() };
    let output_type: DataType = unsafe { output_type.as_ref() }.clone().into();
    let expression = Arc::new(expression.clone());
    new_expression_evaluator_impl(engine, input_schema, expression, output_type)
}

fn new_expression_evaluator_impl(
    extern_engine: Arc<dyn ExternEngine>,
    input_schema: SchemaRef,
    expression: ExpressionRef,
    output_type: DataType,
) -> KernelResult<Handle<SharedExpressionEvaluator>> {
    let engine = extern_engine.engine();
    let evaluator = engine.evaluation_handler().new_expression_evaluator(
        input_schema,
        expression,
        output_type,
    )?;
    Ok(evaluator.into())
}

/// Free an expression evaluator
/// # Safety
///
/// Caller is responsible for passing a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_expression_evaluator(evaluator: Handle<SharedExpressionEvaluator>) {
    trace!("engine released expression evaluator");
    unsafe { evaluator.drop_handle() }
}

/// Use the passed `evaluator` to evaluate its expression against the passed `batch` data.
///
/// # Safety
/// Caller is responsible for calling with a valid `Engine`, `ExclusiveEngineData`, and `Evaluator`
#[catch_panics(error_allocator = unsafe { engine.as_ref() })]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn evaluate_expression(
    engine: Handle<SharedExternEngine>,
    batch: &mut Handle<ExclusiveEngineData>,
    evaluator: Handle<SharedExpressionEvaluator>,
) -> ExternResult<Handle<ExclusiveEngineData>> {
    let batch = unsafe { batch.as_mut() };
    let evaluator = unsafe { evaluator.clone_as_arc() };
    evaluate_expression_impl(batch, evaluator.as_ref())
}

fn evaluate_expression_impl(
    batch: &dyn EngineData,
    evaluator: &dyn ExpressionEvaluator,
) -> KernelResult<Handle<ExclusiveEngineData>> {
    evaluator.evaluate(batch).map(Into::into)
}

#[cfg(test)]
mod tests {
    use delta_kernel::expressions::lit;
    use delta_kernel::schema::schema_ref;

    use super::{free_expression_evaluator, new_expression_evaluator};
    use crate::ffi_test_utils::ok_or_panic;
    use crate::handle::Handle;
    use crate::tests::get_default_engine;
    use crate::{SharedSchema, free_engine};

    #[test]
    fn test_new_expression_evaluator() {
        let engine = get_default_engine("memory:///doesntmatter/foo");
        let in_schema = schema_ref! { nullable "a": LONG };
        let expr = lit(1);
        let output_type: Handle<SharedSchema> = in_schema.clone().into();
        let in_schema_handle: Handle<SharedSchema> = in_schema.into();
        unsafe {
            let evaluator = ok_or_panic(new_expression_evaluator(
                engine.shallow_copy(),
                in_schema_handle.shallow_copy(),
                &expr,
                output_type.shallow_copy(),
            ));
            in_schema_handle.drop_handle();
            output_type.drop_handle();
            free_engine(engine);
            free_expression_evaluator(evaluator);
        }
    }
}

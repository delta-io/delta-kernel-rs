//! FFI surface for column defaults (the `allowColumnDefaults` writer feature).
//!
//! The kernel reads and validates `CURRENT_DEFAULT` metadata but never materializes a default: the
//! connector fills every omitted column itself. This module exposes exactly that contract, so the
//! write flow from C is:
//!
//! ```text
//! new_update_table_txn_builder(snapshot, KernelUpdateTableOperation::Write, engine_info, true, engine)
//! update_table_txn_builder_build(builder, engine)
//! update_table_txn_visit_top_level_column_defaults(txn, engine, ctx, visitor)
//!         // one callback per column with a default; the connector evaluates its raw SQL itself
//! update_table_txn_ack_column_defaults(txn)
//! update_table_txn_get_unpartitioned_write_context(txn, engine)
//! ```

use delta_kernel::KernelResult;
use delta_kernel::transaction::Transaction;

use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::transaction::ExclusiveUpdateTableTransaction;
use crate::{KernelStringSlice, NullableCvoid, SharedExternEngine, kernel_string_slice};

/// Acknowledges that the connector materializes this table's column defaults before writing data
/// files.
///
/// Required before requesting a write context for a table that enables `allowColumnDefaults` and
/// declares at least one default; without it, write-context creation fails. Visiting the defaults
/// does not imply the acknowledgement.
///
/// # Safety
///
/// `txn` must be a valid handle. This call mutably borrows it. The caller must eventually commit
/// or free it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_ack_column_defaults(
    mut txn: Handle<ExclusiveUpdateTableTransaction>,
) {
    let txn = unsafe { txn.as_mut() };
    txn.ack_column_defaults();
}

/// Callback invoked once per top-level column default by
/// [`update_table_txn_visit_top_level_column_defaults`].
///
/// `name` is the column's logical name; `raw_sql` is its `CURRENT_DEFAULT` metadata verbatim. The
/// kernel does not evaluate the SQL, so what a default means is the engine's evaluator to decide.
///
/// SAFETY:
///   `name` and `raw_sql` are valid only for the duration of the call. Copy anything retained
///   after it returns.
pub type ColumnDefaultVisitor = extern "C" fn(
    engine_context: NullableCvoid,
    name: KernelStringSlice,
    raw_sql: KernelStringSlice,
);

/// Visits every top-level column of this transaction's table that declares a default, and returns
/// how many there were. Columns without a default are not visited, so the count is not the table's
/// column count. The callback order is unspecified.
///
/// This function never visits a subset of columns and then returns an error. Either an error is
/// returned before the first callback, or every column with a default is visited.
///
/// # Safety
///
/// Caller is responsible for passing valid transaction and engine handles, a valid
/// `engine_context` pointer passed through to each `visitor` invocation, and a valid `visitor`
/// function pointer. This call borrows `txn` and `engine`. The caller retains ownership.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn update_table_txn_visit_top_level_column_defaults(
    txn: Handle<ExclusiveUpdateTableTransaction>,
    engine: Handle<SharedExternEngine>,
    engine_context: NullableCvoid,
    visitor: ColumnDefaultVisitor,
) -> ExternResult<usize> {
    let engine = unsafe { engine.as_ref() };
    let result = catch_panic(|| {
        let txn = unsafe { txn.as_ref() };
        visit_top_level_column_defaults_impl(txn, engine_context, visitor)
    });
    unsafe { result.into_extern_result(&engine) }
}

fn visit_top_level_column_defaults_impl(
    txn: &Transaction,
    engine_context: NullableCvoid,
    visitor: ColumnDefaultVisitor,
) -> KernelResult<usize> {
    let defaults = txn.top_level_column_defaults()?;
    for (name, column_default) in &defaults {
        let name = name.as_str();
        let raw_sql = column_default.raw_sql();
        visitor(
            engine_context,
            kernel_string_slice!(name),
            kernel_string_slice!(raw_sql),
        );
    }
    Ok(defaults.len())
}

#[cfg(test)]
mod tests {
    use std::ptr::NonNull;

    use delta_kernel::try_parse_uri;

    use super::*;
    use crate::ffi_test_utils::{build_update_table_txn, ok_or_panic};
    use crate::tests::get_default_engine;
    use crate::transaction::free_update_table_txn;
    use crate::{TryFromStringSlice, free_engine};

    const FIXTURE: &str = "../kernel/tests/data/table-with-column-defaults/";

    /// One visited column default, with the callback's borrowed slices copied into owned Strings.
    #[derive(Debug, PartialEq)]
    struct VisitedDefault {
        name: String,
        raw_sql: String,
    }

    extern "C" fn collect_default(
        engine_context: NullableCvoid,
        name: KernelStringSlice,
        raw_sql: KernelStringSlice,
    ) {
        let collected: *mut Vec<VisitedDefault> = engine_context
            .unwrap()
            .as_ptr()
            .cast::<Vec<VisitedDefault>>();
        let visited = unsafe {
            VisitedDefault {
                name: String::try_from_slice(&name).unwrap(),
                raw_sql: String::try_from_slice(&raw_sql).unwrap(),
            }
        };
        unsafe { (*collected).push(visited) };
    }

    /// Visit `table_path`'s top-level defaults through the FFI, returning the reported count and
    /// everything the callback saw. Panics if any FFI call fails.
    fn visit_defaults_of(table_path: &str) -> (usize, Vec<VisitedDefault>) {
        let table_root = try_parse_uri(table_path).unwrap().to_string();
        let engine = get_default_engine(&table_root);
        let table_root = kernel_string_slice!(table_root);
        let txn = unsafe { ok_or_panic(build_update_table_txn(table_root, engine.shallow_copy())) };

        let mut collected: Vec<VisitedDefault> = Vec::new();
        let engine_context = Some(NonNull::from_mut(&mut collected).cast());
        let count = unsafe {
            ok_or_panic(update_table_txn_visit_top_level_column_defaults(
                txn.shallow_copy(),
                engine.shallow_copy(),
                engine_context,
                collect_default,
            ))
        };

        unsafe { free_update_table_txn(txn) };
        unsafe { free_engine(engine) };
        (count, collected)
    }

    #[test]
    fn visit_reports_every_top_level_default() {
        let (count, mut visited) = visit_defaults_of(FIXTURE);
        // The callback order is unspecified, so sort before asserting the expected set.
        visited.sort_by(|a, b| a.name.cmp(&b.name));

        assert_eq!(count, 3);
        assert_eq!(
            visited,
            vec![
                VisitedDefault {
                    name: "amount".to_string(),
                    raw_sql: "4.95".to_string(),
                },
                VisitedDefault {
                    name: "status".to_string(),
                    raw_sql: "'pending'".to_string(),
                },
                VisitedDefault {
                    name: "ts".to_string(),
                    raw_sql: "current_timestamp()".to_string(),
                },
            ]
        );
    }
}

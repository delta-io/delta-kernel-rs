//! Execution-scoped filename callbacks for protobuf plan consumers.

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel::expressions::{DecimalData, Scalar};
use delta_kernel::plans::ir::nodes::{Operator, WriteParquetFiles};
use delta_kernel::plans::proto::expressions as proto_expr;
use delta_kernel::plans::proto::expressions::scalar::Value;
use delta_kernel::schema::{DataType, PrimitiveType, StructField};
use delta_kernel::{KernelError, KernelResult, Operation};
use delta_kernel_ffi_macros::handle_descriptor;
use prost::Message;

use crate::error::{ExternResult, IntoExternResult};
use crate::handle::Handle;
use crate::panic::catch_panic;
use crate::{ErrorAllocators, KernelBytesSlice, KernelOwnedBytes};

/// A shared handle to filename callbacks bound to one operation's original plan node indices.
///
/// The scoped executor callback borrows this handle. Use [`clone_file_namers`] to retain an owned
/// reference for asynchronous tasks and [`free_file_namers`] to release that reference.
#[handle_descriptor(target=FileNamers, mutable=false, sized=true)]
pub struct SharedFileNamers;

/// Filename bindings retained by an execution scope.
///
/// Engines resolve the empty protobuf `FileNamer` marker using the original `Plan.nodes` index
/// and the handle delivered with that operation. Reordering a compiled plan must preserve these
/// original indices. Bindings from another operation must not be substituted.
pub struct FileNamers {
    writers: Vec<Option<WriteParquetFiles>>,
}

/// Clones a borrowed or owned filename scope into an independently owned shared handle.
///
/// The returned handle remains valid after execution and result cleanup. Release it with
/// [`free_file_namers`]. Cloning and evaluation may run concurrently.
///
/// # Safety
/// `file_namers` must be a valid live handle for this call. This call borrows it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn clone_file_namers(
    file_namers: Handle<SharedFileNamers>,
) -> Handle<SharedFileNamers> {
    unsafe { file_namers.clone_handle() }
}

/// Releases one owned filename scope handle obtained from [`clone_file_namers`].
///
/// # Safety
/// `file_namers` must be an owned live handle and must not be used afterward. Never free the
/// borrowed handle supplied to the scoped execution callback. Concurrent uses must finish before
/// freeing their last owning handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn free_file_namers(file_namers: Handle<SharedFileNamers>) {
    unsafe { file_namers.drop_handle() }
}

/// Calls one writer's filename callback with protobuf `expressions.StructData` partition values.
///
/// `node_index` identifies the writer in the original operation's `Plan.nodes`, before engine
/// optimization. Empty partition values are encoded as an empty `StructData`. Fields and values
/// must have equal lengths, unique field names, matching primitive types, and valid nullability.
/// Nested values and malformed scalar payloads return errors without invoking the callback.
///
/// Returns the canonical relative URI path as owned UTF-8 bytes. Release the returned buffer
/// with [`free_kernel_bytes`](crate::free_kernel_bytes). The scope is borrowed and may be evaluated
/// concurrently. The callback is called again on every successful evaluation, even for identical
/// partition values; callers must not assume it returns the same name.
///
/// # Safety
/// `file_namers` must be a valid live handle belonging to this operation for the entire call.
/// `partition_values` must address initialized bytes for its length; a null pointer is allowed
/// only for zero length. If non-null, `error_allocators` must be aligned and initialized, with
/// callbacks and context valid for this call and safe for concurrent use if shared. A null
/// allocator pointer returns `ExternResult::Err(NULL)` without evaluating the callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn evaluate_file_namer(
    file_namers: Handle<SharedFileNamers>,
    node_index: u32,
    partition_values: KernelBytesSlice,
    error_allocators: *const ErrorAllocators,
) -> ExternResult<KernelOwnedBytes> {
    let Some(error_allocators) = (unsafe { error_allocators.as_ref() }) else {
        return ExternResult::Err(std::ptr::null_mut());
    };
    let result = catch_panic(|| -> KernelResult<KernelOwnedBytes> {
        let scope = unsafe { file_namers.as_ref() };
        let writer = scope
            .writers
            .get(node_index as usize)
            .ok_or_else(|| KernelError::unsupported("FileNamer node index is out of range"))?
            .as_ref()
            .ok_or_else(|| KernelError::unsupported("FileNamer node index is not a writer"))?;
        let bytes = unsafe { partition_values.try_as_slice() }?;
        let partitions = proto_expr::StructData::decode(bytes).map_err(KernelError::generic_err)?;
        let partitions = decode_partitions(partitions)?;
        let (path, _) = writer.next_file(&partitions)?;
        Ok(path.into_bytes().into())
    });
    unsafe { result.into_extern_result(error_allocators) }
}

pub(crate) struct FileNamersScope {
    handle: Handle<SharedFileNamers>,
}

impl FileNamersScope {
    pub(crate) fn new(op: &Operation) -> Self {
        let writers = match op {
            Operation::QueryPlan(plan) => plan
                .nodes
                .iter()
                .map(|node| match &node.op {
                    Operator::WriteParquetFiles(writer) => Some(writer.clone()),
                    _ => None,
                })
                .collect(),
            Operation::IoOperation(_) => Vec::new(),
        };
        Self {
            handle: Arc::new(FileNamers { writers }).into(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        unsafe { self.handle.as_ref() }
            .writers
            .iter()
            .all(Option::is_none)
    }

    pub(crate) fn borrowed_handle(&self) -> Handle<SharedFileNamers> {
        // SAFETY: the ABI copies this pointer by value without transferring ownership. This scope
        // keeps the copied borrow live through the upcall and result iterator cleanup. Borrowers
        // must not free it; Handle has no implicit Drop, so dropping a copy does not release it.
        unsafe { std::ptr::read(&self.handle) }
    }
}

impl Drop for FileNamersScope {
    fn drop(&mut self) {
        // SAFETY: this is the sole owner of the copied handle; its borrowed uses have finished.
        // Handle has no implicit Drop, so reading and consuming it releases ownership exactly once.
        unsafe { std::ptr::read(&self.handle).drop_handle() }
    }
}

fn decode_partitions(partitions: proto_expr::StructData) -> KernelResult<HashMap<String, Scalar>> {
    if partitions.fields.len() != partitions.values.len() {
        return Err(KernelError::generic(
            "Partition fields and values must have equal lengths",
        ));
    }
    let mut values = HashMap::with_capacity(partitions.fields.len());
    for (field, value) in partitions.fields.into_iter().zip(partitions.values) {
        let field = StructField::try_from(field)?;
        if !matches!(field.data_type(), DataType::Primitive(_)) {
            return Err(KernelError::unsupported(
                "Partition values must have primitive types",
            ));
        }
        let value = decode_scalar(value, field.data_type())?;
        if value.data_type() != *field.data_type() || (!field.is_nullable() && value.is_null()) {
            return Err(KernelError::generic(format!(
                "Partition value type or nullability does not match field {}",
                field.name(),
            )));
        }
        if values.insert(field.name().clone(), value).is_some() {
            return Err(KernelError::generic(format!(
                "Duplicate partition field {}",
                field.name()
            )));
        }
    }
    Ok(values)
}

fn decode_scalar(value: proto_expr::Scalar, expected: &DataType) -> KernelResult<Scalar> {
    let value = value
        .value
        .ok_or_else(|| KernelError::generic("Partition scalar is missing its value"))?;
    Ok(match value {
        Value::Integer(v) => Scalar::Integer(v),
        Value::Long(v) => Scalar::Long(v),
        Value::Short(v) => Scalar::Short(v.try_into().map_err(KernelError::generic_err)?),
        Value::Byte(v) => Scalar::Byte(v.try_into().map_err(KernelError::generic_err)?),
        Value::Float(v) => Scalar::Float(v),
        Value::Double(v) => Scalar::Double(v),
        Value::String(v) => Scalar::String(v),
        Value::Boolean(v) => Scalar::Boolean(v),
        Value::Timestamp(v) => Scalar::Timestamp(v),
        Value::TimestampNtz(v) => Scalar::TimestampNtz(v),
        Value::Date(v) => Scalar::Date(v),
        Value::Binary(v) => Scalar::Binary(v),
        Value::Null(ty) => Scalar::Null(ty.try_into()?),
        Value::Decimal(v) => {
            let ty = v
                .decimal_type
                .ok_or_else(|| KernelError::generic("Partition decimal is missing its type"))?;
            if v.bits.is_empty() || v.bits.len() > 16 {
                return Err(KernelError::generic(
                    "Partition decimal must contain 1 to 16 bytes",
                ));
            }
            let mut bits = if v.bits[0] & 0x80 != 0 {
                [0xff; 16]
            } else {
                [0; 16]
            };
            bits[16 - v.bits.len()..].copy_from_slice(&v.bits);
            Scalar::Decimal(DecimalData::try_new(
                i128::from_be_bytes(bits),
                ty.try_into()?,
            )?)
        }
        Value::IntervalYearMonth(v) => match expected {
            DataType::Primitive(PrimitiveType::IntervalYearMonth(ty)) => {
                Scalar::interval_year_month(v, *ty)?
            }
            _ => {
                return Err(KernelError::generic(
                    "Partition interval does not match field type",
                ));
            }
        },
        Value::IntervalDayTime(v) => match expected {
            DataType::Primitive(PrimitiveType::IntervalDayTime(ty)) => {
                Scalar::interval_day_time(v, *ty)?
            }
            _ => {
                return Err(KernelError::generic(
                    "Partition interval does not match field type",
                ));
            }
        },
        Value::Struct(_) | Value::Array(_) | Value::Map(_) => {
            return Err(KernelError::unsupported(
                "Nested partition values are unsupported",
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use delta_kernel::Operation;
    use delta_kernel::expressions::{Scalar, StructData};
    use delta_kernel::plans::FileNamer;
    use delta_kernel::plans::ir::nodes::{FILES_META_SCHEMA, Values, WriteParquetFiles};
    use delta_kernel::plans::ir::plan::{Plan, PlanNode};
    use delta_kernel::plans::proto::expressions as proto_expr;
    use delta_kernel::schema::{DataType, StructField, StructType, schema_ref};
    use prost::Message;
    use rstest::rstest;
    use url::Url;

    use super::*;
    use crate::error::ExternResult;
    use crate::ffi_test_utils::{TEST_ERROR_ALLOCATORS, recover_error};
    use crate::{free_kernel_bytes, kernel_bytes_slice};

    pub(super) fn operation(namer: FileNamer) -> Operation {
        let schema = schema_ref! { nullable "id": INTEGER };
        Operation::QueryPlan(Plan {
            schema: FILES_META_SCHEMA.clone(),
            nodes: vec![
                PlanNode::new(Values::new(schema.clone(), vec![]), vec![]),
                PlanNode::new(
                    WriteParquetFiles::new(schema, Url::parse("memory:///table/").unwrap(), namer),
                    vec![0],
                ),
            ],
        })
    }

    fn evaluate(
        scope: &FileNamersScope,
        node_index: u32,
        partitions: &proto_expr::StructData,
    ) -> Result<String, String> {
        evaluate_handle(scope.borrowed_handle(), node_index, partitions)
    }

    fn evaluate_handle(
        handle: Handle<SharedFileNamers>,
        node_index: u32,
        partitions: &proto_expr::StructData,
    ) -> Result<String, String> {
        let bytes = partitions.encode_to_vec();
        let result = unsafe {
            evaluate_file_namer(
                handle,
                node_index,
                kernel_bytes_slice!(bytes),
                &TEST_ERROR_ALLOCATORS,
            )
        };
        match result {
            ExternResult::Ok(bytes) => Ok(String::from_utf8(unsafe { bytes.into_vec() }).unwrap()),
            ExternResult::Err(error) => Err(unsafe { recover_error(error) }.message),
        }
    }

    #[rstest]
    #[case::integer(Scalar::Integer(7))]
    #[case::long(Scalar::Long(i64::MAX))]
    #[case::short(Scalar::Short(i16::MIN))]
    #[case::byte(Scalar::Byte(i8::MIN))]
    #[case::float(Scalar::Float(1.25))]
    #[case::double(Scalar::Double(-1.25))]
    #[case::string(Scalar::String("a/b%20c".into()))]
    #[case::boolean(Scalar::Boolean(true))]
    #[case::timestamp(Scalar::Timestamp(1_234_567))]
    #[case::timestamp_ntz(Scalar::TimestampNtz(-1_234_567))]
    #[case::date(Scalar::Date(-7))]
    #[case::binary(Scalar::Binary(vec![0, 128, 255]))]
    #[case::decimal(Scalar::decimal(-1234, 8, 2).unwrap())]
    #[case::year_month(Scalar::interval_year_month(-15, delta_kernel::schema::IntervalYearToMonthType::IntervalYearToMonth).unwrap())]
    #[case::day_time(Scalar::interval_day_time(-7, delta_kernel::schema::IntervalDayToSecondType::IntervalDayToSecond).unwrap())]
    fn evaluates_typed_partitions_at_original_node_index(#[case] value: Scalar) {
        // GIVEN: a writer following a non-writer node, expecting typed partition values.
        let expected = value.clone();
        let values = vec![
            value.clone(),
            Scalar::String("west".into()),
            Scalar::Null(DataType::DATE),
        ];
        let schema = std::sync::Arc::new(
            StructType::try_new([
                StructField::not_null("id", value.data_type()),
                StructField::not_null("region", DataType::STRING),
                StructField::nullable("day", DataType::DATE),
            ])
            .unwrap(),
        );
        let partitions =
            proto_expr::StructData::from(&StructData::try_new(schema, values).unwrap());
        let op = operation(FileNamer::new(move |partitions| {
            assert_eq!(
                partitions,
                &HashMap::from([
                    ("id".into(), expected.clone()),
                    ("region".into(), Scalar::String("west".into())),
                    ("day".into(), Scalar::Null(DataType::DATE)),
                ])
            );
            Ok("region=west/part%20one.parquet".into())
        }));
        let scope = FileNamersScope::new(&op);

        // WHEN: the engine resolves the original writer ID and sends its partition values.
        let path = evaluate(&scope, 1, &partitions).unwrap();

        // THEN: the native callback receives the typed map and returns the checked URI path.
        assert_eq!(path, "region=west/part%20one.parquet");
        assert!(
            evaluate(&scope, 0, &partitions)
                .unwrap_err()
                .contains("writer")
        );
        assert!(
            evaluate(&scope, 2, &partitions)
                .unwrap_err()
                .contains("index")
        );
    }

    #[derive(Clone, Copy)]
    enum InvalidPartitions {
        Length,
        MissingType,
        MissingValue,
        Duplicate,
        WrongType,
        RequiredNull,
        WrongNullType,
        ShortOverflow,
        ByteOverflow,
        NestedType,
        NestedValue,
        DecimalType,
        DecimalSize,
        DecimalPrecision,
    }

    #[rstest]
    #[case::length(InvalidPartitions::Length)]
    #[case::missing_type(InvalidPartitions::MissingType)]
    #[case::missing_value(InvalidPartitions::MissingValue)]
    #[case::duplicate(InvalidPartitions::Duplicate)]
    #[case::wrong_type(InvalidPartitions::WrongType)]
    #[case::required_null(InvalidPartitions::RequiredNull)]
    #[case::wrong_null_type(InvalidPartitions::WrongNullType)]
    #[case::short_overflow(InvalidPartitions::ShortOverflow)]
    #[case::byte_overflow(InvalidPartitions::ByteOverflow)]
    #[case::nested_type(InvalidPartitions::NestedType)]
    #[case::nested_value(InvalidPartitions::NestedValue)]
    #[case::decimal_type(InvalidPartitions::DecimalType)]
    #[case::decimal_size(InvalidPartitions::DecimalSize)]
    #[case::decimal_precision(InvalidPartitions::DecimalPrecision)]
    fn invalid_partitions_do_not_invoke_namer(#[case] invalid: InvalidPartitions) {
        // GIVEN: a malformed partition record and an observable filename callback.
        let calls = Arc::new(AtomicUsize::new(0));
        let captured = calls.clone();
        let op = operation(FileNamer::new(move |_| {
            captured.fetch_add(1, Ordering::SeqCst);
            Ok("unused.parquet".into())
        }));
        let scope = FileNamersScope::new(&op);
        let mut partitions = proto_expr::StructData {
            fields: vec![(&StructField::not_null("p", DataType::INTEGER)).into()],
            values: vec![(&Scalar::Integer(7)).into()],
        };
        match invalid {
            InvalidPartitions::Length => partitions.values.clear(),
            InvalidPartitions::MissingType => partitions.fields[0].data_type = None,
            InvalidPartitions::MissingValue => partitions.values[0].value = None,
            InvalidPartitions::Duplicate => {
                partitions.fields.push(partitions.fields[0].clone());
                partitions.values.push(partitions.values[0].clone());
            }
            InvalidPartitions::WrongType => partitions.values[0] = (&Scalar::Long(7)).into(),
            InvalidPartitions::RequiredNull => {
                partitions.values[0] = (&Scalar::Null(DataType::INTEGER)).into()
            }
            InvalidPartitions::WrongNullType => {
                partitions.fields[0].nullable = true;
                partitions.values[0] = (&Scalar::Null(DataType::STRING)).into();
            }
            InvalidPartitions::ShortOverflow => {
                partitions.fields[0].data_type = Some((&DataType::SHORT).into());
                partitions.values[0].value = Some(Value::Short(32768));
            }
            InvalidPartitions::ByteOverflow => {
                partitions.fields[0].data_type = Some((&DataType::BYTE).into());
                partitions.values[0].value = Some(Value::Byte(-129));
            }
            InvalidPartitions::NestedType => {
                partitions.fields[0].data_type = Some(
                    (&DataType::from(delta_kernel::schema::ArrayType::new(
                        DataType::INTEGER,
                        true,
                    )))
                        .into(),
                )
            }
            InvalidPartitions::NestedValue => {
                partitions.values[0].value = Some(Value::Struct(proto_expr::StructData::default()))
            }
            InvalidPartitions::DecimalType
            | InvalidPartitions::DecimalSize
            | InvalidPartitions::DecimalPrecision => {
                let decimal = match invalid {
                    InvalidPartitions::DecimalType => proto_expr::DecimalData {
                        bits: vec![1],
                        decimal_type: None,
                    },
                    InvalidPartitions::DecimalSize => proto_expr::DecimalData {
                        bits: vec![0; 17],
                        decimal_type: Some(delta_kernel::plans::proto::schema::DecimalType {
                            precision: 3,
                            scale: 0,
                        }),
                    },
                    _ => proto_expr::DecimalData {
                        bits: vec![127],
                        decimal_type: Some(delta_kernel::plans::proto::schema::DecimalType {
                            precision: 1,
                            scale: 0,
                        }),
                    },
                };
                partitions.values[0].value = Some(Value::Decimal(decimal));
            }
        }

        // WHEN: the engine asks for a name using that record.
        let error = evaluate(&scope, 1, &partitions);

        // THEN: validation fails before arbitrary callback code runs.
        assert!(error.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[rstest]
    #[case::empty_decimal(vec![])]
    #[case::overflow_decimal(vec![0; 17])]
    fn rejects_invalid_decimal_bytes(#[case] bits: Vec<u8>) {
        // GIVEN: a valid decimal partition record bound to a filename callback.
        let op = operation(FileNamer::uuid("part-", ".parquet"));
        let scope = FileNamersScope::new(&op);
        let mut partitions = proto_expr::StructData::from(
            &StructData::try_new(
                Arc::new(
                    StructType::try_new([StructField::not_null(
                        "p",
                        Scalar::decimal(1, 3, 0).unwrap().data_type(),
                    )])
                    .unwrap(),
                ),
                vec![Scalar::decimal(1, 3, 0).unwrap()],
            )
            .unwrap(),
        );
        let Some(Value::Decimal(decimal)) = &mut partitions.values[0].value else {
            unreachable!()
        };
        // WHEN: its decimal payload has an unsupported byte length.
        decimal.bits = bits;
        // THEN: the bridge rejects the payload instead of evaluating it as a decimal.
        assert!(
            evaluate(&scope, 1, &partitions)
                .unwrap_err()
                .contains("decimal")
        );
    }

    #[rstest]
    #[case::positive(vec![1], 1)]
    #[case::negative(vec![0xff], -1)]
    fn accepts_sign_extended_decimal_bytes(#[case] bits: Vec<u8>, #[case] expected: i128) {
        // GIVEN: a namer that requires a correctly signed, typed decimal partition value.
        let op = operation(FileNamer::new(move |values| {
            assert_eq!(values["p"], Scalar::decimal(expected, 3, 0).unwrap());
            Ok("decimal.parquet".into())
        }));
        let scope = FileNamersScope::new(&op);
        // WHEN: the engine supplies a short signed representation of that decimal.
        let partitions = proto_expr::StructData {
            fields: vec![
                (&StructField::not_null("p", Scalar::decimal(1, 3, 0).unwrap().data_type())).into(),
            ],
            values: vec![proto_expr::Scalar {
                value: Some(Value::Decimal(proto_expr::DecimalData {
                    bits,
                    decimal_type: Some(delta_kernel::plans::proto::schema::DecimalType {
                        precision: 3,
                        scale: 0,
                    }),
                })),
            }],
        };
        // THEN: sign extension preserves the value seen by the callback.
        assert_eq!(evaluate(&scope, 1, &partitions).unwrap(), "decimal.parquet");
    }

    #[rstest]
    #[case::escape("../escape.parquet")]
    #[case::absolute("/escape.parquet")]
    #[case::query("part.parquet?q=1")]
    #[case::fragment("part.parquet#bad")]
    #[case::empty("")]
    fn rejects_unsafe_callback_paths(#[case] path: &'static str) {
        let op = operation(FileNamer::new(move |_| Ok(path.into())));
        let scope = FileNamersScope::new(&op);
        assert!(evaluate(&scope, 1, &proto_expr::StructData::default()).is_err());
    }

    #[rstest]
    fn callback_failures_return_errors(#[values(false, true)] panic: bool) {
        let op = operation(FileNamer::new(move |_| {
            if panic {
                panic!("namer failed")
            }
            Err(KernelError::generic("namer failed"))
        }));
        let scope = FileNamersScope::new(&op);
        assert!(
            evaluate(&scope, 1, &proto_expr::StructData::default())
                .unwrap_err()
                .contains("namer failed")
        );
    }

    #[test]
    fn malformed_buffers_return_errors() {
        // GIVEN: a live naming scope and malformed or inaccessible partition buffers.
        let op = operation(FileNamer::uuid("part-", ".parquet"));
        let scope = FileNamersScope::new(&op);
        let malformed = [255];
        // WHEN: the engine submits either invalid buffer representation.
        for bytes in [
            kernel_bytes_slice!(malformed),
            KernelBytesSlice {
                ptr: std::ptr::null(),
                len: 1,
            },
        ] {
            let result = unsafe {
                evaluate_file_namer(scope.borrowed_handle(), 1, bytes, &TEST_ERROR_ALLOCATORS)
            };
            // THEN: validation produces an allocated error that the caller can release.
            let ExternResult::Err(error) = result else {
                panic!("invalid buffer accepted")
            };
            unsafe { recover_error(error) };
        }
        // WHEN: the engine supplies a null pointer with the valid empty-buffer length instead.
        let empty = KernelBytesSlice {
            ptr: std::ptr::null(),
            len: 0,
        };
        // THEN: empty partitions succeed and the resulting owned path can be released normally.
        let ExternResult::Ok(bytes) = (unsafe {
            evaluate_file_namer(scope.borrowed_handle(), 1, empty, &TEST_ERROR_ALLOCATORS)
        }) else {
            panic!("empty partitions rejected")
        };
        unsafe { free_kernel_bytes(bytes) };
    }

    #[test]
    fn null_error_allocators_return_null_error_without_evaluating() {
        let op = operation(FileNamer::new(|_| panic!("callback must not run")));
        let scope = FileNamersScope::new(&op);
        let empty = KernelBytesSlice {
            ptr: std::ptr::null(),
            len: 0,
        };
        let result =
            unsafe { evaluate_file_namer(scope.borrowed_handle(), 1, empty, std::ptr::null()) };
        assert!(matches!(result, ExternResult::Err(error) if error.is_null()));
    }

    #[test]
    fn cloned_scope_supports_concurrent_naming_after_original_is_dropped() {
        // GIVEN: independently owned scope handles and a shared, thread-safe stateful namer.
        let counter = Arc::new(AtomicUsize::new(0));
        let weak = Arc::downgrade(&counter);
        let op = operation(FileNamer::new(move |values| {
            assert!(values.is_empty());
            Ok(format!(
                "part-{}.parquet",
                counter.fetch_add(1, Ordering::SeqCst)
            ))
        }));
        let scope = FileNamersScope::new(&op);
        let handles: Vec<_> = (0..4)
            .map(|_| unsafe { clone_file_namers(scope.borrowed_handle()) })
            .collect();
        drop(op);
        drop(scope);

        // WHEN: concurrent asynchronous tasks evaluate their retained handle repeatedly.
        let results = handles
            .into_iter()
            .map(|handle| {
                std::thread::spawn(move || {
                    let names: Vec<_> = (0..8)
                        .map(|_| {
                            evaluate_handle(
                                unsafe { handle.shallow_copy() },
                                1,
                                &proto_expr::StructData::default(),
                            )
                            .unwrap()
                        })
                        .collect();
                    unsafe { free_file_namers(handle) };
                    names
                })
            })
            .collect::<Vec<_>>();
        let names: HashSet<_> = results
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect();

        // THEN: identical partition inputs get distinct names, and every owned clone is released.
        assert_eq!(names.len(), 32);
        assert!(weak.upgrade().is_none());
    }
}

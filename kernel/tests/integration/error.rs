use std::backtrace::{Backtrace, BacktraceStatus};
use std::error::Error as StdError;
use std::io;
use std::num::{IntErrorKind, ParseIntError};
use std::process::Command;

use delta_kernel::schema::DataType;
use delta_kernel::{
    DeltaError, DeltaErrorParameter, EngineError, EngineErrorCondition, EngineResult, Error,
    KernelError, KernelResult, KernelResultIterator, Result,
};
use rstest::rstest;

#[rstest]
#[case::without_source(KernelError::file_not_found("missing.parquet"))]
#[case::with_source(KernelError::generic_err(io::Error::other("read failed")))]
#[case::with_backtrace(KernelError::Backtraced {
    source: Box::new(KernelError::file_not_found("missing.parquet")),
    backtrace: Box::new(Backtrace::disabled()),
})]
fn test_error_preserves_kernel_display_and_source(#[case] kernel: KernelError) {
    let expected_display = kernel.to_string();
    let error = Error::from(kernel);
    assert_eq!(error.to_string(), expected_display);

    let Error::Kernel(kernel) = &error else {
        panic!("expected a kernel error");
    };
    match (error.source(), kernel.source()) {
        (Some(actual), Some(expected)) => assert!(std::ptr::eq(actual, expected)),
        (None, None) => {}
        _ => panic!("source changed when wrapping the kernel error"),
    }
    if let KernelError::GenericError { .. } = kernel {
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.to_string(), "read failed");
    }
}

#[test]
fn test_question_mark_converts_kernel_result_into_error() {
    let propagate = |result: KernelResult<()>| -> Result<()> {
        result?;
        Ok(())
    };

    assert!(propagate(Ok(())).is_ok());
    let error = propagate(Err(KernelError::file_not_found("missing.parquet"))).unwrap_err();
    assert!(
        matches!(error, Error::Kernel(KernelError::FileNotFound(path)) if path == "missing.parquet")
    );
}

#[test]
fn test_kernel_result_preserves_custom_error() {
    let result: KernelResult<u64, ParseIntError> = "invalid".parse();
    assert_eq!(result.unwrap_err().kind(), &IntErrorKind::InvalidDigit);
}

#[test]
fn test_kernel_result_iterator_explicitly_maps_into_error() {
    let kernel: Box<dyn KernelResultIterator<()>> = Box::new(std::iter::once(Err(
        KernelError::file_not_found("missing.parquet"),
    )));
    let mut result = kernel.map(|item| item.map_err(Error::Kernel));
    assert!(matches!(
        result.next().unwrap(),
        Err(Error::Kernel(KernelError::FileNotFound(path))) if path == "missing.parquet"
    ));
    assert!(result.next().is_none());
}

#[rstest]
#[case::unwrapped(0)]
#[case::one_wrapper(1)]
#[case::nested_wrappers(2)]
fn test_kernel_error_without_backtrace(#[case] wrapper_count: usize) {
    let mut error = KernelError::file_not_found("missing.parquet");
    for _ in 0..wrapper_count {
        error = KernelError::Backtraced {
            source: Box::new(error),
            backtrace: Box::new(Backtrace::disabled()),
        };
    }

    assert!(
        matches!(error.without_backtrace(), KernelError::FileNotFound(path) if path == "missing.parquet")
    );
}

#[test]
fn test_error_trait_bounds() {
    fn assert_error<T: StdError + Send + Sync + 'static>() {}
    fn assert_parameter<T: Clone + std::fmt::Debug + Eq + Send + Sync + 'static>() {}
    assert_error::<Error>();
    assert_error::<DeltaError>();
    assert_error::<EngineError>();
    assert_parameter::<DeltaErrorParameter>();
}

#[rstest]
#[case::missing(
    EngineErrorCondition::FileNotFound { path: "missing\0東京.parquet".into() },
    "file not found: missing\0東京.parquet",
)]
#[case::existing(
    EngineErrorCondition::FileAlreadyExists { path: "existing.parquet".into() },
    "file already exists: existing.parquet",
)]
#[case::corrupt(
    EngineErrorCondition::CorruptFile { path: "".into() },
    "corrupt file: ",
)]
#[case::cancelled(EngineErrorCondition::Cancelled, "operation cancelled")]
#[case::parse(
    EngineErrorCondition::ParseError { value: "'\0東京".into(), data_type: DataType::INTEGER },
    "failed to parse ''\0東京' as integer",
)]
#[case::external(
    EngineErrorCondition::External { message: "read failed\0東京".into() },
    "External engine error: read failed\0東京",
)]
fn test_engine_error_condition_display_and_source(
    #[case] condition: EngineErrorCondition,
    #[case] message: &str,
    #[values(false, true)] with_source: bool,
) {
    let source = with_source.then(|| Box::new(io::Error::other("native failure")) as _);
    let error = EngineError::new(condition.clone(), source);

    assert_eq!(error.condition(), &condition);
    assert_eq!(error.condition().to_string(), message);
    assert_eq!(error.to_string(), message);
    if with_source {
        let source = error.source().unwrap().downcast_ref::<io::Error>().unwrap();
        assert_eq!(source.to_string(), "native failure");
    } else {
        assert!(error.source().is_none());
    }
    let debug = format!("{error:?}");
    assert!(debug.contains(&format!("message: {message:?}")));
    assert!(debug.contains(&format!("condition: {condition:?}")));
    assert!(debug.contains("source:"));
    assert!(debug.contains(&format!("backtrace: {:?}", error.backtrace())));
}

#[rstest]
fn test_engine_result_propagation_preserves_diagnostics(#[values(false, true)] with_source: bool) {
    let propagate = |result: EngineResult<()>| -> Result<()> {
        result?;
        Ok(())
    };
    assert!(propagate(Ok(())).is_ok());

    let source = with_source.then(|| {
        Box::new(EngineError::new(
            EngineErrorCondition::External {
                message: "storage failure".into(),
            },
            Some(Box::new(io::Error::other("native failure"))),
        )) as _
    });
    let engine_error = EngineError::new(EngineErrorCondition::Cancelled, source);
    let expected_source = engine_error.source().map(std::ptr::from_ref);
    let expected_backtrace = format!("{:?}", engine_error.backtrace());
    let expected_message = engine_error.to_string();
    let error = propagate(Err(engine_error)).unwrap_err();

    assert_eq!(error.to_string(), expected_message);
    match (error.source(), expected_source) {
        (Some(actual), Some(expected)) => assert!(std::ptr::eq(actual, expected)),
        (None, None) => {}
        _ => panic!("source changed when wrapping the engine error"),
    }
    if with_source {
        let source = error.source().unwrap();
        assert_eq!(source.to_string(), "External engine error: storage failure");
        let root = source
            .source()
            .unwrap()
            .downcast_ref::<io::Error>()
            .unwrap();
        assert_eq!(root.to_string(), "native failure");
        assert!(root.source().is_none());
    }
    let Error::Engine(error) = error else {
        panic!("expected an engine error");
    };
    assert_eq!(error.condition(), &EngineErrorCondition::Cancelled);
    assert_eq!(format!("{:?}", error.backtrace()), expected_backtrace);
}

#[test]
fn test_error_envelope_is_exhaustive() {
    let error = EngineError::new(EngineErrorCondition::Cancelled, None).into();
    let kind = match error {
        Error::Delta(_) => "delta",
        Error::Engine(_) => "engine",
        Error::Kernel(_) => "kernel",
    };
    assert_eq!(kind, "engine");
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot spawn subprocesses")]
fn test_engine_error_backtrace_environment_settings() {
    for (lib_backtrace, backtrace, captured) in [
        (None, None, false),
        (None, Some("1"), true),
        (Some("0"), Some("1"), false),
        (Some("1"), Some("0"), true),
    ] {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "error::test_engine_error_backtrace_survives_envelope",
                "--nocapture",
            ])
            .env_remove("RUST_LIB_BACKTRACE")
            .env_remove("RUST_BACKTRACE")
            .env("DELTA_KERNEL_TEST_ENGINE_BACKTRACE", captured.to_string());
        if let Some(value) = lib_backtrace {
            command.env("RUST_LIB_BACKTRACE", value);
        }
        if let Some(value) = backtrace {
            command.env("RUST_BACKTRACE", value);
        }
        let output = command.output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr),
        );
        assert!(stdout.contains("engine backtrace checked"));
    }
}

#[test]
fn test_engine_error_backtrace_survives_envelope() {
    let engine_error = EngineError::new(EngineErrorCondition::Cancelled, None);
    if let Ok(expected) = std::env::var("DELTA_KERNEL_TEST_ENGINE_BACKTRACE") {
        assert_eq!(
            engine_error.backtrace().is_some(),
            expected.parse::<bool>().unwrap(),
        );
    }
    if let Some(backtrace) = engine_error.backtrace() {
        assert_eq!(backtrace.status(), BacktraceStatus::Captured);
    }
    let expected_pointer = engine_error.backtrace().map(std::ptr::from_ref);
    let expected_backtrace = format!("{:?}", engine_error.backtrace());
    let error = Error::from(engine_error);
    let Error::Engine(error) = error else {
        panic!("expected an engine error");
    };
    assert_eq!(error.backtrace().map(std::ptr::from_ref), expected_pointer);
    assert_eq!(format!("{:?}", error.backtrace()), expected_backtrace);
    println!("engine backtrace checked");
}

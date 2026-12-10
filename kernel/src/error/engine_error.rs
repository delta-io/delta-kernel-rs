//! Engine failures with typed conditions and diagnostic causes.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::error::Error as StdError;
use std::fmt;

use super::BoxedError;
use crate::schema::DataType;

/// A failure reported by an engine, retaining its original diagnostic cause.
///
/// Match on [`Self::condition`] to classify the failure. Diagnostic messages and values are not
/// stable classification keys and are not redacted. Connectors are responsible for redacting
/// telemetry.
///
/// [`fmt::Display`] renders only the condition's message. The original cause is available through
/// [`StdError::source`] for downcasting, and [`fmt::Debug`] includes the message and every field.
///
/// ```
/// use delta_kernel::{EngineError, EngineErrorCondition, EngineResult, Error, Result};
///
/// fn propagate(result: EngineResult<()>) -> Result<()> {
///     result?;
///     Ok(())
/// }
///
/// let engine_error = EngineError::new(
///     EngineErrorCondition::FileNotFound { path: "missing.parquet".into() },
///     None,
/// );
/// let error = propagate(Err(engine_error)).unwrap_err();
/// let Error::Engine(error) = error else { panic!("expected an engine error") };
/// assert!(matches!(error.condition(), EngineErrorCondition::FileNotFound { path }
///     if path == "missing.parquet"));
/// # Ok::<(), delta_kernel::Error>(())
/// ```
pub struct EngineError {
    condition: EngineErrorCondition,
    source: Option<BoxedError>,
    backtrace: Option<Box<Backtrace>>,
}

/// Classifies an engine failure and carries the diagnostic values for its message.
///
/// Match on variants rather than formatted messages. Paths, values, and messages describe the
/// particular failure and are not stable classification keys.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum EngineErrorCondition {
    /// A requested file does not exist.
    FileNotFound {
        /// The path of the missing file.
        path: String,
    },
    /// A file could not be created because it already exists.
    FileAlreadyExists {
        /// The path of the existing file.
        path: String,
    },
    /// A file could not be decoded because its contents are corrupt.
    CorruptFile {
        /// The path of the corrupt file.
        path: String,
    },
    /// The operation was cancelled.
    Cancelled,
    /// A value could not be parsed as the requested type.
    ParseError {
        /// The value that could not be parsed.
        value: String,
        /// The requested type.
        data_type: DataType,
    },
    /// An engine failure without a more specific condition.
    External {
        /// A description of the failure.
        message: String,
    },
}

impl EngineError {
    /// Constructs an engine failure and captures its backtrace.
    ///
    /// `source` retains the original error for diagnostics and downcasting. Passing `None` leaves
    /// the source chain empty without changing the condition or message.
    pub fn new(condition: EngineErrorCondition, source: Option<BoxedError>) -> Self {
        let backtrace = Backtrace::capture();
        let backtrace =
            (backtrace.status() == BacktraceStatus::Captured).then(|| Box::new(backtrace));
        Self {
            condition,
            source,
            backtrace,
        }
    }

    /// Returns the failure's typed condition and diagnostic values.
    pub fn condition(&self) -> &EngineErrorCondition {
        &self.condition
    }

    /// Returns the backtrace captured when this error was constructed, if capture succeeded.
    ///
    /// Capture follows [`Backtrace::capture`]. Set `RUST_LIB_BACKTRACE` (or `RUST_BACKTRACE` when
    /// it is unset) before the first capture, since Rust caches the environment setting.
    /// Returns `None` when capture is disabled or unsupported.
    pub fn backtrace(&self) -> Option<&Backtrace> {
        self.backtrace.as_deref()
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.condition.fmt(formatter)
    }
}

impl fmt::Debug for EngineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EngineError")
            .field("message", &self.to_string())
            .field("condition", &self.condition)
            .field("source", &self.source)
            .field("backtrace", &self.backtrace)
            .finish()
    }
}

impl StdError for EngineError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_deref().map(|source| source as _)
    }
}

impl fmt::Display for EngineErrorCondition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FileNotFound { path } => write!(formatter, "file not found: {path}"),
            Self::FileAlreadyExists { path } => write!(formatter, "file already exists: {path}"),
            Self::CorruptFile { path } => write!(formatter, "corrupt file: {path}"),
            Self::Cancelled => formatter.write_str("operation cancelled"),
            Self::ParseError { value, data_type } => {
                write!(formatter, "failed to parse '{value}' as {data_type}")
            }
            Self::External { message } => write!(formatter, "External engine error: {message}"),
        }
    }
}

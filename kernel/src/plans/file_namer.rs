use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use uuid::Uuid;

use crate::KernelResult;
use crate::expressions::Scalar;

/// Generates a relative URI path for each file emitted by a writer.
///
/// The callable must supply a fresh destination for every file, including repeated calls with
/// identical partition values. Clones share the callable and its state; engines may call it
/// concurrently. Naming does not route rows into partitions. Paths follow the URI escaping rules
/// of [`crate::file_uri::resolve_file_uri`]; spaces and literal percent signs must be encoded.
#[derive(Clone)]
pub struct FileNamer(Arc<NameFile>);

type NameFile = dyn Fn(&HashMap<String, Scalar>) -> KernelResult<String> + Send + Sync;

impl FileNamer {
    /// Wraps a callable that generates file paths from typed partition values.
    pub fn new(
        namer: impl Fn(&HashMap<String, Scalar>) -> KernelResult<String> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(namer))
    }

    /// Generates a fresh UUID between the supplied prefix and suffix on each call.
    ///
    /// ```
    /// use std::collections::HashMap;
    /// use delta_kernel::plans::FileNamer;
    ///
    /// let namer = FileNamer::uuid("region=New%20York/part-", ".parquet");
    /// let partitions = HashMap::new();
    /// let first = namer.next_path(&partitions)?;
    /// let second = namer.clone().next_path(&partitions)?;
    /// assert_ne!(first, second);
    /// for path in [first, second] {
    ///     assert!(path.starts_with("region=New%20York/part-"));
    ///     assert!(path.ends_with(".parquet"));
    /// }
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn uuid(prefix: impl Into<String>, suffix: impl Into<String>) -> Self {
        let prefix = prefix.into();
        let suffix = suffix.into();
        Self::new(move |_| Ok(format!("{prefix}{}{suffix}", Uuid::new_v4())))
    }

    /// Calls the namer with the partition values for one emitted file.
    ///
    /// The result is a relative URI path, which may include directories and URI escaping.
    /// Writers validate this path before creating the destination.
    pub fn next_path(&self, partition_values: &HashMap<String, Scalar>) -> KernelResult<String> {
        (self.0)(partition_values)
    }
}

impl fmt::Debug for FileNamer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("FileNamer").finish_non_exhaustive()
    }
}

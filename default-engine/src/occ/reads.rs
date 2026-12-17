//! What a transaction read, as the connector declares it for conflict detection.

/// The reads of a transaction: the part of the table it read, and the app IDs whose `txn` version
/// it read.
///
/// The default is [`ReadScope::WholeTable`] with no app IDs. A transaction that declares no reads
/// therefore fails closed: any winner change can conflict with it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Reads {
    scope: ReadScope,
    app_ids: Vec<String>,
}

impl Reads {
    /// Declares a read of `scope`, with no app IDs.
    pub fn new(scope: ReadScope) -> Self {
        Self {
            scope,
            app_ids: Vec::new(),
        }
    }

    /// Adds the app IDs whose `txn` version the transaction read.
    pub fn with_app_ids(mut self, app_ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.app_ids.extend(app_ids.into_iter().map(Into::into));
        self
    }

    /// The part of the table that the transaction read.
    pub fn scope(&self) -> &ReadScope {
        &self.scope
    }

    /// The app IDs whose `txn` version the transaction read.
    pub fn app_ids(&self) -> &[String] {
        &self.app_ids
    }
}

/// The part of the table that a transaction read.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq)]
pub enum ReadScope {
    /// The transaction read the whole table. Any winner add or remove can conflict with it.
    #[default]
    WholeTable,
    /// The transaction read files of a scan. See [`ReadFiles`].
    Files(ReadFiles),
    /// The transaction read no files, for example a blind append. Its app IDs still apply.
    Nothing,
}

/// The files that a transaction's scan returned, with the partition filter that selected them.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub struct ReadFiles {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_default_to_the_whole_table_without_app_ids() {
        let reads = Reads::default();

        assert_eq!(reads.scope(), &ReadScope::WholeTable);
        assert!(reads.app_ids().is_empty());
    }
}

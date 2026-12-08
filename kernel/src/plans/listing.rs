//! File listings that retain typed batches through row iteration.

use url::Url;

use crate::cancellation::{CancellationTokenRef, check_cancelled};
use crate::path::{ListedFile, ListingBound};
use crate::{KernelResult, KernelResultIterator};

/// An ordered listing backed by a vector, a batch stream, or a legacy row stream.
///
/// Batches retain their engine's pull and error boundaries. Iterating within a decoded batch
/// uses its vector directly, without dispatching through a row iterator trait object.
pub struct FileListing {
    inner: ListingSource,
    end: Option<ListingBound>,
    cancellation_token: Option<CancellationTokenRef>,
    stopped: bool,
}

enum ListingSource {
    Buffered(std::vec::IntoIter<ListedFile>),
    Rows(Box<dyn KernelResultIterator<ListedFile>>),
    Batches {
        batches: Box<dyn KernelResultIterator<Vec<ListedFile>>>,
        buffer: std::vec::IntoIter<ListedFile>,
    },
}

impl FileListing {
    /// Takes ownership of a complete, ordered listing.
    pub fn from_vec(files: Vec<ListedFile>) -> Self {
        Self::new(ListingSource::Buffered(files.into_iter()))
    }

    /// Adapts a legacy row stream without eagerly collecting it.
    pub fn from_files(files: Box<dyn KernelResultIterator<ListedFile>>) -> Self {
        Self::new(ListingSource::Rows(files))
    }

    /// Adapts batches without eagerly pulling the next batch or changing their errors.
    pub fn from_batches(batches: Box<dyn KernelResultIterator<Vec<ListedFile>>>) -> Self {
        Self::new(ListingSource::Batches {
            batches,
            buffer: Vec::new().into_iter(),
        })
    }

    pub(crate) fn with_end(mut self, end: Option<&Url>) -> Self {
        self.end = end
            .and_then(|url| crate::path_encoding::uri_decode_path(url.path()))
            .map(|path| ListingBound::new(path.into_owned()));
        self
    }

    pub(crate) fn with_cancellation(mut self, token: Option<CancellationTokenRef>) -> Self {
        self.cancellation_token = token;
        self
    }

    fn new(inner: ListingSource) -> Self {
        Self {
            inner,
            end: None,
            cancellation_token: None,
            stopped: false,
        }
    }
}

impl Iterator for FileListing {
    type Item = KernelResult<ListedFile>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.stopped {
            return None;
        }
        if let Some(token) = &self.cancellation_token
            && let Err(error) = check_cancelled(Some(token))
        {
            self.stopped = true;
            return Some(Err(error));
        }
        let item = match &mut self.inner {
            ListingSource::Buffered(files) => files.next().map(Ok),
            ListingSource::Rows(files) => files.next(),
            ListingSource::Batches { batches, buffer } => loop {
                if let Some(file) = buffer.next() {
                    break Some(Ok(file));
                }
                match batches.next()? {
                    Ok(files) => *buffer = files.into_iter(),
                    Err(error) => break Some(Err(error)),
                }
            },
        };
        if let Some(Ok(file)) = &item
            && self.end.as_mut().is_some_and(|end| !end.contains(file))
        {
            self.stopped = true;
            return None;
        }
        item
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::KernelError;
    use crate::path::ListingDirectory;
    use crate::unit_test_utils::TestCancellationToken;

    fn files() -> Vec<ListedFile> {
        let directory = ListingDirectory::new("s3://bucket/a%20b/_delta_log/").unwrap();
        (1..=3)
            .map(|version| {
                directory
                    .file(&format!("{version:020}.json"), version, version as u64 + 10)
                    .unwrap()
            })
            .collect()
    }

    #[rstest]
    fn listing_sources_preserve_order_metadata_and_exclusive_bounds(
        #[values("vector", "batches", "rows")] source: &str,
    ) {
        let mut entries = files();
        let expected = entries[0].to_file_meta();
        let end = Url::parse("s3://bucket/a%20b/_delta_log/%300000000000000000002.json").unwrap();
        let listing = match source {
            "vector" => FileListing::from_vec(entries),
            "batches" => {
                let rest = entries.split_off(1);
                FileListing::from_batches(Box::new(
                    [Ok(Vec::new()), Ok(entries), Ok(rest)].into_iter(),
                ))
            }
            "rows" => FileListing::from_files(Box::new(entries.into_iter().map(Ok))),
            _ => panic!("unknown listing source"),
        };
        let actual: Vec<_> = listing
            .with_end(Some(&end))
            .map(|file| file.unwrap().to_file_meta())
            .collect();
        assert_eq!(actual, vec![expected]);
    }

    #[test]
    fn listing_preserves_batch_errors_and_continues_after_transient_errors() {
        let mut entries = files();
        let rest = entries.split_off(1);
        let batches = [
            Ok(entries),
            Err(KernelError::generic("transient")),
            Ok(rest),
        ];
        let mut listing = FileListing::from_batches(Box::new(batches.into_iter()));
        assert_eq!(listing.next().unwrap().unwrap().last_modified, 1);
        assert!(
            listing
                .next()
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("transient")
        );
        assert_eq!(listing.next().unwrap().unwrap().last_modified, 2);
        assert_eq!(listing.next().unwrap().unwrap().last_modified, 3);
        assert!(listing.next().is_none());
    }

    #[test]
    fn cancelled_listing_returns_one_error_and_stops_before_the_next_row() {
        let token = Arc::new(TestCancellationToken::default());
        let mut listing = FileListing::from_vec(files()).with_cancellation(Some(token.clone()));
        assert_eq!(listing.next().unwrap().unwrap().last_modified, 1);
        token.cancel();
        assert!(listing.next().unwrap().is_err());
        assert!(listing.next().is_none());
    }
}

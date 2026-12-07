//! Original Parquet metadata and retained fragments, decoded once per object.

use std::sync::Arc;

use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::metadata::ParquetMetaData;

use crate::lint::rules::RuleRun;
use crate::lint::{ByteSpan, Disposition, EvidenceRef, Location, Source, SourceId, Subject};

/// Compact original footer metadata, located decoding problems and owned byte fragments.
pub(in crate::lint) struct Footer {
    payload_end: u64,
    pub metadata: Option<Arc<ParquetMetaData>>,
    pub origin: Location,
    pub sources: Vec<Source>,
    pub problems: Vec<(bool, String)>,
}

impl Footer {
    pub fn read(bytes: Bytes, url: &url::Url) -> Self {
        let length = bytes.len();
        let mut result = Self {
            payload_end: length as u64,
            metadata: None,
            origin: Location {
                source: SourceId {
                    version: 0,
                    source: url.to_string(),
                    occurrence: 0,
                    first_line: 0,
                    byte_offset: 0,
                },
                path: Vec::new(),
                unique: true,
                span: None,
            },
            sources: Vec::new(),
            problems: Vec::new(),
        };
        if length >= 4 {
            result.fragment(&bytes, 0, 4);
        }
        let footer_start = if length >= 8 {
            let tail = &bytes[length - 8..];
            let count = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as usize;
            (count <= length - 8).then(|| length - 8 - count)
        } else {
            None
        };
        if length >= 8 {
            result.origin = result.fragment(&bytes, length - 8, length);
        } else {
            result.origin = result.fragment(&bytes, 0, length);
        }
        if bytes.starts_with(b"PARE") || bytes.ends_with(b"PARE") {
            result.problems.push((
                true,
                "encrypted Parquet footer requires decryption context".into(),
            ));
            return result;
        }
        if length < 12
            || !bytes.starts_with(b"PAR1")
            || !bytes.ends_with(b"PAR1")
            || footer_start.is_none_or(|start| start < 4)
        {
            result.problems.push((
                false,
                "invalid Parquet header, footer length, or trailer".into(),
            ));
            return result;
        }
        let builder = match ParquetRecordBatchReaderBuilder::try_new_with_options(
            bytes.clone(),
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        ) {
            Ok(builder) => builder,
            Err(error) => {
                let unsupported = matches!(error, parquet::errors::ParquetError::NYI(_));
                result
                    .problems
                    .push((unsupported, format!("Parquet metadata: {error}")));
                return result;
            }
        };
        result.metadata = Some(builder.metadata().clone());
        if let Some(start) = footer_start {
            result.payload_end = start as u64;
            result.sources.retain(|source| source.id.byte_offset == 0);
            result.origin = result.fragment(&bytes, start, length);
        }
        // The builder owns the input bytes. Only compact metadata and original fragments survive.
        result
    }

    pub fn check(&self, run: &mut RuleRun<'_>) -> Option<u64> {
        let header = self
            .sources
            .first()
            .map(|source| Location {
                source: source.id.clone(),
                path: Vec::new(),
                unique: true,
                span: Some(ByteSpan {
                    start: 0,
                    end: source.bytes.len(),
                }),
            })
            .unwrap_or_else(|| self.origin.clone());
        let subject = Subject::Relation {
            left: EvidenceRef {
                origin: header.clone(),
                ordinals: Vec::new(),
            },
            right: EvidenceRef {
                origin: self.origin.clone(),
                ordinals: Vec::new(),
            },
        };
        for (blocked, message) in &self.problems {
            if *blocked {
                run.block(subject.clone(), std::slice::from_ref(&self.origin), message);
            } else {
                run.violation(
                    subject.clone(),
                    std::slice::from_ref(&self.origin),
                    "readable Parquet metadata and valid framing",
                    message.clone(),
                );
            }
        }
        let Some(metadata) = &self.metadata else {
            if !self.problems.iter().any(|(blocked, _)| *blocked) {
                run.finish_subject(subject, Disposition::Evaluated);
            }
            return None;
        };
        let file_rows = metadata.file_metadata().num_rows();
        let mut rows = Some(0_i64);
        for (index, group) in metadata.row_groups().iter().enumerate() {
            rows = rows.and_then(|rows| rows.checked_add(group.num_rows()));
            let mut invalid = group.num_rows() < 0 || group.total_byte_size() < 0;
            let mut uncompressed = Some(0_i64);
            for column in group.columns() {
                uncompressed =
                    uncompressed.and_then(|total| total.checked_add(column.uncompressed_size()));
                let external = column.file_path().is_some_and(|path| !path.is_empty());
                if external {
                    run.block(
                        subject.clone(),
                        std::slice::from_ref(&self.origin),
                        format!("row group {index}: external column chunk requires its own object"),
                    );
                }
                let start = column
                    .dictionary_page_offset()
                    .unwrap_or(column.data_page_offset());
                let size = column.compressed_size();
                if column.column_descr().max_rep_level() == 0
                    && column.num_values() != group.num_rows()
                {
                    run.violation(
                        subject.clone(),
                        std::slice::from_ref(&self.origin),
                        "non-repeated column value count equals row-group rows, including nulls",
                        format!(
                            "row group {index}: {} column values; {} rows",
                            column.num_values(),
                            group.num_rows()
                        ),
                    );
                }
                invalid |= start < 0
                    || size < 0
                    || column.uncompressed_size() < 0
                    || column.num_values() < 0
                    || start
                        .checked_add(size)
                        .is_none_or(|end| !external && end as u64 > self.payload_end);
            }
            invalid |= uncompressed != Some(group.total_byte_size());
            if invalid {
                run.violation(
                    subject.clone(),
                    std::slice::from_ref(&self.origin),
                    "nonnegative row-group counts and in-object column ranges",
                    format!("invalid signed count, overflow, or byte range in row group {index}"),
                );
            }
        }
        if file_rows < 0 || rows != Some(file_rows) {
            run.violation(
                subject.clone(),
                std::slice::from_ref(&self.origin),
                "footer row count equals the checked sum of all row groups",
                format!("footer rows {file_rows}; checked row-group rows {rows:?}"),
            );
        }
        run.finish_subject(subject, Disposition::Evaluated);
        u64::try_from(file_rows).ok()
    }

    fn fragment(&mut self, bytes: &[u8], start: usize, end: usize) -> Location {
        let mut origin = self.origin.clone();
        origin.source.byte_offset = start;
        origin.span = Some(ByteSpan {
            start: 0,
            end: end - start,
        });
        if !self.sources.iter().any(|source| source.id == origin.source) {
            self.sources.push(Source {
                id: origin.source.clone(),
                bytes: bytes[start..end].to_vec(),
            });
        }
        origin
    }
}

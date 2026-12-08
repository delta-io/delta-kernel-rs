//! Seekable Parquet and sequential JSON input over connector byte-range operations.

use std::io::{self, BufRead, Read};
use std::sync::Arc;

use bytes::{Buf, Bytes};

use crate::parquet::errors::{ParquetError, Result as ParquetResult};
use crate::parquet::file::reader::{ChunkReader, Length};
use crate::plans::PlanExecutor;
use crate::{FileMeta, KernelError, KernelResult};

// Bound each connector response independently of file and Parquet column-chunk size.
pub(super) const READ_SIZE: u64 = 1024 * 1024;

#[derive(Clone)]
pub(super) struct RangeFile {
    pub(super) io: Arc<dyn PlanExecutor>,
    pub(super) meta: FileMeta,
}

impl RangeFile {
    fn chunk(&self, start: u64, end: u64) -> KernelResult<Bytes> {
        let bytes = super::read_file(self.io.as_ref(), &self.meta, Some(start..end))?;
        if bytes.len() as u64 != end - start {
            return Err(KernelError::generic(format!(
                "Expected {} bytes from {} at offset {start}, received {}",
                end - start,
                self.meta.location,
                bytes.len()
            )));
        }
        Ok(bytes)
    }

    pub(super) fn stream(&self, start: u64) -> RangeStream {
        RangeStream {
            file: self.clone(),
            next: start,
            buffer: Bytes::new(),
        }
    }
}

impl Length for RangeFile {
    fn len(&self) -> u64 {
        self.meta.size
    }
}

impl ChunkReader for RangeFile {
    type T = RangeStream;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.len() {
            return Err(ParquetError::EOF(format!(
                "Offset {start} exceeds file size {}",
                self.len()
            )));
        }
        Ok(self.stream(start))
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let end = start
            .checked_add(length as u64)
            .filter(|&end| end <= self.len())
            .ok_or_else(|| {
                ParquetError::EOF(format!(
                    "Range at {start} with length {length} exceeds file size {}",
                    self.len()
                ))
            })?;
        if length == 0 {
            return Ok(Bytes::new());
        }
        let chunk = |from, to| {
            self.chunk(from, to)
                .map_err(|e| ParquetError::External(Box::new(e)))
        };
        if length as u64 <= READ_SIZE {
            return chunk(start, end);
        }
        let mut bytes = Vec::with_capacity(length);
        let mut offset = start;
        while offset < end {
            let next = offset.saturating_add(READ_SIZE).min(end);
            bytes.extend_from_slice(&chunk(offset, next)?);
            offset = next;
        }
        Ok(bytes.into())
    }
}

pub(super) struct RangeStream {
    file: RangeFile,
    next: u64,
    buffer: Bytes,
}

impl BufRead for RangeStream {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.buffer.is_empty() && self.next < self.file.len() {
            let end = self.next.saturating_add(READ_SIZE).min(self.file.len());
            self.buffer = self.file.chunk(self.next, end).map_err(io::Error::other)?;
            self.next = end;
        }
        Ok(&self.buffer)
    }

    fn consume(&mut self, amount: usize) {
        self.buffer.advance(amount);
    }
}

impl Read for RangeStream {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let count = self.fill_buf()?.read(dst)?;
        self.consume(count);
        Ok(count)
    }
}

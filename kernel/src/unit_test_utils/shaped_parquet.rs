use std::sync::Arc;
use std::{iter, slice};

use url::Url;

use crate::engine::DelegatingEngine;
use crate::engine::arrow_data::ArrowEngineData;
use crate::schema::SchemaRef;
use crate::{
    Engine, EngineData, FileDataReadResultIterator, FileMeta, FileSize, KernelResult,
    KernelResultIterator, ParquetFooter, ParquetHandler, PredicateRef,
};

/// How [`ShapedParquetHandler`] reshapes its inner handler's reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadShape {
    /// Forward reads unchanged.
    AsIs,
    /// Split each inner batch into one-row batches interspersed with zero-row batches.
    Split,
    /// Read files in reverse request order, splitting each into row batches.
    Reverse,
    /// Interleave row batches from all files.
    Interleave,
}

/// Wraps `inner` in a [`DelegatingEngine`] whose Parquet reads are reshaped per `shape`.
pub(crate) fn engine(inner: Arc<dyn Engine>, shape: ReadShape) -> DelegatingEngine {
    let handler = Arc::new(ShapedParquetHandler {
        inner: inner.parquet_handler(),
        shape,
    });
    DelegatingEngine::new(inner).with_parquet_handler(handler)
}

/// A test [`ParquetHandler`] that reshapes `inner`'s reads per [`ReadShape`].
pub(crate) struct ShapedParquetHandler {
    pub(crate) inner: Arc<dyn ParquetHandler>,
    pub(crate) shape: ReadShape,
}

impl ParquetHandler for ShapedParquetHandler {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        match self.shape {
            ReadShape::AsIs => self.inner.read_parquet_files(files, schema, predicate),
            ReadShape::Split => Ok(Box::new(
                self.inner
                    .read_parquet_files(files, schema, predicate)?
                    .flat_map(split_batch),
            )),
            ReadShape::Reverse | ReadShape::Interleave => {
                let mut streams = files
                    .iter()
                    .map(|file| {
                        Ok(self
                            .inner
                            .read_parquet_files(
                                slice::from_ref(file),
                                schema.clone(),
                                predicate.clone(),
                            )?
                            .flat_map(split_batch))
                    })
                    .collect::<KernelResult<Vec<_>>>()?;
                if self.shape == ReadShape::Reverse {
                    streams.reverse();
                    return Ok(Box::new(streams.into_iter().flatten()));
                }
                // Round-robin across per-file streams so batches from different files interleave
                // while preserving intra-file row order.
                let mut batches = Vec::new();
                loop {
                    let mut any = false;
                    for stream in &mut streams {
                        if let Some(batch) = stream.next() {
                            batches.push(batch);
                            any = true;
                        }
                    }
                    if !any {
                        break;
                    }
                }
                Ok(Box::new(batches.into_iter()))
            }
        }
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        self.inner.read_parquet_footer(file)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        self.inner.write_parquet_file(location, data)
    }
}

/// Splits one read batch into one-row batches interspersed with zero-row batches.
fn split_batch(batch: KernelResult<Box<dyn EngineData>>) -> Vec<KernelResult<Box<dyn EngineData>>> {
    let batch = match batch.and_then(ArrowEngineData::try_from_engine_data) {
        Ok(batch) => batch.record_batch().clone(),
        Err(e) => return vec![Err(e)],
    };
    iter::once(batch.slice(0, 0))
        .chain((0..batch.num_rows()).flat_map(|row| [batch.slice(row, 1), batch.slice(row, 0)]))
        .map(|slice| Ok(Box::new(ArrowEngineData::new(slice)) as Box<dyn EngineData>))
        .collect()
}

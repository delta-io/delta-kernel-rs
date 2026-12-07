use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{
    IoOperation, Operation, PlanExecutor, PlanExecutorCapabilities, PlanResult,
};
use delta_kernel::{FileMeta, FileSlice, KernelError, KernelResult};
use url::Url;

use super::{Config, ExecutionError, InspectionFailure, Report};

/// Inspects an explicit version of a local table through a production declarative executor.
///
/// Accepts local paths and `file:` directory URLs. Metadata-only inspection reads original log
/// files. Content inspection also observes referenced data/DV objects and Parquet footer metadata,
/// without decoding data rows. Both groups disabled returns without accessing the path.
/// Operational failures retain an owned partial report in [`InspectionFailure`].
pub fn inspect_local(
    path: &str,
    version: u64,
    config: &Config,
) -> Result<Report, InspectionFailure> {
    if !config.has_enabled() {
        return super::inspect_commits(&[], version, config);
    }
    let root = local_root(path).map_err(|error| {
        super::operational_failure(
            version,
            config,
            ExecutionError {
                operation: "root".into(),
                source: Some(path.into()),
                message: error.to_string(),
            },
        )
    })?;
    let engine = PlanBasedEngine::new(None, Arc::new(LocalEvidenceExecutor));
    super::inspect_table(&engine, &root, version, config)
}

struct LocalEvidenceExecutor;

impl PlanExecutor for LocalEvidenceExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        match operation {
            Operation::IoOperation(IoOperation::FileListing { url, end }) => {
                list_files(&url, end.as_ref())
            }
            Operation::IoOperation(IoOperation::ReadBytes { files }) => Ok(PlanResult::Bytes(
                Box::new(files.into_iter().map(read_file)),
            )),
            _ => Err(KernelError::unsupported(
                "local evidence executor supports only file listing and raw byte reads",
            )),
        }
    }

    fn capabilities(&self) -> PlanExecutorCapabilities {
        PlanExecutorCapabilities::RawReadOnly
    }
}

fn local_root(path: &str) -> KernelResult<Url> {
    if let Ok(mut url) = Url::parse(path) {
        let local = local_path(&url)?;
        url = Url::from_directory_path(local)
            .map_err(|_| KernelError::generic("invalid local table path"))?;
        return Ok(url);
    }
    let path = Path::new(path);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    Url::from_directory_path(absolute).map_err(|_| KernelError::generic("invalid local table path"))
}

fn local_path(url: &Url) -> KernelResult<PathBuf> {
    if url.scheme() != "file"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.host_str().is_some_and(|host| host != "localhost")
    {
        return Err(KernelError::generic(
            "local file URLs must have no credentials, remote authority, query, or fragment",
        ));
    }
    let path = url
        .to_file_path()
        .map_err(|_| KernelError::generic("file URL cannot be converted to a local path"))?;
    if path.to_str().is_none() {
        return Err(KernelError::generic(
            "local evidence paths must be valid UTF-8",
        ));
    }
    Ok(path)
}

fn list_files(url: &Url, end: Option<&Url>) -> KernelResult<PlanResult> {
    let offset = local_path(url)?;
    let end = end.map(local_path).transpose()?;
    let directory = if url.path().ends_with('/') {
        offset.as_path()
    } else {
        offset
            .parent()
            .ok_or_else(|| KernelError::generic("listing offset has no parent directory"))?
    };
    // A trailing slash makes symlink_metadata follow a final directory symlink on Unix.
    let directory: PathBuf = directory.components().collect();
    let mut entries = Vec::new();
    collect_files(&directory, &mut entries);
    entries.sort_by(|left, right| {
        left.0
            .as_os_str()
            .as_encoded_bytes()
            .cmp(right.0.as_os_str().as_encoded_bytes())
    });
    let files = entries.into_iter().filter_map(move |(path, entry)| {
        let path = path.as_os_str().as_encoded_bytes();
        if entry.is_err()
            || ((url.path().ends_with('/') || path > offset.as_os_str().as_encoded_bytes())
                && end
                    .as_ref()
                    .is_none_or(|end| path < end.as_os_str().as_encoded_bytes()))
        {
            Some(entry)
        } else {
            None
        }
    });
    Ok(PlanResult::FileMeta(Box::new(
        files.collect::<Vec<_>>().into_iter(),
    )))
}

fn collect_files(directory: &Path, files: &mut Vec<(PathBuf, KernelResult<FileMeta>)>) {
    let entries = fs::symlink_metadata(directory).and_then(|metadata| {
        if metadata.is_dir() {
            fs::read_dir(directory)
        } else {
            Err(std::io::Error::other(
                "listing root is not a regular directory",
            ))
        }
    });
    let entries = match entries {
        Ok(entries) => entries,
        Err(error) => {
            files.push((directory.into(), Err(error.into())));
            return;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                files.push((directory.into(), Err(error.into())));
                continue;
            }
        };
        let path = entry.path();
        if path.to_str().is_none() {
            files.push((
                path,
                Err(KernelError::generic(
                    "local evidence paths must be valid UTF-8",
                )),
            ));
            continue;
        }
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => collect_files(&path, files),
            Ok(kind) if kind.is_file() => files.push((path, FileMeta::try_from(entry))),
            Ok(_) => {}
            Err(error) => files.push((path, Err(error.into()))),
        }
    }
}

fn read_file((url, range): FileSlice) -> KernelResult<Bytes> {
    let path = local_path(&url)?;
    if !fs::symlink_metadata(&path)?.is_file() {
        return Err(KernelError::generic(
            "evidence source is not a regular file",
        ));
    }
    let mut file = File::open(path)?;
    let mut bytes = Vec::new();
    if let Some(range) = range {
        if range.start > range.end || range.end > file.metadata()?.len() {
            return Err(KernelError::generic(
                "byte range lies outside the evidence source",
            ));
        }
        file.seek(SeekFrom::Start(range.start))?;
        file.take(range.end - range.start).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != range.end - range.start {
            return Err(KernelError::generic(
                "evidence source changed during the byte read",
            ));
        }
    } else {
        file.read_to_end(&mut bytes)?;
    }
    Ok(Bytes::from(bytes))
}

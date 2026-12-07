use std::collections::BTreeMap;

use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::path::{LogPathFileType, ParsedLogPath};
use delta_kernel::plans::{IoOperation, Operation, PlanResult};
use delta_kernel::{Engine, FileMeta};
use percent_encoding::percent_decode_str;
use url::Url;

pub(super) use super::artifacts::Artifact;
use super::{ExecutionError, RawCommit};

pub(super) struct Acquisition {
    pub commits: Vec<RawCommit>,
    pub artifacts: Vec<Artifact>,
    pub failures: Vec<ExecutionError>,
    pub listing_closed: bool,
    pub decoded: Vec<super::artifacts::Decoded>,
}

pub(super) fn acquire(engine: &PlanBasedEngine, root: &Url, target: u64) -> Acquisition {
    let mut result = Acquisition {
        commits: Vec::new(),
        artifacts: Vec::new(),
        failures: Vec::new(),
        listing_closed: false,
        decoded: Vec::new(),
    };
    if root.cannot_be_a_base()
        || !root.path().ends_with('/')
        || root.query().is_some()
        || root.fragment().is_some()
        || !root.username().is_empty()
        || root.password().is_some()
    {
        result.fail(
            "root",
            root,
            "table root must end in '/' and have no credentials, query, or fragment",
        );
        return result;
    }
    let log_root = match root.join("_delta_log/") {
        Ok(url) => url,
        Err(error) => {
            result.fail("root", root, error);
            return result;
        }
    };
    let executor = match engine.require_plan_executor() {
        Ok(executor) => executor,
        Err(error) => {
            result.fail("executor", &log_root, error);
            return result;
        }
    };
    let listing = match executor
        .execute_op(Operation::IoOperation(IoOperation::file_listing(
            log_root.clone(),
            None,
        )))
        .and_then(PlanResult::into_file_meta)
    {
        Ok(listing) => listing,
        Err(error) => {
            result.fail("listing", &log_root, error);
            return result;
        }
    };
    let log_path = percent_decode_str(log_root.path()).collect::<Vec<_>>();
    let mut commits = BTreeMap::<(u64, Vec<u8>), FileMeta>::new();
    let mut artifacts = BTreeMap::new();
    result.listing_closed = true;
    for entry in listing {
        let file = match entry {
            Ok(file) => file,
            Err(error) => {
                result.listing_closed = false;
                result.fail("listing", &log_root, error);
                continue;
            }
        };
        let location = &file.location;
        if location.scheme() != log_root.scheme()
            || location.host_str() != log_root.host_str()
            || location.port() != log_root.port()
            || location.username() != log_root.username()
            || location.password() != log_root.password()
            || location.query().is_some()
            || location.fragment().is_some()
        {
            continue;
        }
        let path = percent_decode_str(location.path()).collect::<Vec<_>>();
        let Some(relative) = path.strip_prefix(log_path.as_slice()) else {
            continue;
        };
        let Ok(name) = std::str::from_utf8(relative) else {
            continue;
        };
        let version = name.get(..20).and_then(|prefix| {
            prefix
                .bytes()
                .all(|byte| byte.is_ascii_digit())
                .then(|| prefix.parse::<u64>().ok())
                .flatten()
        });
        if let Some(version) = version
            && version <= target
            && name.get(20..) == Some(".json")
        {
            commits.entry((version, path)).or_insert(file);
            continue;
        }
        let kind = if name == "_last_checkpoint" {
            Some("hint")
        } else if name.starts_with("_sidecars/") {
            Some("sidecar")
        } else if version.is_some_and(|version| version <= target) {
            match ParsedLogPath::new(location.clone()).map(|path| path.file_type) {
                Some(
                    LogPathFileType::ClassicCheckpoint
                    | LogPathFileType::UuidCheckpoint
                    | LogPathFileType::MultiPartCheckpoint { .. },
                ) => Some("checkpoint"),
                Some(LogPathFileType::CompactedCommit { .. }) => Some("compaction"),
                Some(LogPathFileType::Crc) => Some("checksum"),
                _ => None,
            }
        } else {
            None
        };
        if let Some(kind) = kind {
            artifacts.entry(path).or_insert(Artifact {
                version,
                source: location.to_string(),
                kind: kind.into(),
                file,
                bytes: None,
                read_error: None,
            });
        }
    }
    result.artifacts = artifacts.into_values().collect();
    for ((version, _), file) in commits {
        let mut bytes = match executor
            .execute_op(Operation::IoOperation(IoOperation::read_bytes(vec![(
                file.location.clone(),
                None,
            )])))
            .and_then(PlanResult::into_bytes)
        {
            Ok(bytes) => bytes,
            Err(error) => {
                result.fail("read", &file.location, error);
                continue;
            }
        };
        match bytes.next() {
            Some(Ok(bytes)) => result.commits.push(RawCommit {
                version,
                source: file.location.to_string(),
                bytes: bytes.to_vec(),
                last_modified: Some(file.last_modified),
            }),
            Some(Err(error)) => result.fail("read", &file.location, error),
            None => result.fail(
                "read",
                &file.location,
                "byte read returned no result for one file",
            ),
        }
        let mut extra_result = false;
        for extra in bytes {
            match extra {
                Ok(_) => extra_result = true,
                Err(error) => result.fail("read", &file.location, error),
            }
        }
        if extra_result {
            result.fail(
                "read",
                &file.location,
                "byte read returned multiple results for one file",
            );
        }
    }
    for artifact in &mut result.artifacts {
        if artifact.kind == "sidecar" {
            continue;
        }
        let read = read_one(engine, &artifact.file.location);
        artifact.bytes = read.bytes;
        artifact.read_error = read.errors.first().map(|error| error.message.clone());
        result.failures.extend(read.errors);
    }
    result.decoded = super::artifacts::load(engine, &mut result.artifacts, &mut result.failures);
    if !result.commits.iter().any(|commit| commit.version == target) {
        result.fail(
            "target",
            &log_root,
            format!("selected version {target} is unavailable"),
        );
    }
    result
}

impl Acquisition {
    fn fail(&mut self, operation: &str, source: &Url, message: impl std::fmt::Display) {
        self.failures.push(ExecutionError {
            operation: operation.into(),
            source: Some(source.to_string()),
            message: message.to_string(),
        });
    }
}

pub(super) struct ReadResult {
    pub bytes: Option<bytes::Bytes>,
    pub errors: Vec<ExecutionError>,
    pub missing: Option<String>,
}

pub(super) fn read_one(engine: &PlanBasedEngine, location: &Url) -> ReadResult {
    let mut result = read_one_classified(engine, location);
    if let Some(message) = result.missing.take() {
        result.errors.push(ExecutionError {
            operation: "artifact read".into(),
            source: Some(location.to_string()),
            message,
        });
    }
    result
}

pub(super) fn read_one_classified(engine: &PlanBasedEngine, location: &Url) -> ReadResult {
    let mut result = ReadResult {
        bytes: None,
        errors: Vec::new(),
        missing: None,
    };
    let stream = engine
        .require_plan_executor()
        .and_then(|executor| {
            executor.execute_op(Operation::IoOperation(IoOperation::read_bytes(vec![(
                location.clone(),
                None,
            )])))
        })
        .and_then(PlanResult::into_bytes);
    let fail = |message: String| ExecutionError {
        operation: "artifact read".into(),
        source: Some(location.to_string()),
        message,
    };
    let missing = |error: &delta_kernel::KernelError| match error.without_backtrace() {
        delta_kernel::KernelError::FileNotFound(_) => true,
        delta_kernel::KernelError::IOError(error) => error.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    };
    match stream {
        Err(error) if missing(&error) => result.missing = Some(error.to_string()),
        Err(error) => result.errors.push(fail(error.to_string())),
        Ok(mut stream) => {
            match stream.next() {
                Some(Ok(bytes)) => result.bytes = Some(bytes),
                Some(Err(error)) if missing(&error) => result.missing = Some(error.to_string()),
                Some(Err(error)) => result.errors.push(fail(error.to_string())),
                None => result
                    .errors
                    .push(fail("byte read returned no result for one file".into())),
            }
            for extra in stream {
                result.errors.push(fail(match extra {
                    Ok(_) => "byte read returned multiple results for one file".into(),
                    Err(error) => error.to_string(),
                }));
            }
        }
    }
    result
}

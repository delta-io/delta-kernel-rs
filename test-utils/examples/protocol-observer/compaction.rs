//! Observes compaction writer output, selected JSON inputs, and partition pruning.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use delta_kernel::engine::to_json_bytes;
use delta_kernel::expressions::{Expression, Predicate, PredicateRef, Scalar, lit};
use delta_kernel::scan::{AfterSequentialScanMetadata, ParallelScanMetadata, ParallelState, Scan};
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    Engine, EngineData, EvaluationHandler, FileDataReadResultIterator, FileMeta, FileSize,
    FilteredEngineData, JsonHandler, KernelResult, KernelResultIterator, ParquetHandler, Snapshot,
    StorageHandler,
};
use serde_json::{Value, json};
use url::Url;

use super::{ObserverResult, error_observation, file_observation, json_rows};

/// Records the actual JSON read requests separately from the directory inventory.
pub(super) struct ReadEngine<E> {
    inner: E,
    json: Arc<ReadJson>,
}

impl<E: Engine> ReadEngine<E> {
    /// Exposes the fixture's concrete data writer without changing the observed handler path.
    pub(super) fn inner(&self) -> &E {
        &self.inner
    }

    /// Attaches a JSON read recorder while preserving the engine's other handlers.
    pub(super) fn new(inner: E) -> Self {
        Self {
            json: Arc::new(ReadJson {
                inner: inner.json_handler(),
                reads: Mutex::new(BTreeSet::new()),
            }),
            inner,
        }
    }
}

impl<E: Engine + 'static> Engine for ReadEngine<E> {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.inner.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        self.inner.storage_handler()
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.json.clone()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.inner.parquet_handler()
    }

    #[cfg(feature = "declarative-plans")]
    fn plan_executor(&self) -> Option<Arc<dyn delta_kernel::plans::PlanExecutor>> {
        self.inner.plan_executor()
    }
}

/// Drains per-query read evidence, omitting temporary table root names.
pub(super) fn take_reads(engine: &dyn Engine) -> ObserverResult<Vec<String>> {
    let handler = engine.json_handler();
    let recorder = handler
        .as_ref()
        .any_ref()
        .downcast_ref::<ReadJson>()
        .ok_or("JSON read recorder is missing")?;
    let mut reads = recorder
        .reads
        .lock()
        .map_err(|_| "JSON read lock poisoned")?;
    let selected = std::mem::take(&mut *reads);
    #[cfg(feature = "declarative-plans")]
    let selected = selected
        .union(&super::declarative::take_reads(engine)?)
        .cloned()
        .collect::<BTreeSet<_>>();
    Ok(selected.into_iter().collect())
}

/// Shares the recorded handlers with lazy APIs that require an owned engine.
pub(super) fn shared_engine(engine: &dyn Engine) -> Arc<dyn Engine> {
    Arc::new(WorkerEngine {
        evaluation: engine.evaluation_handler(),
        storage: engine.storage_handler(),
        json: engine.json_handler(),
        parquet: engine.parquet_handler(),
    })
}

/// Publishes public-API compactions and retains their physical output for independent checking.
pub(super) fn write_ranges(
    request: &Value,
    table_root: &str,
    engine: &dyn Engine,
) -> ObserverResult<Vec<Value>> {
    let Some(ranges) = request.get("writeCompactions").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let log = Url::parse(table_root)?
        .to_file_path()
        .map_err(|()| "nonlocal table")?
        .join("_delta_log");
    let mut immutable = BTreeMap::new();
    for entry in std::fs::read_dir(&log)? {
        let path = entry?.path();
        if path.is_file() {
            immutable.insert(path.clone(), std::fs::read(path)?);
        }
    }
    let mut generated = Vec::new();
    for range in ranges {
        let start = range["startVersion"]
            .as_u64()
            .ok_or("missing startVersion")?;
        let end = range["endVersion"].as_u64().ok_or("missing endVersion")?;
        take_reads(engine)?;
        let result = (|| -> ObserverResult<Value> {
            let path = if request.get("compactionWriter").and_then(Value::as_str) == Some("legacy")
            {
                let snapshot = Snapshot::builder_for(table_root)
                    .at_version(end)
                    .build(engine)?;
                take_reads(engine)?;
                let mut writer = snapshot.log_compaction_writer(start, end)?;
                let path = writer.compaction_path().clone();
                engine.json_handler().write_json_file(
                    &path,
                    Box::new(writer.compaction_data(engine)?),
                    false,
                )?;
                path
            } else {
                minor_compaction(table_root, engine, start, end)?
            };
            let rows = json_rows(&std::fs::read(
                path.to_file_path()
                    .map_err(|()| "nonlocal compaction path")?,
            )?)?;
            Ok(json!({"startVersion": start, "endVersion": end, "actions": rows}))
        })();
        let mut observed = match result {
            Ok(value) => value,
            Err(error) => json!({"startVersion": start, "endVersion": end,
                "error": error_observation(error.as_ref())}),
        };
        observed["jsonReads"] = json!(take_reads(engine)?);
        generated.push(observed);
        for (path, bytes) in &immutable {
            if std::fs::read(path)? != *bytes {
                return Err("compaction modified a preexisting log artifact".into());
            }
        }
        // Protect new outputs too: a repeated request must fail without overwriting them.
        let path = log.join(format!("{start:020}.{end:020}.compacted.json"));
        if path.exists() && !immutable.contains_key(&path) {
            immutable.insert(path.clone(), std::fs::read(path)?);
        }
    }
    Ok(generated)
}

#[cfg(feature = "declarative-plans")]
fn minor_compaction(
    table_root: &str,
    engine: &dyn Engine,
    start: u64,
    end: u64,
) -> ObserverResult<Url> {
    let latest = Snapshot::builder_for(table_root).build(engine)?;
    // Recompaction evidence must come from the write plan, not snapshot discovery reads.
    take_reads(engine)?;
    Ok(latest.compact_log(engine, start, end)?.location)
}

#[cfg(not(feature = "declarative-plans"))]
fn minor_compaction(_: &str, _: &dyn Engine, _: u64, _: u64) -> ObserverResult<Url> {
    Err("rebuild protocol-observer with the declarative-plans feature".into())
}

/// Runs conservative partition pruning checks without adding client predicates to the spec.
pub(super) fn partition_scans(
    request: &Value,
    snapshot: &Arc<Snapshot>,
    engine: &dyn Engine,
) -> ObserverResult<Vec<Value>> {
    let Some(predicates) = request.get("partitionScans").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    predicates
        .iter()
        .map(|predicate| {
            let filter = partition_predicate(predicate)?;
            let scan = snapshot
                .clone()
                .scan_builder()
                .with_predicate(Arc::new(filter))
                .build()?;
            let rows = json_rows(&to_json_bytes(
                scan.scan_metadata(engine)?
                    .map(|batch| Ok(batch?.scan_files)),
            )?)?;
            let files = rows
                .iter()
                .map(|row| file_observation(row, snapshot))
                .collect::<ObserverResult<Vec<_>>>()?;
            let mut observed = json!({"predicate": predicate, "files": files});
            if request.get("parallelScans").and_then(Value::as_bool) == Some(true) {
                let group_size = request
                    .get("workerGroupSize")
                    .and_then(Value::as_u64)
                    .unwrap_or(1);
                let group_size = usize::try_from(group_size)?.max(1);
                let (parallel, groups) = parallel_files(&scan, snapshot, engine, group_size)?;
                observed["parallelFiles"] = json!(parallel);
                observed["workerGroups"] = json!(groups);
            }
            Ok(observed)
        })
        .collect()
}

fn partition_predicate(predicate: &Value) -> ObserverResult<Predicate> {
    let op = predicate["op"]
        .as_str()
        .ok_or("missing predicate operator")?;
    if op == "and" || op == "or" {
        let children = predicate["children"]
            .as_array()
            .ok_or("missing predicate children")?
            .iter()
            .map(partition_predicate)
            .collect::<ObserverResult<Vec<_>>>()?;
        return Ok(if op == "and" {
            Predicate::and_from(children)
        } else {
            Predicate::or_from(children)
        });
    }
    let column = predicate
        .get("column")
        .and_then(Value::as_str)
        .unwrap_or("p");
    let expression = Expression::column([column]);
    if op == "isNull" {
        return Ok(expression.is_null());
    }
    if op != "eq" {
        return Err("unknown partition predicate".into());
    }
    let value = &predicate["value"];
    let scalar: Scalar = match predicate.get("type").and_then(Value::as_str) {
        None | Some("string") => value.as_str().ok_or("invalid string literal")?.into(),
        Some("long") => value.as_i64().ok_or("invalid long literal")?.into(),
        Some("integer") => i32::try_from(value.as_i64().ok_or("invalid integer literal")?)?.into(),
        Some("boolean") => value.as_bool().ok_or("invalid boolean literal")?.into(),
        Some("double") => value.as_f64().ok_or("invalid double literal")?.into(),
        _ => return Err("unknown partition literal type".into()),
    };
    Ok(expression.eq(lit(scalar)))
}

fn parallel_files(
    scan: &Scan,
    snapshot: &Arc<Snapshot>,
    engine: &dyn Engine,
    group_size: usize,
) -> ObserverResult<(Vec<Value>, usize)> {
    let engine = shared_engine(engine);
    let mut sequential = scan.parallel_scan_metadata(engine.clone())?;
    let mut rows = json_rows(&to_json_bytes(
        sequential.by_ref().map(|batch| Ok(batch?.scan_files)),
    )?)?;
    let mut groups = 0;
    if let AfterSequentialScanMetadata::Parallel { state, mut files } = sequential.finish()? {
        let bytes = state.into_bytes()?;
        files.reverse();
        for chunk in files.chunks(group_size) {
            let state = Arc::new(ParallelState::from_bytes(engine.as_ref(), &bytes)?);
            let worker = ParallelScanMetadata::try_new(engine.clone(), state, chunk.to_vec())?;
            rows.extend(json_rows(&to_json_bytes(
                worker.map(|batch| Ok(batch?.scan_files)),
            )?)?);
            groups += 1;
        }
    }
    Ok((
        rows.iter()
            .map(|row| file_observation(row, snapshot))
            .collect::<ObserverResult<Vec<_>>>()?,
        groups,
    ))
}

struct WorkerEngine {
    evaluation: Arc<dyn EvaluationHandler>,
    storage: Arc<dyn StorageHandler>,
    json: Arc<dyn JsonHandler>,
    parquet: Arc<dyn ParquetHandler>,
}

impl Engine for WorkerEngine {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.evaluation.clone()
    }
    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        self.storage.clone()
    }
    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.json.clone()
    }
    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.parquet.clone()
    }
}

struct ReadJson {
    inner: Arc<dyn JsonHandler>,
    reads: Mutex<BTreeSet<String>>,
}

impl JsonHandler for ReadJson {
    fn parse_json(
        &self,
        strings: Box<dyn EngineData>,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.inner.parse_json(strings, schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let mut reads = self
            .reads
            .lock()
            .map_err(|_| delta_kernel::KernelError::generic("JSON read lock poisoned"))?;
        for file in files {
            if let Some(name) = file.location.path_segments().and_then(Iterator::last) {
                reads.insert(name.to_owned());
            }
        }
        drop(reads);
        self.inner.read_json_files(files, schema, predicate)
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        self.inner.write_json_file(path, data, overwrite)
    }
}

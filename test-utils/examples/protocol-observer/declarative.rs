//! Executes Kernel-produced metadata plans with the test-only synchronous reference executor.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use delta_kernel::engine::sync::plan::SyncPlanExecutor;
use delta_kernel::engine::to_json_bytes;
use delta_kernel::plans::ir::nodes::Operator;
use delta_kernel::plans::{Operation, PlanExecutor, PlanResult};
use delta_kernel::{
    Engine, EvaluationHandler, FilteredEngineData, JsonHandler, KernelResult, ParquetHandler,
    Snapshot, StorageHandler,
};
use serde_json::{Value, json};

use super::{ObserverResult, file_observation, json_rows};

/// Adds a local reference executor to the ordinary observer engine when explicitly requested.
pub(super) struct PlanEngine<E> {
    inner: E,
    executor: Option<Arc<CountingExecutor>>,
}

impl<E: Engine> PlanEngine<E> {
    /// Exposes the fixture's concrete data writer while reads still use the plan wrapper.
    pub(super) fn inner(&self) -> &E {
        &self.inner
    }

    /// Keeps ordinary handlers and optionally exposes the reference executor for plan checks.
    pub(super) fn new(inner: E, enabled: bool, check_reads: bool) -> Self {
        Self {
            inner,
            executor: enabled.then(|| {
                Arc::new(CountingExecutor {
                    check_reads,
                    ..CountingExecutor::default()
                })
            }),
        }
    }
}

impl<E: Engine + 'static> Engine for PlanEngine<E> {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.inner.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        self.inner.storage_handler()
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.inner.json_handler()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.inner.parquet_handler()
    }

    fn plan_executor(&self) -> Option<Arc<dyn PlanExecutor>> {
        self.executor
            .as_ref()
            .map(|executor| executor.clone() as Arc<dyn PlanExecutor>)
    }
}

/// Returns the plan's live Adds, or `None` for the imperative-only control engine.
pub(super) fn live_files(
    snapshot: &Arc<Snapshot>,
    engine: &dyn Engine,
) -> ObserverResult<Option<Vec<Value>>> {
    let Some(executor) = engine.plan_executor() else {
        return Ok(None);
    };
    if executor
        .as_ref()
        .any_ref()
        .downcast_ref::<CountingExecutor>()
        .is_some_and(|counter| !counter.check_reads)
    {
        return Ok(None);
    }
    let scan = snapshot.clone().scan_builder().build()?;
    let Some(plan) = scan.declarative_metadata_scan_plan(engine)? else {
        return Ok(Some(Vec::new()));
    };
    let data = executor
        .execute_op(Operation::QueryPlan(plan))?
        .into_data()?;
    let rows =
        json_rows(&to_json_bytes(data.map(|batch| {
            batch.map(FilteredEngineData::with_all_rows_selected)
        }))?)?;
    let files = rows
        .iter()
        .map(|row| {
            file_observation(
                row.get("add").ok_or("declarative row has no add")?,
                snapshot,
            )
        })
        .collect::<ObserverResult<Vec<_>>>()?;
    Ok(Some(files))
}

/// Records executed query plans, including checkpoint-shape inspections, outside snapshot state.
pub(super) fn evidence(mut observed: Value, engine: &dyn Engine) -> Value {
    if let Some(executor) = engine.plan_executor()
        && let Some(counter) = executor
            .as_ref()
            .any_ref()
            .downcast_ref::<CountingExecutor>()
    {
        observed["planExecution"] = json!({
            "executor": "sync-reference",
            "queries": counter.queries.load(Ordering::Relaxed),
            "nodes": counter.nodes.load(Ordering::Relaxed),
        });
    }
    observed
}

/// Drains JSON scan requests from executed plans, which bypass the imperative JSON handler.
pub(super) fn take_reads(engine: &dyn Engine) -> ObserverResult<BTreeSet<String>> {
    let Some(executor) = engine.plan_executor() else {
        return Ok(BTreeSet::new());
    };
    let counter = executor
        .as_ref()
        .any_ref()
        .downcast_ref::<CountingExecutor>()
        .ok_or("plan read recorder is missing")?;
    let mut reads = counter
        .reads
        .lock()
        .map_err(|_| "plan read lock poisoned")?;
    Ok(std::mem::take(&mut *reads))
}

#[derive(Default)]
struct CountingExecutor {
    check_reads: bool,
    inner: SyncPlanExecutor,
    queries: AtomicUsize,
    nodes: AtomicUsize,
    reads: Mutex<BTreeSet<String>>,
}

impl PlanExecutor for CountingExecutor {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        if let Operation::QueryPlan(plan) = &operation {
            let mut reads = self
                .reads
                .lock()
                .map_err(|_| delta_kernel::KernelError::generic("plan read lock poisoned"))?;
            for node in &plan.nodes {
                if let Operator::ScanJson(scan) = &node.op {
                    for file in &scan.files {
                        if let Some(name) =
                            file.meta.location.path_segments().and_then(Iterator::last)
                        {
                            reads.insert(name.to_owned());
                        }
                    }
                }
            }
        }
        let nodes = match &operation {
            Operation::QueryPlan(plan) => Some(plan.nodes.len()),
            _ => None,
        };
        let result = self.inner.execute_op(operation)?;
        if let Some(nodes) = nodes {
            self.queries.fetch_add(1, Ordering::Relaxed);
            self.nodes.fetch_add(nodes, Ordering::Relaxed);
        }
        Ok(result)
    }
}

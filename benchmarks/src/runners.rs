//! Benchmark runners for executing Delta table operations.
//!
//! Each runner holds all the state required for its workload (e.g. read metadata needs
//! pre-built snapshots and a config) so that `execute` measures only the operation itself.
//! Results are discarded for benchmarking purposes.
//!
//! Engine selection uses `TableInfo` and the metadata execution configuration:
//! - Default-engine S3 tables: credentials from `AWS_*` env vars.
//! - Default-engine local tables: local filesystem storage.
//! - Synchronous metadata configurations: [`SyncEngine`], local `file://` tables only;
//!   catalog-managed tables are rejected.

use std::hint::black_box;
use std::sync::Arc;

use delta_kernel::engine::sync::SyncEngine;
use delta_kernel::expressions::PredicateRef;
use delta_kernel::object_store::local::LocalFileSystem;
#[cfg(feature = "declarative")]
use delta_kernel::plans::Operation as PlanOperation;
use delta_kernel::scan::{AfterSequentialScanMetadata, ParallelScanMetadata, StatsOptions};
use delta_kernel::{Engine, Snapshot};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::tokio::TokioMultiThreadExecutor;
use delta_kernel_unity_catalog::snapshot_builder_from_load_table;
use delta_kernel_workloads::models::{
    ReadOperation, ReadSpec, SnapshotConstructionSpec, TableInfo, TimeTravel,
};
use delta_kernel_workloads::predicate_parser::parse_predicate;
use unity_catalog_delta_client_api::Operation;
use unity_catalog_delta_rest_client::{ClientConfig, UCDeltaTableClient};
use url::Url;

#[cfg(feature = "declarative")]
use crate::registry::MetadataExecution;
use crate::registry::{ParallelScan, ReadConfig};

pub trait WorkloadRunner {
    fn execute(&self) -> Result<(), Box<dyn std::error::Error>>;
    fn name(&self) -> &str;
    /// Whether the runner's engine reports the storage metrics used by the harness.
    fn supports_io_profile(&self) -> bool {
        true
    }
}

/// Builds `{table}/{case}` from `table_info.name` and `case_name`.
pub fn benchmark_name(table_info: &TableInfo, case_name: &str) -> String {
    format!("{}/{case_name}", table_info.name)
}

/// Builds `{table}/{case}/{config}` from `table_info.name`, `case_name`, and `config_name`.
pub fn configured_benchmark_name(
    table_info: &TableInfo,
    case_name: &str,
    config_name: &str,
) -> String {
    format!("{}/{case_name}/{config_name}", table_info.name)
}

fn build_engine(
    store: Arc<delta_kernel::object_store::DynObjectStore>,
    runtime: Arc<tokio::runtime::Runtime>,
) -> Arc<dyn Engine> {
    let executor = TokioMultiThreadExecutor::new(runtime.handle().clone());
    Arc::new(
        DefaultEngine::builder(store)
            .with_task_executor(Arc::new(executor))
            .build(),
    )
}

/// Determines how a snapshot is loaded. Built once at setup via [`resolve_snapshot_strategy`],
/// then used by runners to construct snapshots.
enum SnapshotStrategy {
    /// Standard snapshot builder (local, S3, or UC-managed non-catalog-managed tables).
    Standard { url: Url },
    /// Catalog-managed table: snapshot loaded via the UC Delta-Tables API. The three-part table
    /// name is resolved via `UCDeltaTableClient::load_table`, whose response is turned into a
    /// snapshot builder by `snapshot_builder_from_load_table`.
    CatalogManaged {
        table_name: String,
        client: Box<UCDeltaTableClient>,
    },
}

impl SnapshotStrategy {
    /// Builds a snapshot using this strategy.
    fn load_snapshot(
        &self,
        engine: &dyn Engine,
        runtime: &tokio::runtime::Runtime,
        time_travel: Option<&TimeTravel>,
    ) -> Result<Arc<Snapshot>, Box<dyn std::error::Error>> {
        match self {
            SnapshotStrategy::Standard { url } => {
                let mut builder = Snapshot::builder_for(url.clone());
                if let Some(tt) = time_travel {
                    builder = builder.at_version(tt.as_version()?);
                }
                Ok(builder.build(engine)?)
            }
            SnapshotStrategy::CatalogManaged { table_name, client } => {
                let (catalog, schema, table) = parse_three_part_name(table_name)?;
                let resp = runtime
                    .block_on(client.load_table(catalog, schema, table))
                    .map_err(|e| format!("Catalog load_table failed: {e}"))?;
                let mut builder = snapshot_builder_from_load_table(&resp)?;
                if let Some(tt) = time_travel {
                    builder = builder.at_version(tt.as_version()?);
                }
                Ok(builder.build(engine)?)
            }
        }
    }
}

/// Splits a `"catalog.schema.table"` name into its three parts.
fn parse_three_part_name(name: &str) -> Result<(&str, &str, &str), Box<dyn std::error::Error>> {
    match name.split('.').collect::<Vec<_>>()[..] {
        [catalog, schema, table] => Ok((catalog, schema, table)),
        _ => Err(
            format!("expected a three-part table name 'catalog.schema.table', got: {name}").into(),
        ),
    }
}

/// Resolves the engine and snapshot strategy from a [`TableInfo`].
///
/// For catalog-managed tables (`catalog_info` is present), credentials are vended via
/// `UCDeltaTableClient` and the snapshot is loaded through the UC Delta-Tables API (`load_table`).
/// For non-UC tables, the engine is built from env vars (`AWS_*` for S3, local filesystem
/// otherwise).
fn resolve_snapshot_strategy(
    table_info: &TableInfo,
    runtime: Arc<tokio::runtime::Runtime>,
) -> Result<(Arc<dyn Engine>, SnapshotStrategy), Box<dyn std::error::Error>> {
    let Some(cm) = &table_info.catalog_info else {
        let url = table_info.resolved_table_root();
        let engine = resolve_engine_for_url(&url, runtime)?;
        return Ok((engine, SnapshotStrategy::Standard { url }));
    };

    let endpoint = std::env::var("UC_WORKSPACE").map_err(|_| "UC_WORKSPACE required")?;
    let token = std::env::var("UC_TOKEN").map_err(|_| "UC_TOKEN required")?;
    let config = ClientConfig::build(&endpoint, &token).build()?;
    let client = Box::new(UCDeltaTableClient::new(config)?);

    let (catalog, schema, table) = parse_three_part_name(&cm.table_name)?;
    let creds = runtime
        .block_on(client.get_table_credentials(catalog, schema, table, Operation::Read))
        .map_err(|e| format!("Credential vending failed: {e}"))?;

    let resp = runtime
        .block_on(client.load_table(catalog, schema, table))
        .map_err(|e| format!("load_table failed: {e}"))?;
    let table_url = Url::parse(&resp.metadata.location)?;

    let opts = object_store_options(&creds.storage_credentials);
    let (store, _) = delta_kernel::object_store::parse_url_opts(&table_url, opts)?;
    let engine = build_engine(store.into(), runtime);

    Ok((
        engine,
        SnapshotStrategy::CatalogManaged {
            table_name: cm.table_name.clone(),
            client,
        },
    ))
}

/// Maps vended UC storage credentials into `object_store` option keys.
fn object_store_options(
    creds: &[unity_catalog_delta_client_api::StorageCredential],
) -> Vec<(String, String)> {
    let mut opts = Vec::new();
    for cred in creds {
        for (key, value) in &cred.config {
            let mapped = match key.as_str() {
                "s3.access-key-id" => "access_key_id",
                "s3.secret-access-key" => "secret_access_key",
                "s3.session-token" => "session_token",
                other => other,
            };
            opts.push((mapped.to_string(), value.clone()));
        }
    }
    if let Ok(region) = std::env::var("UC_AWS_REGION") {
        opts.push(("region".to_string(), region));
    }
    opts
}

/// Builds an engine from the table URL scheme and env vars (S3 or local).
fn resolve_engine_for_url(
    url: &Url,
    runtime: Arc<tokio::runtime::Runtime>,
) -> Result<Arc<dyn Engine>, Box<dyn std::error::Error>> {
    match url.scheme() {
        "s3" | "s3a" => {
            let region =
                std::env::var("AWS_REGION").map_err(|_| "AWS_REGION required for S3 tables")?;
            let mut opts: Vec<(&str, String)> = vec![("region", region)];
            for (env_key, opt_key) in [
                ("AWS_ACCESS_KEY_ID", "access_key_id"),
                ("AWS_SECRET_ACCESS_KEY", "secret_access_key"),
                ("AWS_SESSION_TOKEN", "session_token"),
            ] {
                if let Ok(v) = std::env::var(env_key) {
                    opts.push((opt_key, v));
                }
            }
            let (store, _) = delta_kernel::object_store::parse_url_opts(url, opts)?;
            Ok(build_engine(store.into(), runtime))
        }
        "file" => Ok(build_engine(Arc::new(LocalFileSystem::new()), runtime)),
        scheme => Err(format!(
            "Unsupported scheme '{scheme}': only s3://, s3a://, and file:// are supported"
        )
        .into()),
    }
}

pub struct ReadMetadataRunner {
    snapshot: Arc<Snapshot>,
    engine: Arc<dyn Engine>,
    name: String,
    config: ReadConfig,
    thread_pool: Option<rayon::ThreadPool>, /* None for serial configuration, Some for parallel
                                             * configuration */
    predicate: Option<PredicateRef>,
}

impl ReadMetadataRunner {
    pub fn setup(
        name: String,
        read_spec: &ReadSpec,
        config: ReadConfig,
        table_info: &TableInfo,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if config.metadata_execution.uses_sync_engine()
            && config.parallel_scan != ParallelScan::Disabled
        {
            return Err("synchronous metadata benchmarks require parallelScan disabled".into());
        }
        let (engine, strategy) = if config.metadata_execution.uses_sync_engine() {
            // The eager test executor cannot drive cloud stores that require a Tokio reactor.
            if table_info.catalog_info.is_some()
                || table_info.resolved_table_root().scheme() != "file"
            {
                return Err("synchronous metadata benchmarks require a local file:// table".into());
            }
            (
                Arc::new(SyncEngine::new()) as Arc<dyn Engine>,
                SnapshotStrategy::Standard {
                    url: table_info.resolved_table_root(),
                },
            )
        } else {
            resolve_snapshot_strategy(table_info, runtime.clone())?
        };
        let snapshot =
            strategy.load_snapshot(engine.as_ref(), &runtime, read_spec.time_travel.as_ref())?;

        let predicate = read_spec
            .predicate
            .as_deref()
            .map(|sql| parse_predicate(sql, &snapshot.schema()))
            .transpose()?
            .map(Arc::new);

        let thread_pool = match &config.parallel_scan {
            ParallelScan::Enabled { num_threads } => {
                if *num_threads == 0 {
                    return Err("num_threads in ReadConfig must be greater than 0".into());
                }
                let thread_pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(*num_threads)
                    .build()?;
                Some(thread_pool)
            }
            ParallelScan::Disabled => None,
        };

        Ok(Self {
            snapshot,
            engine,
            name,
            config,
            thread_pool,
            predicate,
        })
    }

    fn execute_serial(&self) -> Result<(), Box<dyn std::error::Error>> {
        let scan = self
            .snapshot
            .clone()
            .scan_builder()
            .with_predicate(self.predicate.clone())
            .with_stats(StatsOptions::all_struct())
            .build()?;
        let metadata_iter = scan.scan_metadata(self.engine.as_ref())?;
        for result in metadata_iter {
            black_box(result?);
        }
        Ok(())
    }

    #[cfg(feature = "declarative")]
    fn execute_declarative(&self) -> Result<(), Box<dyn std::error::Error>> {
        let scan = self
            .snapshot
            .clone()
            .scan_builder()
            .with_predicate(self.predicate.clone())
            .with_stats(StatsOptions::all_struct())
            .build()?;
        let plan = scan.declarative_metadata_scan_plan(self.engine.as_ref())?;
        if self.config.metadata_execution == MetadataExecution::DeclarativePlan {
            black_box(plan);
        } else if let Some(plan) = plan {
            let batches = self
                .engine
                .require_plan_executor()?
                .execute_op(PlanOperation::QueryPlan(plan))?
                .into_data()?;
            for batch in batches {
                black_box(batch?);
            }
        }
        Ok(())
    }

    fn execute_parallel(&self) -> Result<(), Box<dyn std::error::Error>> {
        let pool = self
            .thread_pool
            .as_ref()
            .ok_or("thread_pool must be Some for parallel execution")?;

        let scan = self
            .snapshot
            .clone()
            .scan_builder()
            .with_predicate(self.predicate.clone())
            .with_stats(StatsOptions::all_struct())
            .build()?;

        let mut phase1 = scan.parallel_scan_metadata(self.engine.clone())?;
        for result in phase1.by_ref() {
            black_box(result?);
        }

        match phase1.finish()? {
            AfterSequentialScanMetadata::Done => {}
            AfterSequentialScanMetadata::Parallel { state, files } => {
                let num_threads = pool.current_num_threads();
                let files_per_worker = files.len().div_ceil(num_threads);

                let partitions: Vec<_> = files
                    .chunks(files_per_worker)
                    .map(|chunk| chunk.to_vec())
                    .collect();

                let state = Arc::new(*state);

                pool.scope(|s| {
                    for partition_files in partitions {
                        let engine = self.engine.clone();
                        let state = state.clone();

                        s.spawn(move |_| {
                            if partition_files.is_empty() {
                                return;
                            }

                            let parallel =
                                ParallelScanMetadata::try_new(engine, state, partition_files)
                                    .expect("Failed to create ParallelScanMetadata");
                            for result in parallel {
                                black_box(result.expect("Parallel scan error"));
                            }
                        });
                    }
                });
            }
        }
        Ok(())
    }
}

impl WorkloadRunner for ReadMetadataRunner {
    fn execute(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.config.metadata_execution.is_declarative() {
            #[cfg(feature = "declarative")]
            return self.execute_declarative();
            #[cfg(not(feature = "declarative"))]
            return Err("declarative metadata execution requires the declarative feature".into());
        }
        match &self.config.parallel_scan {
            ParallelScan::Disabled => self.execute_serial(),
            ParallelScan::Enabled { .. } => self.execute_parallel(),
        }
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn supports_io_profile(&self) -> bool {
        !self.config.metadata_execution.uses_sync_engine()
    }
}

/// Factory function that creates the appropriate read runner for a given operation and config.
/// `name` is the full benchmark identifier (`{table_name}/{case}/{config}`).
pub fn create_read_runner(
    name: String,
    read_spec: &ReadSpec,
    operation: ReadOperation,
    config: ReadConfig,
    table_info: &TableInfo,
    runtime: Arc<tokio::runtime::Runtime>,
) -> Result<Box<dyn WorkloadRunner>, Box<dyn std::error::Error>> {
    match operation {
        ReadOperation::ReadMetadata => Ok(Box::new(ReadMetadataRunner::setup(
            name, read_spec, config, table_info, runtime,
        )?)),
        ReadOperation::ReadData => Err("ReadDataRunner not yet implemented".into()),
    }
}

pub struct SnapshotConstructionRunner {
    engine: Arc<dyn Engine>,
    runtime: Arc<tokio::runtime::Runtime>,
    snapshot_strategy: SnapshotStrategy,
    time_travel: Option<TimeTravel>,
    name: String,
}

impl SnapshotConstructionRunner {
    pub fn setup(
        name: String,
        snapshot_spec: &SnapshotConstructionSpec,
        table_info: &TableInfo,
        runtime: Arc<tokio::runtime::Runtime>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let (engine, snapshot_strategy) = resolve_snapshot_strategy(table_info, runtime.clone())?;

        Ok(Self {
            engine,
            runtime,
            snapshot_strategy,
            time_travel: snapshot_spec.time_travel.clone(),
            name,
        })
    }
}

impl WorkloadRunner for SnapshotConstructionRunner {
    fn execute(&self) -> Result<(), Box<dyn std::error::Error>> {
        let snapshot = self.snapshot_strategy.load_snapshot(
            self.engine.as_ref(),
            &self.runtime,
            self.time_travel.as_ref(),
        )?;
        black_box(snapshot);
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::slice;
    use std::sync::LazyLock;

    #[cfg(feature = "declarative")]
    use delta_kernel::arrow::array::{Array, StringArray, StructArray};
    #[cfg(feature = "declarative")]
    use delta_kernel::engine::DelegatingEngine;
    #[cfg(feature = "declarative")]
    use delta_kernel::engine::arrow_data::EngineDataArrowExt as _;
    #[cfg(feature = "declarative")]
    use delta_kernel::engine::sync::plan::SyncPlanExecutor;
    #[cfg(feature = "declarative")]
    use delta_kernel::plans::{PlanExecutor, PlanResult};
    #[cfg(feature = "declarative")]
    use delta_kernel::{KernelError, KernelResult};
    use delta_kernel_workloads::models::{
        CatalogInfo, ReadSpec, Spec, TableInfo, TimeTravel, Workload,
    };
    use rstest::rstest;

    use super::*;
    use crate::registry::{BenchRegistry, MetadataExecution};
    use crate::utils::load_all_workloads;

    fn test_runtime() -> Arc<tokio::runtime::Runtime> {
        static RT: LazyLock<Arc<tokio::runtime::Runtime>> = LazyLock::new(|| {
            Arc::new(tokio::runtime::Runtime::new().expect("failed to create runtime"))
        });
        RT.clone()
    }

    fn test_table_info() -> TableInfo {
        let path = format!(
            "{}/../kernel/tests/data/basic_partitioned",
            env!("CARGO_MANIFEST_DIR")
        );
        let json = format!(
            r#"{{
                "name": "basic_partitioned",
                "description": "basic partitioned table for testing",
                "tablePath": "{}",
                "schema": {{
                    "type": "struct",
                    "fields": [
                        {{"name": "letter",  "type": "string", "nullable": true, "metadata": {{}}}},
                        {{"name": "number",  "type": "long",   "nullable": true, "metadata": {{}}}},
                        {{"name": "a_float", "type": "double", "nullable": true, "metadata": {{}}}}
                    ]
                }},
                "protocol": {{"minReaderVersion": 1, "minWriterVersion": 2}},
                "logInfo": {{
                    "numAddFiles": 6,
                    "numRemoveFiles": 0,
                    "sizeInBytes": 4505,
                    "numCommits": 2,
                    "numActions": 10
                }},
                "properties": {{}},
                "dataLayout": {{"numPartitionColumns": 1, "numDistinctPartitions": 5}},
                "tags": []
            }}"#,
            Url::from_file_path(path).unwrap()
        );
        serde_json::from_str(&json).expect("failed to build test TableInfo")
    }

    fn test_read_spec() -> ReadSpec {
        ReadSpec {
            time_travel: None,
            predicate: None,
            columns: None,
            expected: None,
        }
    }

    fn serial_config() -> ReadConfig {
        ReadConfig {
            name: "serial".to_string(),
            parallel_scan: ParallelScan::Disabled,
            metadata_execution: MetadataExecution::Imperative,
        }
    }

    fn parallel_config() -> ReadConfig {
        ReadConfig {
            name: "parallel2".to_string(),
            parallel_scan: ParallelScan::Enabled { num_threads: 2 },
            metadata_execution: MetadataExecution::Imperative,
        }
    }

    #[test]
    fn configured_benchmark_name_uses_human_readable_table_name() {
        let mut table_info = test_table_info();
        table_info.name = "Human readable table".to_string();

        assert_eq!(
            configured_benchmark_name(&table_info, "testCase", "serial"),
            "Human readable table/testCase/serial"
        );
    }

    #[test]
    fn test_read_metadata_runner_serial() {
        let runner = ReadMetadataRunner::setup(
            configured_benchmark_name(&test_table_info(), "testCase", "serial"),
            &test_read_spec(),
            serial_config(),
            &test_table_info(),
            test_runtime(),
        )
        .expect("setup should succeed");
        assert_eq!(runner.name(), "basic_partitioned/testCase/serial");
        assert!(runner.supports_io_profile());
        assert!(runner.execute().is_ok());
    }

    #[test]
    fn test_read_metadata_runner_parallel() {
        let runner = ReadMetadataRunner::setup(
            configured_benchmark_name(&test_table_info(), "testCase", "parallel2"),
            &test_read_spec(),
            parallel_config(),
            &test_table_info(),
            test_runtime(),
        )
        .expect("setup should succeed");
        assert_eq!(runner.name(), "basic_partitioned/testCase/parallel2");
        assert!(runner.execute().is_ok());
    }

    #[cfg(feature = "declarative")]
    #[rstest]
    #[case::full_scan("basic_partitioned", None, None)]
    #[case::partition_predicate("basic_partitioned", Some("letter = 'a'"), None)]
    #[case::data_skipping("basic_partitioned", Some("number > 3"), None)]
    #[case::empty_scan("basic_partitioned", Some("FALSE"), None)]
    #[case::historical_scan("basic_partitioned", None, Some(0))]
    #[case::checkpoint_only("with_checkpoint_no_last_checkpoint", None, Some(2))]
    #[case::checkpoint_with_remove("with_checkpoint_no_last_checkpoint", None, None)]
    fn synchronous_metadata_paths_match_imperative_files(
        #[case] table_name: &str,
        #[case] predicate: Option<&str>,
        #[case] version: Option<i64>,
    ) {
        // GIVEN: the same table version, predicate, and stats options for both metadata APIs.
        let mut table_info = test_table_info();
        table_info.name = table_name.into();
        table_info.table_path = Some(
            Url::from_directory_path(format!(
                "{}/../kernel/tests/data/{table_name}",
                env!("CARGO_MANIFEST_DIR")
            ))
            .unwrap(),
        );
        let spec = ReadSpec {
            predicate: predicate.map(str::to_owned),
            time_travel: version.map(|version| TimeTravel::Version { version }),
            ..test_read_spec()
        };
        let runner = ReadMetadataRunner::setup(
            "parity".into(),
            &spec,
            ReadConfig {
                metadata_execution: MetadataExecution::DeclarativeSync,
                ..serial_config()
            },
            &table_info,
            test_runtime(),
        )
        .unwrap();
        let scan = runner
            .snapshot
            .clone()
            .scan_builder()
            .with_predicate(runner.predicate.clone())
            .with_stats(StatsOptions::all_struct())
            .build()
            .unwrap();
        // WHEN: both APIs enumerate live files, applying the imperative selection vector.
        let mut imperative_paths = vec![];
        for metadata in scan.scan_metadata(runner.engine.as_ref()).unwrap() {
            let batch = metadata
                .unwrap()
                .scan_files
                .apply_selection_vector()
                .unwrap()
                .try_into_record_batch()
                .unwrap();
            let paths = batch["path"]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            imperative_paths.extend(paths.iter().map(|path| path.unwrap().to_owned()));
        }
        let mut declarative_paths = vec![];
        if let Some(plan) = scan
            .declarative_metadata_scan_plan(runner.engine.as_ref())
            .unwrap()
        {
            let batches = runner
                .engine
                .require_plan_executor()
                .unwrap()
                .execute_op(PlanOperation::QueryPlan(plan))
                .unwrap()
                .into_data()
                .unwrap();
            for batch in batches {
                let batch = batch.unwrap().try_into_record_batch().unwrap();
                let adds = batch["add"].as_any().downcast_ref::<StructArray>().unwrap();
                let paths = adds
                    .column_by_name("path")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                declarative_paths.extend(paths.iter().map(|path| path.unwrap().to_owned()));
            }
        }
        // THEN: the selected file multisets agree, including empty and historical scans.
        imperative_paths.sort();
        declarative_paths.sort();
        assert_eq!(declarative_paths, imperative_paths);
        if predicate == Some("FALSE") {
            assert!(declarative_paths.is_empty());
        } else {
            assert!(!declarative_paths.is_empty());
        }
        // WHEN: each configuration executes repeatedly against its preloaded snapshot.
        for execution in [
            MetadataExecution::ImperativeSync,
            MetadataExecution::DeclarativeSync,
            MetadataExecution::DeclarativePlan,
        ] {
            let runner = ReadMetadataRunner::setup(
                "repeat".into(),
                &spec,
                ReadConfig {
                    metadata_execution: execution,
                    ..serial_config()
                },
                &table_info,
                test_runtime(),
            )
            .unwrap();
            // THEN: repeated runs succeed and do not claim unavailable I/O metrics.
            assert!(!runner.supports_io_profile());
            runner.execute().unwrap();
            runner.execute().unwrap();
        }
    }

    #[cfg(not(feature = "declarative"))]
    #[rstest]
    fn declarative_metadata_execution_requires_feature(
        #[values(MetadataExecution::DeclarativeSync, MetadataExecution::DeclarativePlan)]
        execution: MetadataExecution,
    ) {
        // GIVEN: a declarative configuration supplied directly to a runner without plan support.
        let runner = ReadMetadataRunner::setup(
            "disabledDeclarative".into(),
            &test_read_spec(),
            ReadConfig {
                metadata_execution: execution,
                ..serial_config()
            },
            &test_table_info(),
            test_runtime(),
        )
        .unwrap();
        // WHEN: the caller bypasses registry filtering and tries to execute it.
        let error = runner.execute().unwrap_err().to_string();
        // THEN: both modes report the missing feature rather than executing an imperative scan.
        assert!(
            error.contains("declarative metadata execution requires the declarative feature"),
            "{error}"
        );
    }

    #[rstest]
    fn synchronous_metadata_rejects_remote_tables_before_resolving_credentials(
        #[values(
            MetadataExecution::ImperativeSync,
            MetadataExecution::DeclarativeSync,
            MetadataExecution::DeclarativePlan
        )]
        execution: MetadataExecution,
        #[values(false, true)] catalog_managed: bool,
    ) {
        // GIVEN: a catalog-managed or remote table for a synchronous metadata configuration.
        let mut table_info = test_table_info();
        if catalog_managed {
            table_info.table_path = None;
            table_info.catalog_info = Some(CatalogInfo {
                table_name: "catalog.schema.table".into(),
            });
        } else {
            table_info.table_path = Some(Url::parse("s3://bucket/table").unwrap());
        }
        // WHEN: the runner is initialized without resolving remote credentials.
        let result = ReadMetadataRunner::setup(
            "remote".into(),
            &test_read_spec(),
            ReadConfig {
                metadata_execution: execution,
                ..serial_config()
            },
            &table_info,
            test_runtime(),
        );
        // THEN: it rejects the table before attempting remote access.
        let error = result
            .err()
            .expect("remote tables must be rejected")
            .to_string();
        assert!(error.contains("require a local file:// table"), "{error}");
    }

    #[rstest]
    fn synchronous_metadata_rejects_imperative_parallel_scan(
        #[values(
            MetadataExecution::ImperativeSync,
            MetadataExecution::DeclarativeSync,
            MetadataExecution::DeclarativePlan
        )]
        execution: MetadataExecution,
    ) {
        let result = ReadMetadataRunner::setup(
            "invalidParallelism".into(),
            &test_read_spec(),
            ReadConfig {
                metadata_execution: execution,
                ..parallel_config()
            },
            &test_table_info(),
            test_runtime(),
        );
        let error = result
            .err()
            .expect("parallel scan must be rejected")
            .to_string();
        assert!(error.contains("require parallelScan disabled"), "{error}");
    }

    #[cfg(feature = "declarative")]
    struct FailingQueryExecutor {
        fail_during_iteration: bool,
    }

    #[cfg(feature = "declarative")]
    impl PlanExecutor for FailingQueryExecutor {
        fn execute_op(&self, op: PlanOperation) -> KernelResult<PlanResult> {
            if !matches!(&op, PlanOperation::QueryPlan(_)) {
                return SyncPlanExecutor::default().execute_op(op);
            }
            let error = KernelError::generic("injected metadata execution failure");
            if self.fail_during_iteration {
                let batches = SyncPlanExecutor::default().execute_op(op)?.into_data()?;
                Ok(PlanResult::Data(Box::new(
                    batches.chain(std::iter::once(Err(error))),
                )))
            } else {
                Err(error)
            }
        }
    }

    #[cfg(feature = "declarative")]
    #[rstest]
    #[case::query_submission_error(MetadataExecution::DeclarativeSync, false)]
    #[case::terminal_stream_error(MetadataExecution::DeclarativeSync, true)]
    #[case::planning_does_not_submit_query(MetadataExecution::DeclarativePlan, false)]
    fn declarative_metadata_submits_queries_only_in_execution_mode(
        #[case] execution: MetadataExecution,
        #[case] fail_during_iteration: bool,
    ) {
        // GIVEN: an executor that fails during query submission or after yielding valid batches.
        let mut runner = ReadMetadataRunner::setup(
            "executionFailure".into(),
            &test_read_spec(),
            ReadConfig {
                metadata_execution: execution,
                ..serial_config()
            },
            &test_table_info(),
            test_runtime(),
        )
        .unwrap();
        runner.engine = Arc::new(
            DelegatingEngine::new(runner.engine.clone()).with_plan_executor(Arc::new(
                FailingQueryExecutor {
                    fail_during_iteration,
                },
            )),
        );
        // WHEN: the configured benchmark builds its plan and optionally executes it.
        let result = runner.execute();
        // THEN: planning submits no query; execution surfaces either executor failure stage.
        if execution == MetadataExecution::DeclarativePlan {
            result.expect("planning must not submit the query to the failing executor");
        } else {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("injected metadata execution failure"),
                "{error}"
            );
        }
    }

    fn test_snapshot_spec() -> SnapshotConstructionSpec {
        SnapshotConstructionSpec {
            time_travel: None,
            expected: None,
        }
    }

    #[test]
    fn test_snapshot_construction_runner_setup() {
        let runner = SnapshotConstructionRunner::setup(
            benchmark_name(&test_table_info(), "testCase"),
            &test_snapshot_spec(),
            &test_table_info(),
            test_runtime(),
        );
        assert!(runner.is_ok());
    }

    #[test]
    fn test_snapshot_construction_runner_name() {
        let runner = SnapshotConstructionRunner::setup(
            benchmark_name(&test_table_info(), "testCase"),
            &test_snapshot_spec(),
            &test_table_info(),
            test_runtime(),
        )
        .expect("setup should succeed");
        assert_eq!(runner.name(), "basic_partitioned/testCase");
    }

    #[test]
    fn test_snapshot_construction_runner_execute() {
        let runner = SnapshotConstructionRunner::setup(
            benchmark_name(&test_table_info(), "testCase"),
            &test_snapshot_spec(),
            &test_table_info(),
            test_runtime(),
        )
        .expect("setup should succeed");
        assert!(runner.supports_io_profile());
        assert!(runner.execute().is_ok());
    }

    /// Guards the checked-in `bench-registry.json` so a malformed edit or a duplicate config name
    /// fails fast in `cargo test` rather than only when the harness runs.
    #[rstest]
    #[case::v1("10kAdds0CommitsSinceChkpt1Chkpt", false)]
    #[case::v2("10kAdds0CommitsSinceChkpt1V2Chkpt", true)]
    fn checked_in_registry_loads_and_validates(
        #[case] table_key: &str,
        #[case] has_parallel_config: bool,
    ) {
        // GIVEN: a checkpoint workload referenced by the checked-in registry.
        let path = format!("{}/bench-registry.json", env!("CARGO_MANIFEST_DIR"));
        let registry = BenchRegistry::load_from_path(Path::new(&path))
            .expect("checked-in bench-registry.json must load");
        let mut table_info = test_table_info();
        table_info.table_info_dir = PathBuf::from(table_key);
        let workload = Workload {
            table_info,
            case_name: "readMetadataLatest".to_string(),
            spec: Spec::Read(test_read_spec()),
        };
        // WHEN: the registry validates and expands the workload's enabled configurations.
        registry
            .validate(slice::from_ref(&workload))
            .expect("checked-in bench-registry.json must validate");
        let read = registry.read_configs(&workload).unwrap();
        // THEN: each benchmark name selects its intended API, including the sync baseline.
        let mut expected = vec![("serial", MetadataExecution::Imperative)];
        if has_parallel_config {
            expected.push(("parallel2", MetadataExecution::Imperative));
        }
        expected.push(("imperativeSync", MetadataExecution::ImperativeSync));
        if cfg!(feature = "declarative") {
            expected.extend([
                ("declarativeSync", MetadataExecution::DeclarativeSync),
                ("declarativePlan", MetadataExecution::DeclarativePlan),
            ]);
        }
        assert_eq!(
            read.iter()
                .map(|c| (c.name.as_str(), c.metadata_execution))
                .collect::<Vec<_>>(),
            expected
        );
    }

    /// Every registry key must name a real read workload. A key miss silently falls back to the
    /// serial default, so a stale/typo'd key would otherwise be invisible until the harness runs.
    /// Skips when the downloaded workload archive is absent (e.g. offline unit runs).
    #[test]
    fn checked_in_registry_keys_match_real_workloads() {
        let Ok(workloads) = load_all_workloads() else {
            return; // workload archive not downloaded -- nothing to cross-check
        };
        let workload_by_key: HashMap<(&str, &str), &Workload> = workloads
            .iter()
            .map(|w| {
                (
                    (
                        w.table_info
                            .registry_table_key()
                            .expect("loaded workloads must have a registry table key"),
                        w.case_name.as_str(),
                    ),
                    w,
                )
            })
            .collect();

        let path = format!("{}/bench-registry.json", env!("CARGO_MANIFEST_DIR"));
        let registry = BenchRegistry::load_from_path(Path::new(&path))
            .expect("checked-in bench-registry.json must load");
        registry
            .validate(&workloads)
            .expect("registry configs must match workload types");

        for (table, case) in registry.keys() {
            workload_by_key.get(&(table, case)).unwrap_or_else(|| {
                panic!("registry key '{table}/{case}' matches no workload (stale or typo'd?)")
            });
        }
    }

    #[test]
    fn test_create_read_runner_read_metadata() {
        let runner = create_read_runner(
            configured_benchmark_name(&test_table_info(), "testCase", "serial"),
            &test_read_spec(),
            ReadOperation::ReadMetadata,
            serial_config(),
            &test_table_info(),
            test_runtime(),
        )
        .expect("create_read_runner should succeed");
        assert!(runner.execute().is_ok());
    }

    #[test]
    fn test_read_metadata_runner_with_valid_predicate() {
        let mut spec = test_read_spec();
        spec.predicate = Some("letter = 'a'".to_string());
        let runner = ReadMetadataRunner::setup(
            configured_benchmark_name(&test_table_info(), "test_case", "serial"),
            &spec,
            serial_config(),
            &test_table_info(),
            test_runtime(),
        )
        .expect("setup should succeed");
        assert!(runner.execute().is_ok());
    }

    #[test]
    fn test_read_metadata_runner_with_invalid_predicate() {
        let mut spec = test_read_spec();
        spec.predicate = Some("a LIKE '%foo'".to_string());
        let result = ReadMetadataRunner::setup(
            configured_benchmark_name(&test_table_info(), "test_case", "serial"),
            &spec,
            serial_config(),
            &test_table_info(),
            test_runtime(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_create_read_runner_read_data_unimplemented() {
        let result = create_read_runner(
            configured_benchmark_name(&test_table_info(), "testCase", "serial"),
            &test_read_spec(),
            ReadOperation::ReadData,
            serial_config(),
            &test_table_info(),
            test_runtime(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_resolve_engine_unsupported_scheme() {
        let url = Url::parse("gs://bucket/table").unwrap();
        let result = resolve_engine_for_url(&url, test_runtime());
        assert!(result.is_err());
    }

    #[test]
    fn test_snapshot_construction_with_time_travel() {
        let spec = SnapshotConstructionSpec {
            time_travel: Some(TimeTravel::Version { version: 0 }),
            expected: None,
        };
        let runner = SnapshotConstructionRunner::setup(
            benchmark_name(&test_table_info(), "testCase"),
            &spec,
            &test_table_info(),
            test_runtime(),
        )
        .expect("setup should succeed");
        assert!(runner.execute().is_ok());
    }
}

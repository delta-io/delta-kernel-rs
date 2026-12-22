//! Replay a DAT write recipe in a fresh table for each enabled transaction mode.

mod data;
mod validate;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use acceptance::acceptance_workloads::{LoadedTestCase, TestCase};
use datatest_stable::Result;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::schema::StructType;
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use delta_kernel::transaction::{Imperative, UpdateTableOperation, UpdateTableTransactionBuilder};
use delta_kernel::{Snapshot, SnapshotRef};
use delta_kernel_default_engine::DefaultEngine;
use delta_kernel_default_engine::executor::tokio::TokioBackgroundExecutor;
use delta_kernel_workloads::models::Spec;
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use test_utils::{TransactionTestHelper, test_table_setup};

#[derive(Deserialize)]
struct WriteSpec {
    commits: Vec<Operation>,
}

#[derive(Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Operation {
    CreateTable {
        #[serde(deserialize_with = "create_schema")]
        schema: StructType,
        #[serde(default, rename = "createSql")]
        _create_sql: Option<String>,
        #[serde(default)]
        partition_columns: Vec<String>,
        #[serde(default)]
        properties: BTreeMap<String, String>,
    },
    Insert {
        #[serde(default)]
        data_files: Vec<String>,
    },
    UpdateProperties {
        #[serde(default)]
        set: BTreeMap<String, String>,
        #[serde(default)]
        remove: Vec<String>,
    },
    EvolveSchema {
        add_columns: Option<StructType>,
        #[serde(default)]
        rename_columns: BTreeMap<String, String>,
        #[serde(default)]
        drop_columns: Vec<String>,
    },
    Commit {
        #[serde(default)]
        add_files: Vec<AddFile>,
        #[serde(default)]
        remove_files: Vec<RemoveFile>,
        #[serde(default)]
        add_domain_metadata: Vec<Domain>,
        #[serde(default)]
        remove_domain_metadata: Vec<String>,
        #[serde(default)]
        table_properties: BTreeMap<String, String>,
        schema: Option<StructType>,
        txn: Option<AppTxn>,
    },
    Delete {
        predicate: String,
    },
    Update {
        predicate: String,
        set: BTreeMap<String, String>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AddFile {
    data_file: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoveFile {
    added_at_commit: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Domain {
    domain: String,
    configuration: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AppTxn {
    app_id: String,
    version: i64,
}

// Spark exposes CHAR and VARCHAR in the input DDL but stores their length as field metadata.
// The bundled Parquet rows already contain the padded strings.
fn create_schema<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<StructType, D::Error> {
    let mut schema = Value::deserialize(deserializer)?;
    if let Some(fields) = schema.get_mut("fields").and_then(Value::as_array_mut) {
        for field in fields {
            let Some(ty) = field.get("type").and_then(Value::as_str) else {
                continue;
            };
            let length = ty
                .strip_prefix("char(")
                .or_else(|| ty.strip_prefix("varchar("))
                .and_then(|s| s.strip_suffix(')'))
                .and_then(|s| s.parse::<std::num::NonZeroU32>().ok());
            if length.is_some() {
                let ty = ty.to_owned();
                let metadata = field
                    .get_mut("metadata")
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| serde::de::Error::custom("missing character field metadata"))?;
                metadata.insert("__CHAR_VARCHAR_TYPE_STRING".into(), ty.into());
                field["type"] = "string".into();
            }
        }
    }
    serde_json::from_value(schema).map_err(serde::de::Error::custom)
}

pub(super) fn run(path: &Path, value: Value, spec_id: &str) -> Result<()> {
    let spec: WriteSpec = serde_json::from_value(value)?;
    let specs = path.parent().ok_or("missing specs directory")?;
    let root = specs.parent().ok_or("missing workload root")?;
    let cases = companions(specs, path)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let results = [
        (
            "imperative",
            runtime.block_on(replay(&spec, root, &cases, Imperative::default())),
        ),
        #[cfg(feature = "declarative-plans")]
        (
            "declarative",
            runtime.block_on(replay(
                &spec,
                root,
                &cases,
                delta_kernel::transaction::Declarative::default(),
            )),
        ),
    ];
    for (mode, result) in results {
        super::check_result(
            &format!("{spec_id} ({mode})"),
            result,
            super::expected_kernel_failure(spec_id),
        )?;
    }
    Ok(())
}

fn companions(specs: &Path, path: &Path) -> Result<Vec<TestCase>> {
    let mut cases = Vec::new();
    for entry in std::fs::read_dir(specs)? {
        let companion = entry?.path();
        if companion == path || !companion.extension().is_some_and(|ext| ext == "json") {
            continue;
        }
        match TestCase::load(companion)? {
            LoadedTestCase::Supported(case) => cases.push(*case),
            LoadedTestCase::Write(_) => return Err("multiple write recipes in a workload".into()),
            LoadedTestCase::Unsupported(kind)
                if super::UNSUPPORTED_SPEC_TYPES.contains(&kind.as_str()) => {}
            LoadedTestCase::Unsupported(kind) => {
                return Err(format!("unknown companion {kind}").into());
            }
        }
    }
    cases.sort_by(|a, b| a.workload_name.cmp(&b.workload_name));
    if !cases
        .iter()
        .any(|case| matches!(case.spec, Spec::Read(_)) && case.workload_name.ends_with("_latest"))
    {
        return Err("missing DAT baseline latest read".into());
    }
    Ok(cases)
}

async fn replay(
    spec: &WriteSpec,
    dir: &Path,
    cases: &[TestCase],
    helper: impl TransactionTestHelper,
) -> Result<()> {
    let [
        Operation::CreateTable {
            schema,
            partition_columns,
            properties,
            ..
        },
        commits @ ..,
    ] = spec.commits.as_slice()
    else {
        return Err("a DAT write must start with create_table".into());
    };
    let (_dir, path, engine) = test_table_setup()?;
    // Spark advertises these legacy features on writer v7 tables. Request support without
    // enabling append-only behavior, so the replay satisfies DAT's minimum protocol.
    let mut create = create_table(
        &path,
        Arc::new(schema.clone()),
        "DAT",
        true, /* data_change */
    )
    .with_table_properties([
        ("delta.feature.appendOnly", "supported"),
        ("delta.feature.invariants", "supported"),
    ])
    .with_table_properties(properties.clone());
    if !partition_columns.is_empty() {
        create = create.with_data_layout(DataLayout::partitioned(partition_columns.clone()));
    }
    let txn = helper.build_txn(create, engine.as_ref())?;
    let mut snapshot = helper
        .commit(
            txn,
            engine.as_ref(),
            &FileSystemCommitter,
            &helper.new_state(None),
        )?
        .unwrap_post_commit_snapshot();
    assert_eq!(snapshot.version(), 0);

    for (index, op) in commits.iter().enumerate() {
        let version = index as u64 + 1;
        snapshot = apply(op, dir, &helper, &engine, &snapshot)
            .await
            .map_err(|e| format!("commit {version}: {e}"))?;
        assert_eq!(snapshot.version(), version);
        validate::actions(op, &snapshot, engine.as_ref())?;
    }

    let root = snapshot.table_root();
    let persisted = Snapshot::builder_for(root.clone()).build(engine.as_ref())?;
    assert_eq!(persisted.version(), snapshot.version());
    validate::validate(spec, cases, engine, root)
}

async fn apply<M: TransactionTestHelper>(
    op: &Operation,
    dir: &Path,
    helper: &M,
    engine: &Arc<DefaultEngine<TokioBackgroundExecutor>>,
    snapshot: &SnapshotRef,
) -> Result<SnapshotRef> {
    let mut txn = helper.build_txn(op.builder(snapshot)?, engine.as_ref())?;
    txn.ack_column_defaults();
    let mut staging = data::Staging {
        helper,
        txn,
        engine,
        state: helper.new_state(None),
    };
    let current = snapshot.schema();
    match op {
        Operation::Insert { data_files } => {
            staging
                .insert(dir, data_files.iter().map(String::as_str), &current)
                .await?;
        }
        Operation::Commit {
            add_files,
            remove_files,
            schema,
            ..
        } => {
            let files = add_files.iter().map(|file| file.data_file.as_str());
            staging
                .insert(dir, files, schema.as_ref().unwrap_or(&current))
                .await?;
            if !remove_files.is_empty() {
                staging.remove(snapshot, remove_files)?;
            }
        }
        Operation::Update { .. } | Operation::Delete { .. } => {
            staging.rewrite(snapshot, op).await?;
        }
        _ => {}
    }
    Ok(helper
        .commit(
            staging.txn,
            engine.as_ref(),
            &FileSystemCommitter,
            &staging.state,
        )?
        .unwrap_post_commit_snapshot())
}

impl Operation {
    fn builder(&self, snapshot: &SnapshotRef) -> Result<UpdateTableTransactionBuilder> {
        let update = |op: UpdateTableOperation| {
            let change = op != UpdateTableOperation::AlterTable;
            snapshot.clone().update_table(op, "DAT", change)
        };
        let schema = snapshot.schema();
        Ok(match self {
            Operation::CreateTable { .. } => return Err("unexpected create_table".into()),
            Operation::Insert { .. } => update(UpdateTableOperation::Write),
            Operation::UpdateProperties { set, remove } => update(UpdateTableOperation::AlterTable)
                .with_table_properties_added(set.clone())
                .with_table_properties_removed(remove.clone()),
            Operation::EvolveSchema {
                add_columns,
                rename_columns,
                drop_columns,
            } => {
                let builder = update(UpdateTableOperation::AlterTable);
                if let Some(columns) = add_columns {
                    if !rename_columns.is_empty() || !drop_columns.is_empty() {
                        return Err("mixed add and rename/drop operations are unsupported".into());
                    }
                    columns
                        .fields()
                        .cloned()
                        .fold(builder, |b, field| b.add_column(field))
                } else {
                    let fields = schema
                        .fields()
                        .filter(|f| !drop_columns.contains(f.name()))
                        .map(|f| {
                            f.with_name(rename_columns.get(f.name()).unwrap_or(f.name()).clone())
                        });
                    builder.with_schema(Arc::new(StructType::try_new(fields)?))
                }
            }
            Operation::Commit {
                txn,
                table_properties,
                add_domain_metadata,
                remove_domain_metadata,
                schema: target,
                ..
            } => {
                let mut builder = update(UpdateTableOperation::Write)
                    .with_table_properties_added(table_properties.clone());
                if let Some(target) = target {
                    // DAT's low-level commit can append nullable fields to an unmapped schema.
                    if !target
                        .fields()
                        .take(schema.num_fields())
                        .eq(schema.fields())
                    {
                        return Err("only appending fields is supported for raw commits".into());
                    }
                    for field in target.fields().skip(schema.num_fields()) {
                        builder = builder.add_column(field.clone());
                    }
                }
                if let Some(txn) = txn {
                    builder = builder.with_transaction_id(&txn.app_id, txn.version);
                }
                for domain in add_domain_metadata {
                    builder = builder.with_domain_metadata(&domain.domain, &domain.configuration);
                }
                for domain in remove_domain_metadata {
                    builder = builder.with_domain_metadata_removed(domain);
                }
                builder
            }
            Operation::Delete { .. } => update(UpdateTableOperation::Delete),
            Operation::Update { .. } => update(UpdateTableOperation::Update),
        })
    }
}

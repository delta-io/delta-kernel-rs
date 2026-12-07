//! Integration tests for domain metadata set/remove flows.

use delta_kernel::Snapshot;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::object_store::ObjectStoreExt as _;
use delta_kernel::object_store::path::Path;
use delta_kernel::transaction::UpdateTableOperation;
use itertools::Itertools;
use rstest::rstest;
use serde_json::Deserializer;
use test_utils::rstest_reuse::apply;
use test_utils::transaction::prelude::*;
use test_utils::{
    assert_result_error_with_message, commit_modes, create_table, engine_store_setup,
};

use crate::common::write_utils::get_simple_int_schema;

#[apply(commit_modes)]
#[tokio::test]
async fn test_set_domain_metadata_basic(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_basic";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec!["domainMetadata"],
    )
    .await?;

    let domain1 = "app.config";
    let config1 = r#"{"version": 1}"#;
    let domain2 = "spark.settings";
    let config2 = r#"{"cores": 4}"#;
    let txn = txn_mode.load_and_begin_transaction_with(
        table_url.clone(),
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| {
            builder
                .with_domain_metadata(domain1, config1)
                .with_domain_metadata(domain2, config2)
        },
    )?;

    // write context does not conflict with domain metadata
    let _write_context = txn.write_state()?.write_context_builder().build()?;

    assert!(txn.commit_in(&txn_mode, &engine)?.is_committed());

    let commit_data = store
        .get(&Path::from(format!(
            "/{table_name}/_delta_log/00000000000000000001.json"
        )))
        .await?
        .bytes()
        .await?;

    let actions: Vec<serde_json::Value> = Deserializer::from_slice(&commit_data)
        .into_iter()
        .try_collect()?;

    let domain_actions: Vec<_> = actions
        .iter()
        .filter(|v| v.get("domainMetadata").is_some())
        .collect();

    for action in &domain_actions {
        let domain = action["domainMetadata"]["domain"].as_str().unwrap();
        let config = action["domainMetadata"]["configuration"].as_str().unwrap();
        assert!(!action["domainMetadata"]["removed"].as_bool().unwrap());

        match domain {
            d if d == domain1 => assert_eq!(config, config1),
            d if d == domain2 => assert_eq!(config, config2),
            _ => panic!("Unexpected domain: {domain}"),
        }
    }

    let final_snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let domain1_config = final_snapshot
        .reader()
        .get_domain_metadata(domain1, &engine)?;
    assert_eq!(domain1_config, Some(config1.to_string()));
    let domain2_config = final_snapshot
        .reader()
        .get_domain_metadata(domain2, &engine)?;
    assert_eq!(domain2_config, Some(config2.to_string()));
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_set_domain_metadata_errors(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_errors";
    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec!["domainMetadata"],
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;

    // System domain rejection
    let txn = txn_mode.begin_transaction(snapshot.clone(), &engine)?;
    let res = txn
        .with_domain_metadata("delta.system".to_string(), "config".to_string())
        .commit_in(&txn_mode, &engine);
    assert_result_error_with_message(
        res,
        "Cannot modify domains that start with 'delta.' as those are system controlled",
    );

    // Duplicate domain rejection
    let txn2 = txn_mode.begin_transaction(snapshot.clone(), &engine)?;
    let res = txn2
        .with_domain_metadata("app.config".to_string(), "v1".to_string())
        .with_domain_metadata("app.config".to_string(), "v2".to_string())
        .commit_in(&txn_mode, &engine);
    assert_result_error_with_message(
        res,
        "Metadata for domain app.config already specified in this transaction",
    );

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_set_domain_metadata_unsupported_writer_feature(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    // Create table WITHOUT domain metadata writer feature support
    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec![],
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let res = txn_mode
        .begin_transaction(snapshot, &engine)?
        .with_domain_metadata("app.config".to_string(), "test_config".to_string())
        .commit_in(&txn_mode, &engine);

    assert_result_error_with_message(
        res,
        "Domain metadata operations require writer version 7 and the 'domainMetadata' writer feature",
    );

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_remove_domain_metadata_unsupported_writer_feature(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_remove_domain_metadata_unsupported";

    // Create table WITHOUT domain metadata writer feature support
    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec![],
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let res = txn_mode.begin_transaction_with(
        snapshot,
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder.with_domain_metadata_removed("app.config"),
    );

    assert_result_error_with_message(
        res,
        "Domain metadata operations require writer version 7 and the 'domainMetadata' writer feature",
    );

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_remove_domain_metadata_non_existent_domain(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec!["domainMetadata"],
    )
    .await?;

    let domain = "app.deprecated";

    // removing domain metadata that doesn't exist should NOT write a tombstone
    let txn = txn_mode.load_and_begin_transaction(table_url.clone(), &engine)?;
    let _ = txn
        .with_domain_metadata_removed(domain.to_string())
        .commit_in(&txn_mode, &engine)?;

    let commit_data = store
        .get(&Path::from(format!(
            "/{table_name}/_delta_log/00000000000000000001.json"
        )))
        .await?
        .bytes()
        .await?;
    let actions: Vec<serde_json::Value> = Deserializer::from_slice(&commit_data)
        .into_iter()
        .try_collect()?;

    let domain_action = actions.iter().find(|v| v.get("domainMetadata").is_some());
    assert!(
        domain_action.is_none(),
        "No tombstone should be written for non-existent domain"
    );

    let final_snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let config = final_snapshot
        .reader()
        .get_domain_metadata(domain, &engine)?;
    assert_eq!(config, None);

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_domain_metadata_set_remove_conflicts(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec!["domainMetadata"],
    )
    .await?;

    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;

    // set then remove same domain
    let err = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata("app.config", "v1")
        .with_domain_metadata_removed("app.config")
        .build_in(&txn_mode, &engine, Box::new(FileSystemCommitter::new()))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot be added and removed in one transaction")
    );

    // remove then set same domain
    let err = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata_removed("test.domain")
        .with_domain_metadata("test.domain", "v1")
        .build_in(&txn_mode, &engine, Box::new(FileSystemCommitter::new()))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot be added and removed in one transaction")
    );

    // remove same domain twice
    let err = snapshot
        .clone()
        .update_table(UpdateTableOperation::Write, "test-engine", true)
        .with_domain_metadata_removed("another.domain")
        .with_domain_metadata_removed("another.domain")
        .build_in(&txn_mode, &engine, Box::new(FileSystemCommitter::new()))
        .unwrap_err();
    assert!(err.to_string().contains("removed more than once"));

    // remove system domain
    let err = txn_mode
        .begin_transaction_with(
            snapshot.clone(),
            &engine,
            UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder.with_domain_metadata_removed("delta.system"),
        )
        .unwrap_err();
    assert!(
        err.to_string().contains(
            "Cannot modify domains that start with 'delta.' as those are system controlled"
        )
    );

    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_builder_domain_metadata_with_late_operation(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values(false, true)] remove: bool,
    #[values("app.config", "app.other")] late_domain: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, engine, table_location) =
        engine_store_setup("test_builder_domain_metadata_with_late_operation", None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store,
        table_location,
        get_simple_int_schema(),
        &[],
        true,
        vec![],
        vec!["domainMetadata"],
    )
    .await?;
    let snapshot = txn_mode
        .load_and_begin_transaction_with(
            table_url.clone(),
            &engine,
            UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder.with_domain_metadata("app.other", "original"),
        )?
        .commit_in(&txn_mode, &engine)?
        .unwrap_post_commit_snapshot();
    let transaction = txn_mode.begin_transaction_with(
        snapshot.clone(),
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder.with_domain_metadata("app.config", "builder"),
    )?;
    let transaction = if remove {
        transaction.with_domain_metadata_removed(late_domain.to_string())
    } else {
        transaction.with_domain_metadata(late_domain.to_string(), "late".to_string())
    };
    let result = transaction.commit_in(&txn_mode, &engine);

    if late_domain == "app.config" {
        assert_result_error_with_message(result, "already specified in this transaction");
        let latest = Snapshot::builder_for(table_url).build(&engine)?;
        assert_eq!(latest.version(), snapshot.version());
        assert_eq!(
            latest.reader().get_domain_metadata("app.config", &engine)?,
            None
        );
        assert_eq!(
            latest
                .reader()
                .get_domain_metadata("app.other", &engine)?
                .as_deref(),
            Some("original")
        );
    } else {
        let latest = result?.unwrap_post_commit_snapshot();
        assert_eq!(latest.version(), snapshot.version() + 1);
        assert_eq!(
            latest
                .reader()
                .get_domain_metadata("app.config", &engine)?
                .as_deref(),
            Some("builder")
        );
        assert_eq!(
            latest
                .reader()
                .get_domain_metadata("app.other", &engine)?
                .as_deref(),
            (!remove).then_some("late")
        );
    }
    Ok(())
}

#[apply(commit_modes)]
#[tokio::test]
async fn test_domain_metadata_set_then_remove(
    txn_mode: CommitMode<impl TransactionTestHelper>,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let txn_mode = txn_mode.for_store(store.clone());
    let table_url = create_table(
        store.clone(),
        table_location,
        schema.clone(),
        &[],
        true,
        vec![],
        vec!["domainMetadata"],
    )
    .await?;

    let domain = "app.config";
    let configuration = r#"{"version": 1}"#;

    // txn 1: set domain metadata
    let txn = txn_mode.load_and_begin_transaction(table_url.clone(), &engine)?;
    let _ = txn
        .with_domain_metadata(domain.to_string(), configuration.to_string())
        .commit_in(&txn_mode, &engine)?;

    // txn 2: remove the same domain metadata
    let _ = txn_mode
        .begin_transaction_with(
            Snapshot::builder_for(table_url.clone()).build(&engine)?,
            &engine,
            UpdateTableOperation::Write,
            "test-engine",
            true,
            |builder| builder.with_domain_metadata_removed(domain),
        )?
        .commit_in(&txn_mode, &engine)?;

    // verify removal commit preserves the previous configuration
    let commit_data = store
        .get(&Path::from(format!(
            "/{table_name}/_delta_log/00000000000000000002.json"
        )))
        .await?
        .bytes()
        .await?;
    let actions: Vec<serde_json::Value> = Deserializer::from_slice(&commit_data)
        .into_iter()
        .try_collect()?;

    let domain_action = actions
        .iter()
        .find(|v| v.get("domainMetadata").is_some())
        .unwrap();
    assert_eq!(domain_action["domainMetadata"]["domain"], domain);
    assert_eq!(
        domain_action["domainMetadata"]["configuration"],
        configuration
    );
    assert_eq!(domain_action["domainMetadata"]["removed"], true);

    // verify reads see the metadata removal
    let final_snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let domain_config = final_snapshot
        .reader()
        .get_domain_metadata(domain, &engine)?;
    assert_eq!(domain_config, None);

    Ok(())
}

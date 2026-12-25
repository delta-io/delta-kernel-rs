//! Integration tests for domain metadata set/remove flows.

use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::object_store::ObjectStoreExt as _;
use delta_kernel::object_store::path::Path;
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::{Error, KernelError, Snapshot};
use itertools::Itertools;
use rstest::rstest;
use serde_json::Deserializer;
use test_utils::rstest_reuse::apply;
use test_utils::{
    TransactionTestHelper, assert_result_error_with_message, begin_transaction,
    begin_transaction_with, create_table, engine_store_setup, load_and_begin_transaction,
    load_and_begin_transaction_with, test_all_txn_modes,
};

use crate::common::write_utils::get_simple_int_schema;

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_set_domain_metadata_basic(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_basic";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let state = helper.new_state(Some(store.clone()));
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
    let txn = load_and_begin_transaction_with(
        &helper,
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

    assert!(
        helper
            .commit(txn, &engine, &FileSystemCommitter, &state)?
            .is_committed()
    );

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

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_set_domain_metadata_errors(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_errors";
    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let state = helper.new_state(Some(store.clone()));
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
    let txn = begin_transaction(&helper, snapshot.clone(), &engine)?;
    let res = helper.commit(
        txn.with_domain_metadata("delta.system".to_string(), "config".to_string()),
        &engine,
        &FileSystemCommitter,
        &state,
    );
    assert_result_error_with_message(
        res,
        "Cannot modify domains that start with 'delta.' as those are system controlled",
    );

    // Duplicate domain rejection
    let txn2 = begin_transaction(&helper, snapshot.clone(), &engine)?;
    let res = helper.commit(
        txn2.with_domain_metadata("app.config".to_string(), "v1".to_string())
            .with_domain_metadata("app.config".to_string(), "v2".to_string()),
        &engine,
        &FileSystemCommitter,
        &state,
    );
    let Error::Delta(error) = res.unwrap_err() else {
        panic!("expected Delta error")
    };
    assert_eq!(
        error.name(),
        "DELTA_DUPLICATE_DOMAIN_METADATA_INTERNAL_ERROR"
    );
    assert_eq!(error.parameters()[0].value(), "app.config");
    let source = error.try_into_kernel_error().unwrap();
    assert!(matches!(
        source.without_backtrace(),
        KernelError::Generic(_)
    ));
    assert!(
        source
            .to_string()
            .contains("Metadata for domain app.config already specified")
    );

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_set_domain_metadata_unsupported_writer_feature(
    helper: impl TransactionTestHelper,
    #[values(false, true)] mixed_intent: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    // GIVEN: a table without domainMetadata support.
    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    // Create table WITHOUT domain metadata writer feature support
    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let state = helper.new_state(Some(store.clone()));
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

    // WHEN: additions, optionally mixed with removal intent, are committed.
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let mut transaction = begin_transaction(&helper, snapshot, &engine)?
        .with_domain_metadata("app.config".to_string(), "test_config".to_string());
    if mixed_intent {
        transaction = transaction
            .with_domain_metadata("app.other".to_string(), "other_config".to_string())
            .with_domain_metadata_removed("app.removed".to_string());
    }
    let res = helper.commit(transaction, &engine, &FileSystemCommitter, &state);

    // THEN: the Delta error names additions and removals and preserves the Unsupported cause.
    let error = res.unwrap_err();
    let delta_kernel::Error::Delta(error) = error else {
        panic!("expected Delta error")
    };
    assert_eq!(error.name(), "DELTA_DOMAIN_METADATA_NOT_SUPPORTED");
    assert_eq!(error.sql_state(), Some("0A000"));
    assert_eq!(error.parameters()[0].name(), "domainNames");
    assert_eq!(
        error.parameters()[0].value(),
        if mixed_intent {
            "app.config, app.other, app.removed"
        } else {
            "app.config"
        }
    );
    assert!(matches!(
        std::error::Error::source(&error)
            .unwrap()
            .downcast_ref::<delta_kernel::KernelError>()
            .unwrap()
            .without_backtrace(),
        delta_kernel::KernelError::Unsupported(_)
    ));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[case::single(&["app.config"], "app.config")]
#[case::multiple(&["app.config", "app.other"], "app.config, app.other")]
#[tokio::test]
async fn test_remove_domain_metadata_unsupported_writer_feature(
    helper: impl TransactionTestHelper,
    #[case] domains: &[&str],
    #[case] expected_domains: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    // GIVEN: a table without domainMetadata support or existing domains.
    let schema = get_simple_int_schema();

    let table_name = "test_remove_domain_metadata_unsupported";

    // Create table WITHOUT domain metadata writer feature support
    let (store, engine, table_location) = engine_store_setup(table_name, None);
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

    // WHEN: the transaction builder receives removal-only intent for absent domains.
    let snapshot = Snapshot::builder_for(table_url.clone()).build(&engine)?;
    let res = begin_transaction_with(
        &helper,
        snapshot,
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |mut builder| {
            for domain in domains {
                builder = builder.with_domain_metadata_removed(*domain);
            }
            builder
        },
    );

    // THEN: removal-only intent returns the Delta condition with all requested domains.
    let error = res.unwrap_err();
    let delta_kernel::Error::Delta(error) = error else {
        panic!("expected Delta error")
    };
    assert_eq!(error.name(), "DELTA_DOMAIN_METADATA_NOT_SUPPORTED");
    assert_eq!(error.sql_state(), Some("0A000"));
    assert_eq!(error.parameters().len(), 1);
    assert_eq!(error.parameters()[0].name(), "domainNames");
    assert_eq!(error.parameters()[0].value(), expected_domains);
    assert_eq!(
        error.message(),
        format!(
            "Detected DomainMetadata action(s) for domains {expected_domains}, but \
             DomainMetadataTableFeature is not enabled."
        )
    );
    let source = std::error::Error::source(&error)
        .unwrap()
        .downcast_ref::<delta_kernel::KernelError>()
        .unwrap();
    assert!(matches!(
        source.without_backtrace(),
        delta_kernel::KernelError::Unsupported(_)
    ));
    assert!(source.to_string().contains(
        "Domain metadata operations require writer version 7 and the 'domainMetadata' writer feature",
    ));

    Ok(())
}

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_remove_domain_metadata_non_existent_domain(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let state = helper.new_state(Some(store.clone()));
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
    let txn = load_and_begin_transaction(&helper, table_url.clone(), &engine)?;
    let _ = helper.commit(
        txn.with_domain_metadata_removed(domain.to_string()),
        &engine,
        &FileSystemCommitter,
        &state,
    )?;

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

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_domain_metadata_set_remove_conflicts(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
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
    let err = helper
        .build_txn(
            snapshot
                .clone()
                .update_table(UpdateTableOperation::Write, "test-engine", true)
                .with_domain_metadata("app.config", "v1")
                .with_domain_metadata_removed("app.config"),
            &engine,
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot be added and removed in one transaction")
    );

    // remove then set same domain
    let err = helper
        .build_txn(
            snapshot
                .clone()
                .update_table(UpdateTableOperation::Write, "test-engine", true)
                .with_domain_metadata_removed("test.domain")
                .with_domain_metadata("test.domain", "v1"),
            &engine,
        )
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot be added and removed in one transaction")
    );

    // remove same domain twice
    let err = helper
        .build_txn(
            snapshot
                .clone()
                .update_table(UpdateTableOperation::Write, "test-engine", true)
                .with_domain_metadata_removed("another.domain")
                .with_domain_metadata_removed("another.domain"),
            &engine,
        )
        .unwrap_err();
    assert!(err.to_string().contains("removed more than once"));

    // remove system domain
    let err = begin_transaction_with(
        &helper,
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

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_builder_domain_metadata_with_late_operation(
    helper: impl TransactionTestHelper,
    #[values(false, true)] remove: bool,
    #[values("app.config", "app.other")] late_domain: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (store, engine, table_location) =
        engine_store_setup("test_builder_domain_metadata_with_late_operation", None);
    let state = helper.new_state(Some(store.clone()));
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
    let txn = load_and_begin_transaction_with(
        &helper,
        table_url.clone(),
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder.with_domain_metadata("app.other", "original"),
    )?;
    let snapshot = helper
        .commit(txn, &engine, &FileSystemCommitter, &state)?
        .unwrap_post_commit_snapshot();
    let transaction = begin_transaction_with(
        &helper,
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
    if late_domain == "app.config" {
        let result = helper.commit(transaction, &engine, &FileSystemCommitter, &state);
        if remove {
            assert_result_error_with_message(result, "already specified in this transaction");
        } else {
            let Error::Delta(error) = result.unwrap_err() else {
                panic!("expected Delta error")
            };
            assert_eq!(
                error.name(),
                "DELTA_DUPLICATE_DOMAIN_METADATA_INTERNAL_ERROR"
            );
            assert_eq!(error.parameters()[0].value(), late_domain);
        }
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
        let latest = helper
            .commit(transaction, &engine, &FileSystemCommitter, &state)?
            .unwrap_post_commit_snapshot();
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

#[apply(test_all_txn_modes)]
#[tokio::test]
async fn test_domain_metadata_set_then_remove(
    helper: impl TransactionTestHelper,
) -> Result<(), Box<dyn std::error::Error>> {
    let _ = tracing_subscriber::fmt::try_init();

    let schema = get_simple_int_schema();

    let table_name = "test_domain_metadata_unsupported";

    let (store, engine, table_location) = engine_store_setup(table_name, None);
    let state = helper.new_state(Some(store.clone()));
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
    let txn = load_and_begin_transaction(&helper, table_url.clone(), &engine)?;
    let _ = helper.commit(
        txn.with_domain_metadata(domain.to_string(), configuration.to_string()),
        &engine,
        &FileSystemCommitter,
        &state,
    )?;

    // txn 2: remove the same domain metadata
    let txn = begin_transaction_with(
        &helper,
        Snapshot::builder_for(table_url.clone()).build(&engine)?,
        &engine,
        UpdateTableOperation::Write,
        "test-engine",
        true,
        |builder| builder.with_domain_metadata_removed(domain),
    )?;
    let _ = helper.commit(txn, &engine, &FileSystemCommitter, &state)?;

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

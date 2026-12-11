//! Interval-type integration tests for the CreateTable API.

use delta_kernel::KernelResult;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::expressions::column_name;
use delta_kernel::schema::{DataType, schema_ref};
use delta_kernel::transaction::create_table::create_table;
use delta_kernel::transaction::data_layout::DataLayout;
use rstest::rstest;
use test_utils::rstest_reuse::apply;
use test_utils::transaction::prelude::*;
use test_utils::{commit_modes, test_table_setup};

#[apply(commit_modes)]
fn test_create_table_rejects_interval_clustering(
    txn_mode: CommitMode<impl TransactionTestHelper>,
    #[values(DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME)] interval: DataType,
    #[values(false, true)] nested: bool,
) -> KernelResult<()> {
    let (_temp_dir, table_path, engine) = test_table_setup()?;
    let (schema, clustering_column) = if nested {
        (
            schema_ref! {
                not_null "id": INTEGER,
                nullable "nested": { nullable "iv": (interval) },
            },
            column_name!("nested.iv"),
        )
    } else {
        (
            schema_ref! {
                not_null "id": INTEGER,
                nullable "iv": (interval),
            },
            column_name!("iv"),
        )
    };

    let result = create_table(&table_path, schema, "Test/1.0", true)
        .with_data_layout(DataLayout::Clustered {
            columns: vec![clustering_column],
        })
        .build_in(
            &txn_mode,
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        );
    test_utils::assert_result_error_with_message(result, "unsupported type");
    Ok(())
}

mod supported {
    use delta_kernel::schema::SchemaRef;
    use delta_kernel::snapshot::Snapshot;
    use delta_kernel::table_features::ColumnMappingMode;
    use rstest::rstest;
    use test_utils::cm_properties;

    use super::super::column_mapping::{
        assert_column_mapping_config, strip_column_mapping_metadata,
    };
    use super::*;

    /// Top-level schema carrying the given interval `DataType`.
    fn top_level_interval_schema(interval: DataType) -> SchemaRef {
        schema_ref! {
            not_null "id": INTEGER,
            nullable "iv": (interval),
        }
    }

    /// Schema with the given interval `DataType` nested inside a struct.
    fn nested_interval_schema(interval: DataType) -> SchemaRef {
        schema_ref! {
            not_null "id": INTEGER,
            nullable "nested": {
                nullable "inner_iv": (interval),
            },
        }
    }

    /// Creating a table with interval columns preserves its schema across column mapping modes.
    #[apply(commit_modes)]
    fn test_create_table_with_interval_round_trips_schema(
        txn_mode: CommitMode<impl TransactionTestHelper>,
        #[values(DataType::INTERVAL_YEAR_MONTH, DataType::INTERVAL_DAY_TIME)] interval: DataType,
        #[values(top_level_interval_schema, nested_interval_schema)] make_schema: fn(
            DataType,
        )
            -> SchemaRef,
        #[values("none", "name", "id")] cm_mode: &str,
    ) -> delta_kernel::Result<()> {
        let (_temp_dir, table_path, engine) = test_table_setup()?;
        let schema = make_schema(interval);

        let _ = create_table(&table_path, schema.clone(), "Test/1.0", true)
            .with_table_properties(cm_properties(cm_mode))
            .build_in(
                &txn_mode,
                engine.as_ref(),
                Box::new(FileSystemCommitter::new()),
            )?
            .commit_in(&txn_mode, engine.as_ref())?;

        let table_url = delta_kernel::try_parse_uri(&table_path)?;
        let snapshot = Snapshot::builder_for(table_url).build(engine.as_ref())?;

        let expected_cm_mode = match cm_mode {
            "none" => ColumnMappingMode::None,
            "name" => ColumnMappingMode::Name,
            "id" => ColumnMappingMode::Id,
            _ => unreachable!(),
        };
        assert_column_mapping_config(&snapshot, expected_cm_mode);

        let read_schema = snapshot.schema();
        let stripped_schema = strip_column_mapping_metadata(&read_schema);
        assert_eq!(
            &stripped_schema,
            schema.as_ref(),
            "logical schema should round-trip through create table"
        );
        Ok(())
    }
}

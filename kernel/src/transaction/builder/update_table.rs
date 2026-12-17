//! Builder for transactions against an existing table.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;

use delta_kernel_derive::internal_api;

use super::TransactionBuilder;
use super::state::TransactionBuilderState;
use crate::actions::Metadata;
use crate::committer::Committer;
use crate::expressions::ColumnName;
use crate::schema::compare::schemas_identical;
use crate::schema::{SchemaRef, StructField};
use crate::snapshot::SnapshotRef;
use crate::table_configuration::TableConfiguration;
use crate::table_features::{
    IcebergCompatValidationContext, Operation, TableFeature, V2_VALIDATOR, V3_VALIDATOR,
    validate_iceberg_compat_if_needed,
};
use crate::table_properties::{
    DELTA_PROPERTY_PREFIX, canonicalize_property_batch_for_update, is_delta_property_key,
    is_table_feature_signal_key, validate_property_values_for_update,
    validate_retention_for_property_adds,
};
use crate::transaction::domain_metadata::validate_unique_domains;
use crate::transaction::protocol_prep::{
    prepare_protocol_for_update, resolve_feature_signal_batch, validate_feature_signal_values,
};
use crate::transaction::schema_evolution::{
    SchemaOperation, evolve_metadata, evolve_to_target_schema,
};
use crate::transaction::{
    ExecutionMode, Imperative, Transaction, UpdateTable, UpdateTableOperation,
};
use crate::utils::{current_time_ms, require};
use crate::{Engine, Error, KernelError, KernelResult, Result};

/// Configures DML and schema-changing DDL transactions against an existing table.
///
/// This builder does not create or replace tables. Construct it with
/// [`Snapshot::update_table`](crate::Snapshot::update_table); operation, engine info, and
/// `data_change` cannot be changed afterward.
/// [`build`](UpdateTableTransactionBuilder::build) validates the accumulated intent and constructs
/// the transaction.
///
/// # Schema changes
///
/// Use **ALTER TABLE** for a standalone metadata change without changing table data, such as
/// adding a nullable column or setting table properties without writing data files. Select
/// [`UpdateTableOperation::AlterTable`].
///
/// Use **schema evolution during a write** to change the schema while writing or rewriting data
/// files in the same transaction. Select the data operation, such as
/// [`UpdateTableOperation::Write`], and configure the schema changes on the same builder. The same
/// builder also accepts table-property updates alongside a write.
///
/// Give schema changes in one of two ways. Incremental changes, such as `add_column`, apply in
/// call order. `with_schema` gives the complete target schema, and Kernel finds the changes. A
/// transaction can use only one of them.
///
/// In both workflows, configure schema operations and property updates before `build()`, which
/// validates and applies them. For schema evolution, stage data-file changes on the returned
/// [`Transaction`], using the evolved schema provided by [`Transaction::write_state`].
///
/// Set `data_change` when constructing the builder: `true` for logical data changes, or `false`
/// for metadata-only changes and data-preserving rewrites. `ALTER TABLE` requires `false` and at
/// least one schema or property change, while blind append requires `true`.
/// [`build`](UpdateTableTransactionBuilder::build) rejects incompatible intent; commit validates
/// the staged file actions and rejects any staged data-file batches or manifest writes for
/// `ALTER TABLE`.
///
/// cbindgen:ignore
pub type UpdateTableTransactionBuilder<MODE = Imperative> = TransactionBuilder<UpdateTable, MODE>;

/// Opaque state collected by update-table-specific builder setters.
#[doc(hidden)]
pub struct UpdateTableBuilderState {
    snapshot: SnapshotRef,
    operation: UpdateTableOperation,
    /// Incremental schema changes, such as from `add_column`, in call order. Mutually exclusive
    /// with `target_schema`.
    schema_changes: Option<Vec<SchemaOperation>>,
    /// The complete target schema from `with_schema`. Mutually exclusive with `schema_changes`.
    target_schema: Option<SchemaRef>,
    /// Property-add batches in call order. Each inner vec is one
    /// [`with_table_properties_added`](UpdateTableTransactionBuilder::with_table_properties_added)
    /// call; later calls override earlier values for the same canonical key at build.
    properties_added: Vec<Vec<(String, String)>>,
    properties_removed: HashSet<String>,
    domain_metadata_removals: Vec<String>,
    is_blind_append: bool,
}

impl UpdateTableBuilderState {
    fn has_property_changes(&self) -> bool {
        self.properties_added.iter().any(|batch| !batch.is_empty())
            || !self.properties_removed.is_empty()
    }

    fn has_metadata_changes(&self) -> bool {
        self.has_schema_changes() || self.has_property_changes()
    }

    fn has_schema_changes(&self) -> bool {
        self.schema_changes.is_some() || self.target_schema.is_some()
    }
}

impl<MODE: ExecutionMode> std::fmt::Debug for TransactionBuilder<UpdateTable, MODE> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpdateTableTransactionBuilder")
            .field("snapshot_version", &self.local_state.snapshot.version())
            .field("operation", &self.local_state.operation)
            .field(
                "schema_change_count",
                &self.local_state.schema_changes.as_ref().map_or(0, Vec::len),
            )
            .field(
                "has_target_schema",
                &self.local_state.target_schema.is_some(),
            )
            .field(
                "properties_added_count",
                &self
                    .local_state
                    .properties_added
                    .iter()
                    .map(Vec::len)
                    .sum::<usize>(),
            )
            .field(
                "properties_removed_count",
                &self.local_state.properties_removed.len(),
            )
            .finish()
    }
}

impl TransactionBuilder<UpdateTable> {
    pub(crate) fn new(
        snapshot: SnapshotRef,
        operation: UpdateTableOperation,
        engine_info: String,
        data_change: bool,
    ) -> Self {
        Self {
            common_state: TransactionBuilderState::new(engine_info, data_change),
            local_state: UpdateTableBuilderState {
                snapshot,
                operation,
                schema_changes: None,
                target_schema: None,
                properties_added: Vec::new(),
                properties_removed: HashSet::new(),
                domain_metadata_removals: Vec::new(),
                is_blind_append: false,
            },
            _mode: PhantomData,
        }
    }
}

impl<MODE: ExecutionMode> TransactionBuilder<UpdateTable, MODE> {
    /// Sets the complete target schema for the table.
    ///
    /// Kernel matches each field of `schema` to the current schema by its column mapping ID, not
    /// by its name. By name, a rename looks the same as a drop and an add. So the table must use
    /// column mapping, in `name` or `id` mode. Both modes give each field an ID. A field of the
    /// current schema whose ID is not in `schema` is dropped.
    ///
    /// [`build`](Self::build) validates the target, and the commit writes the new schema in the
    /// Metadata action. For a data operation, [`Transaction::write_state`] uses the new schema. A
    /// second call replaces the first target. This method cannot be combined with incremental
    /// schema changes such as [`add_column`](Self::add_column).
    ///
    /// This method is experimental. It needs the `schema-diff` feature.
    ///
    /// # Supported changes
    ///
    /// - Add nullable columns.
    /// - Drop and rename columns, except protected columns. A rename keeps the physical name, so
    ///   old data files still read.
    /// - Make a field, an array element, or a map value nullable.
    /// - Reorder fields.
    ///
    /// A field that stays must have the same metadata as in the current schema, for example the
    /// same comment, default value, and `delta.typeChanges`.
    ///
    /// # New fields
    ///
    /// A new field must have its column mapping ID and physical name. The ID must be larger than
    /// `delta.columnMapping.maxColumnId`. Kernel raises `maxColumnId` to cover the new IDs. The
    /// physical name must not be used by the current schema or by row tracking. The caller must
    /// also make sure that no older version of the table used it, because Kernel does not check
    /// this. If a new field uses the physical name of a dropped column, it can read the old data
    /// of that column.
    ///
    /// A new field, and each field nested in it, cannot have defaults, generation expressions,
    /// identity, invariants, nested IDs, or `delta.typeChanges`.
    ///
    /// # Protected columns
    ///
    /// Kernel rejects a drop of a partition column, a clustering column, or a struct that contains
    /// one of them. It rejects a rename of a partition column.
    ///
    /// A drop or rename of a column in `delta.dataSkippingStatsColumns` updates the property in
    /// the same commit: a renamed column keeps its place under its new name, and a dropped column
    /// leaves the list. Kernel keeps collecting stats for the same columns. If the transaction
    /// also sets `delta.dataSkippingStatsColumns`, the value it sets wins.
    ///
    /// # Temporary limitations
    ///
    /// - Type changes are rejected.
    /// - A column with collations cannot be renamed.
    /// - Drops and renames are rejected on tables with CHECK constraints, because Kernel cannot
    ///   check the constraint expressions.
    ///
    /// # Table feature limitations
    ///
    /// Tables with `icebergCompatV2`, `icebergCompatV3`, enabled `allowColumnDefaults`, or
    /// generated columns reject `with_schema`, even with the current schema.
    #[cfg(feature = "schema-diff")]
    pub fn with_schema(mut self, schema: SchemaRef) -> Self {
        self.local_state.target_schema = Some(schema);
        self
    }

    /// Marks the transaction as a blind append assertion.
    ///
    /// Blind appends add new files without depending on existing table state. Commit validation
    /// requires staged Add metadata and rejects staged Remove metadata or deletion-vector batches.
    /// Blind append is also invalid for `ALTER TABLE`, schema changes, property changes, or
    /// `dataChange = false`.
    pub fn with_blind_append(mut self) -> Self {
        self.local_state.is_blind_append = true;
        self
    }

    /// Adds or updates table properties in the metadata configuration.
    ///
    /// Values merge into the existing configuration; unrelated properties are preserved. Repeated
    /// calls merge, and a later call's value for the same canonical key wins. Within a single call,
    /// two entries for the same `delta.*` key (including exact duplicates and case variants) are
    /// rejected at [`build`](Self::build). Non-`delta.*` application properties are accepted with
    /// their original key casing. Recognized config-only `delta.*` keys are rewritten to their
    /// canonical form and value-validated during [`build`](Self::build). When a call sets
    /// `delta.logRetentionDuration` or `delta.deletedFileRetentionDuration`, `build` also rejects
    /// the update if the resulting log retention is shorter in whole milliseconds than deleted-file
    /// retention (absent keys use the protocol defaults). Invalid retention values return
    /// [`KernelError::ParseIntervalError`], preserving the property, raw value, and parser reason.
    ///
    /// When a property change needs protocol support the table lacks, [`build`](Self::build) adds
    /// that support to the transaction. For example, `delta.enableDeletionVectors=true` adds the
    /// `deletionVectors` feature, and deletion vectors are enabled once the transaction commits.
    /// The check covers the resulting properties, so a stored property whose feature the protocol
    /// lacks can gain support from any metadata change, including a repeated SET on a data write.
    ///
    /// To add protocol support without setting a property, pass `delta.feature.<name>=supported`
    /// for any feature that CREATE TABLE also accepts as a signal. For example,
    /// `delta.feature.appendOnly=supported` makes the protocol support `appendOnly` but leaves
    /// the table writable until `delta.appendOnly=true` is set. The signal prefix and
    /// feature name match case-insensitively, the same feature signaled twice in one call is
    /// rejected, and the signal key is not stored in table metadata.
    ///
    /// Enabling in-commit timestamps reads the previous commit file's modification time from
    /// storage when the transaction commits, because the first in-commit timestamp must be later.
    /// The commit fails if that file is unavailable, for example when log cleanup left only a
    /// checkpoint at the read version.
    ///
    /// [`build`](Self::build) rejects unknown `delta.*` keys and CHECK constraints. It also rejects
    /// changes that existing data files cannot follow without a rewrite or backfill, whether
    /// requested through a property or a feature signal: for example toggling row tracking or
    /// IcebergCompat, or changing the column mapping mode. Kernel does not convert an existing
    /// table to catalog-managed, so a `delta.feature.catalogManaged` signal is always rejected.
    ///
    /// Property changes are applied during [`build`](Self::build). For `ALTER TABLE`, requested
    /// adds always emit Metadata, including when every value already matches the current
    /// configuration. Data operations skip unchanged values so Metadata is emitted only when at
    /// least one added value actually changes.
    pub fn with_table_properties_added<I, K, V>(mut self, properties: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let batch: Vec<(String, String)> = properties
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        if !batch.is_empty() {
            self.local_state.properties_added.push(batch);
        }
        self
    }

    /// Removes table properties from the metadata configuration.
    ///
    /// Only non-`delta.*` application properties may be removed. Removing a key that is not present
    /// is not an error. Repeated calls accumulate keys. Adding and removing the same key in one
    /// transaction is rejected during [`build`](Self::build). Removals are applied during
    /// [`build`](Self::build). For `ALTER TABLE`, requested removals always emit Metadata,
    /// including when every key is already absent. Data operations drop absent keys so Metadata is
    /// emitted only when at least one removed key actually exists.
    pub fn with_table_properties_removed<I, K>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = K>,
        K: Into<String>,
    {
        self.local_state
            .properties_removed
            .extend(keys.into_iter().map(Into::into));
        self
    }

    /// Adds schema changes to validate and apply during [`build`](Self::build).
    ///
    /// Appends `changes` in call order and returns the updated builder. Each change observes the
    /// result of prior changes. Empty input is rejected immediately.
    ///
    /// # Errors
    ///
    /// Returns an error if `changes` is empty.
    #[internal_api]
    pub(crate) fn with_schema_changes(
        mut self,
        changes: impl IntoIterator<Item = SchemaOperation>,
    ) -> KernelResult<Self> {
        let mut changes = changes.into_iter().peekable();
        require!(
            changes.peek().is_some(),
            KernelError::generic("with_schema_changes requires at least one schema operation")
        );
        self.local_state
            .schema_changes
            .get_or_insert_with(Vec::new)
            .extend(changes);
        Ok(self)
    }

    /// Adds a nullable top-level column to the table schema.
    ///
    /// The field must not already exist in the schema, using a case-insensitive comparison, and
    /// must be nullable because existing data files do not contain it. On column-mapping tables,
    /// Kernel assigns or preserves column-mapping IDs and physical names.
    ///
    /// If the field's type needs a protocol feature the table lacks, [`build`](Self::build) adds
    /// `timestampNtz` for a `TIMESTAMP_NTZ` field. Other features, such as `variantType`, need a
    /// `delta.feature.<name>=supported` signal in the same transaction, or `build` fails.
    ///
    /// Schema changes are applied in call order and validated by [`build`](Self::build). They
    /// cannot be combined with `with_schema`.
    pub fn add_column(mut self, field: StructField) -> Self {
        self.local_state
            .schema_changes
            .get_or_insert_with(Vec::new)
            .push(SchemaOperation::add_column(None, field));
        self
    }

    /// Adds a nullable field under `parent` in the table schema.
    ///
    /// An empty `parent` targets the root schema. Path segments may traverse nested structs, array
    /// elements, map keys, and map values, but the resolved parent must be a struct. The field must
    /// be nullable, must not be a metadata column, and must not collide case-insensitively with a
    /// sibling. On column-mapping tables, Kernel assigns or preserves column-mapping IDs and
    /// physical names.
    ///
    /// Schema changes are applied in call order and validated by [`build`](Self::build). They
    /// cannot be combined with `with_schema`.
    pub fn add_column_at(mut self, parent: ColumnName, field: StructField) -> Self {
        self.local_state
            .schema_changes
            .get_or_insert_with(Vec::new)
            .push(SchemaOperation::add_column(parent, field));
        self
    }

    /// Changes a possibly nested column from non-nullable to nullable.
    ///
    /// The column path is resolved after all preceding schema changes. An already-nullable column
    /// is unchanged, but the transaction still emits its metadata action.
    pub fn set_nullable(mut self, column: ColumnName) -> Self {
        self.local_state
            .schema_changes
            .get_or_insert_with(Vec::new)
            .push(SchemaOperation::SetNullable { column });
        self
    }

    /// Adds a user-controlled domain metadata removal to the transaction.
    ///
    /// If the domain exists, commit emits a tombstone that preserves its previous configuration.
    /// Removing a domain that does not exist is a no-op.
    ///
    /// Each domain may occur only once across additions and removals. Conflicts are rejected by
    /// [`build`](Self::build).
    pub fn with_domain_metadata_removed(mut self, domain: impl Into<String>) -> Self {
        self.local_state
            .domain_metadata_removals
            .push(domain.into());
        self
    }

    /// Validates the accumulated intent and builds a transaction.
    ///
    /// The caller-supplied `data_change` is preserved, including when no files are staged.
    /// `ALTER TABLE` requires `false` and rejects staged data-file batches or manifest writes at
    /// commit; blind append requires `true`. Commit validates file actions staged after building
    /// without inferring or overriding the configured value.
    ///
    /// # Parameters
    ///
    /// - `engine`: Provides table-state reads needed during validation.
    /// - `committer`: Executes the eventual atomic commit.
    ///
    /// For clustered tables, building performs log replay to load clustering columns from domain
    /// metadata and may therefore incur additional I/O.
    ///
    /// # Errors
    ///
    /// Returns an error for:
    /// - Invalid operation intent, including incompatible blind-append, schema, or property intent.
    /// - Unsupported table writes, schema evolution, property updates, or CDF validation failures.
    /// - Conflicting application ids or domain metadata, or reserved or unsupported domains.
    /// - Connector commit information that does not contain exactly one row.
    ///
    /// Schema changes are rejected when `icebergCompatV2`, `icebergCompatV3`, or
    /// `allowColumnDefaults` is enabled, or when the table has generated columns. This applies to
    /// standalone ALTER TABLE transactions and schema evolution during data-changing writes.
    pub fn build(
        self,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction<UpdateTable, MODE>> {
        let property_adds = self.validate()?;
        let transaction = try_new_update_table(self, committer, engine, property_adds)?;
        transaction.validate_domain_metadata_operations()?;
        Ok(transaction)
    }

    /// Validates the builder and returns the canonicalized property additions that the retention
    /// check ran against, along with the requested feature signals.
    fn validate(&self) -> Result<ValidatedPropertyAdds> {
        let operation = &self.local_state.operation;
        operation
            .validate()
            .map_err(KernelError::invalid_transaction_state)?;
        if operation == &UpdateTableOperation::AlterTable {
            if !self.local_state.has_metadata_changes() {
                return Err(KernelError::invalid_transaction_state(
                    "ALTER TABLE requires at least one table change",
                )
                .into());
            }
            if self.local_state.is_blind_append {
                return Err(KernelError::invalid_transaction_state(
                    "ALTER TABLE cannot be marked as a blind append",
                )
                .into());
            }
            if self.common_state.data_change {
                return Err(KernelError::invalid_transaction_state(
                    "ALTER TABLE requires data_change to be false",
                )
                .into());
            }
        }
        if self.local_state.is_blind_append && !self.common_state.data_change {
            return Err(KernelError::invalid_transaction_state(
                "blind append requires data_change to be true",
            )
            .into());
        }
        if self.local_state.target_schema.is_some() && self.local_state.schema_changes.is_some() {
            return Err(KernelError::invalid_transaction_state(
                "with_schema cannot be combined with incremental schema changes",
            )
            .into());
        }
        if self.local_state.is_blind_append && self.local_state.has_schema_changes() {
            return Err(KernelError::invalid_transaction_state(
                "blind append cannot include schema changes",
            )
            .into());
        }
        if self.local_state.is_blind_append && self.local_state.has_property_changes() {
            return Err(KernelError::invalid_transaction_state(
                "blind append cannot include property changes",
            )
            .into());
        }
        validate_properties_removed_keys(&self.local_state.properties_removed)?;
        // Overlap check needs canonical add keys (`DELTA.checkpointInterval` vs remove of
        // `delta.checkpointInterval`).
        let property_adds =
            validate_and_canonicalize_properties_added(&self.local_state.properties_added)?;
        validate_properties_added_removed_no_overlap(
            &property_adds.properties,
            &self.local_state.properties_removed,
        )?;

        let removals = validate_unique_domains(
            self.local_state
                .domain_metadata_removals
                .iter()
                .map(String::as_str),
            |domain| {
                KernelError::invalid_transaction_state(format!(
                    "domain metadata '{domain}' is removed more than once"
                ))
            },
        )?;
        for metadata in &self.common_state.domain_metadata_additions {
            let domain = metadata.domain();
            if removals.contains(domain) {
                return Err(KernelError::invalid_transaction_state(format!(
                    "domain metadata '{domain}' cannot be added and removed in one transaction"
                ))
                .into());
            }
        }
        // Duplicate additions are validated by the shared builder state.
        self.common_state.validate()?;
        // Retention checks do not need the engine; reject before I/O. Retention is checked only
        // when a retention key is being set (Spark parity).
        validate_retention_for_property_adds(
            self.local_state
                .snapshot
                .table_configuration()
                .metadata()
                .configuration(),
            &property_adds.properties,
        )?;
        Ok(property_adds)
    }
}

/// Canonicalized property additions and the features requested through `delta.feature.*` signals.
struct ValidatedPropertyAdds {
    properties: HashMap<String, String>,
    feature_signals: Vec<TableFeature>,
}

fn try_new_update_table<MODE: ExecutionMode>(
    builder: UpdateTableTransactionBuilder<MODE>,
    committer: Box<dyn Committer>,
    engine: &dyn Engine,
    property_adds: ValidatedPropertyAdds,
) -> Result<Transaction<UpdateTable, MODE>> {
    let ValidatedPropertyAdds {
        properties: validated_properties_added,
        feature_signals,
    } = property_adds;
    let TransactionBuilder {
        common_state,
        local_state,
        _mode: _,
    } = builder;
    let UpdateTableBuilderState {
        snapshot: read_snapshot,
        operation,
        schema_changes,
        target_schema,
        properties_added: _,
        properties_removed,
        domain_metadata_removals,
        is_blind_append,
    } = local_state;

    // important! before writing to the table we must check it is supported
    read_snapshot
        .table_configuration()
        .ensure_operation_supported(Operation::Write)?;

    // TODO(#3223): Strip generation expressions on metadata updates when the pre-update protocol
    // did not support generated columns, so a protocol upgrade cannot activate previously ignored
    // formulas.

    // TODO(#3240): Validate that delta.enableRowTracking=true has the required protocol support
    // and materialized column-name properties. Materialized names must be distinct and must not
    // collide with physical data columns.

    // Read clustering columns from snapshot (returns None if clustering not enabled)
    let clustering_columns = read_snapshot
        .reader()
        .get_physical_clustering_columns(engine)?;

    let commit_timestamp = current_time_ms()?;

    let span = tracing::info_span!(
        "txn",
        path = %read_snapshot.table_root(),
        read_version = read_snapshot.version(),
    );

    let read_table_config = read_snapshot.table_configuration().clone();

    validate_iceberg_compat_if_needed(
        &read_table_config,
        &V2_VALIDATOR,
        IcebergCompatValidationContext::Write,
    )?;

    validate_iceberg_compat_if_needed(
        &read_table_config,
        &V3_VALIDATOR,
        IcebergCompatValidationContext::Write,
    )?;

    let is_alter = operation == UpdateTableOperation::AlterTable;
    // Converting a path-based table to catalogManaged needs an UpgradeToCatalogManaged commit,
    // which Kernel does not emit yet.
    if feature_signals.contains(&TableFeature::CatalogManaged) {
        return Err(KernelError::unsupported(
            "catalogManaged feature signals are not supported on existing tables",
        )
        .into());
    }
    // The proposed metadata and schema are validated together with the prepared protocol below,
    // so a schema change can rely on features this transaction adds. `validate` already rejects
    // combining incremental schema changes with a target schema.
    let has_incremental_schema_changes = schema_changes.is_some();
    let has_target_schema = target_schema.is_some();
    let (metadata, schema) = match (schema_changes, target_schema) {
        (Some(changes), _) => apply_schema_changes(&read_table_config, changes)?,
        (None, Some(target)) => {
            apply_target_schema(&read_table_config, &target, clustering_columns.as_deref())?
        }
        (None, None) => (
            read_table_config.metadata().clone(),
            read_table_config.logical_schema(),
        ),
    };
    // ALTER TABLE always emits Metadata. A data operation emits it for a target schema only if
    // the schema changes.
    let has_target_schema_changes = has_target_schema
        && (is_alter || !schemas_identical(&read_table_config.logical_schema(), &schema));
    let has_schema_changes = has_incremental_schema_changes || has_target_schema_changes;
    // Feature selection sees every requested add, so repeating the SET of a dormant property can
    // still add the feature it requires.
    let has_requested_adds = !validated_properties_added.is_empty();
    // ALTER TABLE always keeps requested adds (Spark always rewrites Metadata for SET
    // TBLPROPERTIES). Data operations drop identical values so Metadata is emitted only when
    // a value actually changes.
    let properties_added = if is_alter {
        validated_properties_added
    } else {
        filter_out_unchanged_properties(metadata.configuration(), validated_properties_added)
    };
    let has_property_adds = !properties_added.is_empty();
    // ALTER TABLE always keeps requested removals (Spark always rewrites Metadata for UNSET
    // TBLPROPERTIES). Data operations drop absent keys so Metadata is emitted only when a key
    // actually exists.
    let properties_removed = if properties_removed.is_empty() || is_alter {
        properties_removed
    } else {
        filter_absent_property_removals(metadata.configuration(), properties_removed)
    };
    let has_property_removes = !properties_removed.is_empty();
    let mut should_emit_metadata = has_schema_changes || has_property_adds || has_property_removes;
    let metadata = apply_table_property_changes(metadata, properties_added, properties_removed);

    // Feature enablement may upgrade the protocol and apply metadata side effects. Plain data
    // writes skip it so they never touch the protocol.
    let mut should_emit_protocol = false;
    let effective_table_config = if has_schema_changes
        || has_requested_adds
        || has_property_removes
        || !feature_signals.is_empty()
    {
        let protocol_prep =
            prepare_protocol_for_update(&read_table_config, metadata, schema, &feature_signals)?;
        should_emit_metadata |= protocol_prep.metadata_side_effects;
        should_emit_protocol = protocol_prep.should_emit_protocol;
        if should_emit_protocol {
            should_emit_metadata = true;
        }
        protocol_prep.table_config
    } else {
        read_table_config
    };
    if operation == UpdateTableOperation::AlterTable && !should_emit_metadata {
        return Err(KernelError::invalid_transaction_state(
            "ALTER TABLE requires at least one table change",
        )
        .into());
    }

    Ok(Transaction {
        read_snapshot_opt: Some(read_snapshot),
        should_emit_metadata,
        should_emit_protocol,
        user_domain_removals: domain_metadata_removals,
        is_blind_append,
        physical_clustering_columns: clustering_columns,
        ..Transaction::new(
            common_state,
            effective_table_config,
            committer,
            operation.into(),
            span,
            commit_timestamp,
        )
    })
}

fn apply_schema_changes(
    table_config: &TableConfiguration,
    changes: Vec<SchemaOperation>,
) -> Result<(Metadata, SchemaRef)> {
    validate_schema_change_supported(table_config)?;
    evolve_metadata(table_config, changes)
}

/// Applies a complete target schema from `with_schema` and returns the evolved metadata and
/// logical schema. The supported target changes need no new table features, so the result is
/// already validated against the current protocol. `physical_clustering_columns` are the physical
/// paths of the clustering columns, if the table has any.
fn apply_target_schema(
    table_config: &TableConfiguration,
    target: &SchemaRef,
    physical_clustering_columns: Option<&[ColumnName]>,
) -> Result<(Metadata, SchemaRef)> {
    validate_schema_change_supported(table_config)?;
    let evolved = evolve_to_target_schema(table_config, target, physical_clustering_columns)?;
    Ok((evolved.metadata().clone(), evolved.logical_schema()))
}

fn validate_schema_change_supported(table_config: &TableConfiguration) -> Result<()> {
    let unsupported_iceberg_compat = [TableFeature::IcebergCompatV2, TableFeature::IcebergCompatV3]
        .into_iter()
        .find(|feature| table_config.is_feature_enabled(feature));
    if let Some(feature) = unsupported_iceberg_compat {
        return Err(Error::Kernel(KernelError::unsupported(format!(
            "Schema changes are not yet supported on tables with {feature} enabled"
        ))));
    }
    if table_config.is_feature_enabled(&TableFeature::AllowColumnDefaults) {
        return Err(Error::Kernel(KernelError::unsupported(
            "Schema changes are not yet supported on tables with allowColumnDefaults enabled",
        )));
    }
    if table_config.is_feature_supported(&TableFeature::GeneratedColumns)
        && table_config.has_generation_expressions()
    {
        return Err(KernelError::unsupported(
            "Schema changes are not yet supported on tables with generated columns",
        )
        .into());
    }
    Ok(())
}

/// Drops entries from `new_properties` that already match `current` exactly.
///
/// Used for data operations so Metadata is emitted only when a value actually changes. ALTER TABLE
/// keeps requested adds even when unchanged.
fn filter_out_unchanged_properties(
    current: &HashMap<String, String>,
    new_properties: HashMap<String, String>,
) -> HashMap<String, String> {
    new_properties
        .into_iter()
        .filter(|(key, value)| current.get(key) != Some(value))
        .collect()
}

/// Drops removal keys that are not present in `current`.
///
/// Used for data operations so Metadata is emitted only when a key actually exists. ALTER TABLE
/// keeps requested removals even when the key is already absent.
fn filter_absent_property_removals(
    current: &HashMap<String, String>,
    properties_removed: HashSet<String>,
) -> HashSet<String> {
    properties_removed
        .into_iter()
        .filter(|key| current.contains_key(key))
        .collect()
}

/// Applies already-validated property adds and removals to metadata.
///
/// Callers must validate/canonicalize adds and filter no-ops first. Adds and removes must not
/// overlap.
fn apply_table_property_changes(
    metadata: Metadata,
    properties_added: HashMap<String, String>,
    properties_removed: HashSet<String>,
) -> Metadata {
    let metadata = properties_added
        .into_iter()
        .fold(metadata, |metadata, (key, value)| {
            metadata.with_configuration_entry(key, value)
        });
    if properties_removed.is_empty() {
        metadata
    } else {
        metadata.with_configuration_keys_unset(properties_removed)
    }
}

/// Splits each add-batch into table properties and `delta.feature.*` signals, canonicalizes both
/// per batch, and merges batches in call order so a later call wins. Values are validated after
/// merging.
fn validate_and_canonicalize_properties_added(
    properties_added: &[Vec<(String, String)>],
) -> Result<ValidatedPropertyAdds> {
    let mut validated = HashMap::new();
    let mut feature_signals = HashMap::new();
    for batch in properties_added {
        let (signals, properties): (Vec<_>, Vec<_>) = batch
            .iter()
            .cloned()
            .partition(|(key, _)| is_table_feature_signal_key(key));
        feature_signals.extend(resolve_feature_signal_batch(signals, "UPDATE TABLE")?);
        validated.extend(canonicalize_property_batch_for_update(properties)?);
    }
    validate_property_values_for_update(&validated)?;
    Ok(ValidatedPropertyAdds {
        properties: validated,
        feature_signals: validate_feature_signal_values(feature_signals)?,
    })
}

fn validate_properties_removed_keys(properties_removed: &HashSet<String>) -> KernelResult<()> {
    if let Some(key) = properties_removed
        .iter()
        .find(|key| is_delta_property_key(key))
    {
        return Err(KernelError::unsupported(format!(
            "Unsetting '{DELTA_PROPERTY_PREFIX}' table properties is currently unsupported \
             (requested '{key}')"
        )));
    }
    Ok(())
}

fn validate_properties_added_removed_no_overlap(
    properties_added: &HashMap<String, String>,
    properties_removed: &HashSet<String>,
) -> KernelResult<()> {
    let mut overlapping: Vec<&str> = properties_removed
        .iter()
        .filter(|key| properties_added.contains_key(key.as_str()))
        .map(String::as_str)
        .collect();
    if overlapping.is_empty() {
        return Ok(());
    }
    overlapping.sort_unstable();
    Err(KernelError::invalid_transaction_state(format!(
        "Cannot set and unset the same table property in the same transaction. \
         Properties set and unset: {overlapping:?}"
    )))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;
    use rstest_reuse::{apply, template};
    use tempfile::TempDir;

    use crate::arrow::array::{ArrayRef, Int32Array, StringArray};
    use crate::arrow::datatypes::Schema as ArrowSchema;
    use crate::arrow::record_batch::RecordBatch;
    use crate::committer::{
        CommitMetadata, CommitResponse, Committer, FileSystemCommitter, PublishMetadata,
    };
    use crate::engine::arrow_conversion::TryIntoArrow;
    use crate::engine::arrow_data::ArrowEngineData;
    use crate::engine::sync::SyncEngine;
    use crate::engine_data::FilteredEngineData;
    #[cfg(feature = "adaptive-metadata-in-dev")]
    use crate::expressions::ColumnName;
    use crate::expressions::column_name;
    use crate::schema::{DataType, StructField, schema_ref};
    use crate::snapshot::Snapshot;
    use crate::table_configuration::TableConfiguration;
    use crate::table_features::TableFeature;
    use crate::table_properties::{
        DELETED_FILE_RETENTION_DURATION, ENABLE_ICEBERG_COMPAT_V2, ENABLE_ICEBERG_COMPAT_V3,
        LOG_RETENTION_DURATION,
    };
    use crate::transaction::create_table::create_table;
    use crate::transaction::test_utils::{
        FailingCommitter, TransactionTestHelper, test_all_txn_modes,
    };
    use crate::transaction::{CommitResult, SchemaOperation, Transaction, UpdateTableOperation};
    use crate::unit_test_utils::{
        assert_result_error_with_message, copy_test_table, load_test_table, test_schema_flat,
    };
    use crate::{
        Engine, Error, FileMeta, KernelError, KernelResult, KernelResultIterator, Result,
        SnapshotRef, Version,
    };

    /// Writes catalog-managed commits to the published log path so unit tests can create such
    /// tables without a real catalog.
    struct PublishingCatalogCommitter;

    impl Committer for PublishingCatalogCommitter {
        fn commit(
            &self,
            engine: &dyn Engine,
            actions: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
            commit_metadata: CommitMetadata,
        ) -> KernelResult<CommitResponse> {
            let path = commit_metadata.published_commit_path()?;
            let written_size =
                engine
                    .json_handler()
                    .write_json_file(&path, Box::new(actions), false)?;
            Ok(CommitResponse::Committed {
                file_meta: FileMeta::new(path, commit_metadata.in_commit_timestamp(), written_size),
            })
        }

        fn is_catalog_committer(&self) -> bool {
            true
        }

        fn publish(&self, _: &dyn Engine, _: PublishMetadata) -> KernelResult<()> {
            Ok(())
        }
    }

    #[rstest]
    #[case::write(UpdateTableOperation::Write)]
    #[case::delete(UpdateTableOperation::Delete)]
    #[case::custom(UpdateTableOperation::Custom("vendor.write".to_string()))]
    fn builder_collects_existing_table_transaction_intent(
        #[case] operation: UpdateTableOperation,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(
                operation.clone(),
                "test-engine",
                operation != UpdateTableOperation::AlterTable,
            )
            .with_operation_parameters([("mode", Some("Append"))])
            .with_operation_metrics([("numFiles", Some("3"))])
            .with_transaction_id("app", 7)
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert_eq!(transaction.operation, operation.into());
        assert_eq!(transaction.engine_info, "test-engine");
        assert_eq!(
            transaction.operation_parameters.as_ref().unwrap()["mode"].as_deref(),
            Some("Append")
        );
        assert_eq!(
            transaction.operation_metrics.as_ref().unwrap()["numFiles"].as_deref(),
            Some("3")
        );
        assert_eq!(transaction.set_transactions[0].app_id, "app");
        assert_eq!(transaction.set_transactions[0].version, 7);
        assert_eq!(
            transaction.set_transactions[0].last_updated,
            Some(transaction.commit_timestamp)
        );
        assert!(transaction.data_change);
        Ok(())
    }

    #[test]
    fn replacement_setters_use_the_last_value_and_empty_correlation_clears() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::Delete, "second-engine", true)
            .with_correlation_id("first-correlation")
            .with_correlation_id("")
            .with_operation_parameters([("first", Some("value"))])
            .with_operation_parameters([("second", Some("value"))])
            .with_operation_metrics([("first", Some("value"))])
            .with_operation_metrics([("second", Some("value"))])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert_eq!(transaction.operation, UpdateTableOperation::Delete.into());
        assert_eq!(transaction.engine_info, "second-engine");
        assert!(transaction.correlation_id.is_none());
        let parameters = transaction.operation_parameters.as_ref().unwrap();
        assert_eq!(parameters.len(), 1);
        assert_eq!(parameters["second"].as_deref(), Some("value"));
        let metrics = transaction.operation_metrics.as_ref().unwrap();
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics["second"].as_deref(), Some("value"));
        assert!(transaction.data_change);
        Ok(())
    }

    #[test]
    fn builder_debug_summarizes_intent() -> Result<()> {
        let (_engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let debug = format!(
            "{:?}",
            snapshot
                .update_table(UpdateTableOperation::Write, "test-engine", true)
                .add_column(StructField::nullable("new_column", DataType::STRING))
        );

        assert!(debug.contains("UpdateTableTransactionBuilder"));
        assert!(debug.contains("operation: Write"));
        assert!(debug.contains("schema_change_count: 1"));
        Ok(())
    }

    #[test]
    fn builder_applies_optional_transaction_intent() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let commit_info_schema = schema_ref! { nullable "tag": STRING };
        let arrow_schema: ArrowSchema = commit_info_schema
            .as_ref()
            .try_into_arrow()
            .map_err(KernelError::from)?;
        let commit_info = Box::new(ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(arrow_schema),
                vec![Arc::new(StringArray::from(vec![Some("value")]))],
            )
            .map_err(KernelError::from)?,
        ));
        let mut transaction = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", false)
            .with_commit_info(commit_info, commit_info_schema)
            .with_correlation_id("correlation-id")
            .with_schema_changes([SchemaOperation::add_column(
                None,
                StructField::nullable("new_column", DataType::STRING),
            )])
            .expect("non-empty schema changes must be accepted by the setter")
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        transaction.ack_column_defaults();
        transaction.ack_row_tracking_preservation();
        transaction = transaction.with_row_tracking_high_water_mark(17)?;

        assert_eq!(
            transaction.correlation_id.as_deref(),
            Some("correlation-id")
        );
        assert!(!transaction.data_change);
        assert!(transaction.column_defaults_acknowledged);
        assert!(transaction.row_tracking_preservation_acknowledged);
        assert_eq!(transaction.provided_row_tracking_high_water_mark, Some(17));
        assert!(transaction.engine_commit_info.is_some());
        assert!(transaction.user_domain_removals.is_empty());
        Ok(())
    }

    #[rstest]
    #[case(0)]
    #[case(2)]
    fn builder_rejects_non_single_row_commit_info(#[case] row_count: usize) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let commit_info_schema = schema_ref! { nullable "tag": STRING };
        let arrow_schema: ArrowSchema = commit_info_schema
            .as_ref()
            .try_into_arrow()
            .map_err(KernelError::from)?;
        let commit_info = Box::new(ArrowEngineData::new(
            RecordBatch::try_new(
                Arc::new(arrow_schema),
                vec![Arc::new(StringArray::from(vec![Some("value"); row_count]))],
            )
            .map_err(KernelError::from)?,
        ));

        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_commit_info(commit_info, commit_info_schema)
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Connector commit info must contain exactly one row"),
            "{error}"
        );
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn builder_collects_nested_schema_intent() -> Result<()> {
        let (_engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let builder = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column_at(
                ColumnName::new(["parent"]),
                StructField::nullable("child", DataType::STRING),
            );

        assert_eq!(
            builder.local_state.schema_changes.as_ref().unwrap().len(),
            1
        );
        Ok(())
    }

    #[test]
    fn alter_table_operation_uses_unified_builder() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column(StructField::nullable("new_column", DataType::STRING))
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert_eq!(
            transaction.operation,
            UpdateTableOperation::AlterTable.into()
        );
        assert!(transaction.should_emit_metadata);
        assert!(
            transaction
                .effective_table_config
                .logical_schema()
                .contains("new_column")
        );
        Ok(())
    }

    #[test]
    fn custom_operation_with_schema_change_uses_behavioral_validation() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(
                UpdateTableOperation::Custom("vendor schema write".to_string()),
                "test-engine",
                true,
            )
            .add_column(StructField::nullable("new_column", DataType::STRING))
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(transaction.should_emit_metadata);
        Ok(())
    }

    #[rstest]
    fn custom_operation_rejects_reserved_known_name(
        #[values("ALTER TABLE", "REORG", "LIQUID TAGGING", "Deletion Vector Tombstones")]
        operation: &str,
        #[values(false, true)] data_change: bool,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(
                UpdateTableOperation::Custom(operation.to_string()),
                "test-engine",
                data_change,
            )
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(
            matches!(&error, Error::Kernel(KernelError::InvalidTransactionState(message))
            if message == &format!("custom operation name '{operation}' is reserved"))
        );
        Ok(())
    }

    #[test]
    fn alter_table_requires_table_changes() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("requires at least one table change")
        );
        Ok(())
    }

    #[test]
    fn alter_table_accepts_property_only_changes() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("app.owner", "kernel")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(transaction.should_emit_metadata);
        assert_eq!(
            transaction
                .effective_table_config
                .metadata()
                .configuration()
                .get("app.owner")
                .map(String::as_str),
            Some("kernel")
        );
        Ok(())
    }

    #[rstest]
    #[case::user_property("app.owner", "kernel", "app.owner")]
    #[case::canonical_delta("delta.checkpointInterval", "42", "delta.checkpointInterval")]
    #[case::case_insensitive_delta(
        "DELTA.enableExpiredLogCleanup",
        "false",
        "delta.enableExpiredLogCleanup"
    )]
    #[case::compression_codec(
        "delta.parquet.compression.codec",
        "zstd",
        "delta.parquet.compression.codec"
    )]
    #[case::set_transaction_retention(
        "delta.setTransactionRetentionDuration",
        "interval 1 days",
        "delta.setTransactionRetentionDuration"
    )]
    #[case::parquet_format_version(
        "delta.parquet.format.version",
        "2.12.0",
        "delta.parquet.format.version"
    )]
    fn with_table_properties_added_accepts_allowed_keys(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected_key: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_added([(key, value)])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        let after = transaction
            .effective_table_config
            .metadata()
            .configuration();
        assert!(transaction.should_emit_metadata);
        assert_eq!(after.get(expected_key).map(String::as_str), Some(value));
        Ok(())
    }

    #[test]
    fn with_table_properties_added_skips_identical_values_on_write() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([("app.owner", "kernel"), ("app.team", "delta")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let unchanged = snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_added([("app.owner", "kernel")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        assert!(!unchanged.should_emit_metadata);

        let alter_unchanged = snapshot
            .clone()
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("app.owner", "kernel")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        assert!(alter_unchanged.should_emit_metadata);
        assert_eq!(
            alter_unchanged
                .effective_table_config
                .metadata()
                .configuration()
                .get("app.owner")
                .map(String::as_str),
            Some("kernel")
        );

        let mixed = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_added([("app.owner", "kernel"), ("app.region", "eu")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        let after = mixed.effective_table_config.metadata().configuration();
        assert!(mixed.should_emit_metadata);
        assert_eq!(after.get("app.owner").map(String::as_str), Some("kernel"));
        assert_eq!(after.get("app.team").map(String::as_str), Some("delta"));
        assert_eq!(after.get("app.region").map(String::as_str), Some("eu"));
        Ok(())
    }

    #[test]
    fn with_table_properties_added_later_call_wins_case_variants() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_added([("DELTA.checkpointInterval", "1")])
            .with_table_properties_added([("delta.checkpointInterval", "42")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        let after = transaction
            .effective_table_config
            .metadata()
            .configuration();
        assert_eq!(
            after.get("delta.checkpointInterval").map(String::as_str),
            Some("42")
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_added_rejects_conflicting_spellings_in_same_request() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_added([
                ("DELTA.checkpointInterval", "1"),
                ("delta.checkpointInterval", "42"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("Conflicting spellings of table property"),
            "error={error}"
        );
        Ok(())
    }

    /// Duplicate feature signals in one call must be rejected rather than silently collapsed into
    /// the signal map (where the last spelling would win).
    #[test]
    fn with_table_properties_added_rejects_duplicate_feature_signals_in_same_request() -> Result<()>
    {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([
                ("delta.feature.deletionVectors", "invalid"),
                ("DELTA.feature.deletionVectors", "supported"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(result, "Conflicting spellings of feature signal");
        Ok(())
    }

    #[test]
    fn with_table_properties_removed_matches_ordinary_keys_case_sensitively() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("app.owner", "kernel")])
            .with_table_properties_removed(["App.Owner"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert_eq!(
            transaction
                .effective_table_config
                .metadata()
                .configuration()
                .get("app.owner")
                .map(String::as_str),
            Some("kernel")
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_removed_missing_key_still_emits_metadata_on_alter() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_removed(["app.missing"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(transaction.should_emit_metadata);
        assert!(
            !transaction
                .effective_table_config
                .metadata()
                .configuration()
                .contains_key("app.missing")
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_removed_skips_absent_keys_on_write() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([("app.owner", "kernel"), ("app.team", "delta")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let absent_only = snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_removed(["app.missing"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        assert!(!absent_only.should_emit_metadata);

        let present = snapshot
            .clone()
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_removed(["app.owner"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        assert!(present.should_emit_metadata);
        assert!(
            !present
                .effective_table_config
                .metadata()
                .configuration()
                .contains_key("app.owner")
        );
        assert_eq!(
            present
                .effective_table_config
                .metadata()
                .configuration()
                .get("app.team")
                .map(String::as_str),
            Some("delta")
        );

        let mixed = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_table_properties_removed(["app.owner", "app.missing"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        assert!(mixed.should_emit_metadata);
        assert!(
            !mixed
                .effective_table_config
                .metadata()
                .configuration()
                .contains_key("app.owner")
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_removed_accumulates_across_calls() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([
                ("app.owner", "kernel"),
                ("app.team", "delta"),
                ("app.region", "eu"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_removed(["app.owner"])
            .with_table_properties_removed(["app.team"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        let after = transaction
            .effective_table_config
            .metadata()
            .configuration();
        assert!(transaction.should_emit_metadata);
        assert!(!after.contains_key("app.owner"));
        assert!(!after.contains_key("app.team"));
        assert_eq!(after.get("app.region").map(String::as_str), Some("eu"));
        Ok(())
    }

    #[test]
    fn with_table_properties_removed_rejects_overlap_with_later_add_batch() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_removed(["app.owner"])
            .with_table_properties_added([("app.region", "eu")])
            .with_table_properties_added([("app.owner", "kernel")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::InvalidTransactionState(message))
            if message.contains("Cannot set and unset the same table property")
        ));
        Ok(())
    }

    #[test]
    fn with_table_properties_removed_applies_alongside_schema_change() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([("app.owner", "kernel")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column(StructField::nullable("new_column", DataType::STRING))
            .with_table_properties_removed(["app.owner"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(transaction.should_emit_metadata);
        assert!(
            !transaction
                .effective_table_config
                .metadata()
                .configuration()
                .contains_key("app.owner")
        );
        assert!(
            transaction
                .effective_table_config
                .logical_schema()
                .field("new_column")
                .is_some()
        );
        Ok(())
    }

    #[test]
    fn blind_append_rejects_property_removals() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_blind_append()
            .with_table_properties_removed(["app.owner"])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(matches!(
            &error,
            Error::Kernel(KernelError::InvalidTransactionState(message))
            if message == "blind append cannot include property changes"
        ));
        Ok(())
    }

    #[rstest]
    #[case::unknown_delta("delta.unknownProperty", "true", "Unknown configuration key")]
    #[case::check_constraint(
        "delta.constraints.positive_id",
        "id > 0",
        "Cannot modify the table property"
    )]
    #[case::malformed_interval(
        "delta.checkpointInterval",
        "not-a-number",
        "Invalid value 'not-a-number' for table property"
    )]
    #[case::malformed_bool(
        "delta.enableExpiredLogCleanup",
        "yes",
        "Invalid value 'yes' for table property"
    )]
    fn with_table_properties_added_rejects_via_registry(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(key, value)])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(
            error.to_string().contains(expected),
            "error={error}, expected={expected}"
        );
        Ok(())
    }

    // Columns: initial support, initial property, requested property, then the expected support,
    // enablement, and whether the commit changes the protocol.
    #[rstest]
    #[case::add_support(false, None, true, true, true, true)]
    #[case::false_without_support(false, None, false, false, false, false)]
    #[case::stored_false_to_true(false, Some(false), true, true, true, true)]
    #[case::activate_unset(true, None, true, true, true, false)]
    #[case::activate_false(true, Some(false), true, true, true, false)]
    #[case::disable_keeps_support(true, Some(true), false, true, false, false)]
    #[case::repeat_enabled(true, Some(true), true, true, true, false)]
    #[case::repeat_disabled(true, Some(false), false, true, false, false)]
    fn with_table_properties_added_applies_enablement_property_transitions(
        #[values(
            ("delta.enableChangeDataFeed", TableFeature::ChangeDataFeed),
            ("delta.enableDeletionVectors", TableFeature::DeletionVectors),
            ("delta.enableTypeWidening", TableFeature::TypeWidening)
        )]
        property: (&str, TableFeature),
        #[case] initial_support: bool,
        #[case] initial_property: Option<bool>,
        #[case] requested: bool,
        #[case] final_support: bool,
        #[case] final_enablement: bool,
        #[case] protocol_changed: bool,
    ) -> Result<()> {
        let (key, feature) = property;
        // GIVEN: a table created in the initial state, with a support signal when the stored
        // property alone does not add support
        let mut create_properties = Vec::new();
        if initial_support && initial_property != Some(true) {
            create_properties.push((format!("delta.feature.{feature}"), "supported".to_string()));
        }
        if let Some(value) = initial_property {
            create_properties.push((key.to_string(), value.to_string()));
        }
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties(create_properties)
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();
        let property_value =
            |config: &TableConfiguration| config.metadata().configuration().get(key).cloned();
        let initial = snapshot.table_configuration();
        assert_eq!(initial.is_feature_supported(&feature), initial_support);
        assert_eq!(
            property_value(initial),
            initial_property.map(|value| value.to_string())
        );

        // WHEN: ALTER TABLE sets the property
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(key, requested.to_string())])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        // THEN: support only grows, the property decides enablement, and Protocol changes only
        // when support was added
        let config = &transaction.effective_table_config;
        assert_eq!(property_value(config), Some(requested.to_string()));
        assert_eq!(config.is_feature_supported(&feature), final_support);
        assert_eq!(config.is_feature_enabled(&feature), final_enablement);
        assert_eq!(transaction.should_emit_protocol, protocol_changed);
        Ok(())
    }

    #[test]
    fn with_table_properties_added_applies_v2_checkpoint_policy_side_effects() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.checkpointPolicy", "v2")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(transaction.should_emit_metadata);
        assert!(transaction.should_emit_protocol);
        assert!(
            transaction
                .effective_table_config
                .is_feature_supported(&TableFeature::V2Checkpoint)
        );
        Ok(())
    }

    #[rstest]
    #[case::row_tracking(
        &[("delta.enableRowTracking", "true")],
        "delta.enableRowTracking",
        "row tracking"
    )]
    #[case::iceberg_compat_v2(
        &[("delta.enableIcebergCompatV2", "true"), ("delta.columnMapping.mode", "name")],
        "delta.enableIcebergCompatV2",
        "IcebergCompatV2"
    )]
    fn with_table_properties_added_rejects_disabling_feature_on_existing_table(
        #[case] create_properties: &[(&str, &str)],
        #[case] key: &str,
        #[case] expected: &str,
    ) -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties(create_properties.iter().copied())
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(key, "false")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(
            result,
            &format!("Enabling or disabling {expected} on an existing table is not supported"),
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_added_rejects_deletion_vectors_on_iceberg_compat_v2_table()
    -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([
                ("delta.enableIcebergCompatV2", "true"),
                ("delta.columnMapping.mode", "name"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();
        let error = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.enableDeletionVectors", "true")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot be enabled together with"),
            "error={error}"
        );
        Ok(())
    }

    #[rstest]
    #[case::column_mapping_name(
        "delta.columnMapping.mode",
        "name",
        "Changing column mapping mode on an existing table"
    )]
    #[case::column_mapping_id(
        "delta.columnMapping.mode",
        "id",
        "Changing column mapping mode on an existing table"
    )]
    #[case::row_tracking_property("delta.enableRowTracking", "true", "row tracking")]
    #[case::row_tracking_signal("delta.feature.rowTracking", "supported", "row tracking")]
    #[case::iceberg_compat_v1("delta.enableIcebergCompatV1", "true", "IcebergCompatV1")]
    #[case::iceberg_compat_v2("delta.enableIcebergCompatV2", "true", "IcebergCompatV2")]
    #[case::iceberg_compat_v3("delta.enableIcebergCompatV3", "true", "IcebergCompatV3")]
    #[case::iceberg_compat_v2_signal(
        "delta.feature.icebergCompatV2",
        "supported",
        "IcebergCompatV2"
    )]
    #[case::iceberg_compat_v3_signal(
        "delta.feature.icebergCompatV3",
        "supported",
        "IcebergCompatV3"
    )]
    #[case::writer_compat_v1(
        "delta.enableIcebergWriterCompatV1",
        "true",
        "Enabling or disabling Iceberg writer compatibility"
    )]
    #[case::writer_compat_v3(
        "delta.enableIcebergWriterCompatV3",
        "true",
        "Enabling or disabling Iceberg writer compatibility"
    )]
    #[case::iceberg_uniform_without_compat(
        "delta.universalFormat.enabledFormats",
        "iceberg",
        "enable iceberg uniform format"
    )]
    #[case::hudi_uniform(
        "delta.universalFormat.enabledFormats",
        "hudi",
        "'hudi' universal format on an existing table is not supported"
    )]
    fn with_table_properties_added_rejects_unsupported_existing_table_change(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(key, value)])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(result, expected);
        Ok(())
    }

    #[rstest]
    #[case::change_data_feed("delta.feature.changeDataFeed", TableFeature::ChangeDataFeed)]
    #[case::deletion_vectors("delta.feature.deletionVectors", TableFeature::DeletionVectors)]
    #[case::type_widening("delta.feature.typeWidening", TableFeature::TypeWidening)]
    #[case::timestamp_ntz("delta.feature.timestampNtz", TableFeature::TimestampWithoutTimezone)]
    #[case::mixed_case("DELTA.FEATURE.DeletionVectors", TableFeature::DeletionVectors)]
    fn with_table_properties_added_accepts_feature_signal_and_upgrades_protocol(
        #[case] key: &str,
        #[case] feature: TableFeature,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(key, "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(transaction.should_emit_protocol);
        assert!(
            transaction
                .effective_table_config
                .is_feature_supported(&feature)
        );
        assert!(
            !transaction
                .effective_table_config
                .metadata()
                .configuration()
                .keys()
                .any(|k| k.to_ascii_lowercase().starts_with("delta.feature.")),
            "feature signals must not be written to table properties"
        );
        Ok(())
    }

    #[test]
    fn later_feature_signal_call_overrides_earlier_call_across_spellings() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.feature.deletionVectors", "enabled")])
            .with_table_properties_added([("DELTA.feature.deletionVectors", "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(
            transaction
                .effective_table_config
                .is_feature_supported(&TableFeature::DeletionVectors)
        );
        Ok(())
    }

    #[rstest]
    #[case::non_supported_value(
        "delta.feature.deletionVectors",
        "enabled",
        "table feature deletionVectors to be \"supported\", but got \"enabled\""
    )]
    #[case::unknown_feature("delta.feature.notAFeature", "supported", "Enabling feature")]
    #[case::not_allowlisted("delta.feature.identityColumns", "supported", "during UPDATE TABLE")]
    #[case::clustering("delta.feature.clustering", "supported", "during UPDATE TABLE")]
    #[case::row_tracking("delta.feature.rowTracking", "supported", "row tracking")]
    fn with_table_properties_added_rejects_feature_signal(
        #[case] key: &str,
        #[case] value: &str,
        #[case] expected: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(key, value)])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(result, expected);
        Ok(())
    }

    #[test]
    fn alter_table_feature_signal_for_already_enabled_feature_is_rejected_as_no_op() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-with-dv-small")?;
        assert!(
            snapshot
                .table_configuration()
                .is_feature_supported(&TableFeature::DeletionVectors)
        );
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.feature.deletionVectors", "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(result, "ALTER TABLE requires at least one table change");
        Ok(())
    }

    #[test]
    fn variant_shredding_signal_alone_adds_variant_type() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.feature.variantShredding", "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        let config = &transaction.effective_table_config;
        assert!(config.is_feature_supported(&TableFeature::VariantShredding));
        assert!(config.is_feature_supported(&TableFeature::VariantType));
        // Support alone does not enable shredded writes: that takes the flag.
        assert!(!config.is_feature_enabled(&TableFeature::VariantShredding));
        Ok(())
    }

    #[test]
    fn catalog_managed_signal_is_rejected_on_catalog_managed_table() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([("delta.feature.catalogManaged", "supported")])
            .build(engine.as_ref(), Box::new(PublishingCatalogCommitter))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.feature.catalogManaged", "supported")])
            .build(engine.as_ref(), Box::new(PublishingCatalogCommitter));
        assert_result_error_with_message(
            result,
            "catalogManaged feature signals are not supported on existing tables",
        );
        Ok(())
    }

    #[test]
    fn alter_table_with_only_a_signal_for_a_supported_feature_has_no_change() -> Result<()> {
        // GIVEN: a writer-version-2 table, which already supports appendOnly
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        assert!(
            snapshot
                .table_configuration()
                .is_feature_supported(&TableFeature::AppendOnly)
        );

        // WHEN / THEN: an ALTER TABLE whose only change is that feature's signal changes nothing
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.feature.appendOnly", "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(result, "ALTER TABLE requires at least one table change");
        Ok(())
    }

    #[test]
    fn blind_append_rejects_feature_signals() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_blind_append()
            .with_table_properties_added([("delta.feature.deletionVectors", "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        let Error::Kernel(error) = &error else {
            panic!("expected a kernel error, got {error:?}");
        };
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidTransactionState(message)
            if message == "blind append cannot include property changes"
        ));
        Ok(())
    }

    #[test]
    fn with_table_properties_added_enables_variant_shredding_ga() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.enableVariantShredding", "true")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        let config = &transaction.effective_table_config;
        assert!(config.is_feature_supported(&TableFeature::VariantShredding));
        assert!(config.is_feature_supported(&TableFeature::VariantType));
        assert!(!config.is_feature_supported(&TableFeature::VariantShreddingPreview));
        assert!(config.is_feature_enabled(&TableFeature::VariantShredding));
        Ok(())
    }

    /// Enables in-commit timestamps on `snapshot` with an ALTER TABLE transaction.
    fn enable_ict(
        snapshot: SnapshotRef,
        engine: &dyn Engine,
        committer: Box<dyn Committer>,
    ) -> Result<Transaction> {
        snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.enableInCommitTimestamps", "true")])
            .build(engine, committer)
    }

    /// Asserts that `snapshot` and a snapshot reloaded from the log both stamp ICT enablement at
    /// `version` with the commit's own in-commit timestamp, and returns that timestamp.
    fn assert_ict_enabled_at(
        snapshot: &SnapshotRef,
        engine: &dyn Engine,
        version: Version,
    ) -> Result<i64> {
        let reloaded = Snapshot::builder_for(snapshot.table_root().clone()).build(engine)?;
        assert_eq!(reloaded.version(), version);
        let props = reloaded.table_properties();
        assert_eq!(props.in_commit_timestamp_enablement_version, Some(version));
        let commit_ict = reloaded
            .reader()
            .get_in_commit_timestamp(engine)?
            .expect("the enablement commit should carry an in-commit timestamp");
        assert_eq!(
            props.in_commit_timestamp_enablement_timestamp,
            Some(commit_ict)
        );
        assert_eq!(snapshot.table_properties(), props);
        Ok(commit_ict)
    }

    #[test]
    fn alter_table_enabling_ict_retried_with_returned_transaction_stamps_the_commit() -> Result<()>
    {
        // GIVEN: a table without in-commit timestamps and a committer whose first submission
        // fails with a retryable IO error
        let (table_root, _tempdir) = copy_test_table("table-without-dv-small")?;
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
        let read_version = snapshot.version();
        let transaction = enable_ict(
            snapshot,
            &engine,
            Box::new(FailingCommitter::io(false).succeed_on_retry()),
        )?;

        // WHEN: the first submission fails and the returned transaction is committed again
        let CommitResult::Retryable(retryable) = transaction.commit(&engine)? else {
            panic!("the first submission should be retryable");
        };
        let committed = retryable
            .transaction
            .commit(&engine)?
            .unwrap_post_commit_snapshot();

        // THEN: the retried commit is the enablement commit, and the log and the returned
        // snapshot agree on its stamp
        assert_ict_enabled_at(&committed, &engine, read_version + 1)?;
        Ok(())
    }

    #[test]
    fn alter_table_enabling_ict_after_conflict_rebuilds_from_a_fresh_snapshot() -> Result<()> {
        // GIVEN: a transaction that enables ICT, and another writer that commits first
        let (table_root, _tempdir) = copy_test_table("table-without-dv-small")?;
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root.clone()).build(&engine)?;
        let read_version = snapshot.version();
        let transaction = enable_ict(
            snapshot.clone(),
            &engine,
            Box::new(FileSystemCommitter::new()),
        )?;
        snapshot
            .update_table(UpdateTableOperation::AlterTable, "other-engine", false)
            .with_table_properties_added([("user.key", "value")])
            .build(&engine, Box::new(FileSystemCommitter::new()))?
            .commit(&engine)?
            .unwrap_committed();

        // WHEN: the stale transaction conflicts and the writer rebuilds from a fresh snapshot
        let CommitResult::Conflicted(conflicted) = transaction.commit(&engine)? else {
            panic!("the stale transaction should conflict");
        };
        assert_eq!(conflicted.conflict_version(), read_version + 1);
        let fresh = Snapshot::builder_for(table_root).build(&engine)?;
        let previous_commit_time = fresh.latest_commit_file_storage_modification_time(&engine)?;
        let committed = enable_ict(fresh, &engine, Box::new(FileSystemCommitter::new()))?
            .commit(&engine)?
            .unwrap_post_commit_snapshot();

        // THEN: enablement is stamped at the rebuilt commit, after the other writer's commit
        let commit_ict = assert_ict_enabled_at(&committed, &engine, read_version + 2)?;
        assert!(commit_ict > previous_commit_time);
        Ok(())
    }

    #[test]
    fn alter_table_adds_first_variant_column_with_variant_type_signal() -> Result<()> {
        let (table_root, _tempdir) = copy_test_table("table-without-dv-small")?;
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
        let read_version = snapshot.version();

        let committed = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column(StructField::nullable("v", DataType::unshredded_variant()))
            .with_table_properties_added([("delta.feature.variantType", "supported")])
            .build(&engine, Box::new(FileSystemCommitter::new()))?
            .commit(&engine)?
            .unwrap_post_commit_snapshot();

        assert_eq!(committed.version(), read_version + 1);
        let config = committed.table_configuration();
        assert!(config.is_feature_supported(&TableFeature::VariantType));
        assert_eq!(
            committed.schema().field("v").map(|field| field.data_type()),
            Some(&DataType::unshredded_variant())
        );
        Ok(())
    }

    #[test]
    fn alter_table_rejects_first_variant_column_without_variant_type_signal() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column(StructField::nullable("v", DataType::unshredded_variant()))
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(result, "required 'variantType' feature");
        Ok(())
    }

    #[rstest]
    #[case::repeated_set_adds_support(true)]
    #[case::plain_write_leaves_protocol(false)]
    fn data_write_with_repeated_set_of_dormant_property_adds_feature_support(
        #[case] repeat_set: bool,
    ) -> Result<()> {
        // GIVEN: `delta.enableDeletionVectors=true` is stored on a (1,2) table whose protocol lacks
        // `deletionVectors`, so deletion vectors are disabled
        let (table_root, _tempdir) = copy_test_table("table-without-dv-small")?;
        let commit = table_root
            .to_file_path()
            .unwrap()
            .join("_delta_log/00000000000000000000.json");
        let log = std::fs::read_to_string(&commit).unwrap().replace(
            r#""configuration":{}"#,
            r#""configuration":{"delta.enableDeletionVectors":"true"}"#,
        );
        std::fs::write(&commit, log).unwrap();
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(table_root).build(&engine)?;
        assert!(
            !snapshot
                .table_configuration()
                .is_feature_enabled(&TableFeature::DeletionVectors)
        );

        // WHEN: a data write repeats the stored value, or sets nothing
        let mut builder = snapshot.update_table(UpdateTableOperation::Write, "test-engine", true);
        if repeat_set {
            builder =
                builder.with_table_properties_added([("delta.enableDeletionVectors", "true")]);
        }
        let transaction = builder.build(&engine, Box::new(FileSystemCommitter::new()))?;

        // THEN: only the repeated SET goes through feature selection and adds support
        assert_eq!(transaction.should_emit_protocol, repeat_set);
        assert_eq!(transaction.should_emit_metadata, repeat_set);
        assert_eq!(
            transaction
                .effective_table_config
                .is_feature_enabled(&TableFeature::DeletionVectors),
            repeat_set
        );
        Ok(())
    }

    #[test]
    fn variant_shredding_ga_signal_adds_variant_type_and_skips_preview() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([
                ("delta.enableVariantShredding", "true"),
                ("delta.feature.variantShredding", "supported"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        let config = &transaction.effective_table_config;
        assert!(config.is_feature_supported(&TableFeature::VariantShredding));
        assert!(config.is_feature_supported(&TableFeature::VariantType));
        assert!(!config.is_feature_supported(&TableFeature::VariantShreddingPreview));
        Ok(())
    }

    #[test]
    fn add_timestamp_ntz_column_enables_timestamp_ntz_feature() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column(StructField::nullable("ts", DataType::TIMESTAMP_NTZ))
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        assert!(
            transaction
                .effective_table_config
                .is_feature_supported(&TableFeature::TimestampWithoutTimezone)
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_added_rejects_catalog_managed_signal_on_existing_table() -> Result<()>
    {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.feature.catalogManaged", "supported")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(
            result,
            "catalogManaged feature signals are not supported on existing tables",
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_added_rejects_ict_disable_on_catalog_managed_table() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([("delta.feature.catalogManaged", "supported")])
            .build(engine.as_ref(), Box::new(PublishingCatalogCommitter))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();
        assert!(
            snapshot
                .table_configuration()
                .is_feature_supported(&TableFeature::CatalogManaged)
        );

        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.enableInCommitTimestamps", "false")])
            .build(engine.as_ref(), Box::new(PublishingCatalogCommitter));
        let Err(Error::Delta(error)) = result else {
            panic!("expected a Delta error")
        };
        assert_eq!(
            error.name(),
            "DELTA_CANNOT_MODIFY_CATALOG_MANAGED_DEPENDENCIES"
        );
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .to_string()
                .contains("Cannot disable inCommitTimestamp on a catalogManaged table")
        );
        Ok(())
    }

    #[cfg(feature = "adaptive-metadata-in-dev")]
    #[test]
    fn with_table_properties_added_rejects_enabling_iceberg_native_v4() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([
                ("delta.columnMapping.mode", "id"),
                ("delta.enableRowTracking", "true"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let result = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([("delta.enableIcebergNativeV4", "true")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        assert_result_error_with_message(
            result,
            "Enabling or disabling IcebergNativeV4 on an existing table is not supported",
        );
        Ok(())
    }

    #[rstest]
    #[case::single_component("interval 1 days", "interval 7 days")]
    #[case::compound("interval 7 days", "interval 7 days 24 hours")]
    fn with_table_properties_added_rejects_incompatible_retention_durations(
        #[case] log: &str,
        #[case] deleted: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([
                (LOG_RETENTION_DURATION, log),
                (DELETED_FILE_RETENTION_DURATION, deleted),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("needs to be greater than or equal to"),
            "error={error}"
        );
        Ok(())
    }

    #[test]
    fn with_table_properties_added_checks_retention_against_existing_log_value() -> Result<()> {
        let engine = Arc::new(SyncEngine::in_memory());
        let snapshot = create_table("memory:///", test_schema_flat(), "test-engine", true)
            .with_table_properties([
                (LOG_RETENTION_DURATION, "interval 3 days"),
                (DELETED_FILE_RETENTION_DURATION, "interval 1 days"),
            ])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .commit(engine.as_ref())?
            .unwrap_post_commit_snapshot();

        let error = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_table_properties_added([(DELETED_FILE_RETENTION_DURATION, "interval 7 days")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("needs to be greater than or equal to"),
            "error={error}"
        );
        Ok(())
    }

    #[test]
    fn blind_append_rejects_property_changes() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_blind_append()
            .with_table_properties_added([("app.owner", "kernel")])
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        assert!(matches!(
            &error,
            Error::Kernel(KernelError::InvalidTransactionState(message))
            if message == "blind append cannot include property changes"
        ));
        Ok(())
    }

    #[test]
    fn empty_schema_changes_are_rejected() {
        let (_engine, snapshot, _tempdir) =
            load_test_table("table-without-dv-small").expect("load test table");
        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_schema_changes(std::iter::from_fn(|| None::<SchemaOperation>))
            .unwrap_err();

        assert!(matches!(&error, KernelError::Generic(message)
            if message == "with_schema_changes requires at least one schema operation"));
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum NonemptySchemaInput {
        AddColumn,
        AlreadyNullable,
    }

    impl NonemptySchemaInput {
        fn changes(self) -> Vec<SchemaOperation> {
            match self {
                Self::AddColumn => vec![SchemaOperation::add_column(
                    None,
                    StructField::nullable("added", DataType::STRING),
                )],
                Self::AlreadyNullable => vec![SchemaOperation::SetNullable {
                    column: column_name!("id"),
                }],
            }
        }
    }

    type SchemaValidationTable = (Arc<dyn Engine>, SnapshotRef, Option<TempDir>);

    #[template]
    #[rstest]
    #[case::plain(None, false)]
    #[case::v2_compatibility_property_true(Some(TableFeature::IcebergCompatV2), true)]
    #[case::v2_compatibility_property_false(Some(TableFeature::IcebergCompatV2), false)]
    #[case::v3_compatibility_property_true(Some(TableFeature::IcebergCompatV3), true)]
    #[case::v3_compatibility_property_false(Some(TableFeature::IcebergCompatV3), false)]
    #[case::column_defaults(Some(TableFeature::AllowColumnDefaults), true)]
    fn schema_validation_tables(
        #[case] feature: Option<TableFeature>,
        #[case] feature_enabled: bool,
    ) {
    }

    #[template]
    #[apply(schema_validation_tables)]
    fn schema_validation_tables_and_operations(
        feature: Option<TableFeature>,
        feature_enabled: bool,
        #[values(
            UpdateTableOperation::Write,
            UpdateTableOperation::StreamingUpdate,
            UpdateTableOperation::AlterTable,
            UpdateTableOperation::Delete,
            UpdateTableOperation::Update,
            UpdateTableOperation::Merge,
            UpdateTableOperation::Optimize,
            UpdateTableOperation::Reorg,
            UpdateTableOperation::Custom("UNKNOWN".to_string())
        )]
        operation: UpdateTableOperation,
    ) {
    }

    #[apply(schema_validation_tables_and_operations)]
    fn empty_schema_changes_are_rejected_for_all_table_operations(
        feature: Option<TableFeature>,
        feature_enabled: bool,
        operation: UpdateTableOperation,
    ) {
        let (_engine, snapshot, _tempdir) =
            create_schema_validation_table(feature.as_ref(), feature_enabled);
        let error = snapshot
            .update_table(operation, "test-engine", true)
            .with_schema_changes([])
            .unwrap_err();
        assert!(matches!(&error, KernelError::Generic(message)
            if message == "with_schema_changes requires at least one schema operation"));
    }

    #[apply(schema_validation_tables_and_operations)]
    fn omitted_schema_changes_require_a_non_alter_operation(
        feature: Option<TableFeature>,
        feature_enabled: bool,
        operation: UpdateTableOperation,
    ) {
        let (engine, snapshot, _tempdir) =
            create_schema_validation_table(feature.as_ref(), feature_enabled);
        let builder = snapshot
            .clone()
            .update_table(operation.clone(), "test-engine", true);
        assert!(builder.local_state.schema_changes.is_none());
        let result = builder.build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        if operation == UpdateTableOperation::AlterTable {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, Error::Kernel(KernelError::InvalidTransactionState(message))
                if message == "ALTER TABLE requires at least one table change")
            );
        } else {
            let transaction = result.expect("non-ALTER transactions do not require schema changes");
            assert_eq!(transaction.operation, operation.into());
            assert!(!transaction.should_emit_metadata);
            assert!(!transaction.should_emit_protocol);
            assert_eq!(
                transaction.effective_table_config.logical_schema(),
                snapshot.schema()
            );
        }
    }

    #[apply(schema_validation_tables_and_operations)]
    fn nonempty_schema_changes_respect_table_feature_restrictions(
        feature: Option<TableFeature>,
        feature_enabled: bool,
        operation: UpdateTableOperation,
        #[values(NonemptySchemaInput::AddColumn, NonemptySchemaInput::AlreadyNullable)]
        input: NonemptySchemaInput,
    ) {
        let (engine, snapshot, _tempdir) =
            create_schema_validation_table(feature.as_ref(), feature_enabled);
        let builder = snapshot
            .clone()
            .update_table(
                operation.clone(),
                "test-engine",
                operation != UpdateTableOperation::AlterTable,
            )
            .with_schema_changes(input.changes())
            .expect("non-empty schema changes must be accepted by the setter");
        assert_eq!(
            builder.local_state.schema_changes.as_ref().unwrap().len(),
            1
        );
        let result = builder.build(engine.as_ref(), Box::new(FileSystemCommitter::new()));
        if let Some(feature) = feature.filter(|_| feature_enabled) {
            assert!(
                snapshot
                    .table_configuration()
                    .is_feature_supported(&feature)
            );
            assert!(snapshot.table_configuration().is_feature_enabled(&feature));
            let error = result.unwrap_err();
            let expected =
                format!("Schema changes are not yet supported on tables with {feature} enabled");
            assert!(matches!(
                &error,
                Error::Kernel(KernelError::Unsupported(message)) if message == &expected
            ));
        } else {
            let transaction = result.expect("supported schema changes must build successfully");
            assert_eq!(transaction.operation, operation.into());
            assert!(transaction.should_emit_metadata);
            assert!(!transaction.should_emit_protocol);
            let schema = transaction.effective_table_config.logical_schema();
            if input == NonemptySchemaInput::AddColumn {
                assert_eq!(
                    schema.field("added").unwrap().data_type(),
                    &DataType::STRING
                );
                assert!(schema.field("added").unwrap().is_nullable());
                assert_eq!(schema.num_fields(), snapshot.schema().num_fields() + 1);
            } else {
                assert_eq!(schema, snapshot.schema());
            }
        }
    }

    #[apply(schema_validation_tables)]
    fn empty_schema_changes_are_rejected_after_queued_changes(
        feature: Option<TableFeature>,
        feature_enabled: bool,
        #[values(false, true)] individual_setter: bool,
        #[values(NonemptySchemaInput::AddColumn, NonemptySchemaInput::AlreadyNullable)]
        input: NonemptySchemaInput,
    ) {
        let (_engine, snapshot, _tempdir) =
            create_schema_validation_table(feature.as_ref(), feature_enabled);
        let builder = snapshot.update_table(UpdateTableOperation::Write, "test-engine", true);
        let builder = match (individual_setter, input) {
            (true, NonemptySchemaInput::AddColumn) => {
                builder.add_column(StructField::nullable("added", DataType::STRING))
            }
            (true, NonemptySchemaInput::AlreadyNullable) => {
                builder.set_nullable(column_name!("id"))
            }
            _ => builder
                .with_schema_changes(input.changes())
                .expect("non-empty schema changes must be accepted by the setter"),
        };
        assert_eq!(
            builder.local_state.schema_changes.as_ref().unwrap().len(),
            1
        );
        let error = builder.with_schema_changes([]).unwrap_err();
        assert!(matches!(&error, KernelError::Generic(message)
            if message == "with_schema_changes requires at least one schema operation"));
    }

    #[test]
    fn nonempty_schema_change_calls_preserve_iterator_items_and_call_order() {
        let (engine, snapshot, _tempdir) =
            load_test_table("table-without-dv-small").expect("load test table");
        let mut changes = [SchemaOperation::add_column(
            None,
            StructField::nullable("new_column", DataType::STRING),
        )]
        .into_iter();
        let builder = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_schema_changes(std::iter::from_fn(move || changes.next()))
            .expect("non-empty iterator must be accepted")
            .with_schema_changes([SchemaOperation::SetNullable {
                column: column_name!("new_column"),
            }])
            .expect("subsequent non-empty schema changes must be accepted")
            .add_column(StructField::nullable("another_column", DataType::INTEGER));

        let queued_changes = builder.local_state.schema_changes.as_deref().unwrap();
        assert!(matches!(
            queued_changes,
            [
                SchemaOperation::AddColumn { parent: None, field: first_column },
                SchemaOperation::SetNullable { column },
                SchemaOperation::AddColumn { parent: None, field: second_column },
            ] if first_column == &StructField::nullable("new_column", DataType::STRING)
                && column == &column_name!("new_column")
                && second_column == &StructField::nullable("another_column", DataType::INTEGER)
        ));
        let transaction = builder
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .expect("schema changes must build in call order");
        assert!(transaction.should_emit_metadata);
        let schema = transaction.effective_table_config.logical_schema();
        assert!(schema.contains("new_column"));
        assert!(schema.contains("another_column"));
    }

    #[derive(Debug)]
    enum InvalidIntent {
        AlterTableBlindAppend,
        BlindAppendWithoutDataChange,
        BlindAppendWithSchemaChange,
        BlindAppendWithTargetSchema,
        AlterTableWithDataChange,
    }

    #[rstest]
    #[case::alter_blind_append(
        InvalidIntent::AlterTableBlindAppend,
        "cannot be marked as a blind append"
    )]
    #[case::blind_append_without_data_change(
        InvalidIntent::BlindAppendWithoutDataChange,
        "requires data_change to be true"
    )]
    #[case::blind_append_with_schema_change(
        InvalidIntent::BlindAppendWithSchemaChange,
        "cannot include schema changes"
    )]
    #[case::blind_append_with_target_schema(
        InvalidIntent::BlindAppendWithTargetSchema,
        "cannot include schema changes"
    )]
    #[case::alter_with_data_change(
        InvalidIntent::AlterTableWithDataChange,
        "ALTER TABLE requires data_change to be false"
    )]
    fn invalid_intent_is_rejected(
        #[case] intent: InvalidIntent,
        #[case] expected: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let operation = match intent {
            InvalidIntent::AlterTableBlindAppend | InvalidIntent::AlterTableWithDataChange => {
                UpdateTableOperation::AlterTable
            }
            _ => UpdateTableOperation::Write,
        };
        let data_change = !matches!(intent, InvalidIntent::BlindAppendWithoutDataChange);
        let builder = snapshot
            .clone()
            .update_table(operation, "test-engine", data_change);
        let builder = match intent {
            InvalidIntent::AlterTableBlindAppend => builder
                .add_column(StructField::nullable("new_column", DataType::STRING))
                .with_blind_append(),
            InvalidIntent::BlindAppendWithoutDataChange => builder.with_blind_append(),
            InvalidIntent::BlindAppendWithSchemaChange => builder
                .add_column(StructField::nullable("new_column", DataType::STRING))
                .with_blind_append(),
            InvalidIntent::BlindAppendWithTargetSchema => {
                builder.with_schema(snapshot.schema()).with_blind_append()
            }
            InvalidIntent::AlterTableWithDataChange => {
                builder.add_column(StructField::nullable("new_column", DataType::STRING))
            }
        };

        let error = builder
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::InvalidTransactionState(_))
        ));
        assert!(error.to_string().contains(expected), "{error}");
        Ok(())
    }

    #[derive(Clone, Copy, Debug)]
    enum StagedFileAction {
        Add,
        Remove,
        DeletionVectorUpdate,
    }

    #[rstest]
    #[case::add(StagedFileAction::Add, &[true])]
    #[case::empty_add(StagedFileAction::Add, &[])]
    #[case::remove(StagedFileAction::Remove, &[true])]
    #[case::empty_remove(StagedFileAction::Remove, &[])]
    #[case::unselected_remove(StagedFileAction::Remove, &[false])]
    #[case::dv_update(StagedFileAction::DeletionVectorUpdate, &[true])]
    #[case::empty_dv_update(StagedFileAction::DeletionVectorUpdate, &[])]
    #[case::unselected_dv_update(StagedFileAction::DeletionVectorUpdate, &[false])]
    fn alter_table_commit_rejects_staged_file_batches(
        #[case] action: StagedFileAction,
        #[case] selection_vector: &[bool],
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut transaction = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .add_column(StructField::nullable("new_column", DataType::STRING))
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert!(!transaction.data_change);

        let data = || {
            let values = Arc::new(Int32Array::from(vec![1; selection_vector.len()])) as ArrayRef;
            Box::new(ArrowEngineData::new(
                RecordBatch::try_from_iter([("value", values)]).unwrap(),
            ))
        };
        match action {
            StagedFileAction::Add => transaction.add_files(data()),
            StagedFileAction::Remove | StagedFileAction::DeletionVectorUpdate => {
                let data = crate::FilteredEngineData::try_new(data(), selection_vector.to_vec())?;
                match action {
                    StagedFileAction::Remove => transaction.remove_files(data),
                    StagedFileAction::DeletionVectorUpdate => {
                        let data = data.into();
                        transaction.staged_data_changes.dv_matched_files.push(data);
                        transaction.staged_data_changes.num_dv_updates = selection_vector
                            .iter()
                            .filter(|&&selected| selected)
                            .count();
                    }
                    StagedFileAction::Add => unreachable!(),
                }
            }
        }
        assert!(!transaction.data_change);
        let error = transaction.commit(engine.as_ref()).unwrap_err();
        assert!(
            matches!(&error, Error::Kernel(KernelError::InvalidTransactionState(message))
            if message == "ALTER TABLE cannot include data-file actions")
        );
        Ok(())
    }

    #[apply(test_all_txn_modes)]
    fn alter_table_build_requires_data_change_false(
        helper: impl TransactionTestHelper,
        #[values(false, true)] data_change: bool,
    ) -> Result<()> {
        // GIVEN: A schema-changing ALTER TABLE transaction.
        let state = helper.new_state(None);
        let (url, _tempdir) = copy_test_table("table-without-dv-small")?;
        let engine = SyncEngine::new();
        let snapshot = Snapshot::builder_for(url).build(&engine)?;
        let version = snapshot.version();
        let builder = snapshot
            .update_table(UpdateTableOperation::AlterTable, "test-engine", data_change)
            .add_column(StructField::nullable("new_column", DataType::STRING));
        // WHEN: Build validates whether the ALTER changes table data.
        let result = helper.build_txn(builder, &engine, Box::new(FileSystemCommitter::new()));
        // THEN: Data-changing ALTERs fail, while metadata-only ALTERs persist the schema.
        if data_change {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, Error::Kernel(KernelError::InvalidTransactionState(message))
                if message == "ALTER TABLE requires data_change to be false")
            );
        } else {
            let transaction = result?;
            assert!(!transaction.data_change);
            let snapshot = helper.commit_and_reload(transaction, &engine, &state)?;
            assert_eq!(snapshot.version(), version + 1);
            assert!(snapshot.schema().contains("new_column"));
        }
        Ok(())
    }

    #[apply(test_all_txn_modes)]
    fn alter_table_commit_rejects_invalid_internal_data_change(
        helper: impl TransactionTestHelper,
    ) -> Result<()> {
        // GIVEN: A schema-changing ALTER TABLE transaction.
        let state = helper.new_state(None);
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut transaction = helper.build_txn(
            snapshot
                .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
                .add_column(StructField::nullable("new_column", DataType::STRING)),
            engine.as_ref(),
            Box::new(FileSystemCommitter::new()),
        )?;
        // WHEN: Internal state is changed to claim that ALTER modifies table data.
        transaction.data_change = true;
        let error = helper
            .commit(transaction, engine.as_ref(), &state)
            .unwrap_err();
        // THEN: Commit rejects the invalid transaction before submission.
        assert!(
            matches!(&error, Error::Kernel(KernelError::InvalidTransactionState(message))
            if message == "ALTER TABLE requires data_change to be false")
        );
        Ok(())
    }

    #[rstest]
    fn custom_schema_changes_preserve_explicit_data_change(
        #[values(false, true)] data_change: bool,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut transaction = snapshot
            .update_table(
                UpdateTableOperation::Custom("CUSTOM".to_string()),
                "test-engine",
                data_change,
            )
            .add_column(StructField::nullable("new_column", DataType::STRING))
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;

        assert_eq!(transaction.data_change, data_change);

        let values = Arc::new(Int32Array::from_iter_values([1])) as ArrayRef;
        transaction
            .staged_data_changes
            .add_files_metadata
            .push(Arc::new(ArrowEngineData::new(
                RecordBatch::try_from_iter([("value", values)]).map_err(KernelError::from)?,
            )));
        assert_eq!(transaction.data_change, data_change);
        Ok(())
    }

    #[rstest]
    #[case::duplicate_app_id(&[], &[], &["app", "app"], "app_id app appears more than once")]
    #[case::duplicate_domain(
        &["domain", "domain"], &[], &[], "domain metadata 'domain' appears more than once"
    )]
    #[case::added_and_removed_domain(
        &["domain"], &["domain"], &[], "cannot be added and removed"
    )]
    #[case::duplicate_removals(
        &[], &["domain", "domain"], &[], "removed more than once"
    )]
    #[case::duplicate_removal_precedes_add_remove_conflict(
        &["domain"], &["domain", "domain"], &[], "removed more than once"
    )]
    #[case::add_remove_conflict_precedes_duplicate_addition(
        &["domain", "domain"], &["domain"], &[], "cannot be added and removed"
    )]
    #[case::duplicate_app_id_precedes_duplicate_addition(
        &["domain", "domain"], &[], &["app", "app"], "app_id app appears more than once"
    )]
    fn duplicate_builder_values_are_rejected(
        #[case] additions: &[&str],
        #[case] removals: &[&str],
        #[case] app_ids: &[&str],
        #[case] expected: &str,
    ) -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut builder = snapshot.update_table(UpdateTableOperation::Write, "test-engine", true);
        for domain in additions {
            builder = builder.with_domain_metadata(*domain, "value");
        }
        for domain in removals {
            builder = builder.with_domain_metadata_removed(*domain);
        }
        for app_id in app_ids {
            builder = builder.with_transaction_id(*app_id, 1);
        }

        let error = builder
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();
        assert!(matches!(
            &error,
            Error::Kernel(KernelError::InvalidTransactionState(_))
        ));
        assert!(error.to_string().contains(expected), "{error}");
        Ok(())
    }

    #[test]
    fn domain_metadata_without_table_feature_is_rejected_during_build() -> Result<()> {
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let error = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .with_domain_metadata("app.config", "{}")
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
            .unwrap_err();

        let Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_DOMAIN_METADATA_NOT_SUPPORTED");
        assert_eq!(error.parameters()[0].value(), "app.config");
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::Unsupported(_)
        ));
        Ok(())
    }

    #[rstest]
    #[case::repeated_additions(
        &["app.config", "app.other", "app.config"], &[], "app.config, app.other"
    )]
    #[case::additions_and_removals(
        &["app.config"], &["app.other", "app.config", "app.other"], "app.config, app.other"
    )]
    #[case::repeated_removals(
        &[], &["app.config", "app.other", "app.config"], "app.config, app.other"
    )]
    fn domain_metadata_without_table_feature_reports_unique_domains(
        #[case] additions: &[&str],
        #[case] removals: &[&str],
        #[case] expected_domains: &str,
    ) -> Result<()> {
        // GIVEN: post-build domain operations on a table without domainMetadata support.
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let mut transaction = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?;
        for domain in additions {
            transaction = transaction.with_domain_metadata((*domain).to_string(), "{}".to_string());
        }
        for domain in removals {
            transaction = transaction.with_domain_metadata_removed((*domain).to_string());
        }

        // WHEN: domain metadata operations are validated.
        let error = transaction
            .validate_domain_metadata_operations()
            .unwrap_err();

        // THEN: each domain is reported once in first-occurrence order with the Kernel cause.
        let Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_DOMAIN_METADATA_NOT_SUPPORTED");
        assert_eq!(error.parameters()[0].name(), "domainNames");
        assert_eq!(error.parameters()[0].value(), expected_domains);
        assert!(matches!(
            std::error::Error::source(&error)
                .unwrap()
                .downcast_ref::<KernelError>()
                .unwrap()
                .without_backtrace(),
            KernelError::Unsupported(_)
        ));
        Ok(())
    }

    #[test]
    fn row_tracking_high_water_mark_without_domain_metadata_reports_row_tracking_domain()
    -> Result<()> {
        // GIVEN: only a high-water mark on a table without domainMetadata support.
        let (engine, snapshot, _tempdir) = load_test_table("table-without-dv-small")?;
        let transaction = snapshot
            .update_table(UpdateTableOperation::Write, "test-engine", true)
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
            .with_row_tracking_high_water_mark(17)?;

        // WHEN: domain metadata operations are validated.
        let error = transaction
            .validate_domain_metadata_operations()
            .unwrap_err();

        // THEN: the unsupported domain is delta.rowTracking even without explicit domain metadata.
        let Error::Delta(error) = error else {
            panic!("expected Delta error")
        };
        assert_eq!(error.name(), "DELTA_DOMAIN_METADATA_NOT_SUPPORTED");
        assert_eq!(error.parameters()[0].name(), "domainNames");
        assert_eq!(error.parameters()[0].value(), "delta.rowTracking");
        Ok(())
    }

    #[test]
    fn with_schema_is_rejected_on_tables_with_column_defaults() {
        // GIVEN: a table with allowColumnDefaults enabled
        let (engine, snapshot, _tempdir) =
            create_schema_validation_table(Some(&TableFeature::AllowColumnDefaults), true);

        // WHEN: ALTER TABLE sets the current schema as the target
        let result = snapshot
            .clone()
            .update_table(UpdateTableOperation::AlterTable, "test-engine", false)
            .with_schema(snapshot.schema())
            .build(engine.as_ref(), Box::new(FileSystemCommitter::new()));

        // THEN: the feature gate rejects it
        let error = result.unwrap_err();
        assert!(
            matches!(&error, Error::Kernel(error) if matches!(error.without_backtrace(),
                KernelError::Unsupported(message) if message.contains("allowColumnDefaults"))),
            "{error}"
        );
    }

    fn create_schema_validation_table(
        feature: Option<&TableFeature>,
        feature_enabled: bool,
    ) -> SchemaValidationTable {
        let (engine, snapshot, tempdir): SchemaValidationTable =
            if feature == Some(&TableFeature::AllowColumnDefaults) {
                load_test_table("table-with-column-defaults").expect("load column-defaults table")
            } else {
                let property_value = if feature_enabled { "true" } else { "false" };
                let properties = match feature {
                    None => vec![],
                    Some(TableFeature::IcebergCompatV2) => vec![
                        ("delta.feature.icebergCompatV2", "supported"),
                        (ENABLE_ICEBERG_COMPAT_V2, property_value),
                        ("delta.columnMapping.mode", "name"),
                    ],
                    Some(TableFeature::IcebergCompatV3) => vec![
                        ("delta.feature.icebergCompatV3", "supported"),
                        (ENABLE_ICEBERG_COMPAT_V3, property_value),
                        ("delta.columnMapping.mode", "name"),
                        ("delta.enableRowTracking", "true"),
                    ],
                    Some(feature) => panic!("unsupported schema-validation fixture: {feature}"),
                };
                let engine = Arc::new(SyncEngine::in_memory());
                let snapshot = create_table("memory:///", test_schema_flat(), "test", true)
                    .with_table_properties(properties)
                    .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))
                    .expect("valid table properties")
                    .commit(engine.as_ref())
                    .expect("create schema-validation table")
                    .unwrap_post_commit_snapshot();
                (engine, snapshot, None)
            };
        if let Some(feature) = feature {
            assert!(snapshot.table_configuration().is_feature_supported(feature));
            assert_eq!(
                snapshot.table_configuration().is_feature_enabled(feature),
                feature_enabled
            );
        }
        (engine, snapshot, tempdir)
    }

    #[test]
    fn later_properties_added_call_replaces_invalid_value_from_earlier_call() {
        let validated = super::validate_and_canonicalize_properties_added(&[
            vec![("delta.checkpointInterval".to_string(), "abc".to_string())],
            vec![("DELTA.checkpointInterval".to_string(), "20".to_string())],
        ])
        .unwrap();
        assert_eq!(validated.properties["delta.checkpointInterval"], "20");
    }
}

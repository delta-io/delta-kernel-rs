//! Decodes checkpoint plan results while preserving payload and row cardinality invariants.

use std::sync::LazyLock;

use super::super::LastCheckpointHintStats;
use crate::actions::visitors::{
    DomainMetadataVisitor, SetTransactionVisitor, visit_metadata_at, visit_protocol_at,
};
use crate::actions::{
    CheckpointMetadata, DomainMetadata, Metadata, Protocol, SetTransaction, Sidecar,
};
use crate::engine_data::TypedGetData as _;
use crate::expressions::struct_rows::engine_rows::read_scalar;
use crate::expressions::{ColumnName, StructData, column_name};
use crate::schema::{ColumnNamesAndTypes, DataType, SchemaRef, ToSchema, lazy_schema_ref};
use crate::{EngineData, GetData, KernelError, KernelResult, RowVisitor};

pub(super) static STATISTICS_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| LastCheckpointHintStats::schema_ref().clone());

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
pub(super) struct CheckpointRoot {
    pub(super) location: String,
    pub(super) size: i64,
    pub(super) last_modified: i64,
    pub(super) checkpoint_schema: String,
}

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
pub(super) struct HintCounts {
    pub(super) num_non_file_actions: i64,
    pub(super) num_sidecars: i64,
}

pub(super) struct CheckpointHintActions {
    pub(super) protocol: Protocol,
    pub(super) meta_data: Metadata,
    pub(super) checkpoint_metadata: CheckpointMetadata,
    pub(super) txn: Vec<SetTransaction>,
    pub(super) domain_metadata: Vec<DomainMetadata>,
    pub(super) sidecar: Vec<Sidecar>,
    pub(super) hint_counts: HintCounts,
}

pub(super) struct CheckpointResult {
    pub(super) statistics: LastCheckpointHintStats,
    pub(super) root: CheckpointRoot,
    pub(super) protocol: Protocol,
    pub(super) meta_data: Metadata,
    pub(super) checkpoint_metadata: Option<CheckpointMetadata>,
    pub(super) txn: Vec<SetTransaction>,
    pub(super) domain_metadata: Vec<DomainMetadata>,
    pub(super) sidecar: Vec<Sidecar>,
}

pub(super) static ROOT_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| CheckpointRoot::schema_ref().clone());
pub(super) static RESULT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "statistics": (STATISTICS_SCHEMA.clone()),
    nullable "root": (ROOT_SCHEMA.clone()),
    nullable "protocol": (Protocol::schema_ref().clone()),
    nullable "metaData": (Metadata::schema_ref().clone()),
    nullable "checkpointMetadata": (CheckpointMetadata::schema_ref().clone()),
    nullable "txn": (SetTransaction::schema_ref().clone()),
    nullable "domainMetadata": (DomainMetadata::schema_ref().clone()),
    nullable "sidecar": (Sidecar::schema_ref().clone()),
};
pub(super) static HINT_COUNTS_SCHEMA: LazyLock<SchemaRef> =
    LazyLock::new(|| HintCounts::schema_ref().clone());
pub(super) static HINT_RESULT_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! {
    nullable "protocol": (Protocol::schema_ref().clone()),
    nullable "metaData": (Metadata::schema_ref().clone()),
    nullable "checkpointMetadata": (CheckpointMetadata::schema_ref().clone()),
    nullable "txn": (SetTransaction::schema_ref().clone()),
    nullable "domainMetadata": (DomainMetadata::schema_ref().clone()),
    nullable "sidecar": (Sidecar::schema_ref().clone()),
    nullable "hintCounts": (HINT_COUNTS_SCHEMA.clone()),
};

#[derive(Default)]
struct CheckpointResultVisitor {
    statistics: Option<LastCheckpointHintStats>,
    root: Option<CheckpointRoot>,
    protocol: Option<Protocol>,
    meta_data: Option<Metadata>,
    checkpoint_metadata: Option<CheckpointMetadata>,
    txn: Vec<SetTransaction>,
    domain_metadata: Vec<DomainMetadata>,
    sidecar: Vec<Sidecar>,
    parent_nulls: Vec<Vec<bool>>,
    format_nulls: Vec<bool>,
}

impl CheckpointResult {
    pub(super) fn collect_batches(
        batches: impl IntoIterator<Item = KernelResult<Box<dyn EngineData>>>,
    ) -> KernelResult<Self> {
        let mut visitor = CheckpointResultVisitor::default();
        for batch in batches {
            let batch = batch?;
            visitor.parent_nulls = RESULT_SCHEMA
                .fields()
                .map(|field| batch.is_null(&ColumnName::new([field.name().clone()])))
                .collect::<KernelResult<_>>()?;
            visitor.format_nulls = batch.is_null(&column_name!("metaData.format"))?;
            visitor.visit_rows_of(batch.as_ref())?;
        }
        Ok(Self {
            statistics: visitor.statistics.ok_or_else(|| {
                KernelError::scalar_conversion("statistics: exactly one row", "0 rows")
            })?,
            root: visitor
                .root
                .ok_or_else(|| KernelError::scalar_conversion("root: exactly one row", "0 rows"))?,
            protocol: visitor.protocol.ok_or_else(|| {
                KernelError::scalar_conversion("protocol: exactly one row", "0 rows")
            })?,
            meta_data: visitor.meta_data.ok_or_else(|| {
                KernelError::scalar_conversion("metaData: exactly one row", "0 rows")
            })?,
            checkpoint_metadata: visitor.checkpoint_metadata,
            txn: visitor.txn,
            domain_metadata: visitor.domain_metadata,
            sidecar: visitor.sidecar,
        })
    }
}

impl RowVisitor for CheckpointResultVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| RESULT_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if getters.len() != self.selected_column_names_and_types().0.len()
            || self.parent_nulls.len() != RESULT_SCHEMA.num_fields()
            || self
                .parent_nulls
                .iter()
                .any(|nulls| nulls.len() != row_count)
            || self.format_nulls.len() != row_count
        {
            return Err(KernelError::internal_error(
                "Invalid checkpoint result getters or masks",
            ));
        }
        let mut remaining = getters;
        let mut payloads = Vec::with_capacity(RESULT_SCHEMA.num_fields());
        for field in RESULT_SCHEMA.fields() {
            let DataType::Struct(schema) = field.data_type() else {
                return Err(KernelError::internal_error(
                    "Checkpoint result payload must be a struct",
                ));
            };
            let (payload, rest) = remaining.split_at(schema.leaves(None).as_ref().0.len());
            payloads.push(payload);
            remaining = rest;
        }
        for row in 0..row_count {
            let mut active = self
                .parent_nulls
                .iter()
                .enumerate()
                .filter(|(_, nulls)| !nulls[row])
                .map(|(index, _)| index);
            let (Some(index), None) = (active.next(), active.next()) else {
                return Err(KernelError::scalar_conversion(
                    "exactly one non-null variant",
                    "invalid checkpoint result row",
                ));
            };
            let payload = payloads[index];
            match index {
                0 => self.visit_statistics(row, payload)?,
                1 => self.visit_root(row, payload)?,
                2 => self.visit_protocol(row, payload)?,
                3 => self.visit_metadata(row, payload)?,
                4 => self.visit_checkpoint_metadata(row, payload)?,
                5 => self.visit_txn(row, payload)?,
                6 => self.visit_domain_metadata(row, payload)?,
                7 => self.visit_sidecar(row, payload)?,
                _ => {
                    return Err(KernelError::internal_error(
                        "Unknown checkpoint result payload",
                    ));
                }
            }
        }
        Ok(())
    }
}

impl CheckpointResultVisitor {
    fn visit_statistics<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let schema = LastCheckpointHintStats::schema_ref();
        let values = schema
            .fields()
            .zip(payload)
            .map(|(field, getter)| read_scalar(*getter, row, field))
            .collect::<KernelResult<Vec<_>>>()?;
        let value =
            LastCheckpointHintStats::try_from(StructData::try_new(schema.clone(), values)?)?;
        if self.statistics.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "statistics: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_root<'a>(&mut self, row: usize, payload: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let schema = CheckpointRoot::schema_ref();
        let values = schema
            .fields()
            .zip(payload)
            .map(|(field, getter)| read_scalar(*getter, row, field))
            .collect::<KernelResult<Vec<_>>>()?;
        let value = CheckpointRoot::try_from(StructData::try_new(schema.clone(), values)?)?;
        if self.root.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "root: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_protocol<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        for (index, name) in [
            (0, "protocol.minReaderVersion"),
            (1, "protocol.minWriterVersion"),
        ] {
            if payload[index].get_int(row, name)?.is_none() {
                return Err(required(name));
            }
        }
        for (index, name) in [
            (2, "protocol.readerFeatures"),
            (3, "protocol.writerFeatures"),
        ] {
            if let Some(list) = payload[index].get_list(row, name)?
                && list.iter().any(|value| value.is_none())
            {
                return Err(KernelError::invalid_struct_data(
                    "String list element cannot be null",
                ));
            }
        }
        let value = visit_protocol_at(row, payload)?.ok_or_else(|| required("protocol"))?;
        if self.protocol.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "protocol: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_metadata<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        if self.format_nulls[row] {
            return Err(required("metaData.format"));
        }
        for (index, name) in [
            (0, "metaData.id"),
            (3, "metaData.format.provider"),
            (5, "metaData.schemaString"),
        ] {
            if payload[index].get_str(row, name)?.is_none() {
                return Err(required(name));
            }
        }
        for (index, name) in [
            (4, "metaData.format.options"),
            (8, "metaData.configuration"),
        ] {
            if payload[index].get_map(row, name)?.is_none() {
                return Err(required(name));
            }
        }
        let list = payload[6]
            .get_list(row, "metaData.partitionColumns")?
            .ok_or_else(|| required("metaData.partitionColumns"))?;
        if list.iter().any(|value| value.is_none()) {
            return Err(KernelError::invalid_struct_data(
                "String list element cannot be null",
            ));
        }
        let value = visit_metadata_at(row, payload)?.ok_or_else(|| required("metaData"))?;
        if self.meta_data.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "metaData: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_checkpoint_metadata<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        let value = CheckpointMetadata {
            version: payload[0]
                .get_opt(row, "checkpointMetadata.version")?
                .ok_or_else(|| required("checkpointMetadata.version"))?,
            tags: payload[1].get_opt(row, "checkpointMetadata.tags")?,
        };
        if self.checkpoint_metadata.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "checkpointMetadata: at most one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_txn<'a>(&mut self, row: usize, payload: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        let app_id = payload[0]
            .get_opt(row, "txn.appId")?
            .ok_or_else(|| required("txn.appId"))?;
        if payload[1].get_long(row, "txn.version")?.is_none() {
            return Err(required("txn.version"));
        }
        self.txn
            .push(SetTransactionVisitor::visit_txn(row, app_id, payload)?);
        Ok(())
    }

    fn visit_domain_metadata<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        let domain = payload[0]
            .get_opt(row, "domainMetadata.domain")?
            .ok_or_else(|| required("domainMetadata.domain"))?;
        if payload[1]
            .get_str(row, "domainMetadata.configuration")?
            .is_none()
        {
            return Err(required("domainMetadata.configuration"));
        }
        if payload[2]
            .get_bool(row, "domainMetadata.removed")?
            .is_none()
        {
            return Err(required("domainMetadata.removed"));
        }
        self.domain_metadata
            .push(DomainMetadataVisitor::visit_domain_metadata(
                row, domain, payload,
            )?);
        Ok(())
    }

    fn visit_sidecar<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        self.sidecar.push(Sidecar {
            path: payload[0]
                .get_opt(row, "sidecar.path")?
                .ok_or_else(|| required("sidecar.path"))?,
            size_in_bytes: payload[1]
                .get_opt(row, "sidecar.sizeInBytes")?
                .ok_or_else(|| required("sidecar.sizeInBytes"))?,
            modification_time: payload[2]
                .get_opt(row, "sidecar.modificationTime")?
                .ok_or_else(|| required("sidecar.modificationTime"))?,
            tags: payload[3].get_opt(row, "sidecar.tags")?,
        });
        Ok(())
    }
}

#[cfg(test)]
#[derive(Default)]
struct CheckpointHintActionsVisitor {
    protocol: Option<Protocol>,
    meta_data: Option<Metadata>,
    checkpoint_metadata: Option<CheckpointMetadata>,
    txn: Vec<SetTransaction>,
    domain_metadata: Vec<DomainMetadata>,
    sidecar: Vec<Sidecar>,
    hint_counts: Option<HintCounts>,
    parent_nulls: Vec<Vec<bool>>,
    format_nulls: Vec<bool>,
}

#[cfg(test)]
impl CheckpointHintActions {
    pub(super) fn collect_batches(
        batches: impl IntoIterator<Item = KernelResult<Box<dyn EngineData>>>,
    ) -> KernelResult<Self> {
        let mut visitor = CheckpointHintActionsVisitor::default();
        for batch in batches {
            let batch = batch?;
            visitor.parent_nulls = HINT_RESULT_SCHEMA
                .fields()
                .map(|field| batch.is_null(&ColumnName::new([field.name().clone()])))
                .collect::<KernelResult<_>>()?;
            visitor.format_nulls = batch.is_null(&column_name!("metaData.format"))?;
            visitor.visit_rows_of(batch.as_ref())?;
        }
        Ok(Self {
            protocol: visitor.protocol.ok_or_else(|| {
                KernelError::scalar_conversion("protocol: exactly one row", "0 rows")
            })?,
            meta_data: visitor.meta_data.ok_or_else(|| {
                KernelError::scalar_conversion("metaData: exactly one row", "0 rows")
            })?,
            checkpoint_metadata: visitor.checkpoint_metadata.ok_or_else(|| {
                KernelError::scalar_conversion("checkpointMetadata: exactly one row", "0 rows")
            })?,
            txn: visitor.txn,
            domain_metadata: visitor.domain_metadata,
            sidecar: visitor.sidecar,
            hint_counts: visitor.hint_counts.ok_or_else(|| {
                KernelError::scalar_conversion("hintCounts: exactly one row", "0 rows")
            })?,
        })
    }
}

#[cfg(test)]
impl RowVisitor for CheckpointHintActionsVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| HINT_RESULT_SCHEMA.leaves(None));
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if getters.len() != self.selected_column_names_and_types().0.len()
            || self.parent_nulls.len() != HINT_RESULT_SCHEMA.num_fields()
            || self
                .parent_nulls
                .iter()
                .any(|nulls| nulls.len() != row_count)
            || self.format_nulls.len() != row_count
        {
            return Err(KernelError::internal_error(
                "Invalid checkpoint result getters or masks",
            ));
        }
        let mut remaining = getters;
        let mut payloads = Vec::with_capacity(HINT_RESULT_SCHEMA.num_fields());
        for field in HINT_RESULT_SCHEMA.fields() {
            let DataType::Struct(schema) = field.data_type() else {
                return Err(KernelError::internal_error(
                    "Checkpoint result payload must be a struct",
                ));
            };
            let (payload, rest) = remaining.split_at(schema.leaves(None).as_ref().0.len());
            payloads.push(payload);
            remaining = rest;
        }
        for row in 0..row_count {
            let mut active = self
                .parent_nulls
                .iter()
                .enumerate()
                .filter(|(_, nulls)| !nulls[row])
                .map(|(index, _)| index);
            let (Some(index), None) = (active.next(), active.next()) else {
                return Err(KernelError::scalar_conversion(
                    "exactly one non-null variant",
                    "invalid checkpoint result row",
                ));
            };
            let payload = payloads[index];
            match index {
                0 => self.visit_protocol(row, payload)?,
                1 => self.visit_metadata(row, payload)?,
                2 => self.visit_checkpoint_metadata(row, payload)?,
                3 => self.visit_txn(row, payload)?,
                4 => self.visit_domain_metadata(row, payload)?,
                5 => self.visit_sidecar(row, payload)?,
                6 => self.visit_hint_counts(row, payload)?,
                _ => {
                    return Err(KernelError::internal_error(
                        "Unknown checkpoint result payload",
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
impl CheckpointHintActionsVisitor {
    fn visit_protocol<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        for (index, name) in [
            (0, "protocol.minReaderVersion"),
            (1, "protocol.minWriterVersion"),
        ] {
            if payload[index].get_int(row, name)?.is_none() {
                return Err(required(name));
            }
        }
        for (index, name) in [
            (2, "protocol.readerFeatures"),
            (3, "protocol.writerFeatures"),
        ] {
            if let Some(list) = payload[index].get_list(row, name)?
                && list.iter().any(|value| value.is_none())
            {
                return Err(KernelError::invalid_struct_data(
                    "String list element cannot be null",
                ));
            }
        }
        let value = visit_protocol_at(row, payload)?.ok_or_else(|| required("protocol"))?;
        if self.protocol.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "protocol: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_metadata<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        if self.format_nulls[row] {
            return Err(required("metaData.format"));
        }
        for (index, name) in [
            (0, "metaData.id"),
            (3, "metaData.format.provider"),
            (5, "metaData.schemaString"),
        ] {
            if payload[index].get_str(row, name)?.is_none() {
                return Err(required(name));
            }
        }
        for (index, name) in [
            (4, "metaData.format.options"),
            (8, "metaData.configuration"),
        ] {
            if payload[index].get_map(row, name)?.is_none() {
                return Err(required(name));
            }
        }
        let list = payload[6]
            .get_list(row, "metaData.partitionColumns")?
            .ok_or_else(|| required("metaData.partitionColumns"))?;
        if list.iter().any(|value| value.is_none()) {
            return Err(KernelError::invalid_struct_data(
                "String list element cannot be null",
            ));
        }
        let value = visit_metadata_at(row, payload)?.ok_or_else(|| required("metaData"))?;
        if self.meta_data.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "metaData: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_checkpoint_metadata<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        let value = CheckpointMetadata {
            version: payload[0]
                .get_opt(row, "checkpointMetadata.version")?
                .ok_or_else(|| required("checkpointMetadata.version"))?,
            tags: payload[1].get_opt(row, "checkpointMetadata.tags")?,
        };
        if self.checkpoint_metadata.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "checkpointMetadata: at most one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }

    fn visit_txn<'a>(&mut self, row: usize, payload: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        let app_id = payload[0]
            .get_opt(row, "txn.appId")?
            .ok_or_else(|| required("txn.appId"))?;
        if payload[1].get_long(row, "txn.version")?.is_none() {
            return Err(required("txn.version"));
        }
        self.txn
            .push(SetTransactionVisitor::visit_txn(row, app_id, payload)?);
        Ok(())
    }

    fn visit_domain_metadata<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        let domain = payload[0]
            .get_opt(row, "domainMetadata.domain")?
            .ok_or_else(|| required("domainMetadata.domain"))?;
        if payload[1]
            .get_str(row, "domainMetadata.configuration")?
            .is_none()
        {
            return Err(required("domainMetadata.configuration"));
        }
        if payload[2]
            .get_bool(row, "domainMetadata.removed")?
            .is_none()
        {
            return Err(required("domainMetadata.removed"));
        }
        self.domain_metadata
            .push(DomainMetadataVisitor::visit_domain_metadata(
                row, domain, payload,
            )?);
        Ok(())
    }

    fn visit_sidecar<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let required =
            |name: &str| KernelError::invalid_struct_data(format!("field {name:?} cannot be null"));
        self.sidecar.push(Sidecar {
            path: payload[0]
                .get_opt(row, "sidecar.path")?
                .ok_or_else(|| required("sidecar.path"))?,
            size_in_bytes: payload[1]
                .get_opt(row, "sidecar.sizeInBytes")?
                .ok_or_else(|| required("sidecar.sizeInBytes"))?,
            modification_time: payload[2]
                .get_opt(row, "sidecar.modificationTime")?
                .ok_or_else(|| required("sidecar.modificationTime"))?,
            tags: payload[3].get_opt(row, "sidecar.tags")?,
        });
        Ok(())
    }

    fn visit_hint_counts<'a>(
        &mut self,
        row: usize,
        payload: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let schema = HintCounts::schema_ref();
        let values = schema
            .fields()
            .zip(payload)
            .map(|(field, getter)| read_scalar(*getter, row, field))
            .collect::<KernelResult<Vec<_>>>()?;
        let value = HintCounts::try_from(StructData::try_new(schema.clone(), values)?)?;
        if self.hint_counts.replace(value).is_some() {
            return Err(KernelError::scalar_conversion(
                "hintCounts: exactly one row",
                "at least 2 rows",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

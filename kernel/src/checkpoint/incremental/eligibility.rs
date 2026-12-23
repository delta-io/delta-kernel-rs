//! File origins must be checked before reconciliation can hide an inherited file.

use std::collections::HashMap;
use std::sync::LazyLock;

use super::CheckpointIneligibility;
use crate::engine_data::GetData;
use crate::log_replay::ActionsBatch;
use crate::schema::{ColumnName, ColumnNamesAndTypes, DataType, schema_ref};
use crate::table_properties::{ENABLE_ROW_TRACKING, ROW_TRACKING_SUSPENDED};
use crate::{KernelError, KernelResult, RowVisitor, Version};

pub(super) fn tracking_enabled(config: &HashMap<String, String>) -> bool {
    config
        .get(ENABLE_ROW_TRACKING)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        && config
            .get(ROW_TRACKING_SUSPENDED)
            .is_none_or(|value| value.eq_ignore_ascii_case("false"))
}

pub(super) struct SidecarReuseTailValidator {
    base: Version,
    pub(super) rejection: Option<CheckpointIneligibility>,
}

impl SidecarReuseTailValidator {
    pub(super) fn new(base: Version) -> Self {
        Self {
            base,
            rejection: None,
        }
    }

    pub(super) fn process_batch(&mut self, batch: ActionsBatch) -> KernelResult<ActionsBatch> {
        self.visit_rows_of(batch.actions.as_ref())?;
        Ok(batch)
    }
}

impl RowVisitor for SidecarReuseTailValidator {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            schema_ref! {
                nullable "add": {
                    nullable "path": STRING, nullable "defaultRowCommitVersion": LONG,
                },
                nullable "remove": {
                    nullable "path": STRING, nullable "defaultRowCommitVersion": LONG,
                },
                nullable "metaData": {
                    nullable "id": STRING, nullable "configuration": { STRING => nullable STRING },
                },
                nullable "protocol": { nullable "minReaderVersion": INTEGER },
            }
            .leaves(None)
        });
        COLUMNS.as_ref()
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [
            add,
            add_version,
            remove,
            remove_version,
            metadata,
            config,
            protocol,
        ] = getters
        else {
            return Err(KernelError::internal_error(
                "Expected tail eligibility getters",
            ));
        };
        for row in 0..row_count {
            // RESTORE can assign a fresh version to a file removed before Row Tracking.
            // Even a repetition of the existing protocol must invalidate reuse.
            if protocol
                .get_int(row, "protocol.minReaderVersion")?
                .is_some()
            {
                self.rejection
                    .get_or_insert(CheckpointIneligibility::ProtocolChange);
            }
            if metadata.get_str(row, "metaData.id")?.is_some()
                && !config
                    .get_map(row, "metaData.configuration")?
                    .is_some_and(|map| {
                        let config = map.materialize();
                        tracking_enabled(&config) && super::cleanup_retention_allows_reuse(&config)
                    })
            {
                self.rejection
                    .get_or_insert(CheckpointIneligibility::MetadataTransition);
            }
            for (path, version) in [(add, add_version), (remove, remove_version)] {
                if path.get_str(row, "path")?.is_none() {
                    continue;
                }
                let origin = version
                    .get_long(row, "defaultRowCommitVersion")?
                    .and_then(|value| Version::try_from(value).ok());
                let reason = match origin {
                    Some(value) if value <= self.base => CheckpointIneligibility::InheritedFile,
                    Some(_) => continue,
                    _ => CheckpointIneligibility::InvalidFileVersion,
                };
                self.rejection.get_or_insert(reason);
            }
        }
        Ok(())
    }
}

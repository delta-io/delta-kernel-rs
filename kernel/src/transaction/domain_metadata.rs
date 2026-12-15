use std::collections::HashSet;

use delta_kernel_derive::internal_api;
use itertools::Itertools;

use super::{CreateTable, ExecutionMode, Transaction};
use crate::actions::{DomainMetadata, INTERNAL_DOMAIN_PREFIX};
use crate::clustering::{CLUSTERING_DOMAIN_NAME, parse_clustering_columns};
use crate::error::{DeltaError, KernelError};
use crate::row_tracking::{
    ROW_TRACKING_DOMAIN_NAME, ROW_TRACKING_INITIAL_HIGH_WATER_MARK, RowTrackingDomainMetadata,
};
use crate::table_features::TableFeature;
use crate::{Engine, KernelResult, Result};

impl<MODE: ExecutionMode> Transaction<CreateTable, MODE> {
    /// Transforms the clustering configuration staged for table creation to add or update
    /// connector-specific fields.
    ///
    /// Requires `DataLayout::Clustered`, whose column list may be empty. The callback receives
    /// the serialized JSON configuration, including changes from prior successful calls. It must
    /// return a JSON object preserving the physical clustering column paths and their order.
    /// A successful transform replaces the staged configuration in place. If the callback or
    /// validation fails, the staged configuration is unchanged.
    ///
    /// For example, a connector can transform `{"clusteringColumns":[]}` into
    /// `{"clusteringColumns":[],"connectorVersion":1}` before committing the transaction.
    ///
    /// Extension fields are opaque to Kernel. Other writers may drop them when rewriting the
    /// domain; the Delta protocol does not guarantee their preservation.
    #[cfg_attr(not(feature = "internal-api"), allow(dead_code))]
    #[internal_api]
    pub(crate) fn transform_clustering_metadata(
        &mut self,
        transform: impl FnOnce(&str) -> KernelResult<String>,
    ) -> KernelResult<()> {
        let metadata = self
            .system_domain_metadata_additions
            .iter_mut()
            .find(|metadata| metadata.domain() == CLUSTERING_DOMAIN_NAME)
            .ok_or_else(|| {
                KernelError::generic("Clustering domain metadata is not staged by Kernel")
            })?;
        let pre_transform_config = metadata.configuration();
        let post_transform_config = transform(pre_transform_config)?;
        if !serde_json::from_str::<serde_json::Value>(&post_transform_config)?.is_object() {
            return Err(KernelError::generic(
                "Clustering metadata configuration must be a JSON object",
            ));
        }
        if parse_clustering_columns(&post_transform_config)?
            != parse_clustering_columns(pre_transform_config)?
        {
            return Err(KernelError::generic(
                "Clustering metadata transform cannot change clustering columns",
            ));
        }
        *metadata = DomainMetadata::new(CLUSTERING_DOMAIN_NAME.to_owned(), post_transform_config);
        Ok(())
    }
}

impl<STATE, MODE: ExecutionMode> Transaction<STATE, MODE> {
    /// Reads the row-tracking high-water mark at the transaction's read snapshot.
    ///
    /// Returns `None` for a create-table transaction or if the row-tracking domain is absent.
    pub(super) fn read_row_tracking_high_water_mark(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Option<i64>> {
        match &self.read_snapshot_opt {
            Some(snapshot) => snapshot.reader().get_row_tracking_high_water_mark(engine),
            None => Ok(None),
        }
    }

    /// Validate domain metadata operations for both create-table and existing-table transactions.
    ///
    /// Enforces the following rules:
    /// - DomainMetadata feature must be supported if any domain operations are present
    /// - System domains must correspond to a known feature
    /// - User domains cannot use the delta.* prefix (system-reserved)
    /// - Domain removals are not allowed in create-table transactions
    /// - No duplicate domains within a single transaction (across user and system operations)
    pub(super) fn validate_domain_metadata_operations(&self) -> Result<()> {
        // Feature validation (applies to all transactions with domain operations)
        let has_domain_ops = !self.system_domain_metadata_additions.is_empty()
            || self.provided_row_tracking_high_water_mark.is_some()
            || !self.user_domain_metadata_additions.is_empty()
            || !self.user_domain_removals.is_empty();

        // Early return if no domain operations to validate
        if !has_domain_ops {
            return Ok(());
        }

        if !self
            .effective_table_config
            .is_feature_supported(&TableFeature::DomainMetadata)
        {
            let source = KernelError::unsupported(
                "Domain metadata operations require writer version 7 and the 'domainMetadata' writer feature",
            );
            let domains = self
                .system_domain_metadata_additions
                .iter()
                .chain(self.user_domain_metadata_additions.iter())
                .map(|metadata| metadata.domain())
                .chain(self.user_domain_removals.iter().map(String::as_str))
                .chain(
                    self.provided_row_tracking_high_water_mark
                        .map(|_| ROW_TRACKING_DOMAIN_NAME),
                )
                .unique();
            return Err(
                DeltaError::domain_metadata_not_supported(domains, Some(Box::new(source))).into(),
            );
        }

        let is_create = self.is_create_table();
        let mut seen_domains = HashSet::with_capacity(
            self.system_domain_metadata_additions.len()
                + usize::from(self.provided_row_tracking_high_water_mark.is_some())
                + self.user_domain_metadata_additions.len()
                + self.user_domain_removals.len(),
        );

        // Validate system-domain additions produced by create-table transforms.
        for dm in &self.system_domain_metadata_additions {
            let domain = dm.domain();

            // Validate the system domain corresponds to a known feature
            self.validate_system_domain_feature(domain)?;

            // Check for duplicates
            if !seen_domains.insert(domain) {
                // TODO(#3421): Remove the legacy Generic source after the error migration.
                let source = KernelError::generic(format!(
                    "Metadata for domain {domain} already specified in this transaction"
                ));
                return Err(
                    DeltaError::duplicate_domain_metadata(domain, Some(Box::new(source))).into(),
                );
            }
        }

        // Validate the dedicated existing-table row-tracking operation with the other domains.
        if self.provided_row_tracking_high_water_mark.is_some() {
            self.validate_system_domain_feature(ROW_TRACKING_DOMAIN_NAME)?;
            // Defensive check. Create transactions supply system domains, while only update
            // transactions can set the high-water mark explicitly.
            if !seen_domains.insert(ROW_TRACKING_DOMAIN_NAME) {
                // TODO(#3421): Remove the legacy Generic source after the error migration.
                let source = KernelError::generic(format!(
                    "Metadata for domain {ROW_TRACKING_DOMAIN_NAME} already specified in this transaction"
                ));
                return Err(DeltaError::duplicate_domain_metadata(
                    ROW_TRACKING_DOMAIN_NAME,
                    Some(Box::new(source)),
                )
                .into());
            }
        }

        // Validate USER domain additions (via with_domain_metadata API)
        for dm in &self.user_domain_metadata_additions {
            let domain = dm.domain();

            // Users cannot add system domains via the public API
            if domain.starts_with(INTERNAL_DOMAIN_PREFIX) {
                return Err(KernelError::generic(
                    "Cannot modify domains that start with 'delta.' as those are system controlled",
                )
                .into());
            }

            // Check for duplicates (spans both system and user domains)
            if !seen_domains.insert(domain) {
                // TODO(#3421): Remove the legacy Generic source after the error migration.
                let source = KernelError::generic(format!(
                    "Metadata for domain {domain} already specified in this transaction"
                ));
                return Err(
                    DeltaError::duplicate_domain_metadata(domain, Some(Box::new(source))).into(),
                );
            }
        }

        // No removals allowed for create-table.
        // Note: CreateTableTransaction does not expose with_domain_metadata_removed(),
        // so this is a defensive check. See #1768.
        if is_create && !self.user_domain_removals.is_empty() {
            return Err(KernelError::unsupported(
                "Domain metadata removals are not supported in create-table transactions",
            )
            .into());
        }

        // Validate domain removals (for non-create-table)
        for domain in &self.user_domain_removals {
            // Cannot remove system domains
            if domain.starts_with(INTERNAL_DOMAIN_PREFIX) {
                return Err(KernelError::generic(
                    "Cannot modify domains that start with 'delta.' as those are system controlled",
                )
                .into());
            }

            // Check for duplicates
            if !seen_domains.insert(domain.as_str()) {
                return Err(KernelError::generic(format!(
                    "Metadata for domain {domain} already specified in this transaction"
                ))
                .into());
            }
        }

        Ok(())
    }

    /// Validate that a system domain corresponds to a known feature and that the feature is
    /// supported.
    ///
    /// This prevents arbitrary `delta.*` domains from entering a transaction through internal
    /// transforms or dedicated system-domain operations. Each known system domain must have its
    /// corresponding feature enabled in the protocol.
    fn validate_system_domain_feature(&self, domain: &str) -> KernelResult<()> {
        let table_config = &self.effective_table_config;

        // Map domain to its required feature
        let required_feature = match domain {
            ROW_TRACKING_DOMAIN_NAME => Some(TableFeature::RowTracking),
            CLUSTERING_DOMAIN_NAME => Some(TableFeature::ClusteredTable),
            _ => {
                return Err(KernelError::generic(format!(
                    "Unknown system domain '{domain}'. Only known system domains are allowed."
                )));
            }
        };

        // If the domain requires a feature, validate it's supported
        if let Some(feature) = required_feature
            && !table_config.is_feature_supported(&feature)
        {
            return Err(KernelError::generic(format!(
                "System domain '{domain}' requires the '{feature}' feature to be enabled"
            )));
        }

        Ok(())
    }

    /// Generate removal actions for user domain metadata by scanning the log.
    ///
    /// This performs an expensive log replay operation to fetch the previous configuration
    /// value for each domain being removed, as required by the Delta spec for tombstones.
    /// Returns an empty vector if there are no domain removals.
    pub(super) fn generate_user_domain_removal_actions(
        &self,
        engine: &dyn Engine,
    ) -> KernelResult<Vec<DomainMetadata>> {
        if self.user_domain_removals.is_empty() {
            return Ok(vec![]);
        }

        // Scan log to fetch existing configurations for tombstones.
        // Pass the specific set of domains to remove so that log replay can terminate early
        // once all target domains have been found, instead of replaying the entire log.
        let domains: HashSet<&str> = self
            .user_domain_removals
            .iter()
            .map(String::as_str)
            .collect();
        let existing_domains = self
            .read_snapshot()?
            .reader()
            .get_domain_metadatas_internal(engine, Some(&domains))?;

        // Create removal tombstones with pre-image configurations
        Ok(self
            .user_domain_removals
            .iter()
            .filter_map(|domain| {
                // If domain doesn't exist in the log, this is a no-op (filter it out)
                existing_domains.get(domain).map(|existing| {
                    DomainMetadata::remove(domain.clone(), existing.configuration().to_owned())
                })
            })
            .collect())
    }

    /// Generates domain metadata actions (assumes domain metadata operations have already
    /// been validated)
    ///
    /// Incorporates the calculated row-tracking high-water mark and returns the domain changes
    /// for action encoding, commit metadata, and the post-commit
    /// [`CrcDelta`](crate::crc::CrcDelta). Returns an error if a provided high-water mark is
    /// below the calculated value or if domain state cannot be read.
    ///
    /// This function may perform an expensive log replay operation if there are any domain
    /// removals. The log replay is required to fetch the previous configuration value for the
    /// domain to preserve in removal tombstones as mandated by the Delta spec.
    pub(super) fn generate_domain_metadata_actions(
        &self,
        engine: &dyn Engine,
        row_tracking_high_watermark: Option<RowTrackingDomainMetadata>,
    ) -> KernelResult<Vec<DomainMetadata>> {
        let removal_actions = self.generate_user_domain_removal_actions(engine)?;

        let row_tracking_high_watermark =
            if let Some(provided) = self.provided_row_tracking_high_water_mark {
                let calculated = match row_tracking_high_watermark {
                    Some(metadata) => metadata.high_water_mark(),
                    None => self
                        .read_snapshot()?
                        .reader()
                        .get_row_tracking_high_water_mark(engine)?
                        .unwrap_or(ROW_TRACKING_INITIAL_HIGH_WATER_MARK),
                };
                if provided < calculated {
                    return Err(KernelError::generic(format!(
                        "Provided row-tracking high-water mark {provided} cannot be less than the \
                         calculated value {calculated}",
                    )));
                }
                Some(RowTrackingDomainMetadata::new(provided))
            } else {
                row_tracking_high_watermark
            };

        // Generate the single row-tracking domain action, if any.
        let row_tracking_domain_action = row_tracking_high_watermark
            .map(DomainMetadata::try_from)
            .transpose()?
            .into_iter();

        // Chain all domain actions: system domains, row tracking, user domains, removals
        let dm_actions_vec: Vec<DomainMetadata> = self
            .system_domain_metadata_additions
            .iter()
            .cloned()
            .chain(row_tracking_domain_action)
            .chain(self.user_domain_metadata_additions.iter().cloned())
            .chain(removal_actions)
            .collect();

        Ok(dm_actions_vec)
    }
}

/// Returns the unique domains, or the caller's error for the first duplicate.
pub(super) fn validate_unique_domains<'a>(
    domains: impl IntoIterator<Item = &'a str>,
    duplicate_error: impl FnOnce(&str) -> KernelError,
) -> KernelResult<HashSet<&'a str>> {
    let domains = domains.into_iter();
    let mut seen = HashSet::with_capacity(domains.size_hint().0);
    for domain in domains {
        if !seen.insert(domain) {
            return Err(duplicate_error(domain));
        }
    }
    Ok(seen)
}

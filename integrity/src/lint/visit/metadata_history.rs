//! Borrowed historical metadata queries for ordinary finished callbacks.

use super::typed::{Diagnostics, State};

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Visits independently qualified mapping maxima for this selected original.
    pub(in crate::lint) fn mapping_maxima(
        &self,
        check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (history, frame) = self.value;
        history.mapping_maxima(
            frame.commit.metadata,
            frame.commit.actions.iter().any(|a| a.name == "metaData"),
            check,
            d,
        );
    }

    /// Visits the current ICT and the qualified immediate predecessor's required clock.
    pub(in crate::lint) fn timestamp_order(
        &self,
        check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (history, frame) = self.value;
        history.timestamp_order(frame.commit.metadata, check, d);
    }

    /// Visits independently qualified original ICT boundary markers.
    pub(in crate::lint) fn timestamp_markers(
        &self,
        check: impl FnMut(&str, Option<i64>, Option<i64>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (history, frame) = self.value;
        history.timestamp_markers(frame.commit.metadata, check, d);
    }

    /// Checks removals against strictly earlier original domain records, including tombstones.
    pub(in crate::lint) fn domain_removals(
        &self,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (history, _) = self.value;
        history.domain_removals(check, d);
    }
    /// Joins opaque tombstone payloads with their adjacent live preimages.
    pub(in crate::lint) fn domain_preimages(
        &self,
        check: impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (history, _) = self.value;
        history.domain_preimages(check, d);
    }
    /// Visits qualified adjacent row-tracking high-water marks.
    pub(in crate::lint) fn domain_watermarks(
        &self,
        check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let (history, frame) = self.value;
        let Some(domains) = frame.metadata_domains else {
            d.gap_here("governing domains unavailable");
            return;
        };
        history.domain_watermarks(
            frame.commit.metadata,
            frame.commit.actions,
            domains,
            check,
            d,
        );
    }

    /// Checks original-source enumeration while preserving independently available operands.
    pub(in crate::lint) fn begin_original(&self, d: &mut Diagnostics<'_, '_>) {
        self.value.0.original_enumeration(d);
    }
    /// Whether this actual original creates the initial table state.
    pub(in crate::lint) fn is_bootstrap(&self) -> bool {
        self.value.0.bootstrap()
    }
    /// Whether this original explicitly updates metadata.
    pub(in crate::lint) fn has_metadata(&self) -> bool {
        self.value
            .1
            .commit
            .actions
            .iter()
            .any(|a| a.name == "metaData")
    }
    /// Returns only this original's operation classification.
    pub(in crate::lint) fn own_operation(&self) -> Option<String> {
        self.value.0.own_operation()
    }
    /// Visits the qualified support flags at adjacent endpoints.
    pub(in crate::lint) fn support_pair(
        &self,
        key: &str,
        check: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .support_pair(self.value.1.commit.protocol, key, check, d);
    }
    /// Visits the effective protocol's independently qualified support flag.
    pub(in crate::lint) fn support(
        &self,
        key: &str,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .current_support(self.value.1.commit.protocol, key, check, d);
    }
    /// Resolves one preceding support capability without requiring table configuration.
    pub(in crate::lint) fn previous_support(
        &self,
        key: &str,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        self.value.0.previous_support(key, d)
    }
    /// Visits one effective activation independently of unrelated properties or schema fields.
    pub(in crate::lint) fn activation(
        &self,
        key: &str,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .current_activation(self.value.1.commit.metadata, key, check, d);
    }
    /// Resolves activation from qualified adjacent BEFORE metadata.
    pub(in crate::lint) fn previous_activation(
        &self,
        key: &str,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<bool> {
        self.value.0.previous_activation(key, d)
    }
    /// Visits source-qualified exclusive V3 activation states.
    pub(in crate::lint) fn v3_activation_pair(
        &self,
        check: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .v3_activation_pair(self.value.1.commit.metadata, check, d);
    }
    /// Visits adjacent partition-name populations in their original order.
    pub(in crate::lint) fn partition_lists(
        &self,
        check: impl FnMut(&[String], &[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .partitions(self.value.1.commit.metadata, check, d);
    }
    /// Visits validated adjacent mapping mode names.
    pub(in crate::lint) fn mapping_modes(
        &self,
        check: impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .mapping_modes(self.value.1.commit.metadata, check, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Visits retained native map keys as completely qualified canonical structs.
    pub(in crate::lint) fn native_map_keys(
        &self,
        check: impl FnMut(
            &delta_kernel::schema::StructType,
            &delta_kernel::schema::StructType,
            &mut Diagnostics<'_, '_>,
        ),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .native_map_keys(self.value.1.commit.metadata, check, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Visits the carried mapping watermark independently of table UUID changes.
    pub(in crate::lint) fn mapping_watermark(
        &self,
        check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .mapping_watermark(self.value.1.commit.metadata, check, d);
    }
    /// Visits current allocation bounds and strictly fresh historical allocations.
    pub(in crate::lint) fn mapping_allocations(
        &self,
        covering: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        fresh: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .mapping_allocations(self.value.1.commit.metadata, covering, fresh, d);
    }
    /// Visits historical ID/path relations with each original witness.
    pub(in crate::lint) fn mapping_paths(
        &self,
        check: impl FnMut(i64, &[String], i64, &[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .mapping_paths(self.value.1.commit.metadata, check, d);
    }
    /// Visits uniquely retained adjacent physical paths within the same table.
    pub(in crate::lint) fn adjacent_mapping_paths(
        &self,
        check: impl FnMut(i64, &[String], &[String], &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .adjacent_mapping_paths(self.value.1.commit.metadata, check, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Visits independently qualified current mapping activation.
    pub(in crate::lint) fn mapping_enabled(
        &self,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .mapping_enabled(self.value.1.commit.metadata, check, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Whether the actual original supplies a protocol action.
    pub(in crate::lint) fn has_protocol(&self) -> bool {
        self.value
            .1
            .commit
            .actions
            .iter()
            .any(|a| a.name == "protocol")
    }
    /// Visits independently qualified adjacent writer and reader version pairs.
    pub(in crate::lint) fn protocol_versions(
        &self,
        check: impl FnMut(Option<(i64, i64)>, Option<(i64, i64)>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .protocol_versions(self.value.1.commit.protocol, check, d);
    }
    /// Joins explicit support with positive use or a complete historical non-use proof.
    pub(in crate::lint) fn historical_feature_use(
        &self,
        key: &str,
        check: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .historical_feature_use(self.value.1.commit.protocol, key, check, d);
    }
    /// Keeps unavailable cleanup semantics for unknown declared features explicit.
    pub(in crate::lint) fn unknown_feature_removals(
        &self,
        known: &[&str],
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .unknown_feature_removals(self.value.1.commit.protocol, known, d);
    }
    /// Visits a property's independently qualified presence, including explicit null.
    pub(in crate::lint) fn property_presence(
        &self,
        key: &str,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .property_presence(self.value.1.commit.metadata, key, check, d);
    }
    /// Visits an absent or typed string property without a full configuration gate.
    pub(in crate::lint) fn property_text(
        &self,
        key: &str,
        check: impl FnMut(Option<&str>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .property_text(self.value.1.commit.metadata, key, check, d);
    }
    /// Visits a named column annotation's qualified presence.
    pub(in crate::lint) fn annotation_presence(
        &self,
        key: &str,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .annotation_presence(self.value.1.commit.metadata, key, check, d);
    }
    /// Visits known annotation names while retaining schema-population gaps.
    pub(in crate::lint) fn annotation_keys(
        &self,
        check: impl FnMut(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .annotation_keys(self.value.1.commit.metadata, check, d);
    }
    /// Visits independently qualified current configuration names.
    pub(in crate::lint) fn configuration_keys(
        &self,
        check: impl FnMut(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .configuration_keys(self.value.1.commit.metadata, check, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Joins original CURRENT_DEFAULT declarations with qualified adjacent column existence.
    pub(in crate::lint) fn current_defaults(
        &self,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .current_defaults(self.value.1.commit.metadata, check, d);
    }
    /// Visits independent identity parameters and an unchanged-step watermark pair.
    pub(in crate::lint) fn identity_values(
        &self,
        integers: impl FnMut(&str, i64, i64, &mut Diagnostics<'_, '_>),
        explicit: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        watermark: impl FnMut(i64, i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value.0.identity_values(
            self.value.1.commit.metadata,
            integers,
            explicit,
            watermark,
            d,
        );
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Visits RESTORE primitive pairs and qualified type-record associations.
    pub(in crate::lint) fn type_relations(
        &self,
        restore: impl FnMut(
            &delta_kernel::schema::PrimitiveType,
            &delta_kernel::schema::PrimitiveType,
            &mut Diagnostics<'_, '_>,
        ),
        record: impl FnMut(
            bool,
            &delta_kernel::schema::PrimitiveType,
            &delta_kernel::schema::PrimitiveType,
            &[String],
            &mut Diagnostics<'_, '_>,
        ),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .type_relations(self.value.1.commit.metadata, restore, record, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Visits qualified preceding partition dependencies against the resulting schema.
    pub(in crate::lint) fn partition_dependencies(
        &self,
        check: impl FnMut(&str, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .partition_dependencies(self.value.1.commit.metadata, check, d);
    }
    /// Visits qualified preceding clustering dependencies, independent of current tombstones.
    pub(in crate::lint) fn clustering_dependencies(
        &self,
        check: impl FnMut(&[String], bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .clustering_dependencies(self.value.1.commit.metadata, check, d);
    }
    /// Shares one qualified adjacent-column join across nullability and type predicates.
    pub(in crate::lint) fn evolution_columns(
        &self,
        checks: (
            impl FnMut(Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
            impl FnMut(Option<bool>, &mut Diagnostics<'_, '_>),
            impl FnMut(
                &delta_kernel::schema::PrimitiveType,
                &delta_kernel::schema::PrimitiveType,
                Option<bool>,
                &mut Diagnostics<'_, '_>,
            ),
            impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
            impl FnMut(&str, Option<bool>, Option<bool>, &mut Diagnostics<'_, '_>),
        ),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value.0.evolution_columns(checks, d);
    }
    /// Visits support for any declared alternative without turning uncertainty into absence.
    pub(in crate::lint) fn support_any(
        &self,
        keys: &[&str],
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .support_any(self.value.1.commit.protocol, keys, check, d);
    }
}

impl State<'_, crate::lint::metadata::historical::HistoricalMetadata> {
    /// Checks original required members while separately visiting usable summary presence.
    pub(in crate::lint) fn commit_summary(
        &self,
        ict: bool,
        catalog: bool,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value.0.commit_summary(ict, catalog, check, d);
    }
    /// Visits first-action evidence only when the actual original source establishes order.
    pub(in crate::lint) fn commit_summary_order(
        &self,
        check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value.0.commit_summary_order(check, d);
    }
    /// Joins a current transaction ID with strictly earlier qualified identifiers.
    pub(in crate::lint) fn catalog_transactions(
        &self,
        check: impl FnMut(&str, &str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value.0.catalog_transactions(check, d);
    }
    /// Visits enablement markers against this original's own version and ICT.
    pub(in crate::lint) fn current_enablement_markers(
        &self,
        check: impl FnMut(Option<i64>, Option<i64>, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.value
            .0
            .current_enablement_markers(self.value.1.commit.metadata, check, d);
    }
}

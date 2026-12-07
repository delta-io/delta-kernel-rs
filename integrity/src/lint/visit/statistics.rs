//! Scalar queries over the original commit's cached statistics documents.

use super::before::EffectiveMetadataProvider;
use super::typed::{Diagnostics, Prepared, Provider, State};
use crate::lint::actions::Action;
use crate::lint::metadata::Kind;
use crate::lint::{Fact, stats};

/// Requests cached statistics without constructing complete file actions or table configuration.
pub(in crate::lint) struct Statistics;

impl Provider for Statistics {
    type Value<'a> = &'a [Action];
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        Ok(prepared.commit.actions)
    }
}

/// Requests the resulting live-file index without requiring complete table configuration.
pub(in crate::lint) struct ResultingFiles;

impl Provider for ResultingFiles {
    type Value<'a> = &'a crate::lint::artifacts::replay::State;
    fn get<'a>(prepared: &'a Prepared<'_>) -> Result<Self::Value<'a>, String> {
        prepared
            .after
            .filter(|state| state.version == Some(prepared.commit.version))
            .ok_or_else(|| "resulting file state is unavailable at this commit version".into())
    }
}

impl State<'_, Statistics> {
    /// Checks optional source strings and their already prepared embedded object shape.
    pub(in crate::lint) fn representation(&self, d: &mut Diagnostics<'_, '_>) {
        for action in self.value.iter().filter(|action| action.name == "add") {
            let text = action.node.field("stats");
            if text.require(Kind::String, false, d.run) {
                text.embedded().require(Kind::Object, true, d.run);
            }
        }
    }

    /// Emits cached representation issues outside min/max leaves, without semantic prerequisites.
    pub(in crate::lint) fn fields(&self, d: &mut Diagnostics<'_, '_>) {
        for action in self.value.iter().filter(|action| action.name == "add") {
            stats::source_issues(&action.node, false, d.run);
        }
    }

    /// Checks cached bound representation issues and canonical scalar availability per leaf.
    pub(in crate::lint) fn types(&self, d: &mut Diagnostics<'_, '_>) {
        for action in self.value.iter().filter(|action| action.name == "add") {
            stats::source_issues(&action.node, true, d.run);
            let stats = action.node.field("stats").embedded();
            for field in ["minValues", "maxValues"] {
                stats::queries::typed_leaves(&stats.field(field), d.run);
            }
        }
    }

    /// Validates optional explicit tightness independently of schema and population availability.
    pub(in crate::lint) fn tightness(&self, d: &mut Diagnostics<'_, '_>) {
        for action in self.value.iter().filter(|action| action.name == "add") {
            let text = action.node.field("stats");
            if text.absent() || text.null() {
                d.source_inapplicable(&text);
            } else {
                text.embedded()
                    .field("tightBounds")
                    .require(Kind::Boolean, false, d.run);
            }
        }
    }

    /// Checks the existing independently resolved statistics-emission schema association.
    pub(in crate::lint) fn schema_binding(&self, d: &mut Diagnostics<'_, '_>) {
        for action in self.value.iter().filter(|action| action.name == "add") {
            let stats = action.node.field("stats").embedded();
            for name in ["minValues", "maxValues"] {
                let bound = stats.field(name);
                if bound.absent() || bound.null() {
                    d.source_inapplicable(&bound);
                } else if stats::emission_schema(&action.node).is_some() {
                    d.source_evaluated(&bound);
                } else {
                    d.source_block(
                        &bound,
                        "statistics emission schema cannot be independently established",
                    );
                }
            }
        }
    }

    /// Visits cached optional integer leaves with tight/live or wide/physical population bounds.
    pub(in crate::lint) fn null_counts(
        &self,
        check: impl Fn(i64, (Option<i64>, Option<bool>), &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        stats::queries::null_counts(self.value, d.run, check);
    }

    /// Visits cached primitive codec outcomes without requiring complete canonical file actions.
    pub(in crate::lint) fn partition_encodings(
        &self,
        check: impl Fn(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        stats::queries::partition_encodings(self.value, d.run, check);
    }

    /// Visits independently qualified physical counts and DV relationships in original add order.
    ///
    /// Absent or NULL statistics are optional. An unavailable count blocks only the paired DV
    /// comparison; the shared count query retains an independently established physical origin.
    pub(in crate::lint) fn counts(
        &self,
        record: impl Fn(i64, &mut Diagnostics<'_, '_>),
        deletion: impl Fn(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for action in self.value.iter().filter(|action| action.name == "add") {
            let file = &action.node;
            let text = file.field("stats");
            if text.absent() || text.null() {
                d.source_inapplicable(&text);
                continue;
            }
            let count = text.embedded().field("numRecords");
            if count.require(Kind::Integer, false, d.run)
                && let Some(value) = count.integer()
            {
                d.with_source(&count, |d| record(value, d));
            }
            let dv = file.field("deletionVector");
            if dv.absent() || dv.null() {
                continue;
            }
            let cardinality = dv.field("cardinality");
            let physical = match stats::num_records(file) {
                Fact::Usable { value, .. } => i64::try_from(value).ok(),
                _ => None,
            };
            match cardinality.integer().zip(physical) {
                Some((deleted, physical)) => d.with_source(&cardinality, |d| {
                    deletion(deleted, physical, d);
                    d.evaluated_here();
                }),
                None => d.source_block(
                    &cardinality,
                    "DV comparison requires independent physical records",
                ),
            }
        }
    }
}

impl State<'_, (Statistics, ResultingFiles)> {
    /// Pairs canonical bound Scalars and independent tight/physical/live population operands.
    ///
    /// The callback reports at the minimum and returns any completion for the maximum anchor.
    pub(in crate::lint) fn bounds(
        &self,
        check: impl Fn(
            Option<&delta_kernel::expressions::Scalar>,
            Option<&delta_kernel::expressions::Scalar>,
            Option<i64>,
            Option<bool>,
            Option<i64>,
            Option<i64>,
            &mut Diagnostics<'_, '_>,
        ) -> Option<crate::lint::Disposition>,
        d: &mut Diagnostics<'_, '_>,
    ) {
        let current = self.value.0.iter().filter(|action| action.name == "add");
        let selected: std::collections::BTreeSet<_> =
            current.clone().map(|action| &action.node.subject).collect();
        stats::queries::bounds(current.map(|action| &action.node), d.run, &check);
        for file in self.value.1.files.values() {
            if !selected.contains(&file.subject) {
                stats::queries::bounds(std::iter::once(file), d.run, &check);
            }
        }
        if self.value.1.version != Some(0) && !self.value.1.files_closed {
            d.gap_here("live statistics enumeration has missing or ambiguous history");
        }
    }
}

impl State<'_, (Statistics, EffectiveMetadataProvider)> {
    /// Visits physical key membership under current governing metadata, preserving literal names.
    pub(in crate::lint) fn partition_keys(
        &self,
        required: impl Fn(bool, &mut Diagnostics<'_, '_>),
        member: impl Fn(&str, bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        stats::queries::partition_keys(self.value.0, self.value.1, d.run, required, member);
    }
}

impl State<'_, ResultingFiles> {
    /// Visits resulting live-file statistics, qualifying only conditionally required columns.
    pub(in crate::lint) fn clustering_statistics(
        &self,
        present: impl Fn(bool, &mut Diagnostics<'_, '_>),
        count: impl Fn(bool, &mut Diagnostics<'_, '_>),
        required: impl Fn(
            (Option<i64>, Option<i64>, Option<bool>, Option<i64>),
        ) -> (Option<bool>, Option<bool>),
        nulls: impl Fn(bool, &mut Diagnostics<'_, '_>),
        bounds: impl Fn(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        stats::clustering::visit(self.value, d.run, present, count, required, nulls, bounds);
    }
}

#[cfg(test)]
mod tests {
    use super::{Prepared, Provider, ResultingFiles};
    use crate::lint::actions::CommitView;
    use crate::lint::artifacts::replay;

    #[rstest::rstest]
    #[case::before_only(None, false)]
    #[case::wrong_version(Some(6), false)]
    #[case::matching_after(Some(7), true)]
    fn resulting_files_requires_an_installed_matching_after(
        #[case] version: Option<u64>,
        #[case] available: bool,
    ) {
        // GIVEN: current actions have a real version, with independently optional replay context.
        let mut state = replay::State::default();
        state.version = Some(version.unwrap_or(7));
        let view = CommitView {
            version: 7,
            actions: &[],
            protocol: &state.protocol,
            metadata: &state.metadata,
            closed: true,
        };
        let prepared = Prepared::new(&view, None).with_before(Some(&state));
        let prepared = if version.is_some() {
            prepared.with_after(&state)
        } else {
            prepared
        };
        // WHEN: the capability is requested independently of full configuration construction.
        let result = ResultingFiles::get(&prepared);
        // THEN: BEFORE never substitutes for missing AFTER, and stale versions are unavailable.
        assert_eq!(result.is_ok(), available);
        if let Ok(after) = result {
            assert!(std::ptr::eq(after, &state));
        }
    }
}

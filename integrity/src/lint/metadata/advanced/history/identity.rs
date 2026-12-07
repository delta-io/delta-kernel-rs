//! Column introductions and identity parameters use the existing lifecycle/RESTORE index.
use super::History;
use crate::lint::Fact;
use crate::lint::metadata::advanced::identity::{identity_parameters, restore_version};
use crate::lint::metadata::advanced::mapping::mapping_mode;
use crate::lint::metadata::advanced::{Column, ColumnIdentity, resolve_column};
use crate::lint::metadata::{Node, related_node};
use crate::lint::visit::typed::Diagnostics;

impl History {
    pub(in crate::lint) fn current_defaults(
        &self,
        after: &Node,
        mut check: impl FnMut(bool, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding column population unavailable");
            return;
        };
        let previous = self.before_columns(before);
        let current = self.current_columns(after);
        let mapped = mapping_mode(before)
            .zip(mapping_mode(after))
            .map(|(old, new)| old && new);
        for gap in &current.gaps {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        for column in &current.columns {
            let default = column.field.field("metadata").field("CURRENT_DEFAULT");
            if default.absent() {
                d.source_inapplicable(&default);
                continue;
            }
            match resolve_column(column, previous, mapped) {
                Ok(previous) => d.with_source(&default, |d| check(previous.is_some(), d)),
                Err(reason) => d.source_block(&column.field, reason),
            }
        }
    }

    pub(in crate::lint) fn identity_values(
        &self,
        after: &Node,
        mut integers: impl FnMut(&str, i64, i64, &mut Diagnostics<'_, '_>),
        mut explicit: impl FnMut(bool, bool, &mut Diagnostics<'_, '_>),
        mut watermark: impl FnMut(i64, i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding identity lifecycle unavailable");
            return;
        };
        let Some(info) = &self.event_info else {
            d.source_block(after, "own identity operation unavailable");
            return;
        };
        let operation = info.field("operation");
        let restore = operation.string() == Some("RESTORE");
        let lifecycle_unknown = !restore
            && before
                .field("id")
                .string()
                .zip(after.field("id").string())
                .is_none_or(|(old, new)| old != new);
        let previous = self.before_columns(before);
        let current = self.current_columns(after);
        let mapped = mapping_mode(before)
            .zip(mapping_mode(after))
            .map(|(old, new)| old && new);
        for gap in &current.gaps {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        for column in &current.columns {
            let metadata = column.field.field("metadata");
            if metadata.field("delta.identity.start").absent() {
                continue;
            }
            if lifecycle_unknown {
                d.source_block(
                    &metadata,
                    "identity table lifecycle changed without qualified creation/reset intent",
                );
                continue;
            }
            let expected = if restore {
                self.historical_parameters(after, info, column, true, d)
            } else {
                match resolve_column(column, previous, mapped) {
                    Ok(Some(previous)) => match identity_parameters(previous) {
                        Fact::Usable { value, .. } => Some(value),
                        Fact::Absent { .. } => {
                            d.source_inapplicable(&metadata);
                            None
                        }
                        _ => {
                            d.source_block(
                                &metadata,
                                "preceding identity declaration is unavailable",
                            );
                            None
                        }
                    },
                    Ok(None) => self.historical_parameters(after, info, column, false, d),
                    Err(reason) => {
                        d.source_block(&column.field, reason);
                        None
                    }
                }
            };
            let Some(previous) = expected else {
                continue;
            };
            for key in ["delta.identity.start", "delta.identity.step"] {
                let old = previous.field(key);
                let new = metadata.field(key);
                if let Some((old_value, new_value)) = old.integer().zip(new.integer()) {
                    d.with_source(&related_node(&new, &old), |d| {
                        integers(key, old_value, new_value, d)
                    });
                } else {
                    d.source_block(&new, format!("identity guidance requires qualified {key}"));
                }
            }
            let old = previous.field("delta.identity.allowExplicitInsert");
            let new = metadata.field("delta.identity.allowExplicitInsert");
            if let Some((old_value, new_value)) = old.boolean().zip(new.boolean()) {
                d.with_source(&related_node(&new, &old), |d| {
                    explicit(old_value, new_value, d)
                });
            } else {
                d.source_block(
                    &new,
                    "identity guidance requires qualified delta.identity.allowExplicitInsert",
                );
            }
            let old = previous.field("delta.identity.highWaterMark");
            let new = metadata.field("delta.identity.highWaterMark");
            if old.absent() || new.absent() {
                d.source_inapplicable(&new);
                continue;
            }
            match (
                previous.field("delta.identity.step").integer(),
                metadata.field("delta.identity.step").integer(),
                old.integer(),
                new.integer(),
            ) {
                (Some(step), Some(current), Some(old_value), Some(new_value))
                    if step == current && step != 0 =>
                {
                    d.with_source(&related_node(&new, &old), |d| {
                        watermark(step, old_value, new_value, d)
                    });
                }
                (Some(old), Some(new_step), _, _) if old != new_step => d.source_inapplicable(&new),
                _ => d.source_block(
                    &new,
                    "identity high-water direction requires known unchanged step and values",
                ),
            }
        }
    }

    fn historical_parameters(
        &self,
        after: &Node,
        info: &Node,
        column: &Column,
        restore: bool,
        d: &mut Diagnostics<'_, '_>,
    ) -> Option<Node> {
        let history = self;
        let current_version = self.event_version?;
        let metadata = column.field.field("metadata");
        let version = if restore {
            let Some(version) = restore_version(info).filter(|version| *version < current_version)
            else {
                d.source_block(
                    &metadata,
                    "historical identity restoration requires its own version-qualified target",
                );
                return None;
            };
            if !history.schema_known_at(version) {
                d.source_block(
                    &metadata,
                    "RESTORE target identity enumeration is unavailable",
                );
                return None;
            }
            version
        } else {
            current_version.saturating_sub(1)
        };
        let Some(key) = history.resolve_identity(column, after, current_version, info) else {
            d.source_block(
                &metadata,
                "historical identity lifecycle cannot be resolved",
            );
            return None;
        };
        if !restore && matches!(key, ColumnIdentity::Logical(..)) {
            d.source_inapplicable(&metadata);
            return None;
        }
        if restore && !history.present_at(&key, version) {
            d.source_block(
                &metadata,
                "claimed identity is not established at the RESTORE target",
            );
            return None;
        }
        let Some(event) = history.parameters_at(&key, version) else {
            d.source_inapplicable(&metadata);
            return None;
        };
        if !restore
            && (history.next_version != current_version
                || history
                    .last_knowledge_gap
                    .is_some_and(|gap| gap > event.version))
        {
            d.source_block(
                &metadata,
                "intervening history cannot establish the latest identity parameters",
            );
            return None;
        }
        match &event.parameters {
            Fact::Usable { value, .. } => Some(value.clone()),
            Fact::Absent { .. } => {
                d.source_inapplicable(&metadata);
                None
            }
            _ => {
                d.source_block(
                    &metadata,
                    "historical identity parameters are unavailable or ambiguous",
                );
                None
            }
        }
    }
}

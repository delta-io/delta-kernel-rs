//! Qualified column joins share the existing inventory and identity resolution.

use super::History;
use crate::lint::metadata::Node;
use crate::lint::metadata::advanced::{Inventory, resolve_column, type_tag};
use crate::lint::metadata::related_node;
use crate::lint::visit::typed::Diagnostics;
use delta_kernel::schema::StructType;

impl History {
    pub(in crate::lint) fn native_map_keys(
        &self,
        after: &Node,
        mut check: impl FnMut(&StructType, &StructType, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "preceding native map schema unavailable");
            return;
        };
        let before = self.before_columns(before);
        let after = self.current_columns(after);
        for gap in before.gaps.iter().chain(&after.gaps) {
            d.source_block(
                gap,
                "required schema child cannot be traversed unambiguously",
            );
        }
        for column in &before.columns {
            let old_type = column.field.field("type");
            let old_key = old_type.field("keyType");
            if type_tag(&old_type).string() != Some("map")
                || type_tag(&old_key).string() != Some("struct")
            {
                continue;
            }
            let current = match resolve_column(column, after, Some(false)) {
                Ok(Some(current)) => current,
                Ok(None) => continue,
                Err(reason) => {
                    d.source_block(&column.field, reason);
                    continue;
                }
            };
            let new_type = current.field.field("type");
            let new_key = new_type.field("keyType");
            if type_tag(&new_type).string() != Some("map")
                || type_tag(&new_key).string() != Some("struct")
            {
                d.source_inapplicable(&current.field);
                continue;
            }
            match (old_key.struct_type(), new_key.struct_type()) {
                (Some(old), Some(new)) => {
                    d.with_source(&related_node(&new_key, &old_key), |d| check(old, new, d))
                }
                (None, _) => d.source_block(
                    &old_key,
                    "preceding struct key needs complete original subtree qualification",
                ),
                (_, None) => d.source_block(
                    &new_key,
                    "current struct key needs complete original subtree qualification",
                ),
            }
        }
    }
}

impl History {
    pub(super) fn current_columns(&self, metadata: &Node) -> &Inventory {
        self.event_inventory.get_or_init(|| {
            std::sync::Arc::new(Inventory::new(&metadata.field("schemaString").embedded()))
        })
    }
    pub(super) fn before_columns(&self, metadata: &Node) -> &Inventory {
        self.before_inventory.get_or_init(|| {
            std::sync::Arc::new(Inventory::new(&metadata.field("schemaString").embedded()))
        })
    }
}

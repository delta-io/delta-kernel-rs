//! Historical feature-use observations share the existing branch inventory.
use super::super::{Kind, Node, property};
use super::mapping::mapping_mode;
use super::{History, Inventory, enabled_value};

impl History {
    pub(super) fn observe_use(&mut self, metadata: &Node, inventory: &Inventory) {
        for (feature, key) in [
            ("appendOnly", "delta.appendOnly"),
            ("changeDataFeed", "delta.enableChangeDataFeed"),
        ] {
            match enabled_value(metadata, key) {
                Some(true) => {
                    self.uses
                        .entry(feature)
                        .or_insert_with(|| property(metadata, key));
                }
                Some(false) => {}
                None => {
                    self.unknown_use.insert(feature);
                }
            }
        }
        match mapping_mode(metadata) {
            Some(true) => {
                self.uses
                    .entry("columnMapping")
                    .or_insert_with(|| property(metadata, "delta.columnMapping.mode"));
            }
            Some(false) => {}
            None => {
                self.unknown_use.insert("columnMapping");
            }
        }
        let configuration = metadata.field("configuration");
        if configuration.kind(Kind::Object) {
            for (key, node) in configuration.members() {
                if key.starts_with("delta.constraints.") {
                    self.uses.entry("checkConstraints").or_insert(node);
                }
            }
        } else {
            self.unknown_use.insert("checkConstraints");
        }
        for feature in ["invariants", "generatedColumns", "identityColumns"] {
            if !inventory.gaps.is_empty() {
                self.unknown_use.insert(feature);
            }
        }
        for column in &inventory.columns {
            let metadata = column.field.field("metadata");
            if metadata.absent() {
                continue;
            }
            if !metadata.kind(Kind::Object) {
                self.unknown_use
                    .extend(["invariants", "generatedColumns", "identityColumns"]);
                continue;
            }
            for (key, node) in metadata.members() {
                let feature = match key.as_str() {
                    "delta.invariants" => "invariants",
                    "delta.generationExpression" => "generatedColumns",
                    key if key.starts_with("delta.identity.") => "identityColumns",
                    _ => continue,
                };
                self.uses.entry(feature).or_insert(node);
            }
        }
    }
}

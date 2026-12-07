use std::collections::BTreeSet;

use super::{Kind, Node};
use crate::lint::Fact;
use crate::lint::rules::RuleRun;

/// Qualified support, separate from a property's activation or an observed feature use.
pub(in crate::lint) struct Features {
    protocol: Node,
}

impl Features {
    pub(super) fn new(protocol: &Node) -> Self {
        Self {
            protocol: protocol.clone(),
        }
    }

    pub(super) fn has(&self, feature: &str) -> Fact<bool> {
        let Some(info) = catalog(feature) else {
            return Fact::Unavailable {
                reason: format!("unrecognized protocol feature {feature}"),
                origins: self.protocol.origins().to_vec(),
            };
        };
        let writer = self.side(feature, false, info);
        if !info.reader {
            return writer;
        }
        let reader = self.side(feature, true, info);
        let mut combined = writer.origins().to_vec();
        combined.extend_from_slice(reader.origins());
        match (writer, reader) {
            (
                Fact::Usable {
                    value: writer,
                    mut origins,
                },
                Fact::Usable {
                    value: reader,
                    origins: other,
                },
            ) => {
                origins.extend(other);
                Fact::Usable {
                    value: writer && reader,
                    origins,
                }
            }
            (mut fact, Fact::Usable { .. }) | (_, mut fact) => {
                match &mut fact {
                    Fact::Usable { origins, .. }
                    | Fact::Absent { origins }
                    | Fact::Malformed { origins }
                    | Fact::Ambiguous { origins }
                    | Fact::Unavailable { origins, .. } => *origins = combined,
                }
                fact
            }
        }
    }

    pub(super) fn require(&self, names: &[&str], node: &Node, run: &mut RuleRun<'_>) {
        self.protocol.evaluated(run);
        let mut uncertain = None;
        let mut origins = node.origins().to_vec();
        for name in names {
            let fact = self.has(name);
            origins.extend_from_slice(fact.origins());
            match fact {
                Fact::Usable { value: true, .. } => {
                    node.evaluated(run);
                    return;
                }
                Fact::Usable { value: false, .. } => {}
                fact => uncertain = Some(fact),
            }
        }
        let mut seen_origins = BTreeSet::new();
        origins.retain(|origin| seen_origins.insert(origin.clone()));
        let mut observed = node.clone();
        *super::fact_origins_mut(&mut observed.fact) = origins;
        if uncertain.is_some() {
            observed.block(
                run,
                format!("cannot establish protocol support for one of {names:?}"),
            );
        } else {
            observed.violation(
                run,
                &format!("protocol support for one of {names:?}"),
                "required feature is not supported",
            );
        }
    }

    pub(super) fn side(&self, feature: &str, reader: bool, info: FeatureInfo) -> Fact<bool> {
        let version = self.protocol.field(if reader {
            "minReaderVersion"
        } else {
            "minWriterVersion"
        });
        let modern = if reader { 3 } else { 7 };
        let Some(number) = version.integer() else {
            return uncertain(&version);
        };
        if !(1..=i64::from(i32::MAX)).contains(&number) {
            return Fact::Malformed {
                origins: version.origins().to_vec(),
            };
        }
        if number > modern {
            return Fact::Unavailable {
                reason: "semantics of a future protocol version are not implemented".into(),
                origins: version.origins().to_vec(),
            };
        }
        if number < modern {
            return Fact::Usable {
                value: if reader {
                    feature == "columnMapping" && number == 2
                } else {
                    info.legacy.is_some_and(|minimum| number >= minimum)
                },
                origins: version.origins().to_vec(),
            };
        }
        let array = self.protocol.field(if reader {
            "readerFeatures"
        } else {
            "writerFeatures"
        });
        if !array.kind(Kind::Array) {
            return uncertain(&array);
        }
        let values = array.elements();
        let mut seen = BTreeSet::new();
        for value in &values {
            let Some(name) = value.string() else {
                return Fact::Malformed {
                    origins: array.origins().to_vec(),
                };
            };
            if !seen.insert(name) {
                return Fact::Ambiguous {
                    origins: array.origins().to_vec(),
                };
            }
        }
        let mut origins = version.origins().to_vec();
        origins.extend_from_slice(array.origins());
        if matches!(feature, "timestampNtz" | "timestampWithoutTimezone")
            && seen.contains("timestampWithoutTimezone")
            && (!seen.contains(feature) || feature == "timestampWithoutTimezone")
        {
            return Fact::Unavailable {
                reason: "noncanonical timestamp feature alias requires compatibility evidence"
                    .into(),
                origins,
            };
        }
        Fact::Usable {
            value: seen.contains(feature),
            origins,
        }
    }
}

fn uncertain(node: &Node) -> Fact<bool> {
    let origins = node.origins().to_vec();
    match &node.fact {
        Fact::Ambiguous { .. } => Fact::Ambiguous { origins },
        Fact::Unavailable { reason, .. } => Fact::Unavailable {
            reason: reason.clone(),
            origins,
        },
        Fact::Absent { .. } => Fact::Absent { origins },
        _ => Fact::Malformed { origins },
    }
}

macro_rules! feature_catalog {
    ($($($name:literal)|+ => $value:expr,)+) => {
        pub(super) fn catalog(name: &str) -> Option<FeatureInfo> {
            let (reader, legacy, dependencies, gap): (_, _, &'static [&'static str], _) =
                match name { $($($name)|+ => $value,)+ _ => return None };
            Some(FeatureInfo { reader, legacy, dependencies, gap })
        }
        pub(super) fn catalog_names() -> impl Iterator<Item = &'static str> {
            [$($($name,)+)+].into_iter()
        }
    };
}
feature_catalog! {

        "appendOnly" | "invariants" => (false, Some(2), &[], None),
        "checkConstraints" => (false, Some(3), &[], None),
        "changeDataFeed" | "generatedColumns" => (false, Some(4), &[], None),
        "identityColumns" => (false, Some(6), &[], None),
        "columnMapping" => (true, Some(5), &[], None),
        "domainMetadata"
        | "inCommitTimestamp"
        | "checkpointProtection"
        | "allowColumnDefaults"
        | "materializePartitionColumns" => (false, None, &[], None),
        "rowTracking" | "clustering" | "collations" | "collations-preview" => {
            (false, None, &["domainMetadata"], None)
        },
        "deletionVectors"
        | "timestampNtz"
        | "timestampWithoutTimezone"
        | "variantType"
        | "variantType-preview"
        | "v2Checkpoint"
        | "vacuumProtocolCheck"
        | "typeWidening"
        | "typeWidening-preview"
        | "fileType"
        | "fileType-preview"
        | "geospatial" => (true, None, &[], None),
        "variantShredding" => (true, None, &["variantType"], None),
        "variantShredding-preview" => (true, None, &["variantType-preview"], None),
        "icebergCompatV1" | "icebergCompatV2" => (false, None, &["columnMapping"], None),
        "icebergCompatV3" => (false, None, &["columnMapping", "rowTracking"], None),
        "icebergNativeV4-preview" => (false, None, &[], None),
        "catalogManaged" | "catalogOwned-preview" => (
            true,
            None,
            &["inCommitTimestamp"],
            Some(
                "catalog-managed metadata ownership and ratification contracts are not fully \
                 inspected",
            ),
        ),
        "adaptiveMetadata-preview" => (
            true,
            None,
            &[
                "columnMapping",
                "rowTracking",
                "domainMetadata",
                "deletionVectors",
                "inCommitTimestamp",
            ],
            Some("adaptive metadata roots, manifests and checkpoint contracts are not implemented"),
        ),

}

#[derive(Clone, Copy)]
pub(super) struct FeatureInfo {
    pub(super) reader: bool,
    pub(super) legacy: Option<i64>,
    pub(super) dependencies: &'static [&'static str],
    pub(super) gap: Option<&'static str>,
}

// This catalog is independent of Kernel's supported operations and validation restrictions.

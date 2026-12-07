//! Protocol retention and cleanup predicates over qualified scalar operands.
use super::HistoricalMetadata;
use crate::lint::visit::typed::{Diagnostics, State};

pub(super) fn protocol_upgrade(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() || !state.has_protocol() {
        d.inapplicable_here();
        return;
    }
    state.protocol_versions(
        |writer, reader, d| {
            let writer_upgrade = match writer {
                Some((old, new)) if (1..=7).contains(&old) && (1..=7).contains(&new) => {
                    old < 7 && new == 7
                }
                _ => {
                    d.gap_here("writer capability regime cannot be established");
                    false
                }
            };
            let reader_upgrade = match reader {
                Some((old, new)) if (1..=3).contains(&old) && (1..=3).contains(&new) => {
                    old < 3 && new == 3
                }
                _ => {
                    d.gap_here("reader capability regime cannot be established");
                    false
                }
            };
            if !writer_upgrade && !reader_upgrade {
                d.inapplicable_here();
                return;
            }
            for (feature, minimum) in [
                ("appendOnly", 2),
                ("invariants", 2),
                ("checkConstraints", 3),
                ("changeDataFeed", 4),
                ("generatedColumns", 4),
                ("columnMapping", 5),
                ("identityColumns", 6),
            ] {
                let implicit_writer =
                    writer_upgrade && writer.is_some_and(|(old, _)| old >= minimum);
                let implicit_reader = feature == "columnMapping"
                    && reader_upgrade
                    && reader.is_some_and(|(old, _)| old == 2);
                if implicit_writer || implicit_reader {
                    state.historical_feature_use(
                        feature,
                        |supported, used, d| {
                            if !supported && used {
                                d.violation_here(
                                    &format!("explicit support for historically used {feature}"),
                                    "used legacy capability omitted on upgrade",
                                );
                            } else {
                                d.evaluated_here();
                            }
                        },
                        d,
                    );
                }
            }
        },
        d,
    );
}

pub(super) fn protocol_drop(
    state: &State<'_, HistoricalMetadata>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    state.begin_original(d);
    if state.is_bootstrap() || !state.has_protocol() {
        d.inapplicable_here();
        return;
    }
    let mut upgrading = false;
    state.protocol_versions(
        |writer, _, _| {
            upgrading = writer.is_some_and(|(old, new)| (1..7).contains(&old) && new == 7);
        },
        d,
    );
    if upgrading {
        d.inapplicable_here();
        return;
    }
    let known = [
        "appendOnly",
        "invariants",
        "checkConstraints",
        "changeDataFeed",
        "generatedColumns",
        "identityColumns",
        "columnMapping",
        "typeWidening",
        "typeWidening-preview",
        "deletionVectors",
        "rowTracking",
        "v2Checkpoint",
        "inCommitTimestamp",
        "checkpointProtection",
        "icebergCompatV1",
        "icebergCompatV2",
        "icebergCompatV3",
        "timestampNtz",
        "variantType",
        "domainMetadata",
        "clustering",
        "allowColumnDefaults",
    ];
    state.unknown_feature_removals(&known, d);
    for feature in known {
        state.support_pair(
            feature,
            |before, after, d| {
                if !before || after {
                    return;
                }
                match feature {
                    "typeWidening" | "typeWidening-preview" => {
                        absent_property(
                            state,
                            "delta.enableTypeWidening",
                            "delta.enableTypeWidening unset on feature removal",
                            d,
                        );
                        state.annotation_presence(
                            "delta.typeChanges",
                            |present, d| {
                                if present {
                                    d.violation_here(
                                        "no delta.typeChanges annotation on \
                            widening feature removal",
                                        "type-change history remains",
                                    );
                                }
                            },
                            d,
                        );
                    }
                    "columnMapping" => {
                        state.mapping_enabled(
                            |enabled, d| {
                                if enabled {
                                    d.violation_here(
                                        "mapping disabled when columnMapping is removed",
                                        "mapping mode remains enabled",
                                    );
                                }
                            },
                            d,
                        );
                        state.annotation_keys(
                            |key, d| {
                                if key.starts_with("delta.columnMapping.") {
                                    d.violation_here(
                                        "mapping annotations removed with columnMapping \
                            support",
                                        format!("{key} remains"),
                                    );
                                }
                            },
                            d,
                        );
                    }
                    "deletionVectors" => disabled(state, "delta.enableDeletionVectors", d),
                    "rowTracking" => {
                        if state.previous_activation("delta.enableRowTracking", d) == Some(true) {
                            d.violation_here(
                                "activation disabled on feature removal",
                                "delta.enableRowTracking is true",
                            );
                        }
                        if state.previous_activation("delta.rowTrackingSuspended", d) == Some(false)
                        {
                            d.violation_here(
                                "pre-downgrade row tracking suspended",
                                "not suspended",
                            );
                        }
                        for key in [
                            "delta.enableRowTracking",
                            "delta.rowTrackingSuspended",
                            "delta.rowTracking.materializedRowIdColumnName",
                            "delta.rowTracking.materializedRowCommitVersionColumnName",
                        ] {
                            absent_property(
                                state,
                                key,
                                "row-tracking properties removed at the downgrade commit",
                                d,
                            );
                        }
                    }
                    "checkConstraints" => state.configuration_keys(
                        |key, d| {
                            if key.starts_with("delta.constraints.") {
                                d.violation_here(
                                    "no CHECK constraints when checkConstraints support \
                        is removed",
                                    format!("{key} remains"),
                                );
                            }
                        },
                        d,
                    ),
                    "v2Checkpoint" => state.property_text(
                        "delta.checkpointPolicy",
                        |policy, d| match policy {
                            Some("v2") => d.violation_here(
                                "non-V2 checkpoint policy on V2 support \
                        removal",
                                "v2",
                            ),
                            Some("classic") => d.evaluated_here(),
                            None => d.inapplicable_here(),
                            _ => d.gap_here("checkpoint policy on removal cannot be established"),
                        },
                        d,
                    ),
                    "inCommitTimestamp" => {
                        disabled(state, "delta.enableInCommitTimestamps", d);
                        for key in [
                            "delta.inCommitTimestampEnablementVersion",
                            "delta.inCommitTimestampEnablementTimestamp",
                        ] {
                            absent_property(
                                state,
                                key,
                                "ICT enablement markers removed when dropping support",
                                d,
                            );
                        }
                    }
                    "checkpointProtection" => absent_property(
                        state,
                        "delta.requireCheckpointProtectionBeforeVersion",
                        "protection boundary removed with checkpointProtection",
                        d,
                    ),
                    _ => {}
                }
                match feature {
                    "inCommitTimestamp" | "checkConstraints" | "clustering" => d.evaluated_here(),
                    "columnMapping" | "typeWidening" | "typeWidening-preview" | "v2Checkpoint" => d
                        .gap_here(&format!(
                            "removed {feature} requires retained-file and \
                        protected-history proof"
                        )),
                    "deletionVectors" => d.gap_here(
                        "DV removal requires active-DV absence and \
                        protected-history proof",
                    ),
                    "rowTracking" => d.gap_here(
                        "row-tracking removal requires no active \
                    baseRowId/defaultRowCommitVersion",
                    ),
                    "checkpointProtection" => d.gap_here(
                        "protection removal requires a reliable checkpoint and \
                        boundary truncation",
                    ),
                    _ => d.gap_here(&format!(
                        "removability/cleanup contract for {feature} is \
                    not established"
                    )),
                }
            },
            d,
        );
    }
}

fn absent_property(
    state: &State<'_, HistoricalMetadata>,
    key: &str,
    expected: &str,
    d: &mut Diagnostics<'_, '_>,
) {
    state.property_presence(
        key,
        |present, d| {
            if present {
                d.violation_here(expected, format!("{key} remains"));
            }
        },
        d,
    );
}
fn disabled(state: &State<'_, HistoricalMetadata>, key: &str, d: &mut Diagnostics<'_, '_>) {
    state.activation(
        key,
        |enabled, d| {
            if enabled {
                d.violation_here(
                    "activation disabled on feature removal",
                    format!("{key} is true"),
                );
            } else {
                d.evaluated_here();
            }
        },
        d,
    );
}

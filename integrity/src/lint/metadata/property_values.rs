use delta_kernel::expressions::ColumnName;

pub(super) enum Validation {
    Valid,
    Invalid { expected: String, observed: String },
    Blocked(&'static str),
}

pub(in crate::lint) fn known(key: &str) -> bool {
    property_syntax(key) != PropertySyntax::Unknown
}

pub(super) fn validate(key: &str, text: &str) -> Validation {
    let valid = match property_syntax(key) {
        PropertySyntax::Boolean => boolean(text),
        PropertySyntax::AutoCompact => boolean(text) || matches!(text, "auto" | "legacy"),
        PropertySyntax::Integer(minimum) => integer(text, minimum),
        PropertySyntax::Mapping => matches!(text, "none" | "name" | "id"),
        PropertySyntax::CheckpointPolicy => matches!(text, "classic" | "v2"),
        PropertySyntax::Isolation => matches!(
            text.to_ascii_lowercase().as_str(),
            "serializable" | "writeserializable" | "snapshotisolation"
        ),
        PropertySyntax::Interval => return interval(text),
        PropertySyntax::ColumnList => {
            return match ColumnName::parse_column_name_list(text) {
                Ok(_) => Validation::Valid,
                Err(error) => Validation::Invalid {
                    expected: "valid column name list".into(),
                    observed: error.to_string(),
                },
            };
        }
        PropertySyntax::Nonempty => !text.is_empty(),
        PropertySyntax::ParquetVersion => parquet_version(text),
        PropertySyntax::Codec => {
            if !matches!(
                text.to_ascii_lowercase().as_str(),
                "none"
                    | "uncompressed"
                    | "snappy"
                    | "gzip"
                    | "lz4"
                    | "lz4_raw"
                    | "zstd"
                    | "brotli"
                    | "lzo"
            ) {
                return Validation::Blocked(
                    "unrecognized compression codec is not proof of invalid metadata",
                );
            }
            true
        }
        PropertySyntax::FileType => {
            return Validation::Blocked("file-type write location semantics are not implemented");
        }
        PropertySyntax::Constraint => key != "delta.constraints.",
        PropertySyntax::Unknown => true,
    };
    if valid {
        Validation::Valid
    } else {
        Validation::Invalid {
            expected: format!("valid value for known property {key}"),
            observed: text.into(),
        }
    }
}

fn boolean(text: &str) -> bool {
    text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false")
}

fn integer(text: &str, minimum: i64) -> bool {
    text.parse::<i64>().is_ok_and(|value| value >= minimum)
}

fn parquet_version(text: &str) -> bool {
    if text == "1.0.0" {
        return true;
    }
    let parts: Vec<_> = text.split('.').collect();
    matches!(
        parts.as_slice(), ["2", minor, patch]
        if !minor.is_empty() && !patch.is_empty()
            && minor.bytes().all(|byte| byte.is_ascii_digit())
            && patch.bytes().all(|byte| byte.is_ascii_digit())
    )
}

fn interval(text: &str) -> Validation {
    let parts: Vec<_> = text.split_whitespace().collect();
    if let [prefix, number, unit] = parts.as_slice()
        && prefix.eq_ignore_ascii_case("interval")
        && number.parse::<i64>().is_ok_and(|value| value >= 0)
        && matches!(
            unit.to_ascii_lowercase().as_str(),
            "microsecond"
                | "microseconds"
                | "millisecond"
                | "milliseconds"
                | "second"
                | "seconds"
                | "minute"
                | "minutes"
                | "hour"
                | "hours"
                | "day"
                | "days"
                | "week"
                | "weeks"
        )
    {
        return Validation::Valid;
    }
    if text
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("interval ")
    {
        Validation::Blocked("interval is outside the supported fixed-unit nonnegative subset")
    } else {
        Validation::Invalid {
            expected: "fixed-unit nonnegative interval".into(),
            observed: text.into(),
        }
    }
}

#[derive(PartialEq)]
enum PropertySyntax {
    Boolean,
    AutoCompact,
    Integer(i64),
    Mapping,
    CheckpointPolicy,
    Isolation,
    Interval,
    ColumnList,
    Nonempty,
    ParquetVersion,
    Codec,
    FileType,
    Constraint,
    Unknown,
}

fn property_syntax(key: &str) -> PropertySyntax {
    match key {
        "delta.appendOnly"
        | "delta.enableChangeDataFeed"
        | "delta.enableDeletionVectors"
        | "delta.enableTypeWidening"
        | "delta.enableIcebergCompatV1"
        | "delta.enableIcebergCompatV2"
        | "delta.enableIcebergCompatV3"
        | "delta.enableIcebergNativeV4"
        | "delta.enableRowTracking"
        | "delta.rowTrackingSuspended"
        | "delta.enableInCommitTimestamps"
        | "delta.enableVariantShredding"
        | "delta.checkpoint.writeStatsAsJson"
        | "delta.checkpoint.writeStatsAsStruct"
        | "delta.enableExpiredLogCleanup"
        | "delta.randomizeFilePrefixes"
        | "delta.tuneFileSizesForRewrites"
        | "delta.autoOptimize.optimizeWrite"
        | "delta.writePartitionColumnsToParquet" => PropertySyntax::Boolean,
        "delta.autoOptimize.autoCompact" => PropertySyntax::AutoCompact,
        "delta.checkpointInterval" | "delta.randomPrefixLength" | "delta.targetFileSize" => {
            PropertySyntax::Integer(1)
        }
        "delta.columnMapping.maxColumnId"
        | "delta.inCommitTimestampEnablementVersion"
        | "delta.inCommitTimestampEnablementTimestamp"
        | "delta.requireCheckpointProtectionBeforeVersion" => PropertySyntax::Integer(0),
        "delta.dataSkippingNumIndexedCols" => PropertySyntax::Integer(-1),
        "delta.columnMapping.mode" => PropertySyntax::Mapping,
        "delta.checkpointPolicy" => PropertySyntax::CheckpointPolicy,
        "delta.isolationLevel" => PropertySyntax::Isolation,
        "delta.deletedFileRetentionDuration"
        | "delta.logRetentionDuration"
        | "delta.setTransactionRetentionDuration" => PropertySyntax::Interval,
        "delta.dataSkippingStatsColumns" => PropertySyntax::ColumnList,
        "delta.rowTracking.materializedRowIdColumnName"
        | "delta.rowTracking.materializedRowCommitVersionColumnName" => PropertySyntax::Nonempty,
        "delta.parquet.format.version" => PropertySyntax::ParquetVersion,
        "delta.parquet.compression.codec" => PropertySyntax::Codec,
        "delta.fileType.writeLocation" => PropertySyntax::FileType,
        key if key.starts_with("delta.constraints.") => PropertySyntax::Constraint,
        _ => PropertySyntax::Unknown,
    }
}

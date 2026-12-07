mod plan_batches;

use std::io::Cursor;
use std::sync::{Arc, Mutex};

use delta_integrity::lint::{self, Config, DiagnosticKind};
use delta_kernel::arrow::array::{Array, ListBuilder, MapBuilder, StringBuilder};
use delta_kernel::arrow::array::{Int32Array, RecordBatch, StructArray};
use delta_kernel::arrow::datatypes::{DataType, Field, Schema};
use delta_kernel::engine::arrow_conversion::{TryIntoArrow, TryIntoKernel};
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::PlanBuilder;
use delta_kernel::{EngineData, KernelResult};

use plan_batches::BatchExecutor;

#[test]
fn native_arrow_rejects_two_populated_actions_in_one_row() {
    // GIVEN: two structurally populated action columns in the same original row.
    let fields = vec![Arc::new(Field::new(
        "minReaderVersion",
        DataType::Int32,
        true,
    ))];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![Arc::new(Int32Array::from(vec![1]))],
        None,
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("protocol", DataType::Struct(fields.clone().into()), true),
        Field::new("txn", DataType::Struct(fields.into()), true),
    ]));
    let batch = RecordBatch::try_new(schema, vec![action.clone(), action]).unwrap();

    // WHEN: the native Arrow public seam inspects the row.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());

    // THEN: the action envelope contradiction is observable as the established action rule.
    assert!(
        report.findings().iter().any(|finding| {
            finding.rule == "LOG.ACTION" && finding.kind == DiagnosticKind::Violation
        }),
        "{}",
        report.to_text()
    );
}

#[test]
fn native_arrow_reports_required_null_with_its_field_location() {
    // GIVEN: a populated protocol action declares a nullable version field containing NULL.
    let fields = vec![
        Arc::new(Field::new("minReaderVersion", DataType::Int32, true)),
        Arc::new(Field::new("minWriterVersion", DataType::Int32, true)),
    ];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![
            Arc::new(Int32Array::from(vec![None])),
            Arc::new(Int32Array::from(vec![Some(2)])),
        ],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "protocol",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    // WHEN: native validation checks actual values against canonical requiredness.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: the contradiction retains its actual field location without invented source bytes.
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "metadata.protocol.fields" && finding.kind == DiagnosticKind::Violation
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(
        finding.primary.as_ref().unwrap().path,
        vec![
            lint::PathSegment::Key("protocol".into()),
            lint::PathSegment::Key("minReaderVersion".into()),
        ]
    );
    assert!(report.sources().is_empty());
    assert!(finding.primary.as_ref().unwrap().span.is_none());
}

#[test]
fn source_shape_retains_wrong_kind_before_a_duplicate_replacement() {
    // GIVEN: a duplicate member would hide the earlier malformed size in a last-wins reader.
    let raw = concat!(
        r#"{"add":{"path":"part.parquet","partitionValues":{},"size":"bad","#,
        r#""modificationTime":0,"dataChange":true,"size":1}}"#,
        "\r\n",
    )
    .as_bytes();
    // WHEN: original bytes pass through the public inspection seam.
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    // THEN: the observed malformed occurrence and exact CRLF source survive projection.
    let violation = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "LOG.STRUCTURE" && finding.kind == DiagnosticKind::Violation
        })
        .unwrap_or_else(|| panic!("{}", report.to_text()));
    assert_eq!(
        violation.primary.as_ref().unwrap().path,
        vec![
            lint::PathSegment::Key("add".into()),
            lint::PathSegment::Key("size".into()),
        ]
    );
    assert!(!violation.primary.as_ref().unwrap().unique);
    assert_eq!(report.sources()[0].bytes, raw);
}

#[rstest::rstest]
fn plan_and_native_arrow_preserve_nested_nulls_and_duplicate_map_entries_across_batches(
    #[values(false, true)] null_value: bool,
) {
    // GIVEN: two action batches contain a null list element and a null-valued duplicate map entry.
    let mut list = ListBuilder::new(StringBuilder::new());
    list.values().append_value("part");
    list.values().append_null();
    list.append(true);
    let mut map = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    map.keys().append_value("custom");
    map.values().append_value("ok");
    map.keys().append_value("custom");
    map.values()
        .append_option(if null_value { None } else { Some("second") });
    map.keys().append_value("independent");
    map.values().append_value("unaffected");
    map.append(true).unwrap();
    let list = Arc::new(list.finish());
    let map = Arc::new(map.finish());
    let fields = vec![
        Arc::new(Field::new(
            "partitionColumns",
            list.data_type().clone(),
            true,
        )),
        Arc::new(Field::new("configuration", map.data_type().clone(), true)),
    ];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![list, map],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "metaData",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    let batches = [batch.clone(), batch];
    let schema = Arc::new(batches[0].schema().as_ref().try_into_kernel().unwrap());
    let executor = Arc::new(BatchExecutor(Mutex::new(Some(
        batches
            .iter()
            .cloned()
            .map(|batch| Ok(Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>))
            .collect(),
    ))));
    let engine = PlanBasedEngine::new(None, executor);
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();

    // WHEN: both public entry points inspect the same original row population.
    let native = lint::inspect_arrow(&batches, 3, &Config::default());
    let planned = lint::inspect_plan(&engine, plan, 3, &Config::default()).unwrap();

    // THEN: both retain the same findings, including the second entry and second batch.
    assert_eq!(native.to_json().unwrap(), planned.to_json().unwrap());
    assert!(
        native
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.map"
                && finding.kind == DiagnosticKind::Blocked
                && finding.primary.as_ref().unwrap().source.occurrence == 1)
    );
    let violations: Vec<_> = native
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "metadata.map" && finding.kind == DiagnosticKind::Violation
        })
        .collect();
    assert_eq!(violations.len(), if null_value { 2 } else { 0 });
    for violation in violations {
        assert!(!violation.primary.as_ref().unwrap().unique);
    }
}

#[test]
fn native_arrow_auxiliary_columns_do_not_count_as_additional_actions() {
    // GIVEN: source provenance accompanies one populated canonical protocol action.
    let fields = vec![
        Arc::new(Field::new("minReaderVersion", DataType::Int32, true)),
        Arc::new(Field::new("minWriterVersion", DataType::Int32, true)),
    ];
    let protocol = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![2])),
        ],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("protocol", DataType::Struct(fields.into()), true),
            Field::new("_source", DataType::Utf8, true),
        ])),
        vec![
            protocol,
            Arc::new(delta_kernel::arrow::array::StringArray::from(vec![
                "original-row",
            ])),
        ],
    )
    .unwrap();
    // WHEN: native validation counts canonical action columns.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: the auxiliary column leaves a scoped gap without creating an extra-action violation.
    assert!(
        !report.findings().iter().any(
            |finding| finding.rule == "LOG.ACTION" && finding.kind == DiagnosticKind::Violation
        ),
        "{}",
        report.to_text()
    );
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "LOG.STRUCTURE"
                && finding.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn valid_duplicate_configuration_values_leave_their_own_family_blocked() {
    // GIVEN: two identical configuration entries have no unique original field occurrence.
    let raw = concat!(
        r#"{"metaData":{"id":"12345678-1234-1234-1234-123456789abc","#,
        r#""format":{"provider":"parquet","options":{}},"#,
        r#""schemaString":"{\"type\":\"struct\",\"fields\":[]}","#,
        r#""partitionColumns":[],"configuration":{"custom":"same","custom":"same"}}}"#,
    )
    .as_bytes();
    // WHEN: the public byte seam checks canonical map structure.
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    // THEN: map interpretation remains blocked even though both observed values have valid kinds.
    assert!(
        report.findings().iter().any(
            |finding| finding.rule == "metadata.map" && finding.kind == DiagnosticKind::Blocked
        ),
        "{}",
        report.to_text()
    );
}

#[test]
fn source_shape_diagnostics_bound_large_malformed_payloads() {
    // GIVEN: an integer field contains a large malformed object.
    let raw = format!(
        r#"{{"add":{{"size":{{"large":"{}"}}}}}}"#,
        "x".repeat(10_000)
    );
    // WHEN: the public byte seam diagnoses the mismatched kind.
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    // THEN: the diagnostic describes the kind without copying its complete payload.
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "LOG.STRUCTURE"
                && finding.primary.as_ref().is_some_and(|origin| {
                    origin.path.last() == Some(&lint::PathSegment::Key("size".into()))
                })
                && finding.kind == DiagnosticKind::Violation
        })
        .unwrap();
    assert!(
        finding.observed.len() < 300,
        "unbounded diagnostic: {} bytes",
        finding.observed.len()
    );
}

#[test]
fn late_plan_failure_retains_findings_and_open_owning_coverage() {
    // GIVEN: a populated protocol action is malformed, and a later plan batch fails lazily.
    let fields = vec![Arc::new(Field::new(
        "minReaderVersion",
        DataType::Int32,
        true,
    ))];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![Arc::new(Int32Array::from(vec![None]))],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "protocol",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    let schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![
            Ok(Box::new(ArrowEngineData::new(batch))),
            Err(delta_kernel::KernelError::generic(
                "late plan stream failure",
            )),
        ])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: the public plan boundary consumes the complete stream.
    let failure = lint::inspect_plan(&engine, plan, 0, &Config::default()).unwrap_err();
    let report = failure.partial_report();
    // THEN: an owned partial report retains both contradiction and incomplete population.
    assert_eq!(report.exit_code(), 2);
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.protocol.fields"
                && finding.kind == DiagnosticKind::Violation)
    );
    assert!(!report.scope().evidence_enumeration_closed);
    assert!(
        report
            .coverage()
            .iter()
            .any(|entry| entry.rule == "metadata.protocol.fields"
                && entry.subject == lint::Subject::Commit
                && entry.disposition == lint::Disposition::Blocked
                && !entry.enumeration_closed)
    );
}

#[test]
fn invalid_source_line_does_not_hide_a_later_observed_shape_contradiction() {
    // GIVEN: malformed JSON precedes an independently parseable malformed add.
    let raw = concat!(
        "{\n",
        r#"{"add":{"path":"part","size":"bad","partitionValues":{},"#,
        r#""dataChange":true,"modificationTime":0}}"#,
        "\n",
    )
    .as_bytes();
    // WHEN: the public byte seam inspects both original lines.
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    // THEN: partial coverage preserves the second line's original field witness.
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "LOG.STRUCTURE"
            && finding.kind == DiagnosticKind::Violation
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.source.first_line == 2)
    }));
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "LOG.STRUCTURE"
                && finding.kind == DiagnosticKind::Blocked)
    );
}

#[test]
fn disabled_groups_do_not_execute_a_supplied_plan() {
    // GIVEN: the executor would fail if the inspection attempted execution.
    let engine = PlanBasedEngine::new(None, Arc::new(BatchExecutor(Mutex::new(None))));
    let schema = Arc::new(delta_kernel::schema::StructType::try_new(Vec::new()).unwrap());
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: both checking groups are disabled.
    let report = lint::inspect_plan(
        &engine,
        plan,
        0,
        &Config {
            metadata: false,
            content: false,
            warnings_as_errors: true,
        },
    )
    .unwrap();
    // THEN: the no-op succeeds without resolving a commit or asking the executor for data.
    assert!(report.is_success());
    assert!(report.scope().resolved_targets.is_empty());
}

#[test]
fn native_arrow_checks_declared_primitive_type_even_for_optional_null_values() {
    // GIVEN: an optional integer field is declared as a nullable Arrow string.
    let fields = vec![Arc::new(Field::new("lastUpdated", DataType::Utf8, true))];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![Arc::new(delta_kernel::arrow::array::StringArray::from(
            vec![None::<&str>],
        ))],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "txn",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    // WHEN: native validation checks the physical value type.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: NULL does not hide a declared type contradiction.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "metadata.txn.fields"
                && finding.kind == DiagnosticKind::Violation
                && finding
                    .primary
                    .as_ref()
                    .is_some_and(|origin| origin.path.last()
                        == Some(&lint::PathSegment::Key("lastUpdated".into())))),
        "{}",
        report.to_text()
    );
}

#[test]
fn free_commit_info_native_payload_is_not_a_canonical_shape_contradiction() {
    // GIVEN: free-form commit provenance is represented by a native Arrow string.
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "commitInfo",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(delta_kernel::arrow::array::StringArray::from(
            vec!["client-defined"],
        ))],
    )
    .unwrap();
    // WHEN: native validation checks the action without restricting its client payload.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: there is no payload contradiction and original-source checks remain blocked.
    assert!(
        !report.findings().iter().any(|finding| matches!(
            finding.rule.as_str(),
            "LOG.ACTION" | "LOG.STRUCTURE"
        ) && finding.kind == DiagnosticKind::Violation),
        "{}",
        report.to_text()
    );
    for id in ["LOG.JSON", "LOG.DUPLICATE_KEY", "LOG.UNKNOWN_FIELD"] {
        assert!(
            report
                .coverage()
                .iter()
                .any(|entry| entry.rule == id && entry.disposition == lint::Disposition::Blocked)
        );
    }
    assert!(report.sources().is_empty());
}

#[test]
fn unsupported_plan_collection_retains_a_typed_gap_without_operational_failure() {
    // GIVEN: the plan output contains an integer list that string-list getters cannot export.
    let mut list = ListBuilder::new(delta_kernel::arrow::array::Int32Builder::new());
    list.values().append_value(4);
    list.append(true);
    let list = Arc::new(list.finish());
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "futureAction",
            list.data_type().clone(),
            true,
        )])),
        vec![list],
    )
    .unwrap();
    let schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![Ok(Box::new(
            ArrowEngineData::new(batch),
        ))])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: the public plan seam reaches its supported visitor boundary.
    let report = lint::inspect_plan(&engine, plan, 0, &Config::default())
        .unwrap_or_else(|failure| panic!("unsupported conversion became operational: {failure}"));
    // THEN: the unsupported representation has explicit open structural coverage.
    assert_eq!(report.execution(), &lint::Execution::Finished);
    assert!(
        report
            .coverage()
            .iter()
            .any(|entry| entry.rule == "LOG.STRUCTURE"
                && entry.disposition == lint::Disposition::Blocked
                && !entry.enumeration_closed)
    );
}

#[rstest::rstest]
fn null_map_key_is_a_located_violation_and_a_conversion_gap(
    #[values(false, true)] parent_null: bool,
) {
    // GIVEN: an opaque executor exposes a null map key, including a null-parent control.
    let schema = Arc::new(
        delta_kernel::schema::StructType::try_new([delta_kernel::schema::StructField::nullable(
            "metaData",
            delta_kernel::schema::StructType::try_new([
                delta_kernel::schema::StructField::nullable(
                    "configuration",
                    delta_kernel::schema::MapType::new(
                        delta_kernel::schema::DataType::STRING,
                        delta_kernel::schema::DataType::STRING,
                        true,
                    ),
                ),
            ])
            .unwrap(),
        )])
        .unwrap(),
    );
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![Ok(Box::new(
            NullKeyData {
                keys: delta_kernel::arrow::array::StringArray::from(vec![None::<&str>]),
                values: delta_kernel::arrow::array::StringArray::from(vec![Some("value")]),
                parent_null,
                getter_failure: false,
            },
        ))])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: the plan-to-Arrow bridge visits the actual entries without normalizing them.
    let report = lint::inspect_plan(&engine, plan, 0, &Config::default()).unwrap();
    // THEN: an observed null key is retained; an absent parent does not expose a child value.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "metadata.map" && finding.kind == DiagnosticKind::Violation
        })
        .collect();
    assert_eq!(
        violations.len(),
        usize::from(!parent_null),
        "{}",
        report.to_text()
    );
    if !parent_null {
        assert_eq!(
            violations[0].primary.as_ref().unwrap().path,
            vec![
                lint::PathSegment::Key("metaData".into()),
                lint::PathSegment::Key("configuration".into()),
                lint::PathSegment::Index(0),
            ]
        );
        assert!(
            report
                .coverage()
                .iter()
                .any(|entry| entry.rule == "LOG.STRUCTURE"
                    && entry.disposition == lint::Disposition::Blocked)
        );
    }
}

struct NullKeyData {
    keys: delta_kernel::arrow::array::StringArray,
    values: delta_kernel::arrow::array::StringArray,
    parent_null: bool,
    getter_failure: bool,
}

impl<'a> delta_kernel::engine_data::GetData<'a> for NullKeyData {
    fn get_map(
        &'a self,
        _row: usize,
        _name: &str,
    ) -> KernelResult<Option<delta_kernel::engine_data::MapItem<'a>>> {
        if self.getter_failure {
            return Err(delta_kernel::KernelError::Unsupported(
                "getter failed".into(),
            ));
        }
        Ok(Some(delta_kernel::engine_data::MapItem::new(
            &self.keys,
            &self.values,
            0..1,
        )))
    }
}

impl EngineData for NullKeyData {
    fn len(&self) -> usize {
        1
    }
    fn visit_rows(
        &self,
        _names: &[delta_kernel::expressions::ColumnName],
        visitor: &mut dyn delta_kernel::engine_data::RowVisitor,
    ) -> KernelResult<()> {
        visitor.visit(1, &[self])
    }
    fn append_columns(
        &self,
        _schema: delta_kernel::schema::SchemaRef,
        _columns: Vec<delta_kernel::expressions::ArrayData>,
    ) -> KernelResult<Box<dyn EngineData>> {
        panic!("unexpected append")
    }
    fn apply_selection_vector(
        self: Box<Self>,
        _selection: Vec<bool>,
    ) -> KernelResult<Box<dyn EngineData>> {
        panic!("unexpected selection")
    }
    fn has_field(&self, _name: &delta_kernel::expressions::ColumnName) -> bool {
        true
    }
    fn is_null(&self, _name: &delta_kernel::expressions::ColumnName) -> KernelResult<Vec<bool>> {
        Ok(vec![self.parent_null])
    }
}

#[test]
fn getter_unsupported_error_remains_an_operational_failure() {
    // GIVEN: a getter fails despite the bridge supporting its declared string-map type.
    let schema = Arc::new(
        delta_kernel::schema::StructType::try_new([delta_kernel::schema::StructField::nullable(
            "metaData",
            delta_kernel::schema::StructType::try_new([
                delta_kernel::schema::StructField::nullable(
                    "configuration",
                    delta_kernel::schema::MapType::new(
                        delta_kernel::schema::DataType::STRING,
                        delta_kernel::schema::DataType::STRING,
                        true,
                    ),
                ),
            ])
            .unwrap(),
        )])
        .unwrap(),
    );
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![Ok(Box::new(
            NullKeyData {
                keys: delta_kernel::arrow::array::StringArray::from(vec![Some("key")]),
                values: delta_kernel::arrow::array::StringArray::from(vec![Some("value")]),
                parent_null: false,
                getter_failure: true,
            },
        ))])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: the executor's getter returns an Unsupported error.
    let failure = lint::inspect_plan(&engine, plan, 0, &Config::default()).unwrap_err();
    // THEN: an actual getter failure stays operational rather than becoming a capability gap.
    assert_eq!(failure.partial_report().exit_code(), 2);
}

#[test]
fn native_arrow_disabled_metadata_has_no_metadata_coverage_or_findings() {
    // GIVEN: malformed metadata accompanies a content-only inspection.
    let fields = vec![Arc::new(Field::new("id", DataType::Int32, true))];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![Arc::new(Int32Array::from(vec![1]))],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "metaData",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    // WHEN: only the content group is selected.
    let report = lint::inspect_arrow(
        &[batch],
        0,
        &Config {
            metadata: false,
            content: true,
            warnings_as_errors: true,
        },
    );
    // THEN: excluded metadata obligations do not reappear as evaluated or blocked work.
    assert!(
        !report
            .coverage()
            .iter()
            .any(|entry| entry.rule.starts_with("metadata."))
    );
    assert!(
        !report
            .findings()
            .iter()
            .any(|finding| finding.rule.starts_with("metadata."))
    );
    assert!(
        report
            .exclusions()
            .iter()
            .any(|entry| entry.rule == "metadata.fields")
    );
}

#[test]
fn native_optional_null_container_keeps_its_declared_kind_contract() {
    // GIVEN: an optional tag map is declared as a string containing NULL.
    let fields = vec![Arc::new(Field::new("tags", DataType::Utf8, true))];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![Arc::new(delta_kernel::arrow::array::StringArray::from(
            vec![None::<&str>],
        ))],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "add",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    // WHEN: native structural validation compares the declared kind with the canonical map.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: optional nullability cannot conceal a declared container-kind contradiction.
    assert!(
        report
            .findings()
            .iter()
            .any(|finding| finding.rule == "LOG.STRUCTURE"
                && finding.kind == DiagnosticKind::Violation
                && finding.primary.as_ref().is_some_and(
                    |origin| origin.path.last() == Some(&lint::PathSegment::Key("tags".into()))
                ))
    );
}

#[rstest::rstest]
#[case::empty_list(false)]
#[case::empty_map(true)]
fn native_empty_container_keeps_its_declared_element_type(#[case] map: bool) {
    // GIVEN: an empty collection declares integer values where canonical metadata requires strings.
    let (name, array): (&str, Arc<dyn Array>) = if map {
        let mut builder = MapBuilder::new(
            None,
            StringBuilder::new(),
            delta_kernel::arrow::array::Int32Builder::new(),
        );
        builder.append(true).unwrap();
        ("configuration", Arc::new(builder.finish()))
    } else {
        let mut builder = ListBuilder::new(delta_kernel::arrow::array::Int32Builder::new());
        builder.append(true);
        ("partitionColumns", Arc::new(builder.finish()))
    };
    let fields = vec![Arc::new(Field::new(name, array.data_type().clone(), true))];
    let action = Arc::new(StructArray::new(fields.clone().into(), vec![array], None));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "metaData",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    // WHEN: native validation observes an empty value and its declared element type.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: an empty population does not certify an incompatible collection element type.
    assert!(report.findings().iter().any(|finding| {
        finding.rule
            == if map {
                "metadata.map"
            } else {
                "metadata.fields"
            }
            && finding.kind == DiagnosticKind::Violation
            && finding
                .primary
                .as_ref()
                .is_some_and(|origin| origin.path.contains(&lint::PathSegment::Key(name.into())))
    }));
}

#[rstest::rstest]
fn declared_types_are_checked_once_per_batch_even_without_rows(#[values(0, 2)] rows: usize) {
    // GIVEN: a known protocol field has an incompatible declared type, including an empty batch.
    let fields = vec![Arc::new(Field::new(
        "minReaderVersion",
        DataType::Utf8,
        true,
    ))];
    let action = Arc::new(StructArray::new(
        fields.clone().into(),
        vec![Arc::new(delta_kernel::arrow::array::StringArray::from(
            vec![None::<&str>; rows],
        ))],
        None,
    ));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "protocol",
            DataType::Struct(fields.into()),
            true,
        )])),
        vec![action],
    )
    .unwrap();
    // WHEN: the Arrow schema and actual row values are validated independently.
    let report = lint::inspect_arrow(std::slice::from_ref(&batch), 0, &Config::default());
    let schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![Ok(Box::new(
            ArrowEngineData::new(batch),
        ))])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    let planned = lint::inspect_plan(&engine, plan, 0, &Config::default()).unwrap();
    assert_eq!(report.to_json().unwrap(), planned.to_json().unwrap());
    // THEN: one logical schema witness proves the type mismatch without inventing a JSON row.
    let findings: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "metadata.protocol.fields"
                && finding.kind == DiagnosticKind::Violation
                && finding
                    .primary
                    .as_ref()
                    .is_some_and(|origin| origin.source.source == "native-arrow-schema")
        })
        .collect();
    assert_eq!(findings.len(), 1, "{}", report.to_text());
    assert_eq!(findings[0].primary.as_ref().unwrap().source.first_line, 0);
    assert!(findings[0].primary.as_ref().unwrap().span.is_none());
    assert!(report.sources().is_empty());
}

#[test]
fn null_action_column_still_exposes_its_declared_type_contradiction() {
    // GIVEN: an unused protocol action column has a string declaration beside free provenance.
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("protocol", DataType::Utf8, true),
            Field::new("commitInfo", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(delta_kernel::arrow::array::StringArray::from(vec![
                None::<&str>,
            ])),
            Arc::new(delta_kernel::arrow::array::StringArray::from(vec![Some(
                "client",
            )])),
        ],
    )
    .unwrap();
    // WHEN: native validation examines declared types before filtering absent row values.
    let report = lint::inspect_arrow(std::slice::from_ref(&batch), 0, &Config::default());
    let schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![Ok(Box::new(
            ArrowEngineData::new(batch),
        ))])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    let planned = lint::inspect_plan(&engine, plan, 0, &Config::default()).unwrap();
    assert_eq!(report.to_json().unwrap(), planned.to_json().unwrap());
    // THEN: the schema witness retains the bad protocol declaration and no byte span.
    assert!(report.findings().iter().any(|finding| {
        finding.rule == "LOG.ACTION"
            && finding.kind == DiagnosticKind::Violation
            && finding.primary.as_ref().is_some_and(|origin| {
                origin.source.source == "native-arrow-schema"
                    && origin.path == [lint::PathSegment::Key("protocol".into())]
            })
    }));
}

#[rstest::rstest]
#[case::active_parent(false, false)]
#[case::unused_parent(true, false)]
#[case::zero_rows(true, true)]
fn required_children_depend_on_populated_parent_rows(
    #[case] parent_null: bool,
    #[case] empty: bool,
) {
    // GIVEN: the protocol struct declares no children, and can be active, unused, or have no rows.
    let rows = usize::from(!empty);
    let nulls = parent_null.then(|| delta_kernel::arrow::buffer::NullBuffer::new_null(rows));
    let action = Arc::new(StructArray::new_empty_fields(rows, nulls));
    let info = if empty {
        vec![]
    } else if parent_null {
        vec![Some("client")]
    } else {
        vec![None]
    };
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new(
                "protocol",
                DataType::Struct(delta_kernel::arrow::datatypes::Fields::empty()),
                true,
            ),
            Field::new("commitInfo", DataType::Utf8, true),
        ])),
        vec![
            action,
            Arc::new(delta_kernel::arrow::array::StringArray::from(info)),
        ],
    )
    .unwrap();
    // WHEN: schema types and row requiredness are assessed separately.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: missing required children matter only where the parent has an actual value.
    let violations = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule == "metadata.protocol.fields" && finding.kind == DiagnosticKind::Violation
        })
        .count();
    assert_eq!(
        violations,
        if !empty && !parent_null { 2 } else { 0 },
        "{}",
        report.to_text()
    );
}

#[rstest::rstest]
#[case::plain(false, false, false)]
#[case::dictionary(false, true, false)]
#[case::null_dictionary_value(true, true, false)]
#[case::null_optional_name(true, true, true)]
fn native_encoded_strings_keep_values_and_metadata_semantics(
    #[case] null_value: bool,
    #[case] dictionary: bool,
    #[case] optional_name: bool,
) {
    // GIVEN: a valid bootstrap carries a dictionary string, including its logical-NULL controls.
    let mut batch = valid_native_bootstrap();
    if dictionary {
        let keys = delta_kernel::arrow::array::Int8Array::from(vec![None, Some(0), None]);
        let values = Arc::new(delta_kernel::arrow::array::StringArray::from(vec![
            if null_value {
                None
            } else {
                Some("12345678-1234-1234-1234-123456789abc")
            },
        ]));
        let encoded = delta_kernel::arrow::array::DictionaryArray::<
            delta_kernel::arrow::datatypes::Int8Type,
        >::try_new(keys, values)
        .unwrap();
        batch = with_metadata_column(
            batch,
            if optional_name { "name" } else { "id" },
            Arc::new(encoded),
        );
    }
    // WHEN: the native public entry point runs structural and real metadata backends.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: transparent string encoding is not corruption; logical required NULL is still invalid.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule.starts_with("metadata.") && finding.kind == DiagnosticKind::Violation
        })
        .collect();
    assert_eq!(
        violations.len(),
        usize::from(null_value && !optional_name),
        "{}",
        report.to_text()
    );
    if !null_value || optional_name {
        assert!(
            !report
                .findings()
                .iter()
                .any(|finding| finding.rule.starts_with("metadata.")),
            "{}",
            report.to_text()
        );
    } else {
        assert_eq!(violations[0].rule, "metadata.fields");
        assert!(
            violations[0].observed.contains("null"),
            "{}",
            report.to_text()
        );
    }
}

fn valid_native_bootstrap() -> RecordBatch {
    let schema_string = serde_json::json!({
        "type":"struct", "fields":[{"name":"p","type":"string","nullable":true,"metadata":{}}],
    })
    .to_string();
    let metadata = serde_json::json!({"metaData":{
        "id":"12345678-1234-1234-1234-123456789abc",
        "format":{"provider":"parquet","options":{}},
        "schemaString":schema_string, "partitionColumns":["p"], "configuration":{},
    }});
    let bytes = format!(
        "{}\n{}\n{}\n",
        serde_json::json!({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}),
        metadata,
        serde_json::json!({"commitInfo":{}})
    );
    let schema: Schema = delta_kernel::actions::get_all_actions_schema()
        .as_ref()
        .try_into_arrow()
        .unwrap();
    delta_kernel::arrow::json::ReaderBuilder::new(Arc::new(schema))
        .build(Cursor::new(bytes))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
}

fn with_metadata_column(batch: RecordBatch, name: &str, array: Arc<dyn Array>) -> RecordBatch {
    let action_index = batch.schema().index_of("metaData").unwrap();
    let action = batch
        .column(action_index)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let field_index = action
        .fields()
        .iter()
        .position(|field| field.name() == name)
        .unwrap();
    let mut fields = action.fields().to_vec();
    fields[field_index] = Arc::new(
        fields[field_index]
            .as_ref()
            .clone()
            .with_data_type(array.data_type().clone())
            .with_nullable(true),
    );
    let mut columns = action.columns().to_vec();
    columns[field_index] = array;
    let action = Arc::new(StructArray::new(
        fields.into(),
        columns,
        action.nulls().cloned(),
    ));
    let mut fields = batch.schema().fields().to_vec();
    fields[action_index] = Arc::new(
        fields[action_index]
            .as_ref()
            .clone()
            .with_data_type(action.data_type().clone()),
    );
    let mut columns = batch.columns().to_vec();
    columns[action_index] = action;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[rstest::rstest]
#[case::view("view")]
#[case::large_view("large_view")]
#[case::fixed("fixed")]
fn native_and_plan_list_encodings_preserve_partition_values(
    #[case] encoding: &str,
    #[values(false, true)] null_element: bool,
) {
    // GIVEN: one partition value uses a standard Arrow list representation.
    let field = Arc::new(Field::new("element", DataType::Utf8, true));
    let values: Arc<dyn Array> = Arc::new(delta_kernel::arrow::array::StringArray::from(vec![
        Some("unused"),
        if null_element { None } else { Some("p") },
        Some("unused"),
    ]));
    let nulls = Some(delta_kernel::arrow::buffer::NullBuffer::from(vec![
        false, true, false,
    ]));
    let array: Arc<dyn Array> = match encoding {
        "view" => Arc::new(
            delta_kernel::arrow::array::ListViewArray::try_new(
                field,
                vec![0_i32, 1, 2].into(),
                vec![1_i32, 1, 1].into(),
                values,
                nulls,
            )
            .unwrap(),
        ),
        "large_view" => Arc::new(
            delta_kernel::arrow::array::LargeListViewArray::try_new(
                field,
                vec![0_i64, 1, 2].into(),
                vec![1_i64, 1, 1].into(),
                values,
                nulls,
            )
            .unwrap(),
        ),
        "fixed" => Arc::new(
            delta_kernel::arrow::array::FixedSizeListArray::try_new(field, 1, values, nulls)
                .unwrap(),
        ),
        _ => panic!("unknown test encoding"),
    };
    let batch = with_metadata_column(valid_native_bootstrap(), "partitionColumns", array);
    let schema = Arc::new(batch.schema().as_ref().try_into_kernel().unwrap());
    let engine = PlanBasedEngine::new(
        None,
        Arc::new(BatchExecutor(Mutex::new(Some(vec![Ok(Box::new(
            ArrowEngineData::new(batch.clone()),
        ))])))),
    );
    let plan = PlanBuilder::values(schema, vec![])
        .unwrap()
        .build()
        .unwrap();
    // WHEN: native and opaque plan frontends feed the same metadata backend.
    let native = lint::inspect_arrow(&[batch], 0, &Config::default());
    let planned = lint::inspect_plan(&engine, plan, 0, &Config::default());
    // THEN: native values remain faithful; plan parity applies when its getter can acquire them.
    if encoding == "fixed" {
        let failure = planned.unwrap_err();
        assert_eq!(failure.partial_report().exit_code(), 2);
        assert!(
            !failure
                .partial_report()
                .findings()
                .iter()
                .any(|finding| finding.rule.starts_with("metadata.")
                    && finding.kind == DiagnosticKind::Violation)
        );
    } else {
        assert_eq!(
            native.to_json().unwrap(),
            planned.unwrap().to_json().unwrap()
        );
    }
    let violations: Vec<_> = native
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule.starts_with("metadata.") && finding.kind == DiagnosticKind::Violation
        })
        .collect();
    assert_eq!(
        violations.len(),
        usize::from(null_element),
        "{}",
        native.to_text()
    );
    if null_element {
        assert_eq!(violations[0].rule, "metadata.fields");
    } else {
        assert!(
            !native
                .findings()
                .iter()
                .any(|finding| finding.rule.starts_with("metadata.")),
            "{}",
            native.to_text()
        );
    }
}

#[rstest::rstest]
fn native_run_end_strings_preserve_logical_nulls(#[values(false, true)] null_value: bool) {
    // GIVEN: the required table ID uses run-end encoding and can contain a logical NULL value.
    let values = delta_kernel::arrow::array::StringArray::from(vec![if null_value {
        None
    } else {
        Some("12345678-1234-1234-1234-123456789abc")
    }]);
    let encoded =
        delta_kernel::arrow::array::RunArray::<delta_kernel::arrow::datatypes::Int32Type>::try_new(
            &Int32Array::from(vec![3]),
            &values,
        )
        .unwrap();
    let batch = with_metadata_column(valid_native_bootstrap(), "id", Arc::new(encoded));
    // WHEN: standard Arrow normalization feeds metadata validation.
    let report = lint::inspect_arrow(&[batch], 0, &Config::default());
    // THEN: a valid encoded ID is usable, while a logical NULL keeps its requiredness violation.
    let violations: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| {
            finding.rule.starts_with("metadata.") && finding.kind == DiagnosticKind::Violation
        })
        .collect();
    assert_eq!(
        violations.len(),
        usize::from(null_value),
        "{}",
        report.to_text()
    );
    if !null_value {
        assert!(
            !report
                .findings()
                .iter()
                .any(|finding| finding.rule.starts_with("metadata.")),
            "{}",
            report.to_text()
        );
    } else {
        assert_eq!(violations[0].rule, "metadata.fields");
    }
}

#[test]
fn synthesized_observation_labels_do_not_strip_user_value_text() {
    // GIVEN: malformed source text itself begins with the renderer's observation label.
    let raw = serde_json::json!({"add":{
        "path":"part", "size":"observed source text", "partitionValues":{},
        "modificationTime":0, "dataChange":true,
    }})
    .to_string();
    // WHEN: the source structural checker constructs a bounded string preview.
    let report =
        lint::inspect_commits(&[lint::RawCommit::new(0, raw)], 0, &Config::default()).unwrap();
    // THEN: only the synthesized duplicate label disappears; the user string is preserved.
    let finding = report
        .findings()
        .iter()
        .find(|finding| {
            finding.rule == "LOG.STRUCTURE"
                && finding.kind == DiagnosticKind::Violation
                && finding.primary.as_ref().is_some_and(|origin| {
                    origin.path.last() == Some(&lint::PathSegment::Key("size".into()))
                })
        })
        .unwrap();
    assert!(!finding.observed.starts_with("observed "));
    assert!(finding.observed.contains("\"observed source text\""));
}

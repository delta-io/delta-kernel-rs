#[cfg(test)]
mod tests {
    use super::*;
    use crate::lint::report::Builder;
    use crate::lint::visit::metadata::visit_metadata;
    use crate::lint::visit::typed;
    use crate::lint::{Config, RawCommit, actions, facts};

    #[test]
    fn alternative_documents_reset_caller_owned_local_with_borrowed_fields() {
        // GIVEN: two original schema documents each declare one independent field.
        let schema = |name| {
            serde_json::json!({"type":"struct","fields":[
            {"name":name,"type":"long","nullable":true,"metadata":{}}]})
            .to_string()
        };
        let a = serde_json::to_string(&schema("left")).unwrap();
        let b = serde_json::to_string(&schema("right")).unwrap();
        let text = format!(
            r#"{{"metaData":{{"schemaString":{},"schemaString":{}}}}}"#,
            a, b
        );
        let raw = [RawCommit::new(0, text.as_str())];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = super::super::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let check = visit_metadata()
            .with_state(fields())
            .on_commit(|state, d| {
                state.fields().schemas(
                    |schema, d| {
                        let mut local = Vec::new();
                        schema.each_field(
                            &mut local,
                            |_, field, local, d| {
                                local.push(field);
                                d.violation_here("per-cohort count", local.len().to_string());
                            },
                            d,
                        );
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the production metadata root runs the ordinary closure and its explicit scratch.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.schema.annotations", &check)],
            &facts,
            &mut builder,
        );
        let report = builder.finish();
        // THEN: each cohort counts one, and canonical references survive inside its local value.
        let values = report
            .findings()
            .iter()
            .filter(|f| f.expected == "per-cohort count")
            .map(|f| f.observed.as_str())
            .collect::<Vec<_>>();
        assert_eq!(values, ["1", "1"]);
    }

    #[test]
    fn partial_structured_inventory_borrows_known_subtrees_with_explicit_local() {
        // GIVEN: one unsupported field and a complete array/map subtree in one original schema.
        let schema = serde_json::json!({"type":"struct","fields":[
            {"name":"future","type":"future_type","nullable":true,"metadata":{}},
            {"name":"known.name","type":{"type":"array","containsNull":true,
             "elementType":{"type":"map","keyType":"string","valueType":"long",
             "valueContainsNull":true}},"nullable":true,"metadata":{}}]})
        .to_string();
        let text = serde_json::json!({"metaData":{"schemaString":schema}}).to_string();
        let raw = [RawCommit::new(0, text.as_str())];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = super::super::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let check = visit_metadata()
            .with_state(fields())
            .on_commit(|state, d| {
                state.fields().schemas(
                    |schema, d| {
                        let mut local = Vec::new();
                        schema.each_field(
                            &mut local,
                            |path, field, local, _| {
                                local.push(field);
                                assert_eq!(path, ["known.name"]);
                            },
                            d,
                        );
                        assert_eq!(local.len(), 1);
                        let mut types = Vec::new();
                        schema.each_type(
                            &mut types,
                            |path, dtype, local, _| {
                                local.push((path, dtype));
                            },
                            d,
                        );
                        assert_eq!(types.len(), 4);
                        assert_eq!(types[3].0, ["known.name", "element", "value"]);
                        assert_eq!(types[3].1, &DataType::LONG);
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.schema.annotations", &check)],
            &facts,
            &mut builder,
        );
        assert!(
            builder
                .finish()
                .findings()
                .iter()
                .any(|f| f.kind == crate::lint::DiagnosticKind::Blocked)
        );
    }

    #[test]
    fn canonical_inventory_and_nested_operand_recipes_keep_literal_paths_and_independent_rows() {
        // GIVEN: a dotted named field, unnamed collection types and one malformed nested ID.
        let schema = concat!(
            concat!(
                r#"{"type":"struct","fields":[{"name":"outer.name","nullable":t"#,
                r#"rue,"type":{"type":"array","containsNull":true,"elementType""#,
                r#":{"type":"map","keyType":"string","valueType":"long","valueC"#,
                r#"ontainsNull":true}},"#
            ),
            concat!(
                r#""metadata":{"delta.columnMapping.nested.ids":{"physical.elem"#,
                r#"ent":"bad","physical.element.value":3}}}]}"#
            )
        );
        let text = serde_json::json!({"metaData":{"schemaString":schema}}).to_string();
        let raw = [RawCommit::new(0, text.as_str())];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = super::super::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let assertion = visit_metadata()
            .with_state(fields())
            .on_commit(|state, d| {
                state.fields().schemas(
                    |schema, d| {
                        let mut actual_fields = Vec::new();
                        schema.each_field(
                            &mut actual_fields,
                            |path, field, local, d| {
                                local.push(field);
                                assert_eq!(field.name(), "outer.name");
                                assert!(field.is_nullable());
                                d.violation_here("field", path.join("/"));
                            },
                            d,
                        );
                        assert_eq!(actual_fields.len(), 1);
                        let mut actual_types = Vec::new();
                        schema.each_type(
                            &mut actual_types,
                            |path, dtype, local, d| {
                                local.push(dtype);
                                d.violation_here("type", path.join("/"));
                            },
                            d,
                        );
                        assert_eq!(actual_types.len(), 4);
                        let mut actual_ids = Vec::new();
                        schema.nested_allocations(
                            &mut actual_ids,
                            |path, names, _, d| {
                                assert_eq!(path, ["outer.name"]);
                                assert_eq!(names, ["physical.element", "physical.element.value"]);
                                d.evaluated_here();
                            },
                            |path, name, id, local, d| {
                                local.push(id);
                                assert_eq!(path, ["outer.name"]);
                                assert_eq!(name, "physical.element.value");
                                d.violation_here("qualified nested id", id.to_string());
                            },
                            d,
                        );
                        assert_eq!(actual_ids, [3]);
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the real metadata-root driver invokes the finished author recipe.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.schema.annotations", &assertion)],
            &facts,
            &mut builder,
        );
        // THEN: every named/unnamed node is visited and the malformed operand cannot hide ID3.
        let report = builder.finish();
        let observed = report
            .findings()
            .iter()
            .filter(|f| f.expected == "type")
            .map(|f| f.observed.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            observed,
            [
                "outer.name",
                "outer.name/element",
                "outer.name/element/key",
                "outer.name/element/value"
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(
            report
                .findings()
                .iter()
                .filter(|f| f.expected == "field")
                .count(),
            1
        );
        assert_eq!(
            report
                .findings()
                .iter()
                .filter(|f| f.expected == "qualified nested id")
                .count(),
            1
        );
        assert!(
            report
                .findings()
                .iter()
                .any(|f| f.kind == crate::lint::DiagnosticKind::Blocked)
        );
    }
}

#[cfg(test)]
mod construction_tests {
    use super::*;
    use crate::lint::report::Builder;
    use crate::lint::visit::metadata::visit_metadata;
    use crate::lint::visit::typed;
    use crate::lint::{Config, RawCommit, actions, facts};

    #[rstest::rstest]
    #[case::missing_nullable(serde_json::json!({"name":"x","type":"long","metadata":{}}))]
    #[case::missing_type(serde_json::json!({"name":"x","nullable":true,"metadata":{}}))]
    fn full_field_callbacks_do_not_receive_fabricated_nullable_or_type_components(
        #[case] field: serde_json::Value,
        #[values(false, true)] unsupported_sibling: bool,
    ) {
        // GIVEN: an actual field lacks a required component for canonical construction.
        let mut input_fields = vec![field];
        if unsupported_sibling {
            input_fields.push(serde_json::json!({"name":"future","type":"future_type",
                "nullable":true,"metadata":{}}));
        }
        let schema = serde_json::json!({"type":"struct","fields":input_fields}).to_string();
        let text = serde_json::json!({"metaData":{"schemaString":schema}}).to_string();
        let raw = [RawCommit::new(0, text.as_str())];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = super::super::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let check = visit_metadata()
            .with_state(fields())
            .on_commit(|state, d| {
                state.fields().schemas(
                    |schema, d| {
                        schema.each_field(
                            &mut (),
                            |_, _, _, d| d.violation_here("fabricated field", "unexpected"),
                            d,
                        )
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the finished production-root callback requests complete StructField inputs.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.schema.annotations", &check)],
            &facts,
            &mut builder,
        );
        // THEN: a scoped gap replaces construction, and the callback never sees defaults.
        let report = builder.finish();
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.expected == "fabricated field")
        );
        assert!(
            report
                .findings()
                .iter()
                .any(|d| d.kind == crate::lint::DiagnosticKind::Blocked)
        );
    }

    #[rstest::rstest]
    #[case::array_extra_key(
        r#"{"type":"array","elementType":"future_type","containsNull":true,"keyType":"long"}"#,
        &[], &[])]
    #[case::array_extra_struct(
        r#"{"type":"array","elementType":"future_type","containsNull":true,
            "valueType":{"type":"struct","fields":[
            {"name":"ghost","type":"long","nullable":true,"metadata":{}}]}}"#,
        &[], &[])]
    #[case::map_extra_element(
        r#"{"type":"map","keyType":"future_type","valueType":"future_type",
            "valueContainsNull":true,"elementType":"long"}"#,
        &[], &[])]
    #[case::map_extra_struct(
        r#"{"type":"map","keyType":"future_type","valueType":"future_type",
            "valueContainsNull":true,"elementType":{"type":"struct","fields":[
            {"name":"ghost","type":"long","nullable":true,"metadata":{}}]}}"#,
        &[], &[])]
    #[case::array_genuine_struct_sibling(
        r#"{"type":"array","containsNull":true,"keyType":"long",
            "elementType":{"type":"struct","fields":[
            {"name":"future","type":"future_type","nullable":true,"metadata":{}},
            {"name":"real.dot","type":"long","nullable":true,"metadata":{}}]}}"#,
        &["items.name/element/real.dot"], &["items.name/element/real.dot"])]
    #[case::map_genuine_key(
        r#"{"type":"map","keyType":"long","valueType":"future_type",
            "valueContainsNull":true,"elementType":"long"}"#,
        &["items.name/key"], &[])]
    #[case::map_genuine_value(
        r#"{"type":"map","keyType":"future_type","valueType":"long",
            "valueContainsNull":true,"elementType":"long"}"#,
        &["items.name/value"], &[])]
    #[case::unknown_discriminator(
        r#"{"type":"future_type","elementType":"long","keyType":"long","valueType":"long"}"#,
        &[], &[])]
    #[case::ambiguous_discriminator(
        r#"{"type":"array","type":"map","elementType":"long","keyType":"long",
            "valueType":"long","containsNull":true,"valueContainsNull":true}"#,
        &[], &[])]
    fn collection_recovery_visits_only_discriminator_qualified_children(
        #[case] collection: &str,
        #[case] expected_types: &[&str],
        #[case] expected_fields: &[&str],
    ) {
        // GIVEN: a partial collection, irrelevant source keys and an independent literal path.
        let schema = format!(
            concat!(
                r#"{{"type":"struct","fields":[{{"name":"items.name","type":{},"#,
                r#""nullable":true,"metadata":{{}}}},{{"name":"kept.dot","type":"long","#,
                r#""nullable":true,"metadata":{{}}}}]}}"#
            ),
            collection
        );
        let text = serde_json::json!({"metaData":{"schemaString":schema}}).to_string();
        let raw = [RawCommit::new(0, text.as_str())];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = super::super::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let expected_types = expected_types
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();
        let expected_fields = expected_fields
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>();
        let check = visit_metadata()
            .with_state(fields())
            .on_commit(move |state, d| {
                state.fields().schemas(
                    |schema, d| {
                        let mut types = Vec::new();
                        schema.each_type(
                            &mut types,
                            |path, dtype, local, d| {
                                local.push((path, dtype));
                                assert!(!d.origins_here().is_empty());
                            },
                            d,
                        );
                        let mut fields = Vec::new();
                        schema.each_field(
                            &mut fields,
                            |path, field, local, _| {
                                local.push((path, field));
                            },
                            d,
                        );
                        // THEN: borrowed Kernel values describe only actual canonical edges.
                        let mut want_types = expected_types.clone();
                        want_types.push("kept.dot".to_owned());
                        let mut want_fields = expected_fields.clone();
                        want_fields.push("kept.dot".to_owned());
                        assert_eq!(
                            types.iter().map(|(p, _)| p.join("/")).collect::<Vec<_>>(),
                            want_types
                        );
                        assert_eq!(
                            fields.iter().map(|(p, _)| p.join("/")).collect::<Vec<_>>(),
                            want_fields
                        );
                        assert!(types.iter().all(|(_, dtype)| **dtype == DataType::LONG));
                        assert!(
                            fields
                                .iter()
                                .all(|(_, field)| field.data_type() == &DataType::LONG)
                        );
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the existing finished metadata recipe requests both canonical inventories.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.schema.annotations", &check)],
            &facts,
            &mut builder,
        );
        assert!(
            builder
                .finish()
                .findings()
                .iter()
                .any(|f| f.kind == crate::lint::DiagnosticKind::Blocked)
        );
    }
}

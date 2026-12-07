use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn libraries_for_test(executable: &Path) -> BTreeMap<String, PathBuf> {
    let dependencies = executable.parent().unwrap();
    let fingerprints = dependencies.parent().unwrap().join(".fingerprint");
    let executable_name = executable.file_stem().unwrap().to_str().unwrap();
    let (_, hash) = executable_name.rsplit_once('-').unwrap();
    let record: serde_json::Value = serde_json::from_slice(
        &fs::read(
            fingerprints
                .join(format!("delta_integrity-{hash}"))
                .join("test-integration-test-lint_visitor_compiler.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let directories: Vec<_> = fs::read_dir(&fingerprints)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    let mut libraries = BTreeMap::new();
    for entry in record["deps"].as_array().unwrap() {
        let name = entry[1].as_str().unwrap();
        let expected = entry[3]
            .as_u64()
            .unwrap()
            .to_le_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        for directory in &directories {
            if fs::read_to_string(directory.join(format!("lib-{name}")))
                .is_ok_and(|actual| actual.trim() == expected)
            {
                let (_, hash) = directory
                    .file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .rsplit_once('-')
                    .unwrap();
                let path = dependencies.join(format!("lib{name}-{hash}.rlib"));
                if path.exists() {
                    libraries.insert(name.to_owned(), path);
                }
            }
        }
    }
    libraries
}

#[test]
fn compiler_enforces_finished_assertions_and_installed_provider_capabilities() {
    compile_visitor_contracts(false);
}

#[test]
fn compiler_enforces_aggregate_summary_contracts() {
    compile_visitor_contracts(true);
}

fn compile_visitor_contracts(aggregate: bool) {
    // GIVEN: actual production modules, compiled against this Cargo target's existing dependencies.
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lint");
    let original = fs::read_to_string(source.join("mod.rs")).unwrap();
    let mut module = String::new();
    for line in original.lines() {
        if let Some(name) = line.strip_prefix("mod ").and_then(|s| s.strip_suffix(';')) {
            module.push_str(&format!(
                "#[path = {:?}]\n",
                if source.join(format!("{name}.rs")).exists() {
                    source.join(format!("{name}.rs"))
                } else {
                    source.join(name).join("mod.rs")
                }
            ));
        }
        module.push_str(line);
        module.push('\n');
    }
    let directory = tempfile::tempdir().unwrap();
    let executable = std::env::current_exe().unwrap();
    let dependencies = executable.parent().unwrap();
    let libraries = libraries_for_test(&executable);
    let fixtures = [
        (
            "aggregate_history_terminal_expression",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let check = visit::history::visit_log_history(
        visit::history::Bounds::Versions(1..=2), visit::history::Sources::ORIGINALS,
    ).aggregate::<Summary>(query)
        .assert_expr(delta_kernel::expressions::col!("count")
            .eq(delta_kernel::expressions::lit(2_i64)), "bounded originals");
    let _: &dyn visit::history::Recipe = &check;
            "#,
            None,
        ),
        (
            "aggregate_history_rust_preserves_provider",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let check = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS,
    ).with_state(visit::history::OriginalHistory).aggregate::<Summary>(query)
        .on_history(|summary, state, d| { let _ = summary.count; state.require_originals(d); })
        .finish_history();
    let _: &dyn visit::history::Recipe = &check;
            "#,
            None,
        ),
        (
            "aggregate_history_unfinished_registration",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let check = visit::history::visit_log_history(
        visit::history::Bounds::Selected, visit::history::Sources::ORIGINALS,
    ).aggregate::<Summary>(query);
    let _ = rules::Check::HistoryVisitor(Box::leak(Box::new(check)));
            "#,
            Some("Recipe"),
        ),
        (
            "aggregate_history_missing_hook",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::Selected, visit::history::Sources::ORIGINALS,
    ).aggregate::<Summary>(query).finish_history();
            "#,
            Some("finish_history"),
        ),
        (
            "aggregate_history_wrong_provider_root",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::Selected, visit::history::Sources::ORIGINALS,
    ).with_state(visit::typed::commit_info()).aggregate::<Summary>(query);
            "#,
            Some("Provider"),
        ),
        (
            "aggregate_history_cannot_register_as_commit",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let check = visit::history::visit_log_history(
        visit::history::Bounds::Selected, visit::history::Sources::ORIGINALS,
    ).aggregate::<Summary>(query).assert_expr(delta_kernel::expressions::Predicate::TRUE, "x");
    let _: &dyn visit::typed::Finished = &check;
            "#,
            Some("Finished"),
        ),
        (
            "aggregate_history_branch_has_no_union_fallback",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::Selected, visit::history::Sources::ALL,
    ).with_local_state(|| ()).aggregate::<Summary>(query);
            "#,
            Some("aggregate"),
        ),
        (
            "aggregate_history_finished_cannot_gain_hooks",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
        delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Summary { count: i64 }
    fn query(input: delta_kernel::plans::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan> {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::Selected, visit::history::Sources::ORIGINALS,
    ).aggregate::<Summary>(query).assert_expr(delta_kernel::expressions::Predicate::TRUE, "x")
        .on_history(|_, _| {});
            "#,
            Some("on_history"),
        ),
        (
            "aggregate_terminal_expression_finished",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let check=visit::visit_commits().aggregate::<Count>(query)
        .assert_expr(
            delta_kernel::expressions::col!("count").ge(delta_kernel::expressions::lit(0i64)),
            "nonnegative count",
        );
    let _: &dyn visit::typed::Finished=Box::leak(Box::new(check));"#,
            None,
        ),
        (
            "aggregate_summary_preserves_installed_capabilities",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let check=visit::visit_commits().with_state(visit::typed::table_configuration())
        .aggregate::<Count>(query).on_commit(|summary,state,d| {
            let _:i64=summary.count;let _=state.table_configuration();d.evaluated_here();
        }).finish_commit();
    let _: &dyn visit::typed::Finished=Box::leak(Box::new(check));"#,
            None,
        ),
        (
            "aggregate_without_check_cannot_register",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let check=visit::visit_commits().aggregate::<Count>(query);
    let _: &dyn visit::typed::Finished=Box::leak(Box::new(check));"#,
            Some("Finished"),
        ),
        (
            "aggregate_without_hook_cannot_finish",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let _=visit::visit_commits().aggregate::<Count>(query).finish_commit();"#,
            Some("finish_commit"),
        ),
        (
            "aggregate_cannot_install_action_hook",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let _=visit::visit_commits().aggregate::<Count>(query).on_add(|_,_,_|{});"#,
            Some("on_add"),
        ),
        (
            "aggregate_getter_requires_provider",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let _=visit::visit_commits().aggregate::<Count>(query).on_commit(|_,state,_| {
        let _=state.table_configuration();
    }).finish_commit();"#,
            Some("table_configuration"),
        ),
        (
            "aggregate_callback_requires_summary_type",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let _=visit::visit_commits().aggregate::<Count>(query)
    .on_commit(|_:&delta_kernel::actions::Add,_,_|{});"#,
            Some("type mismatch"),
        ),
        (
            "aggregate_root_requires_explicit_input_adapter",
            r#"
    #[derive(delta_kernel::delta_kernel_derive::ToSchema,
             delta_kernel::delta_kernel_derive::TryFromStructData)]
    struct Count { count: i64 }
    fn query(input: delta_kernel::PlanBuilder)
        -> delta_kernel::KernelResult<delta_kernel::plans::Plan>
    {
        input.aggregate_ungrouped(|a| a.count_star())?.build()
    }
let _=visit::metadata::visit_metadata().aggregate::<Count>(query);"#,
            Some("InputRoot"),
        ),
        (
            "historical_metadata_selected_prefix",
            r#"let check=visit::history::visit_log_history(
                visit::history::Bounds::Selected,visit::history::Sources::ALL)
                .with_state(metadata::historical::HistoricalMetadata)
                .with_local_state(||()).bootstrap_from(0).on_commit(|state,_,d|{
                    state.mapping_maxima(|old:i64,new:i64,d|{
                        let _=(old,new);d.evaluated_here();
                    },d);
                }).finish_history();
                let _:Box<dyn visit::history::Recipe+Send>=Box::new(check);"#,
            None,
        ),
        (
            "historical_metadata_wrong_root",
            r#"let _=visit::metadata::visit_metadata()
                .with_state(metadata::historical::HistoricalMetadata)
                .on_commit(|_,_|{}).finish_commit();"#,
            Some("Provider<"),
        ),
        (
            "historical_metadata_finished_scope_change",
            r#"let _=visit::history::visit_log_history(
                visit::history::Bounds::Selected,visit::history::Sources::ALL)
                .with_local_state(||()).on_commit(|_,_,_|{})
                .finish_history().bootstrap_from(0);"#,
            Some("bootstrap_from"),
        ),
        (
            "schema_records_scalar_callbacks",
            r#"let check=visit::metadata::visit_metadata().with_state(metadata::fields::fields())
                .on_commit(|state,d| {state.fields().schemas(|schema,d| {
                    schema.type_changes(|from:&delta_kernel::schema::PrimitiveType,to, d| {
                        let _=(from,to);d.evaluated_here();
                    },d);
                    schema.type_change_paths(|valid:bool,d| {let _=valid;d.evaluated_here();},d);
                },d);}).finish_commit();
                let _: &dyn visit::typed::Finished<visit::metadata::MetadataRoot> =
                    Box::leak(Box::new(check));"#,
            None,
        ),
        (
            "schema_record_endpoint_wrong_scalar",
            r#"let _=visit::metadata::visit_metadata().with_state(metadata::fields::fields())
                .on_commit(|state,d| {state.fields().schemas(|schema,d| {
                    schema.type_changes(|_:&str,_,_| {},d);
                },d);}).finish_commit();"#,
            Some("type mismatch"),
        ),
        (
            "schema_record_path_wrong_scalar",
            r#"let _=visit::metadata::visit_metadata().with_state(metadata::fields::fields())
                .on_commit(|state,d| {state.fields().schemas(|schema,d| {
                    schema.type_change_paths(|_:&str,_| {},d);
                },d);}).finish_commit();"#,
            Some("type mismatch"),
        ),
        (
            "before_add_with_installed_history_and_conditional_metadata",
            r#"
    let check = visit::visit_commits()
        .with_state((visit::before::before_state(), visit::before::effective_metadata()))
        .assert_add(|add, state, diagnostics| {
            if state.first().has_prior_add(add, diagnostics) == Some(false) {
                let _ = state.second().enabled("delta.enableDeletionVectors", diagnostics);
            }
        });
    let _ = rules::Check::BeforeAction(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "before_history_getter_requires_installed_provider",
            r#"
    let _ = visit::visit_commits().assert_add(|add, state, diagnostics| {
        let _ = state.has_prior_add(add, diagnostics);
    });
            "#,
            Some("has_prior_add"),
        ),
        (
            "unfinished_before_cannot_register",
            r#"
    let _ = rules::Check::BeforeAction(Box::leak(Box::new(
        visit::visit_commits().with_state(visit::before::before_state()),
    )));
            "#,
            Some("Finished"),
        ),
        (
            "metadata_canonical_field_and_type_providers",
            r#"
    let check = visit::metadata::visit_metadata().with_state(metadata::fields::fields())
        .on_commit(|state, d| {
            state.fields().schemas(|schema, d| {
                let mut fields = Vec::new();
                schema.each_field(&mut fields, |_, field, local, _| { local.push(field); }, d);
                let mut types = Vec::new();
                schema.each_type(&mut types, |_, dtype, local, _| { local.push(dtype); }, d);
                schema.nested_allocations(&mut (), |_, _, _, _| {}, |_, _, _, _, _| {}, d);
            }, d);
        }).finish_commit();
    let _: &dyn visit::typed::Finished<visit::metadata::MetadataRoot> = Box::leak(Box::new(check));
            "#,
            None,
        ),
        (
            "metadata_field_provider_wrong_root",
            r#" let _ = visit::visit_commits().with_state(metadata::fields::fields()); "#,
            Some("Provider"),
        ),
        (
            "metadata_undeclared_field_provider",
            r#" let _ = visit::metadata::visit_metadata().on_commit(|state, _| {
                let _ = state.fields(); }); "#,
            Some("fields"),
        ),
        (
            "metadata_unfinished_registration",
            r#" let _: &dyn visit::typed::Finished<visit::metadata::MetadataRoot> =
                Box::leak(Box::new(visit::metadata::visit_metadata()
                    .with_state(metadata::fields::fields()))); "#,
            Some("Finished"),
        ),
        (
            "metadata_provider_only_cannot_finalize",
            r#" let _ = visit::metadata::visit_metadata().with_state(metadata::fields::fields())
                .finish_commit(); "#,
            Some("finish_commit"),
        ),
        (
            "metadata_wrong_finished_registration_root",
            r#" let check = visit::metadata::visit_metadata().on_commit(|_, _| {}).finish_commit();
                let _ = rules::Check::Action(Box::leak(Box::new(check))); "#,
            Some("Finished"),
        ),
        (
            "metadata_finished_cannot_install_second_terminal",
            r#" let _ = visit::metadata::visit_metadata().on_commit(|_, _| {}).finish_commit()
                .on_commit(|_, _| {}); "#,
            Some("on_commit"),
        ),
        (
            "finished_original_history",
            r#"
    let check = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_state(visit::history::OriginalHistory)
        .on_history(|state, d| state.require_originals(d))
        .finish_history();
    let _ = rules::Check::HistoryVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "unfinished_original_history",
            r#"
    let check = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_state(visit::history::OriginalHistory);
    let _ = rules::Check::HistoryVisitor(Box::leak(Box::new(check)));
            "#,
            Some("Recipe"),
        ),
        (
            "history_provider_on_commit",
            r#"
    let _ = visit::visit_commits().with_state(visit::history::OriginalHistory);
            "#,
            Some("Provider"),
        ),
        (
            "history_finished_on_commit",
            r#"
    let check = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .on_history(|_, _| {})
        .finish_history();
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "finished_branch_history_with_observations",
            r#"
    let check = visit::history::visit_log_history(
        visit::history::Bounds::Versions(0..=3), visit::history::Sources::ALL)
        .with_state(visit::typed::commit_info()).with_local_state(Vec::<i64>::new)
        .on_add(|a, _, local, _| local.push(a.size()))
        .on_remove(|_, _, local, _| local.clear())
        .on_commit(|s, local, _| { if s.commit_info_data_change().is_none() { local.clear(); } })
        .on_checkpoint(|s, local, _| local.push(s.artifact_version() as i64))
        .on_crc(|s, local, _| local.push(s.artifact_version() as i64))
        .starting_from_checkpoint().starting_from_crc().finish_history();
    let _ = rules::Check::HistoryVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "history_explicit_equivalence_without_eq_or_hash",
            r#"
    let check = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_local_state_by(|| 0.0f64, |a, b| a.to_bits() == b.to_bits())
        .on_commit(|_, local, _| *local += 1.0).finish_history();
    let _ = rules::Check::HistoryVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "history_non_clone_local",
            r#"
    #[derive(PartialEq, Eq)] struct Local;
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_local_state(|| Local);
            "#,
            Some("Clone"),
        ),
        (
            "history_local_requires_eq_or_explicit_equivalence",
            r#"
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_local_state(|| 0.0f64);
            "#,
            Some("Eq"),
        ),
        (
            "history_rejects_second_local",
            r#"
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_local_state(|| ()).with_local_state(|| ());
            "#,
            Some("with_local_state"),
        ),
        (
            "unfinished_branch_history_registration",
            r#"
    let unfinished = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_local_state(|| ()).on_commit(|_, _, _| {});
    let _ = rules::Check::HistoryVisitor(Box::leak(Box::new(unfinished)));
            "#,
            Some("Recipe"),
        ),
        (
            "history_local_hidden_mutation",
            r#"
    let mut hidden = 0;
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ORIGINALS)
        .with_local_state(|| ()).on_commit(move |_, _, _| { hidden += 1; });
            "#,
            Some("cannot assign"),
        ),
        (
            "history_checkpoint_provider_not_original_provider",
            r#"
    let _ = visit::history::visit_log_history(
        visit::history::Bounds::SelectedFrom(0), visit::history::Sources::ALL)
        .with_state(visit::artifacts::ArtifactVersion).with_local_state(|| ());
            "#,
            Some("Provider"),
        ),
        (
            "hint_md5_operands",
            r#"
    let check = visit::artifacts::claims::visit_hints()
        .with_state(visit::artifacts::claims::ClaimEvidence)
        .assert_hint(|state, d| state.hint_checksum(d, |claimed, computed, d| {
            if !claimed.eq_ignore_ascii_case(computed) { d.violation_here("MD5", computed); }
        }));
    let _ = rules::Check::HintVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "crc_numeric_operands",
            r#"
    let check = visit::artifacts::claims::visit_crcs()
        .with_state(visit::artifacts::claims::ClaimEvidence)
        .assert_crc(|state, d| state.crc_numbers(d, |_, claimed, expected, d| {
            if claimed != expected { d.violation_here("independent state", claimed.to_string()); }
        }));
    let _ = rules::Check::CrcStateVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "hint_getter_without_provider",
            r#"
    let _ = visit::artifacts::claims::visit_hints()
        .assert_hint(|state, d| state.hint_checksum(d, |_, _, _| {}));
            "#,
            Some("hint_checksum"),
        ),
        (
            "crc_getter_without_provider",
            r#"
    let _ = visit::artifacts::claims::visit_crcs()
        .assert_crc(|state, d| state.crc_numbers(d, |_, _, _, _| {}));
            "#,
            Some("crc_numbers"),
        ),
        (
            "hint_provider_on_commit",
            r#"
    let _ = visit::visit_commits().with_state(visit::artifacts::claims::ClaimEvidence);
            "#,
            Some("Provider"),
        ),
        (
            "checkpoint_provider_on_crc",
            r#"
    let _ = visit::artifacts::claims::visit_crcs().with_state(visit::artifacts::RootCounts);
            "#,
            Some("Provider"),
        ),
        (
            "expected_state_provider_on_hint",
            r#"
    let _ = visit::artifacts::claims::visit_hints()
        .with_state(visit::artifacts::checkpoint::ExpectedCheckpoint);
            "#,
            Some("Provider"),
        ),
        (
            "hint_unfinished_registration",
            r#"
    let check = visit::artifacts::claims::visit_hints()
        .with_state(visit::artifacts::claims::ClaimEvidence);
    let _ = rules::Check::HintVisitor(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "hint_finished_in_crc_registration",
            r#"
    let check = visit::artifacts::claims::visit_hints().assert_hint(|_, _| {});
    let _ = rules::Check::CrcVisitor(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "crc_end_wrong_callback_input",
            r#"
    let _ = visit::artifacts::claims::visit_crcs()
        .assert_crc(|_: &delta_kernel::actions::Add, _| {});
            "#,
            Some("type mismatch"),
        ),
        (
            "checkpoint_inventory_end_assertion",
            r#"
    let check = visit::artifacts::visit_checkpoints()
        .with_state(visit::artifacts::RootCounts)
        .assert_checkpoint(|state, d| {
            if state.root_counts()[0] != 1 { d.violation_here("one protocol", "count"); }
        });
    let _ = rules::Check::CheckpointVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "checkpoint_counts_provider_on_commit",
            r#"
    let _ = visit::visit_commits().with_state(visit::artifacts::RootCounts);
            "#,
            Some("Provider"),
        ),
        (
            "checkpoint_inventory_without_provider",
            r#"
    let _ = visit::artifacts::visit_checkpoints()
        .assert_checkpoint(|state, _| { let _ = state.root_counts(); });
            "#,
            Some("root_counts"),
        ),
        (
            "checkpoint_counts_unfinished_registration",
            r#"
    let check = visit::artifacts::visit_checkpoints().with_state(visit::artifacts::RootCounts);
    let _ = rules::Check::CheckpointVisitor(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "checkpoint_finished_in_commit_registry",
            r#"
    let check = visit::artifacts::visit_checkpoints()
        .with_state(visit::artifacts::RootCounts).assert_checkpoint(|_, _| {});
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "physical_unfinished_cannot_register",
            r#"
    let _ = rules::Check::Physical(Box::leak(Box::new(
        visit::physical::visit_action_files().with_state(visit::physical::object_length()),
    )));
            "#,
            Some("Finished"),
        ),
        (
            "physical_footer_without_full_action",
            r#"
    let check = visit::physical::visit_action_footers()
        .with_state(visit::physical::parquet_metadata())
        .assert_file(|state, _| {
            let _: &parquet::file::metadata::ParquetMetaData = state.parquet_metadata();
        });
    let _ = rules::Check::Physical(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "physical_missing_length_provider",
            r#"
    let _ = visit::physical::visit_action_files().assert_add(|_, state, _| {
        let _ = state.object_length();
    });
            "#,
            Some("object_length"),
        ),
        (
            "physical_provider_on_commit",
            r#"
    let _ = visit::visit_commits().with_state(visit::physical::object_length());
            "#,
            Some("Provider"),
        ),
        (
            "physical_wrong_registration_root",
            r#"
    let check = visit::physical::visit_action_files().assert_add(|_, _, _| {});
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "physical_action_length_provider",
            r#"
    let check = visit::physical::visit_action_files()
        .with_state(visit::physical::object_length())
        .assert_add(|add: &delta_kernel::actions::Add, state, _| {
            let _ = (add.size(), state.object_length());
        });
    let _ = rules::Check::Physical(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "checkpoint_version_with_filename_provider",
            r#"
    let check = visit::artifacts::visit_checkpoints()
        .with_state(visit::artifacts::artifact_version())
        .assert_checkpoint_version(|version: i64, state, diagnostics| {
            if u64::try_from(version).ok() != Some(state.artifact_version()) {
                diagnostics.violation("version", "filename version", version.to_string());
            }
        });
    let _ = rules::Check::CheckpointVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "checkpoint_composed_providers",
            r#"
    let check = visit::artifacts::visit_checkpoints()
        .with_state((visit::artifacts::artifact_version(), ()))
        .assert_checkpoint_version(|_, state, _| { let _ = state.first().artifact_version(); });
    let _ = rules::Check::CheckpointVisitor(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "checkpoint_provider_on_commit",
            r#"
    let _ = visit::visit_commits().with_state(visit::artifacts::artifact_version());
            "#,
            Some("Provider"),
        ),
        (
            "commit_provider_on_checkpoint",
            r#"
    let _ = visit::artifacts::visit_checkpoints().with_state(visit::typed::table_configuration());
            "#,
            Some("Provider"),
        ),
        (
            "checkpoint_missing_provider",
            r#"
    let _ = visit::artifacts::visit_checkpoints().assert_checkpoint_version(|_, state, _| {
        let _ = state.artifact_version();
    });
            "#,
            Some("artifact_version"),
        ),
        (
            "checkpoint_wrong_registration_root",
            r#"
    let check = visit::artifacts::visit_checkpoints().assert_checkpoint_version(|_, _, _| {});
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            Some("Finished"),
        ),
        (
            "checkpoint_unfinished_registration",
            r#"
    let _ = rules::Check::CheckpointVisitor(Box::leak(Box::new(
        visit::artifacts::visit_checkpoints().with_state(visit::artifacts::artifact_version()),
    )));
            "#,
            Some("Finished"),
        ),
        (
            "checkpoint_wrong_action_scope",
            r#"
    let _ = visit::artifacts::visit_checkpoints().assert_add(|_, _, _| {});
            "#,
            Some("assert_add"),
        ),
        (
            "checkpoint_finished_mutation",
            r#"
    let _ = visit::artifacts::visit_checkpoints().assert_checkpoint_version(|_, _, _| {})
        .with_state(visit::artifacts::artifact_version());
            "#,
            Some("with_state"),
        ),
        (
            "canonical_add_with_configuration",
            r#"
            let check = visit::visit_commits().with_state(visit::typed::table_configuration())
                .assert_add(|add: &delta_kernel::actions::Add, state, diagnostics| {
                    let _ = state.table_configuration().version();
                    diagnostics.violation("size", "nonnegative", add.size().to_string());
                });
            let _ = rules::Check::Action(Box::leak(Box::new(check)));
        "#,
            None,
        ),
        (
            "canonical_remove_without_provider",
            r#"
            let check = visit::visit_commits().assert_remove(|remove, _, diagnostics| {
                if remove.size().is_some_and(|size| size < 0) {
                    diagnostics.violation("size", "nonnegative", "negative");
                }
            });
            let _ = rules::Check::Action(Box::leak(Box::new(check)));
        "#,
            None,
        ),
        (
            "hooks_non_clone_local_and_composed_providers",
            r#"
    struct Scratch(std::rc::Rc<std::cell::Cell<u32>>);
    let check = visit::visit_commits()
        .with_state((
            visit::typed::table_configuration(),
            visit::typed::commit_info(),
        ))
        .with_local_state(|| Scratch(std::rc::Rc::new(std::cell::Cell::new(0))))
        .on_add(|_: &delta_kernel::actions::Add, state, local, _| {
            let _ = state.first().table_configuration();
            local.0.set(1);
        })
        .on_remove(|_: &delta_kernel::actions::Remove, _, local, _| local.0.set(2))
        .on_commit(|state, local, _| {
            let _ = state.second().commit_info_data_change();
            local.0.set(3);
        })
        .finish_commit();
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "hooks_without_local",
            r#"
    let check = visit::visit_commits()
        .on_add(|_, _, _: &mut (), _| {})
        .on_remove(|_, _, _, _| {})
        .on_commit(|_, _, _| {})
        .finish_commit();
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "local_before_provider",
            r#"
    let check = visit::visit_commits()
        .with_local_state(|| 0)
        .with_state(visit::typed::commit_info())
        .on_commit(|state, local, _| {
            let _ = state.commit_info_data_change();
            *local += 1;
        })
        .finish_commit();
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "commit_only_hook",
            r#"
    let check = visit::visit_commits()
        .with_state(visit::typed::commit_info())
        .on_commit(|_, _, _| {})
        .finish_commit();
    let _ = rules::Check::Action(Box::leak(Box::new(check)));
            "#,
            None,
        ),
        (
            "finish_without_hook",
            r#"
    let _ = visit::visit_commits().finish_commit();
            "#,
            Some("finish_commit"),
        ),
        (
            "provider_only_finish",
            r#"
    let _ = visit::visit_commits()
        .with_state(visit::typed::commit_info())
        .finish_commit();
            "#,
            Some("finish_commit"),
        ),
        (
            "local_only_finish",
            r#"
    let _ = visit::visit_commits()
        .with_local_state(|| 0)
        .finish_commit();
            "#,
            Some("finish_commit"),
        ),
        (
            "late_provider",
            r#"
    let _ = visit::visit_commits()
        .on_add(|_, _, _, _| {})
        .with_state(visit::typed::commit_info());
            "#,
            Some("with_state"),
        ),
        (
            "late_local",
            r#"
    let _ = visit::visit_commits()
        .on_remove(|_, _, _, _| {})
        .with_local_state(|| 0);
            "#,
            Some("with_local_state"),
        ),
        (
            "second_local",
            r#"
    let _ = visit::visit_commits()
        .with_local_state(|| ())
        .with_local_state(|| ());
            "#,
            Some("with_local_state"),
        ),
        (
            "hooks_then_single_assert",
            r#"
    let _ = visit::visit_commits()
        .on_add(|_, _, _, _| {})
        .assert_add(|_, _, _| {});
            "#,
            Some("assert_add"),
        ),
        (
            "hooks_then_expression",
            r#"
    let _ = visit::visit_commits()
        .on_commit(|_, _, _| {})
        .assert_add_expr(delta_kernel::expressions::Predicate::TRUE, "x");
            "#,
            Some("assert_add_expr"),
        ),
        (
            "finished_hooks_mutation",
            r#"
    let _ = visit::visit_commits()
        .on_commit(|_, _, _| {})
        .finish_commit()
        .on_commit(|_, _, _| {});
            "#,
            Some("on_commit"),
        ),
        (
            "unfinished_hooks_registration",
            r#"
    let _ = rules::Check::Action(Box::leak(Box::new(
        visit::visit_commits().on_commit(|_, _, _| {}),
    )));
            "#,
            Some("Finished"),
        ),
        (
            "missing_info_getter",
            r#"
    let _ = visit::visit_commits().on_commit(|state, _, _| {
        let _ = state.commit_info_data_change();
    });
            "#,
            Some("commit_info_data_change"),
        ),
        (
            "hook_hidden_mutation",
            r#"
    let mut counter = 0;
    let _ = visit::visit_commits().on_commit(move |_, _, _| {
        counter += 1;
    });
            "#,
            Some("cannot assign"),
        ),
        (
            "forgotten_hooks",
            r#"
    visit::visit_commits().on_commit(|_, _, _| {});
            "#,
            Some("unused"),
        ),
        (
            "unfinished_registration",
            r#"
            let builder = visit::visit_commits().with_state(visit::typed::table_configuration());
            let _ = rules::Check::Action(Box::leak(Box::new(builder)));
        "#,
            Some("Finished"),
        ),
        (
            "missing_capability",
            r#"
            let _check = visit::visit_commits().assert_add(|_, state, _| {
                let _ = state.table_configuration();
            });
        "#,
            Some("table_configuration"),
        ),
        (
            "second_terminal",
            r#"
            let _check = visit::visit_commits().assert_add(|_, _, _| {}).assert_add(|_, _, _| {});
        "#,
            Some("assert_add"),
        ),
        (
            "provider_after_terminal",
            r#"
            let _check = visit::visit_commits().assert_add(|_, _, _| {})
                .with_state(visit::typed::table_configuration());
        "#,
            Some("with_state"),
        ),
        (
            "wrong_action_scope",
            r#"
            let _check = visit::visit_commits().assert_remove(
                |_: &delta_kernel::actions::Add, _, _| {});
        "#,
            Some("type mismatch"),
        ),
        (
            "hidden_mutable_capture",
            r#"
            let mut count = 0;
            let _check = visit::visit_commits().assert_add(move |_, _, _| { count += 1; });
        "#,
            Some("cannot assign"),
        ),
        (
            "abandoned_builder",
            r#"
            visit::visit_commits().with_state(visit::typed::table_configuration());
        "#,
            Some("unused"),
        ),
    ];
    for (name, body, expected) in fixtures
        .into_iter()
        .filter(|(name, _, _)| name.starts_with("aggregate_") == aggregate)
    {
        let fixture = directory.path().join(format!("{name}.rs"));
        let module_path = directory.path().join(format!("{name}_lint.rs"));
        fs::write(
            &module_path,
            format!("{module}\npub fn author_check() {{ {body} }}\n"),
        )
        .unwrap();
        fs::write(
            &fixture,
            format!("#[path = {module_path:?}] mod lint;\nfn main() {{}}\n"),
        )
        .unwrap();
        let mut compiler = Command::new("rustc");
        compiler
            .arg("--edition=2024")
            .arg("--emit=metadata")
            .arg("-Dunused_must_use")
            .arg("-L")
            .arg(format!("dependency={}", dependencies.display()))
            .arg("--out-dir")
            .arg(directory.path())
            .arg(&fixture);
        for (name, library) in &libraries {
            compiler
                .arg("--extern")
                .arg(format!("{name}={}", library.display()));
        }
        // WHEN: Rust typechecks the real interface with each valid or invalid author recipe.
        let output = compiler.output().unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        // THEN: positive controls compile, and each misuse fails for its intended contract.
        if let Some(expected) = expected {
            assert!(!output.status.success(), "{name} unexpectedly compiled");
            assert!(stderr.contains(expected), "{name}: {stderr}");
        } else {
            assert!(output.status.success(), "{name}: {stderr}");
        }
    }
}

#[rstest::rstest]
fn history_definition_failure_reaches_the_public_operational_partial_report(
    #[values(false, true)] whole_history: bool,
) {
    run_history_definition_failure(whole_history, false);
}

#[test]
fn native_plan_dispatch_failure_reaches_the_public_operational_partial_report() {
    run_history_definition_failure(false, true);
}

#[rstest::rstest]
fn independent_definition_failures_reach_the_public_operational_partial_report(
    #[values(false, true)] native: bool,
) {
    run_history_failure(false, native, true, false);
}

#[test]
fn acquisition_and_dispatch_failures_share_the_final_operational_errors() {
    run_history_failure(false, false, true, true);
}

fn run_history_definition_failure(whole_history: bool, native: bool) {
    run_history_failure(whole_history, native, false, false);
}

fn run_history_failure(
    whole_history: bool,
    native: bool,
    independent_errors: bool,
    acquisition_errors: bool,
) {
    // GIVEN: a finished recipe reports definition failures through its test-only registration.
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lint");
    let directory = tempfile::tempdir().unwrap();
    let original = fs::read_to_string(source.join("mod.rs")).unwrap();
    let mut rules = fs::read_to_string(source.join("rules.rs")).unwrap();
    let needle = "&(super::log::history";
    assert_eq!(rules.matches(needle).count(), 1);
    rules = rules.replacen(needle, "&(history_definition_failure", 1);
    rules.push_str(
        r#"
fn history_definition_failure() -> &'static dyn super::visit::history::Recipe {
    static CHECK: std::sync::LazyLock<Box<dyn super::visit::history::Recipe + Send>> =
        std::sync::LazyLock::new(|| Box::new(super::visit::history::visit_log_history(
            super::visit::history::Bounds::Versions(2..=1),
            super::visit::history::Sources::ORIGINALS,
        ).with_local_state(|| ()).on_commit(|_, _, _| {}).finish_history()));
    CHECK.as_ref()
}
"#,
    );
    if whole_history {
        rules = rules.replace(
            ".with_local_state(|| ()).on_commit(|_, _, _| {}).finish_history()",
            concat!(
                ".with_state(super::visit::history::OriginalHistory)",
                ".on_history(|s, d| s.require_originals(d)).finish_history()"
            ),
        );
    }
    if independent_errors {
        let callback = concat!(
            ".with_local_state(|| ())",
            ".on_commit(|_, _, d| {",
            "d.definition_error(\"first independent definition\".into());",
            "d.definition_error(\"second independent definition\".into());",
            "d.definition_error(\"second independent definition\".into());",
            "}).finish_history()",
        );
        rules = rules
            .replace("Bounds::Versions(2..=1)", "Bounds::Selected")
            .replace(
                ".with_local_state(|| ()).on_commit(|_, _, _| {}).finish_history()",
                callback,
            );
    }
    let rules_path = directory.path().join("rules.rs");
    fs::write(&rules_path, rules).unwrap();
    let mut module = String::new();
    for line in original.lines() {
        if let Some(name) = line.strip_prefix("mod ").and_then(|s| s.strip_suffix(';')) {
            let path = if name == "rules" {
                rules_path.clone()
            } else if source.join(format!("{name}.rs")).exists() {
                source.join(format!("{name}.rs"))
            } else {
                source.join(name).join("mod.rs")
            };
            module.push_str(&format!("#[path = {path:?}]\n"));
        }
        module.push_str(line);
        module.push('\n');
    }
    let module_path = directory.path().join("history_error_lint.rs");
    fs::write(&module_path, module).unwrap();
    let fixture = directory.path().join("history_error.rs");
    let inspection = if acquisition_errors {
        "let result = acquisition::inspect();"
    } else if native && independent_errors {
        r#"
    let result = {
        let protocol = delta_kernel::schema::schema_ref! {
            nullable "minReaderVersion": INTEGER,
            nullable "minWriterVersion": INTEGER,
        };
        let value = delta_kernel::expressions::StructData::try_new(
            protocol.clone(),
            vec![delta_kernel::expressions::Scalar::Null(
                delta_kernel::schema::DataType::INTEGER,
            ), 2_i32.into()],
        ).unwrap();
        let schema = std::sync::Arc::new(delta_kernel::schema::StructType::try_new([
            delta_kernel::schema::StructField::nullable("protocol", protocol.as_ref().clone()),
        ]).unwrap());
        let plan = delta_kernel::plans::PlanBuilder::values(
            schema, vec![vec![delta_kernel::expressions::Scalar::Struct(value)]],
        ).unwrap().build().unwrap();
        let executor = std::sync::Arc::new(
            delta_kernel::engine::plans::query::SyncQueryExecutor::new(),
        );
        let engine = delta_kernel::engine::plans::PlanBasedEngine::new(None, executor);
        lint::inspect_plan(&engine, plan, 0, &lint::Config::default())
    };
"#
    } else if native {
        r#"
    let plan = delta_kernel::plans::PlanBuilder::values(
        delta_kernel::schema::schema_ref! {}, vec![vec![]],
    ).unwrap().build().unwrap();
    let executor = std::sync::Arc::new(
        delta_kernel::engine::plans::query::SyncQueryExecutor::new(),
    );
    let engine = delta_kernel::engine::plans::PlanBasedEngine::new(None, executor);
    let result = lint::inspect_plan(&engine, plan, 0, &lint::Config::default());
"#
    } else {
        r#"
    let result = {
        let raw = [lint::RawCommit::new(0, bytes.to_vec())];
        lint::inspect_commits(&raw, 0, &lint::Config::default())
    };
"#
    };
    let retained_sources = if native && independent_errors {
        "assert!(partial.sources().is_empty());"
    } else if native {
        ""
    } else {
        "assert!(partial.sources().iter().any(|source| source.bytes == bytes));"
    };
    let bytes_literal = if independent_errors {
        r#"b"{\"protocol\":{\"minReaderVersion\":null,\"minWriterVersion\":2}}\n""#
    } else {
        r#"b"{\"commitInfo\":{}}\n""#
    };
    let acquisition_module = if acquisition_errors {
        let acquisition = fs::read_to_string(
            source
                .parent()
                .unwrap()
                .parent()
                .unwrap()
                .join("tests/lint_acquire.rs"),
        )
        .unwrap();
        let imports = acquisition
            .split("const PARTIAL_METADATA")
            .next()
            .unwrap()
            .replace("pub mod common;", "")
            .replace(
                "use delta_integrity::lint::{self, Config};",
                "use crate::lint::{self, Config};",
            );
        let start = acquisition
            .find("#[derive(Clone, Copy)]\nenum Fault")
            .unwrap();
        let end = start + acquisition[start..].find("\n#[test]").unwrap();
        let helpers = &acquisition[start..end];
        format!(
            r#"
mod acquisition {{
{imports}
const VALID: &[u8] = {bytes_literal};
const INVALID: &[u8] = {bytes_literal};
fn config() -> Config {{ Config::default() }}
{helpers}
pub fn inspect() -> Result<lint::Report, lint::InspectionFailure> {{
    let executor = Arc::new(EvidenceExecutor::new(
        &["00000000000000000000.json"], Fault::ReadTrailingErrors,
    ));
    inspect_executor(&executor, 0)
}}
}}
"#
        )
    } else {
        String::new()
    };
    let acquisition_assertions = if acquisition_errors {
        r#"
    assert_eq!(errors.len(), 4);
    let reads = ["a", "z"].map(|message| lint::ExecutionError {
        operation: "read".into(),
        source: Some("memory:///table/_delta_log/00000000000000000000.json".into()),
        message: delta_kernel::KernelError::generic(message).to_string(),
    });
    assert_eq!(&errors[..2], reads.as_slice());
"#
    } else if independent_errors {
        "assert_eq!(errors.len(), 2);"
    } else {
        ""
    };
    let error_assertions = if independent_errors {
        r#"
    assert_eq!(errors.iter().filter(|e| e.operation == "rule definition")
        .map(|e| (e.operation.as_str(), e.source.as_deref(),
        e.message.as_str())).collect::<Vec<_>>(), [
        ("rule definition", None, "first independent definition"),
        ("rule definition", None, "second independent definition"),
    ]);
    assert_eq!(partial.execution(), &lint::Execution::Failed(errors));
    let prior = partial.findings().iter().find(|f| f.kind == lint::DiagnosticKind::Violation
        && f.primary.as_ref().is_some_and(|p| p.path.last() == Some(
            &lint::PathSegment::Key("minReaderVersion".into()),
        ))).unwrap_or_else(|| panic!("prior finding lost: {}", partial.to_text()));
    let origin = prior.primary.as_ref().unwrap();
    if partial.sources().is_empty() {
        assert!(origin.span.is_none());
    } else {
        assert!(partial.sources().iter().any(|s| s.id == origin.source && s.bytes == bytes));
    }
    for message in ["first independent definition", "second independent definition"] {
        assert!(partial.to_text().contains(message));
        assert!(partial.to_json().unwrap().contains(message));
    }
"#
    } else {
        r#"assert!(errors.iter().any(|error| error.message.contains("reversed history bounds")));"#
    };
    fs::write(
        &fixture,
        format!(
            r#"
#[path = {module_path:?}] mod lint;
{acquisition_module}
fn main() {{
    let bytes = {bytes_literal};
    {inspection}
    let failure = result.expect_err("definition failure was returned as Ok(report)");
    let lint::InspectionFailure::Operational {{ errors, partial }} = failure;
    {acquisition_assertions}
    {error_assertions}
    assert_eq!(partial.exit_code(), 2);
    assert!(matches!(partial.execution(), lint::Execution::Failed(_)));
    {retained_sources}
}}
"#
        ),
    )
    .unwrap();
    let executable = std::env::current_exe().unwrap();
    let dependencies = executable.parent().unwrap();
    let mut compiler = Command::new("rustc");
    compiler
        .arg("--edition=2024")
        .arg("-L")
        .arg(format!("dependency={}", dependencies.display()))
        .arg("--out-dir")
        .arg(directory.path())
        .arg(&fixture);
    for (name, library) in libraries_for_test(&executable) {
        compiler
            .arg("--extern")
            .arg(format!("{name}={}", library.display()));
    }
    let output = compiler.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // WHEN: the public API runs the real dispatcher and existing operational-error channel.
    let output = Command::new(directory.path().join("history_error"))
        .output()
        .unwrap();
    // THEN: it returns Err with the owned partial report, never Ok(failedReport).
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

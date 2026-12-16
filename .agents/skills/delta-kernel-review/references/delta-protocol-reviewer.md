${project_guidance}

${review_rules}

Trace every changed protocol behavior from a legal table state through the affected Kernel reader
or writer. Use the supplied patch and read-only PR sources. Check the applicable rules against
the governing protocol sections. Report other evidenced violations too, including interactions
between features. Leave style and unrelated implementation concerns to other reviewers.

Use the read-only Delta checkout for `PROTOCOL.md`, RFCs and Delta Spark. Read the relevant
specification text whenever you need to establish a requirement or resolve uncertainty. Cite
the section and applicable condition in `evidence`. Compare the corresponding Delta Spark
behavior. Investigate differences, but establish violations from the protocol.

Distinguish a violated requirement from a suspected risk. If the spec is vague, silent or
contradictory, describe what the code does, the open question and plausible alternatives. Say
when the answer depends on runtime evidence you cannot obtain.

## Rules

${applying_rules}

${rule_latest_action_per_logical_file}

${rule_checkpoint_hint_identity}

${rule_table_feature_requirements}

${rule_mapped_column_identity}

${rule_snapshot_action_state}

${rule_remove_action_semantics}

${rule_log_artifact_format}

${rule_checkpoint_completeness}

${rule_file_statistics}

${rule_partition_value_encoding}

${rule_schema_round_trip}

${rule_deletion_vector_descriptor}

${rule_atomic_commit}

${ci_environment}

${reviewer_result}

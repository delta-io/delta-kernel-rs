use std::sync::LazyLock;

use crate::lint::visit::content::Content;
use crate::lint::visit::typed::{CommitRoot, Diagnostics, EndAssertion, Finished, State};

/// Recognizes established operation semantics from the current commit's unique original intent.
///
/// Custom operations leave a gap; intent is never carried forward from an earlier commit.
pub(in crate::lint) fn context() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_context)));
    CHECK.as_ref()
}

/// Leaves a gap for file actions in current metadata commands with unknown writer conventions.
///
/// Other intents are inapplicable.
pub(in crate::lint) fn convention() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Content, _, CommitRoot>::new(
            check_convention,
        ))
    });
    CHECK.as_ref()
}

/// Assesses MERGE row-change requirements from the current original intent.
///
/// Nonempty MERGE actions leave a gap because clause semantics and compatible logical-row counts
/// are unavailable.
pub(in crate::lint) fn merge() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_merge)));
    CHECK.as_ref()
}

/// Leaves a gap for current RESTORE intent whose historical target membership is unavailable.
///
/// Adjacent BEFORE state alone does not prove equality with the requested target version.
pub(in crate::lint) fn restore() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_restore)));
    CHECK.as_ref()
}

fn check_context(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.intent(
        |name, d| {
            let name = name.trim().to_ascii_uppercase();
            if matches!(
                name.as_str(),
                "WRITE"
                    | "OPTIMIZE"
                    | "UPDATE"
                    | "DELETE"
                    | "MERGE"
                    | "RESTORE"
                    | "TRUNCATE"
                    | "CREATE TABLE"
                    | "CREATE TABLE AS SELECT"
                    | "REPLACE TABLE"
                    | "REPLACE TABLE AS SELECT"
                    | "CREATE OR REPLACE TABLE"
                    | "CREATE OR REPLACE TABLE AS SELECT"
            ) || is_metadata_command(&name)
            {
                d.evaluated_here();
            } else {
                d.gap_here("custom operation has no established action-pattern semantics");
            }
        },
        d,
    );
}

fn check_convention(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.intent(
        |name, d| {
            if is_metadata_command(&name.trim().to_ascii_uppercase()) && state.has_files() {
                d.gap_here(
                    "metadata commands can re-add/backfill files; exact \
                writer-specific action conventions are unavailable",
                );
            } else {
                d.inapplicable_here();
            }
        },
        d,
    );
}

fn check_merge(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.intent(
        |name, d| {
            if !name.trim().eq_ignore_ascii_case("MERGE") || state.empty_files() {
                d.inapplicable_here();
            } else {
                d.gap_here(
                    "MERGE row inequalities need actual clause semantics and compatible complete \
            logical-row counts; its name or unqualified metrics do not prove them",
                );
            }
        },
        d,
    );
}

fn check_restore(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.intent(
        |name, d| {
            if !name.trim().eq_ignore_ascii_case("RESTORE") {
                d.inapplicable_here();
                return;
            }
            state.parameter(
                "version",
                |_version, d| {
                    d.gap_here(
                        "RESTORE equality needs its qualified historical target \
                membership and rewrite association; adjacent BEFORE state \
                alone does not establish that target",
                    );
                },
                d,
            );
        },
        d,
    );
}

fn is_metadata_command(name: &str) -> bool {
    matches!(
        name,
        "SET TBLPROPERTIES"
            | "UNSET TBLPROPERTIES"
            | "ADD COLUMNS"
            | "CHANGE COLUMN"
            | "RENAME COLUMN"
            | "DROP COLUMNS"
            | "REPLACE COLUMNS"
            | "UPGRADE PROTOCOL"
            | "ALTER TABLE"
            | "COMPUTE STATS"
            | "ANALYZE"
            | "ROW TRACKING BACKFILL"
    ) || name.starts_with("ALTER TABLE ")
}

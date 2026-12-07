pub(super) mod append_only;
pub(super) mod data_change;
pub(super) mod lifecycle;
pub(super) mod row_tracking;

mod context;
mod operation;

pub(super) use context::{context, convention, merge, restore};
pub(super) use operation::{delete_update, optimize, replace, write};

use std::sync::LazyLock;

use crate::lint::visit::content::Content;
use crate::lint::visit::statistics::ResultingFiles;
use crate::lint::visit::typed::{CommitRoot, Diagnostics, EndAssertion, Finished, State};

/// Requires dataChange=false on current original CDC actions.
pub(in crate::lint) fn cdc_data_change() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_cdc_flag)));
    CHECK.as_ref()
}

/// Requires effective CDF protocol support and enablement for each current CDC action.
pub(in crate::lint) fn cdc_feature() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Content, _, CommitRoot>::new(
            check_cdc_feature,
        ))
    });
    CHECK.as_ref()
}

/// Rejects CDC when a closed current file cohort has no data-changing ADD/Remove action.
pub(in crate::lint) fn cdc_rearrangement() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Content, _, CommitRoot>::new(
            check_cdc_rearrangement,
        ))
    });
    CHECK.as_ref()
}

/// Assesses whether current CDF changes require CDC actions.
///
/// Disabled CDF and known operation exemptions are inapplicable; unavailable row-change semantics
/// leave a gap rather than establish missing CDC.
pub(in crate::lint) fn cdc_required() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Content, _, CommitRoot>::new(
            check_cdc_required,
        ))
    });
    CHECK.as_ref()
}

/// Checks URI lexical encoding of current file paths and requires nonempty ADD paths.
pub(in crate::lint) fn paths() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> =
        LazyLock::new(|| Box::new(EndAssertion::<Content, _, CommitRoot>::new(check_paths)));
    CHECK.as_ref()
}

/// Requires non-null size and partitionValues on current removes with extendedFileMetadata=true.
pub(in crate::lint) fn extended_fields() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<Content, _, CommitRoot>::new(
            check_extended_fields,
        ))
    });
    CHECK.as_ref()
}

/// Checks nonnegative sizes on selected ADD/Remove/CDC actions and inherited live ADDs.
///
/// Selected actions reuse the `visit::ranges` expression check; inherited live sizes retain their
/// original witnesses in the resulting live-file population.
pub(in crate::lint) fn ranges() -> &'static dyn Finished {
    static CHECK: LazyLock<Box<dyn Finished + Send>> = LazyLock::new(|| {
        Box::new(EndAssertion::<(Content, ResultingFiles), _, CommitRoot>::new(check_ranges))
    });
    CHECK.as_ref()
}

fn check_cdc_flag(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.cdc_flags(cdc_flag, d);
}

fn cdc_flag(value: bool, d: &mut Diagnostics<'_, '_>) {
    if value {
        d.violation_here("CDC dataChange is false", "true");
    }
    d.evaluated_here();
}

fn check_cdc_feature(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.cdc_requirements(cdc_requirement, d);
}

fn cdc_requirement(value: bool, requirement: &str, d: &mut Diagnostics<'_, '_>) {
    if !value {
        d.violation_here(
            requirement,
            "present CDC without the required governing state",
        );
    }
    d.evaluated_here();
}

fn check_cdc_rearrangement(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.cdc_file_flags(cdc_file_flag, d);
}

fn cdc_file_flag(changing: Option<bool>, d: &mut Diagnostics<'_, '_>) {
    match changing {
        Some(true) => d.inapplicable_here(),
        Some(false) => {
            d.violation_here(
                "no CDC in a closed non-data-changing cohort",
                "CDC without any data-changing add/remove action",
            );
            d.evaluated_here();
        }
        None => d.gap_here("a closed non-data-changing file cohort cannot be established"),
    }
}

fn check_cdc_required(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    if state.nonchanging_files() {
        d.inapplicable_here();
        return;
    }
    let (support, active) = state.cdf_status();
    if support == Some(false) || active == Some(false) {
        d.inapplicable_here();
        return;
    }
    if state.cdc_present(d) {
        return;
    }
    state.cdf_gaps(d);
    if state.unusable_cdcs(d) {
        return;
    }
    let known = state.intent(
        |name, d| {
            let name = name.trim().to_ascii_uppercase();
            if (name == "DELETE" && state.only_changing_removes())
                || matches!(
                    name.as_str(),
                    "WRITE" | "OPTIMIZE" | "TRUNCATE" | "CREATE TABLE" | "CREATE TABLE AS SELECT"
                )
            {
                d.inapplicable_here();
            } else {
                d.gap_here(
                    "source-proved row-change population and established producer semantics are \
                unavailable; operation names, file pairs and unqualified metrics are insufficient",
                );
            }
        },
        d,
    );
    if !known {
        d.gap_here("actual update applicability needs unique original intent");
    }
}

fn check_paths(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.paths(lexical_path, d);
}

fn lexical_path(path: &str, add: bool, d: &mut Diagnostics<'_, '_>) {
    let bytes = path.as_bytes();
    let valid = (!add || !path.is_empty())
        && bytes.iter().enumerate().all(|(i, b)| {
            !b.is_ascii_control()
                && *b != b' '
                && (*b != b'%'
                    || bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
                        && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit))
        });
    if !valid {
        d.violation_here(
            "file path has valid URI lexical encoding and ADD path is nonempty",
            path,
        );
    }
    d.evaluated_here();
}

fn check_extended_fields(state: &State<'_, Content>, d: &mut Diagnostics<'_, '_>) {
    state.extended_removes(extended_field, d);
}

fn extended_field(enabled: Option<bool>, present: Option<bool>, d: &mut Diagnostics<'_, '_>) {
    match (enabled, present) {
        (Some(false), _) => d.inapplicable_here(),
        (Some(true), Some(true)) => d.evaluated_here(),
        (Some(true), Some(false)) => {
            d.violation_here(
                "extended Remove has non-null size and partitionValues",
                "required extended field is absent or NULL",
            );
            d.evaluated_here();
        }
        _ => d.gap_here("extended Remove flag or field presence is unavailable"),
    }
}

fn check_ranges(state: &State<'_, (Content, ResultingFiles)>, d: &mut Diagnostics<'_, '_>) {
    state.first().selected_ranges(d);
    state.second().inherited_sizes(size_range, d);
}

fn size_range(value: i64, d: &mut Diagnostics<'_, '_>) {
    if value < 0 {
        d.violation_here("file size is nonnegative", format!("size = {value}"));
    }
    d.evaluated_here();
}

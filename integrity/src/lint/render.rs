use std::fmt::Write;

use super::{DiagnosticKind, Execution, Report, Severity};

pub(super) fn text(report: &Report) -> String {
    let mut text = String::new();
    for finding in report.findings() {
        let severity = match finding.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
        };
        let kind = match finding.kind {
            DiagnosticKind::Violation => "contradiction",
            DiagnosticKind::Advice => "recommendation",
            DiagnosticKind::Blocked => "coverage gap",
        };
        let promotion = if super::rules::descriptor(&finding.rule)
            .is_some_and(|rule| rule.severity == Severity::Warning)
            && finding.severity == Severity::Error
        {
            "; warning promoted"
        } else {
            ""
        };
        let _ = writeln!(
            text,
            "{severity}[{}] version {} ({kind}{promotion}): expected {}; observed {}",
            finding.rule, finding.target, finding.expected, finding.observed
        );
        if let Some(origin) = &finding.primary {
            let _ = writeln!(
                text,
                "  --> {}:{} {:?}",
                origin.source.source, origin.source.first_line, origin.path
            );
        }
        for cause in &finding.causes {
            let _ = writeln!(text, "  cause: {cause}");
        }
    }
    if let Execution::Failed(errors) = report.execution() {
        for error in errors {
            let _ = writeln!(
                text,
                "operational error ({}): {}",
                error.operation, error.message
            );
        }
    }
    let _ = writeln!(
        text,
        "outcome: {:?}; coverage: {}; obligations: {}; exclusions: {}",
        report.outcome(),
        if report.is_complete() {
            "complete for enabled inventory"
        } else {
            "incomplete"
        },
        report.coverage().len(),
        report.exclusions().len()
    );
    text
}

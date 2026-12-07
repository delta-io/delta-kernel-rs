//! Assertion views over reports produced by the complete selected pipeline.

use delta_integrity::lint::{
    Cause, CoverageEntry, Diagnostic, DiagnosticKind, Disposition, Exclusion, Execution, Report,
    Scope, Severity, Source,
};

/// Observations for named rules; filtering never changes which checks execute.
#[derive(Debug)]
pub struct RuleObservations {
    pub full: Report,
    findings: Vec<Diagnostic>,
    coverage: Vec<CoverageEntry>,
    causes: Vec<Cause>,
}

impl RuleObservations {
    pub fn new(full: Report, rules: &[&str]) -> Self {
        let inventory = delta_integrity::lint::inventory();
        for rule in rules {
            assert!(
                inventory.iter().any(|descriptor| descriptor.id == *rule),
                "unknown rule observation filter: {rule}"
            );
        }
        let findings: Vec<_> = full
            .findings()
            .iter()
            .filter(|d| rules.contains(&d.rule.as_str()))
            .cloned()
            .collect();
        let coverage: Vec<_> = full
            .coverage()
            .iter()
            .filter(|c| rules.contains(&c.rule.as_str()))
            .cloned()
            .collect();
        let causes = full
            .causes()
            .iter()
            .filter(|cause| {
                findings.iter().any(|d| d.causes.contains(&cause.id))
                    || coverage.iter().any(|c| c.causes.contains(&cause.id))
            })
            .cloned()
            .collect();
        Self {
            full,
            findings,
            coverage,
            causes,
        }
    }

    pub fn findings(&self) -> &[Diagnostic] {
        &self.findings
    }
    pub fn coverage(&self) -> &[CoverageEntry] {
        &self.coverage
    }
    pub fn causes(&self) -> &[Cause] {
        &self.causes
    }
    pub fn sources(&self) -> &[Source] {
        self.full.sources()
    }
    pub fn scope(&self) -> &Scope {
        self.full.scope()
    }
    pub fn exclusions(&self) -> &[Exclusion] {
        self.full.exclusions()
    }
    pub fn to_text(&self) -> String {
        self.full.to_text()
    }
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        self.full.to_json()
    }

    pub fn has_violations(&self) -> bool {
        self.findings
            .iter()
            .any(|d| d.kind == DiagnosticKind::Violation)
    }

    pub fn is_success(&self) -> bool {
        self.full.execution() == &Execution::Finished
            && self.findings.iter().all(|d| d.severity != Severity::Error)
    }

    pub fn exit_code(&self) -> u8 {
        if self.full.execution() != &Execution::Finished {
            2
        } else if self.is_success() {
            0
        } else {
            1
        }
    }

    pub fn is_complete(&self) -> bool {
        let scope = self.full.scope();
        self.full.execution() == &Execution::Finished
            && scope.evidence_enumeration_closed
            && scope.resolved_targets.contains(&scope.selected_version)
            && self.coverage.iter().all(|c| {
                c.enumeration_closed
                    && matches!(
                        c.disposition,
                        Disposition::Evaluated | Disposition::Inapplicable
                    )
            })
    }
}

/// Minimal complete metadata and optional provenance for full-pipeline positive fixtures.
pub const VALID_COMMIT: &[u8] = concat!(
    "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
    "{\"metaData\":{\"id\":\"12345678-1234-1234-1234-123456789abc\",",
    "\"format\":{\"provider\":\"parquet\",\"options\":{}},",
    "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
    "\"configuration\":{},\"partitionColumns\":[]}}\n",
    "{\"commitInfo\":{}}\n",
)
.as_bytes();

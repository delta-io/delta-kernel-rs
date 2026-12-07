pub mod common;

use std::fs;

use delta_integrity::lint::{self, Config, DiagnosticKind};
use rstest::rstest;
use tempfile::tempdir;

#[rstest]
#[case::complete(false)]
#[case::missing_original(true)]
fn reconstruction_does_not_replace_original_history(#[case] missing: bool) {
    // GIVEN: original commits and a checkpoint/CRC/compaction diamond at version two.
    let table = tempdir().unwrap();
    let log = table.path().join("_delta_log");
    fs::create_dir(&log).unwrap();
    fs::write(log.join("00000000000000000000.json"), common::VALID_COMMIT).unwrap();
    for version in 1..=3 {
        if version != 1 || !missing {
            fs::write(
                log.join(format!("{version:020}.json")),
                b"{\"commitInfo\":{}}\n",
            )
            .unwrap();
        }
    }
    let checkpoint = String::from_utf8(common::VALID_COMMIT.to_vec())
        .unwrap()
        .lines()
        .filter(|line| !line.contains("commitInfo"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(
        log.join("00000000000000000002.checkpoint.12345678-1234-1234-1234-123456789abc.json"),
        format!("{checkpoint}\n{{\"checkpointMetadata\":{{\"version\":2}}}}\n"),
    )
    .unwrap();
    fs::write(log.join("00000000000000000002.crc"), b"{\"numFiles\":0}\n").unwrap();
    fs::write(
        log.join("00000000000000000001.00000000000000000002.compacted.json"),
        b"",
    )
    .unwrap();

    // WHEN: the public checker observes both reconstruction alternatives and original evidence.
    let report =
        lint::inspect_local(table.path().to_str().unwrap(), 3, &Config::default()).unwrap();

    // THEN: alternative table contents never certify unavailable original commit provenance.
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|finding| finding.rule == "LOG.HISTORY")
        .collect();
    assert_eq!(gaps.len(), usize::from(missing), "{}", report.to_text());
    for gap in gaps {
        assert_eq!(gap.kind, DiagnosticKind::Blocked);
        assert!(
            gap.observed
                .contains("missing original history before version 2")
        );
        let origin = gap.primary.as_ref().unwrap();
        assert_eq!(origin.source.version, 2);
        assert!(
            report
                .sources()
                .iter()
                .any(|source| source.id == origin.source)
        );
    }
}

#[rstest]
#[case::ordinary_success(false, 0)]
#[case::ordinary_violation(true, 1)]
fn ordinary_table_lints_keep_the_public_ok_report_contract(
    #[case] corrupt: bool,
    #[case] expected_exit: u8,
) {
    let mut bytes = String::from_utf8(common::VALID_COMMIT.to_vec()).unwrap();
    if corrupt {
        bytes = bytes.replace("\"minReaderVersion\":1", "\"minReaderVersion\":0");
    }
    let report = lint::inspect_commits(&[lint::RawCommit::new(0, bytes)], 0, &Config::default())
        .expect("table lints must remain Ok(report)");
    assert_eq!(report.exit_code(), expected_exit, "{}", report.to_text());
    assert_eq!(report.execution(), &lint::Execution::Finished);
}

#[rstest]
#[case::complete(false, false, false, 0)]
#[case::missing_initial(true, false, false, 1)]
#[case::missing_interior(false, true, false, 1)]
#[case::two_duplicate_versions(false, false, true, 2)]
#[case::missing_and_duplicates(true, false, true, 2)]
fn registered_history_aggregate_keeps_source_multiplicity_and_missing_bounds(
    #[case] missing_initial: bool,
    #[case] missing_interior: bool,
    #[case] duplicates: bool,
    #[case] expected_gaps: usize,
) {
    // GIVEN: actual original sources contain bounded gaps or multiple independently named versions.
    let bytes = b"{\"commitInfo\":{}}\n";
    let mut commits = Vec::new();
    if !missing_initial {
        commits.push(lint::RawCommit::new(0, bytes));
    }
    if !missing_interior {
        commits.push(lint::RawCommit::new(1, bytes));
    }
    commits.push(lint::RawCommit::new(2, bytes));
    if duplicates {
        if !missing_initial {
            commits.push(lint::RawCommit::new(0, bytes));
        }
        commits.push(lint::RawCommit::new(2, bytes));
    }
    // WHEN: the fixed registry runs its whole-Graph aggregate through the real Recipe factory.
    let report = lint::inspect_commits(
        &commits,
        2,
        &Config {
            metadata: false,
            content: true,
            warnings_as_errors: false,
        },
    )
    .unwrap();
    // THEN: every source-population gap survives; none is mislabeled as a corrupted action path.
    let gaps: Vec<_> = report
        .findings()
        .iter()
        .filter(|d| d.rule == "LOG.HISTORY" && d.kind == DiagnosticKind::Blocked)
        .collect();
    assert_eq!(gaps.len(), expected_gaps, "{}", report.to_text());
    assert!(
        !report
            .findings()
            .iter()
            .any(|d| d.rule == "LOG.HISTORY" && d.kind == DiagnosticKind::Violation)
    );
    for gap in gaps {
        for origin in gap.primary.iter().chain(&gap.related) {
            let source = report
                .sources()
                .iter()
                .find(|source| source.id == origin.source)
                .unwrap();
            assert!(!source.bytes.is_empty());
            assert_eq!(
                source.bytes,
                bytes[source.id.byte_offset..source.id.byte_offset + source.bytes.len()]
            );
        }
    }
}

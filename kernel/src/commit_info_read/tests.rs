use std::ops::Range;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use super::*;
use crate::arrow::array::{Array, AsArray};
use crate::engine::DelegatingEngine;
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::expressions::Scalar;
use crate::schema::{DataType, StructField, StructType};
use crate::unit_test_utils::TestCancellationToken;
use crate::{FileSlice, KernelResultIterator};

const TABLE_ROOT: &str = "memory:///table/";

const CHUNK: usize = COMMIT_INFO_READ_CHUNK_BYTES;

/// The text that the parse-error tests put in malformed lines. No error that the reader adds may
/// hold it.
const SECRET: &str = "SECRET-VALUE";

/// The error that the test storage returns for a file it is told to fail.
const INJECTED_FAILURE: &str = "an injected storage failure";

#[test]
fn a_commit_info_first_in_the_file_is_found() -> KernelResult<()> {
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&[commit_info("WRITE"), add("a")]))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    assert_eq!(table.storage.ranges(), vec![0..file_size(&table, 1)?]);
    Ok(())
}

#[test]
fn a_commit_info_after_other_actions_is_found() -> KernelResult<()> {
    let table = TestTable::new()?;
    let content = lines(&[protocol(), add("a"), add("b"), commit_info("MERGE")]);
    let commit = table.commit(1, &content)?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "MERGE");
    Ok(())
}

#[test]
fn a_file_without_commit_info_is_absent() -> KernelResult<()> {
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&[protocol(), add("a")]))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(describe(&outcome), "Absent");
    Ok(())
}

#[test]
fn a_long_line_before_commit_info_does_not_count_against_the_limit() -> KernelResult<()> {
    let table = TestTable::new()?;
    let info = commit_info("WRITE");
    let content = lines(&[add(&"p".repeat(10 * info.len())), info.clone()]);
    let commit = table.commit(1, &content)?;

    let read = CommitInfoRead::try_new(commit, read_schema())?.with_max_line_bytes(info.len());
    let outcome = table.read(read)?;

    assert_eq!(operation(outcome)?, "WRITE");
    Ok(())
}

/// The chunk boundary falls before the line, after its brace, inside its key, before its colon,
/// before its value, inside its value, before its last brace and before its newline.
#[test]
fn a_commit_info_line_across_a_chunk_boundary_is_found() -> KernelResult<()> {
    let info = commit_info("WRITE");
    for offset_in_line in [0, 1, 5, 13, 14, 20, info.len() - 1, info.len()] {
        let table = TestTable::new()?;
        let content = lines(&[add_line_of(CHUNK - offset_in_line - 1), info.clone()]);
        let commit = table.commit(1, &content)?;

        let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert_eq!(
            operation(outcome)?,
            "WRITE",
            "boundary {offset_in_line} bytes into the line"
        );
        let size = content.len() as u64;
        assert_eq!(
            table.storage.ranges(),
            vec![0..CHUNK as u64, CHUNK as u64..size]
        );
    }
    Ok(())
}

#[test]
fn a_commit_info_line_over_the_limit_gives_the_bytes_it_needs() -> KernelResult<()> {
    let table = TestTable::new()?;
    let info = commit_info("WRITE");
    let commit = table.commit(1, &lines(&[info.clone(), add("a")]))?;
    let read = || CommitInfoRead::try_new(commit.clone(), read_schema());

    let short = table.read(read()?.with_max_line_bytes(info.len() - 1))?;
    let exact = table.read(read()?.with_max_line_bytes(info.len()))?;

    assert_eq!(
        describe(&short),
        format!("LineTooLong {{ needed_bytes: {} }}", info.len())
    );
    assert_eq!(operation(exact)?, "WRITE");
    Ok(())
}

#[test]
fn a_commit_info_line_longer_than_a_chunk_is_counted_across_chunks() -> KernelResult<()> {
    let table = TestTable::new()?;
    let info = commit_info(&"o".repeat(CHUNK + 100));
    let commit = table.commit(1, &lines(&[info.clone(), add("a")]))?;
    let read = || CommitInfoRead::try_new(commit.clone(), read_schema());

    let default_limit = table.read(read()?)?;
    let exact = table.read(read()?.with_max_line_bytes(info.len()))?;

    let needed = format!("LineTooLong {{ needed_bytes: {} }}", info.len());
    assert_eq!(describe(&default_limit), needed);
    assert_eq!(operation(exact)?.len(), CHUNK + 100);
    Ok(())
}

/// The kept line starts with `{"commitInfo":` and drops the whitespace before the value.
#[test]
fn needed_bytes_counts_the_kept_line() -> KernelResult<()> {
    let table = TestTable::new()?;
    let value = r#"{"operation":"WRITE"}"#;
    let commit = table.commit(1, &lines(&[format!(r#"{{  "commitInfo" :  {value}}}"#)]))?;
    let needed = r#"{"commitInfo":"#.len() + value.len() + 1;
    let read = || CommitInfoRead::try_new(commit.clone(), read_schema());

    let short = table.read(read()?.with_max_line_bytes(needed - 1))?;
    let exact = table.read(read()?.with_max_line_bytes(needed))?;

    assert_eq!(
        describe(&short),
        format!("LineTooLong {{ needed_bytes: {needed} }}")
    );
    assert_eq!(operation(exact)?, "WRITE");
    Ok(())
}

#[test]
fn a_last_line_over_the_limit_without_a_newline_gives_the_bytes_it_needs() -> KernelResult<()> {
    let short = commit_info("WRITE");
    let long = commit_info(&"o".repeat(CHUNK + 100));
    for (info, limit) in [(short.clone(), short.len() - 1), (long, CHUNK)] {
        let table = TestTable::new()?;
        let commit = table.commit(1, format!("{}\n{info}", add("a")).as_bytes())?;

        let read = CommitInfoRead::try_new(commit, read_schema())?.with_max_line_bytes(limit);
        let outcome = table.read(read)?;

        let needed = format!("LineTooLong {{ needed_bytes: {} }}", info.len());
        assert_eq!(describe(&outcome), needed);
    }
    Ok(())
}

#[test]
fn a_read_stops_at_the_chunk_that_ends_the_commit_info_line() -> KernelResult<()> {
    let table = TestTable::new()?;
    let content = [vec![commit_info("WRITE")], vec![add_line_of(CHUNK - 1); 2]].concat();
    let commit = table.commit(1, &lines(&content))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    assert_eq!(table.storage.ranges(), vec![0..CHUNK as u64]);
    Ok(())
}

#[test]
fn a_read_stops_at_the_chunk_that_ends_a_line_over_the_limit() -> KernelResult<()> {
    let table = TestTable::new()?;
    let info = commit_info(&"o".repeat(CHUNK + 100));
    let content = [vec![info.clone()], vec![add_line_of(CHUNK - 1); 3]].concat();
    let commit = table.commit(1, &lines(&content))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(
        describe(&outcome),
        format!("LineTooLong {{ needed_bytes: {} }}", info.len())
    );
    let chunk = CHUNK as u64;
    assert_eq!(table.storage.ranges(), vec![0..chunk, chunk..2 * chunk]);
    Ok(())
}

/// A wrong type, a truncated object and two objects on one line each fail `parse_json`. The
/// reader returns that error as it is, so it adds no message of its own around the line.
#[test]
fn a_malformed_commit_info_line_returns_the_parse_error_unchanged() -> KernelResult<()> {
    let malformed = [
        format!(r#"{{"commitInfo":{{"timestamp":"{SECRET}"}}}}"#),
        format!(r#"{{"commitInfo":{{"operation":"{SECRET}""#),
        format!(r#"{{"commitInfo":{{"operation":"{SECRET}"}}}}{{"add":{{}}}}"#),
    ];
    for line in malformed {
        let table = TestTable::new()?;
        let commit = table.commit(1, &lines(slice::from_ref(&line)))?;

        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;
        let parse_error = parse_json_error(&table.engine, &line)?;

        assert!(
            matches!(
                error.without_backtrace(),
                KernelError::Arrow(_) | KernelError::Generic(_)
            ),
            "{error:?}"
        );
        assert_eq!(
            error.without_backtrace().to_string(),
            parse_error.without_backtrace().to_string()
        );
    }
    Ok(())
}

#[test]
fn a_line_whose_first_key_or_value_cannot_be_read_is_a_parse_error() -> KernelResult<()> {
    let malformed = [
        SECRET.to_string(),
        format!(r#"["{SECRET}"]"#),
        format!(r#""commitInfo {SECRET}""#),
        format!("{{{SECRET}}}"),
        format!(r#"{{"commitInfo" {SECRET}}}"#),
        format!(r#"{{"commitInfo":nil {SECRET}}}"#),
        format!("{{\"commitInfo\"\n:{{\"operation\":\"{SECRET}\"}}}}"),
        format!("{{\"commit\n{SECRET}\":1}}"),
        format!("{{\"commitInfo\":\n{{\"operation\":\"{SECRET}\"}}}}"),
        format!(r#"{{"\q{SECRET}":1}}"#),
    ];
    for line in malformed {
        let table = TestTable::new()?;
        let commit = table.commit(1, &lines(&[add("a"), line.clone(), commit_info("WRITE")]))?;

        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert!(
            matches!(error.without_backtrace(), KernelError::Generic(_)),
            "{error:?}"
        );
        assert!(!error.to_string().contains(SECRET), "{line}: {error}");
    }
    Ok(())
}

#[test]
fn a_file_that_ends_before_a_commit_info_value_is_a_parse_error() -> KernelResult<()> {
    let ends = [
        "{",
        r#"{"commitIn"#,
        r#"{"commitInfo""#,
        r#"{"commitInfo":"#,
        r#"{"commitInfo": nu"#,
        r#"{"commitInfo":null"#,
        r#"{"commitInfo": null "#,
    ];
    for end in ends {
        let table = TestTable::new()?;
        let content = [lines(&[add("a")]), end.as_bytes().to_vec()].concat();
        let commit = table.commit(1, &content)?;

        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert!(
            matches!(error.without_backtrace(), KernelError::Generic(_)),
            "{error:?}"
        );
    }
    Ok(())
}

#[test]
fn a_line_that_is_not_utf8_is_a_parse_error() -> KernelResult<()> {
    let malformed: [&[u8]; 2] = [
        b"{\"\xff\":{}}",
        b"{\"commitInfo\":{\"operation\":\"\xff\"}}",
    ];
    for line in malformed {
        let table = TestTable::new()?;
        let content = [line, b"\n", commit_info("WRITE").as_bytes()].concat();
        let commit = table.commit(1, &content)?;

        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert!(
            matches!(error.without_backtrace(), KernelError::Utf8Error(_)),
            "{error:?}"
        );
    }
    Ok(())
}

#[test]
fn blank_lines_and_the_end_after_the_last_newline_are_skipped() -> KernelResult<()> {
    let table = TestTable::new()?;
    let content = format!("\n\n \t\r\n{}\n\n  \n", add("a"));
    let commit = table.commit(1, content.as_bytes())?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(describe(&outcome), "Absent");
    Ok(())
}

#[test]
fn whitespace_around_a_commit_info_key_is_skipped() -> KernelResult<()> {
    let table = TestTable::new()?;
    let line = r#"  {  "commitInfo" :	{"operation":"WRITE"}}"#;
    let commit = table.commit(1, &lines(&[add("a"), line.to_string()]))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    Ok(())
}

#[test]
fn a_commit_info_last_line_without_a_newline_is_found() -> KernelResult<()> {
    let table = TestTable::new()?;
    let content = format!("{}\n{}", add("a"), commit_info("WRITE"));
    let commit = table.commit(1, content.as_bytes())?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    Ok(())
}

#[test]
fn a_null_commit_info_is_skipped() -> KernelResult<()> {
    let table = TestTable::new()?;
    let nulls = [r#"{"commitInfo":null}"#, r#"{ "commitInfo" : null }"#];
    let content = lines(&[
        nulls[0].to_string(),
        nulls[1].to_string(),
        commit_info("WRITE"),
    ]);
    let later = table.commit(1, &content)?;
    let only_nulls = table.commit(2, &lines(&[nulls[0].to_string(), add("a")]))?;

    let later = table.read(CommitInfoRead::try_new(later, read_schema())?)?;
    let only_nulls = table.read(CommitInfoRead::try_new(only_nulls, read_schema())?)?;

    assert_eq!(operation(later)?, "WRITE");
    assert_eq!(describe(&only_nulls), "Absent");
    Ok(())
}

/// A listing can give a size of 0 for a file that isn't empty.
#[test]
fn a_commit_listed_as_empty_is_read_with_the_size_that_head_reports() -> KernelResult<()> {
    let table = TestTable::new()?;
    let content = lines(&[add("a"), commit_info("WRITE")]);
    table.commit(1, &content)?;
    let listed_empty = table.log_path(1, &format!("{:020}.json", 1), 0)?;
    let location = location_of(&listed_empty);

    let outcome = table.read(CommitInfoRead::try_new(listed_empty, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    assert_eq!(table.storage.heads(), vec![location]);
    assert_eq!(table.storage.ranges(), vec![0..content.len() as u64]);
    Ok(())
}

/// After `null`, only JSON whitespace, then `}`, then whitespace to the newline make a null
/// `commitInfo`. Anything else is a parse error, not a skipped line.
#[test]
fn a_null_commit_info_that_does_not_end_its_object_is_a_parse_error() -> KernelResult<()> {
    let malformed: [&[u8]; 4] = [
        br#"{"commitInfo": nullable}"#,
        b"{\"commitInfo\":null\xff}",
        br#"{"commitInfo":null} x"#,
        br#"{"commitInfo":null"#,
    ];
    for line in malformed {
        let table = TestTable::new()?;
        let content = [line, b"\n", commit_info("WRITE").as_bytes()].concat();
        let commit = table.commit(1, &content)?;

        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert!(
            matches!(error.without_backtrace(), KernelError::Generic(_)),
            "{error:?}"
        );
    }
    Ok(())
}

/// A comma after `null` means the line holds more keys, so the whole line is parsed. arrow-json
/// keeps the last of duplicate keys, and a line that parses to a null `commitInfo` is skipped.
#[test]
fn a_line_with_duplicate_commit_info_keys_reads_the_last() -> KernelResult<()> {
    let table = TestTable::new()?;
    let null_first = r#"{"commitInfo":null,"commitInfo":{"operation":"LAST"}}"#.to_string();
    let null_last = r#"{"commitInfo":{"operation":"FIRST"},"commitInfo":null}"#.to_string();
    let null_first = table.commit(1, &lines(&[null_first]))?;
    let null_last_then_later =
        table.commit(2, &lines(&[null_last.clone(), commit_info("WRITE")]))?;
    let null_last_only = table.commit(3, &lines(&[null_last]))?;

    let null_first = table.read(CommitInfoRead::try_new(null_first, read_schema())?)?;
    let later = table.read(CommitInfoRead::try_new(
        null_last_then_later,
        read_schema(),
    )?)?;
    let only = table.read(CommitInfoRead::try_new(null_last_only, read_schema())?)?;

    assert_eq!(operation(null_first)?, "LAST");
    assert_eq!(operation(later)?, "WRITE");
    assert_eq!(describe(&only), "Absent");
    Ok(())
}

/// A first key is read to its closing quote, whatever its length.
#[test]
fn a_first_key_that_is_not_a_json_string_is_a_parse_error() -> KernelResult<()> {
    let long = "k".repeat(70);
    let malformed = [
        format!("{{\"{long}"),
        format!("{{\"add{}\":1}}", char::from(0x01_u8)),
        "{}x".to_string(),
    ];
    for line in malformed {
        let table = TestTable::new()?;
        let commit = table.commit(1, &lines(&[line.clone(), commit_info("WRITE")]))?;

        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert!(
            matches!(error.without_backtrace(), KernelError::Generic(_)),
            "{error:?}"
        );
    }
    let table = TestTable::new()?;
    let not_utf8 = [b"{\"".as_slice(), long.as_bytes(), b"\xff\":1}\n"].concat();
    let commit = table.commit(1, &[not_utf8, lines(&[commit_info("WRITE")])].concat())?;

    let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert!(
        matches!(error.without_backtrace(), KernelError::Utf8Error(_)),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn a_long_first_key_is_skipped() -> KernelResult<()> {
    let table = TestTable::new()?;
    let long = format!(r#"{{"{}":1}}"#, "k".repeat(70));
    let commit = table.commit(1, &lines(&[long, commit_info("WRITE")]))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    Ok(())
}

#[test]
fn a_chunk_longer_than_its_range_is_an_internal_error() -> KernelResult<()> {
    // GIVEN: a two-chunk file, on a storage handler that returns whole files for ranged reads.
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&vec![add_line_of(CHUNK - 1); 2]))?;
    table.storage.ignore_ranges();

    // WHEN: the reader asks for the first range.
    let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

    // THEN: the chunk is longer than its range, which is an internal error.
    assert!(
        matches!(error.without_backtrace(), KernelError::InternalError(_)),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn a_file_shorter_than_its_listed_size_is_read_to_its_end() -> KernelResult<()> {
    // GIVEN: one-chunk files listed at two chunks, without and with a `commitInfo` line.
    let contents = [lines(&[add("a")]), lines(&[add("a"), commit_info("WRITE")])];
    for (content, (expected, heads)) in contents.iter().zip([("Absent", 1), ("Found", 0)]) {
        let table = TestTable::new()?;
        table.commit(1, content)?;
        let listed = table.log_path(1, &format!("{:020}.json", 1), 2 * CHUNK as u64)?;

        // WHEN: the reader reads each.
        let outcome = table.read(CommitInfoRead::try_new(listed, read_schema())?)?;

        // THEN: the short first chunk ends the read. A `head` confirms the end, unless the chunk
        // held the `commitInfo` line.
        assert_eq!(describe(&outcome), expected);
        assert_eq!(table.storage.ranges(), vec![0..CHUNK as u64]);
        assert_eq!(table.storage.heads().len(), heads);
    }
    Ok(())
}

#[test]
fn a_file_of_whole_chunks_listed_larger_is_read_to_its_end() -> KernelResult<()> {
    // GIVEN: files of exactly one chunk listed at two chunks, one ending in a `commitInfo` line
    // without a newline.
    let info = commit_info("WRITE");
    let without = lines(&[add_line_of(CHUNK - 1)]);
    let ending_in_info = [
        lines(&[add_line_of(CHUNK - info.len() - 1)]),
        info.into_bytes(),
    ]
    .concat();
    for (content, expected) in [(without, "Absent"), (ending_in_info, "Found")] {
        assert_eq!(content.len(), CHUNK);
        let table = TestTable::new()?;
        table.commit(1, &content)?;
        let listed = table.log_path(1, &format!("{:020}.json", 1), 2 * CHUNK as u64)?;
        let location = location_of(&listed);

        // WHEN: the reader reads each, and the store refuses the second range, which starts at the
        // file's end.
        let outcome = table.read(CommitInfoRead::try_new(listed, read_schema())?)?;

        // THEN: a `head` shows that the file ends there, and the kept last line is still parsed.
        assert_eq!(describe(&outcome), expected);
        assert_eq!(table.storage.heads(), vec![location]);
    }
    Ok(())
}

#[test]
fn a_file_listed_as_non_empty_that_is_empty_is_absent() -> KernelResult<()> {
    let table = TestTable::new()?;
    table.commit(1, b"")?;
    let listed = table.log_path(1, &format!("{:020}.json", 1), 100)?;

    let outcome = table.read(CommitInfoRead::try_new(listed, read_schema())?)?;

    assert_eq!(describe(&outcome), "Absent");
    Ok(())
}

#[test]
fn a_partial_range_in_mid_file_is_an_internal_error() -> KernelResult<()> {
    // GIVEN: a two-chunk file whose storage returns only the first 100 bytes of each range.
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&vec![add_line_of(CHUNK - 1); 2]))?;
    table.storage.truncate_reads(100);

    // WHEN: the reader reads it.
    let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

    // THEN: the `head` after the short chunk shows more bytes, so the read is an internal error.
    assert!(
        matches!(error.without_backtrace(), KernelError::InternalError(_)),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn a_failed_range_read_in_mid_file_keeps_its_error() -> KernelResult<()> {
    // GIVEN: a two-chunk file whose range reads fail while its `head` works.
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&vec![add_line_of(CHUNK - 1); 2]))?;
    table.storage.fail_reads(location_of(&commit));

    // WHEN: the reader reads it.
    let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

    // THEN: the `head` shows that the file goes on, so the read returns the storage error
    // unchanged.
    let expected = KernelError::generic(INJECTED_FAILURE).to_string();
    assert_eq!(error.without_backtrace().to_string(), expected);
    assert_eq!(table.storage.heads().len(), 1);
    Ok(())
}

/// The scan checks each escape's syntax; a key that serde can't decode, such as a lone surrogate,
/// isn't `commitInfo`.
#[test]
fn a_short_key_with_a_lone_surrogate_escape_is_skipped() -> KernelResult<()> {
    let table = TestTable::new()?;
    let surrogate = r#"{"\ud800":1}"#.to_string();
    let commit = table.commit(1, &lines(&[surrogate, commit_info("WRITE")]))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    Ok(())
}

#[test]
fn a_file_of_whole_chunks_reads_no_range_past_its_end() -> KernelResult<()> {
    for chunks in [1, 2] {
        let table = TestTable::new()?;
        let content = lines(&vec![add_line_of(CHUNK - 1); chunks]);
        assert_eq!(content.len(), chunks * CHUNK);
        let commit = table.commit(1, &content)?;

        let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert_eq!(describe(&outcome), "Absent");
        let chunk = CHUNK as u64;
        let expected: Vec<Range<u64>> = (0..chunks as u64)
            .map(|i| i * chunk..(i + 1) * chunk)
            .collect();
        assert_eq!(table.storage.ranges(), expected);
        // A refused range isn't recorded, so the `head` that follows one is what shows it.
        assert_eq!(table.storage.heads(), Vec::<Url>::new());
    }
    Ok(())
}

#[test]
fn a_gone_file_is_not_found() -> KernelResult<()> {
    let table = TestTable::new()?;
    let deleted = table.commit(1, &lines(&[commit_info("WRITE")]))?;
    table.delete(&deleted)?;
    let never_written = table.log_path(2, &format!("{:020}.json", 2), 100)?;

    let deleted = table.read(CommitInfoRead::try_new(deleted, read_schema())?)?;
    let never_written = table.read(CommitInfoRead::try_new(never_written, read_schema())?)?;

    assert_eq!(describe(&deleted), "NotFound");
    assert_eq!(describe(&never_written), "NotFound");
    assert_eq!(table.storage.heads(), Vec::<Url>::new());
    Ok(())
}

#[test]
fn an_empty_file_is_absent_without_a_read() -> KernelResult<()> {
    let table = TestTable::new()?;
    let commit = table.commit(1, b"")?;
    let location = location_of(&commit);

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(describe(&outcome), "Absent");
    assert_eq!(table.storage.heads(), vec![location]);
    assert_eq!(table.storage.ranges(), Vec::<Range<u64>>::new());
    Ok(())
}

#[test]
fn a_gone_file_listed_as_empty_is_not_found() -> KernelResult<()> {
    let table = TestTable::new()?;
    let commit = table.log_path(1, &format!("{:020}.json", 1), 0)?;
    let location = location_of(&commit);

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(describe(&outcome), "NotFound");
    assert_eq!(table.storage.heads(), vec![location]);
    Ok(())
}

#[test]
fn a_cancel_before_the_read_fails_it_before_any_bytes_return() -> KernelResult<()> {
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&[commit_info("WRITE")]))?;
    let empty = table.commit(2, b"")?;
    let token = Arc::new(TestCancellationToken::default());
    token.cancel();

    for commit in [commit, empty] {
        let read = CommitInfoRead::try_new(commit, read_schema())?
            .with_cancellation_token(Some(Arc::clone(&token) as CancellationTokenRef));
        let error = table.read_error(read)?;

        assert!(
            matches!(error.without_backtrace(), KernelError::Cancelled),
            "{error:?}"
        );
    }
    assert_eq!(table.storage.ranges(), Vec::<Range<u64>>::new());
    assert_eq!(table.storage.heads(), Vec::<Url>::new());
    Ok(())
}

#[test]
fn a_cancel_between_chunks_fails_the_read() -> KernelResult<()> {
    // GIVEN: a two-chunk file, and a token that the storage cancels after the first read.
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&vec![add_line_of(CHUNK - 1); 2]))?;
    let token = Arc::new(TestCancellationToken::default());
    table.storage.cancel_after_reads(1, Arc::clone(&token));

    // WHEN: the reader reads the file with that token.
    let read = CommitInfoRead::try_new(commit, read_schema())?
        .with_cancellation_token(Some(token as CancellationTokenRef));
    let error = table.read_error(read)?;

    // THEN: the read fails as cancelled after one range.
    assert!(
        matches!(error.without_backtrace(), KernelError::Cancelled),
        "{error:?}"
    );
    assert_eq!(table.storage.ranges(), vec![0..CHUNK as u64]);
    Ok(())
}

#[test]
fn the_text_commit_info_inside_another_action_is_not_commit_info() -> KernelResult<()> {
    let table = TestTable::new()?;
    let others = [
        add("commitInfo"),
        add(r#"_delta_log/{\"commitInfo\":{}}"#),
        r#"{"add":{"path":"a","tags":{"commitInfo":"WRITE"}}}"#.to_string(),
        r#"{"txn":{"appId":"commitInfo","version":1}}"#.to_string(),
        "{}".to_string(),
        "{ }".to_string(),
        "{} ".to_string(),
    ];
    let without = table.commit(1, &lines(&others))?;
    let with_later = table.commit(
        2,
        &lines(&[others.to_vec(), vec![commit_info("MERGE")]].concat()),
    )?;

    let without = table.read(CommitInfoRead::try_new(without, read_schema())?)?;
    let with_later = table.read(CommitInfoRead::try_new(with_later, read_schema())?)?;

    assert_eq!(describe(&without), "Absent");
    assert_eq!(operation(with_later)?, "MERGE");
    Ok(())
}

/// Once with one escaped character, and once with all ten, which is the longest key that can be
/// `commitInfo`.
#[test]
fn an_escaped_commit_info_key_is_found() -> KernelResult<()> {
    let one_escape = r"commit\u0049nfo".to_string();
    let all_escaped: String = "commitInfo"
        .chars()
        .map(|character| format!(r"\u{:04x}", u32::from(character)))
        .collect();
    assert_eq!(all_escaped.len(), 60);
    for key in [one_escape, all_escaped] {
        let table = TestTable::new()?;
        let line = format!(r#"{{"{key}":{{"operation":"WRITE"}}}}"#);
        let commit = table.commit(1, &lines(&[add("a"), line]))?;

        let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

        assert_eq!(operation(outcome)?, "WRITE", "{key}");
    }
    Ok(())
}

#[test]
fn an_escaped_quote_does_not_end_a_first_key() -> KernelResult<()> {
    let table = TestTable::new()?;
    let line = r#"{"a\"commitInfo":1}"#.to_string();
    let commit = table.commit(1, &lines(&[line, commit_info("WRITE")]))?;

    let outcome = table.read(CommitInfoRead::try_new(commit, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    // A bad escape after the escaped quote is still inside the key, so it fails the read.
    let line = r#"{"a\"\q":1}"#.to_string();
    let commit = table.commit(2, &lines(&[line, commit_info("WRITE")]))?;
    let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;
    assert!(
        matches!(error.without_backtrace(), KernelError::Generic(_)),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn a_storage_error_other_than_a_gone_file_fails_the_read() -> KernelResult<()> {
    // GIVEN: a file listed as empty and a non-empty file, whose storage calls fail.
    let table = TestTable::new()?;
    let empty = table.commit(1, b"")?;
    let commit = table.commit(2, &lines(&[commit_info("WRITE")]))?;

    for commit in [empty, commit] {
        table.storage.fail(location_of(&commit));
        // WHEN: the reader reads each.
        let error = table.read_error(CommitInfoRead::try_new(commit, read_schema())?)?;

        // THEN: the read returns the storage error unchanged.
        let expected = KernelError::generic(INJECTED_FAILURE).to_string();
        assert_eq!(error.without_backtrace().to_string(), expected);
    }
    Ok(())
}

#[test]
fn only_a_commit_file_can_be_read() -> KernelResult<()> {
    let table = TestTable::new()?;
    let location = table
        .root
        .join("_delta_log/00000000000000000001.checkpoint.parquet")?;
    let checkpoint = LogPath::try_new(FileMeta {
        location,
        last_modified: 0,
        size: 1,
    })?;

    let result = CommitInfoRead::try_new(checkpoint, read_schema());

    assert!(result.is_err());
    Ok(())
}

/// The reader checks the parsed `commitInfo`, so the read schema must hold it.
#[test]
fn a_read_schema_without_commit_info_is_refused() -> KernelResult<()> {
    let table = TestTable::new()?;
    let commit = table.commit(1, &lines(&[commit_info("WRITE")]))?;
    let add_only = StructType::new_unchecked([StructField::nullable("add", DataType::STRING)]);

    let result = CommitInfoRead::try_new(commit, Arc::new(add_only));

    assert!(result.is_err());
    Ok(())
}

#[test]
fn the_sync_engine_reads_only_the_range() -> KernelResult<()> {
    let engine = SyncEngine::in_memory();
    let storage = engine.storage_handler();
    let location = Url::parse(TABLE_ROOT)?.join("file.json")?;
    storage.put(&location, Bytes::from_static(b"0123456789"), false)?;

    let chunks: Vec<Bytes> = storage
        .read_files(vec![(location, Some(2..5))])?
        .collect::<KernelResult<_>>()?;

    assert_eq!(chunks, vec![Bytes::from_static(b"234")]);
    Ok(())
}

/// The published copy is read with its own size, larger or smaller than the staged file's.
#[test]
fn a_gone_staged_commit_reads_its_published_copy() -> KernelResult<()> {
    for staged_size in [10, 5000] {
        let table = TestTable::new()?;
        let content = lines(&[add("a"), commit_info("WRITE")]);
        table.commit(1, &content)?;
        let staged = table.log_path(1, &staged_name(1), staged_size)?;
        let published = published_location(&table, 1)?;

        let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

        assert_eq!(operation(outcome)?, "WRITE", "staged size {staged_size}");
        assert_eq!(table.storage.heads(), vec![published]);
        assert_eq!(table.storage.ranges(), vec![0..content.len() as u64]);
    }
    Ok(())
}

#[test]
fn a_gone_empty_staged_commit_reads_its_published_copy() -> KernelResult<()> {
    let table = TestTable::new()?;
    table.commit(1, &lines(&[commit_info("WRITE")]))?;
    let staged = table.log_path(1, &staged_name(1), 0)?;

    let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

    assert_eq!(operation(outcome)?, "WRITE");
    Ok(())
}

#[test]
fn an_empty_published_copy_is_absent_without_a_read() -> KernelResult<()> {
    let table = TestTable::new()?;
    table.commit(1, b"")?;
    let staged = table.log_path(1, &staged_name(1), 100)?;

    let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

    assert_eq!(describe(&outcome), "Absent");
    assert_eq!(table.storage.heads(), vec![published_location(&table, 1)?]);
    assert_eq!(table.storage.ranges(), Vec::<Range<u64>>::new());
    Ok(())
}

#[test]
fn a_staged_commit_without_a_published_copy_is_not_found() -> KernelResult<()> {
    let table = TestTable::new()?;
    let staged = table.log_path(1, &staged_name(1), 100)?;

    let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

    assert_eq!(describe(&outcome), "NotFound");
    assert_eq!(table.storage.heads(), vec![published_location(&table, 1)?]);
    Ok(())
}

#[test]
fn a_staged_commit_that_exists_is_read_without_its_published_copy() -> KernelResult<()> {
    let table = TestTable::new()?;
    table.commit(1, &lines(&[commit_info("PUBLISHED")]))?;
    let staged = table.write(1, &staged_name(1), &lines(&[commit_info("STAGED")]))?;

    let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

    assert_eq!(operation(outcome)?, "STAGED");
    assert_eq!(table.storage.heads(), Vec::<Url>::new());
    Ok(())
}

/// A staged file that exists is the commit, whatever it holds, so its copy is never read.
#[test]
fn an_existing_staged_commit_without_commit_info_is_absent() -> KernelResult<()> {
    for content in [Vec::new(), lines(&[add("a")])] {
        let table = TestTable::new()?;
        table.commit(1, &lines(&[commit_info("PUBLISHED")]))?;
        let staged = table.write(1, &staged_name(1), &content)?;
        let location = location_of(&staged);

        let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

        assert_eq!(describe(&outcome), "Absent");
        let heads = if content.is_empty() {
            vec![location]
        } else {
            Vec::new()
        };
        assert_eq!(table.storage.heads(), heads);
    }
    Ok(())
}

#[test]
fn a_storage_error_on_a_staged_commit_fails_the_read_without_its_copy() -> KernelResult<()> {
    // GIVEN: a staged commit whose storage calls fail, and its published copy.
    let table = TestTable::new()?;
    table.commit(1, &lines(&[commit_info("PUBLISHED")]))?;
    let staged = table.write(1, &staged_name(1), &lines(&[commit_info("STAGED")]))?;
    let location = location_of(&staged);
    table.storage.fail(location.clone());

    // WHEN: the reader reads the staged commit.
    let error = table.read_error(CommitInfoRead::try_new(staged, read_schema())?)?;

    // THEN: the read returns the storage error, and only the staged file gets a `head`.
    let expected = KernelError::generic(INJECTED_FAILURE).to_string();
    assert_eq!(error.without_backtrace().to_string(), expected);
    assert_eq!(table.storage.heads(), vec![location]);
    Ok(())
}

#[test]
fn a_cancel_after_a_gone_staged_read_fails_before_the_copy() -> KernelResult<()> {
    // GIVEN: a gone staged commit listed as non-empty, and a token that the storage cancels after
    // the first read.
    let table = TestTable::new()?;
    table.commit(1, &lines(&[commit_info("WRITE")]))?;
    let staged = table.log_path(1, &staged_name(1), 100)?;
    let token = Arc::new(TestCancellationToken::default());
    table.storage.cancel_after_reads(1, Arc::clone(&token));

    // WHEN: the reader reads the staged commit with that token.
    let read = CommitInfoRead::try_new(staged, read_schema())?
        .with_cancellation_token(Some(token as CancellationTokenRef));
    let error = table.read_error(read)?;

    // THEN: the read fails as cancelled before the published copy's `head`.
    assert!(
        matches!(error.without_backtrace(), KernelError::Cancelled),
        "{error:?}"
    );
    assert_eq!(table.storage.heads(), Vec::<Url>::new());
    Ok(())
}

#[test]
fn a_staged_commit_gone_between_chunks_reads_its_published_copy() -> KernelResult<()> {
    // GIVEN: a two-chunk staged commit that the storage deletes after its first read, and its
    // published copy.
    let table = TestTable::new()?;
    let copy = lines(&[add_line_of(CHUNK - 1), commit_info("PUBLISHED")]);
    table.commit(1, &copy)?;
    let staged_content = lines(&[add_line_of(CHUNK - 1), commit_info("STAGED")]);
    let staged = table.write(1, &staged_name(1), &staged_content)?;
    table.storage.delete_after_reads(1, location_of(&staged));

    // WHEN: the reader reads the staged commit.
    let outcome = table.read(CommitInfoRead::try_new(staged, read_schema())?)?;

    // THEN: it reads the published copy from its start.
    assert_eq!(operation(outcome)?, "PUBLISHED");
    let chunk = CHUNK as u64;
    let copy_ranges = vec![0..chunk, 0..chunk, chunk..copy.len() as u64];
    assert_eq!(table.storage.ranges(), copy_ranges);
    Ok(())
}

#[test]
fn a_cancel_before_the_published_copy_fails_the_read() -> KernelResult<()> {
    // GIVEN: a gone staged commit listed as empty, and a token that the storage cancels after the
    // first `head`.
    let table = TestTable::new()?;
    table.commit(1, &lines(&[commit_info("WRITE")]))?;
    let staged = table.log_path(1, &staged_name(1), 0)?;
    let location = location_of(&staged);
    let token = Arc::new(TestCancellationToken::default());
    table.storage.cancel_after_heads(1, Arc::clone(&token));

    // WHEN: the reader reads the staged commit with that token.
    let read = CommitInfoRead::try_new(staged, read_schema())?
        .with_cancellation_token(Some(token as CancellationTokenRef));
    let error = table.read_error(read)?;

    // THEN: the read fails as cancelled after the staged file's `head`, before the copy's.
    assert!(
        matches!(error.without_backtrace(), KernelError::Cancelled),
        "{error:?}"
    );
    assert_eq!(table.storage.heads(), vec![location]);
    Ok(())
}

/// A table in memory whose storage records each range that a read returns, and each `head`.
struct TestTable {
    engine: DelegatingEngine,

    storage: Arc<RecordingStorage>,

    root: Url,
}

impl TestTable {
    fn new() -> KernelResult<Self> {
        let sync: Arc<dyn Engine> = Arc::new(SyncEngine::in_memory());
        let storage = Arc::new(RecordingStorage::new(sync.storage_handler()));
        let engine = DelegatingEngine::new(sync)
            .with_storage_handler(Arc::clone(&storage) as Arc<dyn StorageHandler>);
        Ok(Self {
            engine,
            storage,
            root: Url::parse(TABLE_ROOT)?,
        })
    }

    /// Writes `content` as the published commit `version`.
    fn commit(&self, version: u64, content: &[u8]) -> KernelResult<LogPath> {
        self.write(version, &format!("{version:020}.json"), content)
    }

    /// Writes `content` as the commit file `filename` (published or staged) of `version`.
    fn write(&self, version: u64, filename: &str, content: &[u8]) -> KernelResult<LogPath> {
        let commit = self.log_path(version, filename, content.len() as u64)?;
        let content = Bytes::copy_from_slice(content);
        self.storage
            .inner
            .put(&location_of(&commit), content, true)?;
        Ok(commit)
    }

    /// The log path of the commit file `filename`, listed with `size`, written or not.
    fn log_path(&self, version: u64, filename: &str, size: u64) -> KernelResult<LogPath> {
        LogPath::from_commit_filename(self.root.clone(), version, filename, 0, size)
    }

    fn delete(&self, commit: &LogPath) -> KernelResult<()> {
        self.storage.inner.delete(&location_of(commit))
    }

    fn read(&self, read: CommitInfoRead) -> KernelResult<CommitInfoOutcome> {
        read.read(&self.engine)
    }

    /// The error of `read`, or an error if it succeeds.
    fn read_error(&self, read: CommitInfoRead) -> KernelResult<KernelError> {
        match self.read(read) {
            Ok(outcome) => Err(KernelError::generic(format!(
                "expected an error, got {}",
                describe(&outcome)
            ))),
            Err(error) => Ok(error),
        }
    }
}

/// Records the requested range of each chunk that a read returns, and the files that `head`
/// asks for. It can cancel a token or delete a file once a number of reads or heads have
/// returned, fail every call or only the reads of one file, ignore ranges, and cut chunks short.
struct RecordingStorage {
    inner: Arc<dyn StorageHandler>,

    ranges: Mutex<Vec<Range<u64>>>,

    heads: Mutex<Vec<Url>>,

    cancel_after_reads: Mutex<Option<(usize, Arc<TestCancellationToken>)>>,

    cancel_after_heads: Mutex<Option<(usize, Arc<TestCancellationToken>)>>,

    reads: AtomicUsize,

    failing: Mutex<Option<Url>>,

    ignoring_ranges: AtomicBool,

    truncating_reads: Mutex<Option<usize>>,

    failing_reads: Mutex<Option<Url>>,

    delete_after_reads: Mutex<Option<(usize, Url)>>,
}

impl RecordingStorage {
    fn new(inner: Arc<dyn StorageHandler>) -> Self {
        Self {
            inner,
            ranges: Mutex::default(),
            heads: Mutex::default(),
            cancel_after_reads: Mutex::default(),
            cancel_after_heads: Mutex::default(),
            reads: AtomicUsize::new(0),
            failing: Mutex::default(),
            ignoring_ranges: AtomicBool::new(false),
            truncating_reads: Mutex::default(),
            failing_reads: Mutex::default(),
            delete_after_reads: Mutex::default(),
        }
    }

    /// Cuts every chunk to its first `bytes` bytes, as an engine that returns partial ranges does.
    fn truncate_reads(&self, bytes: usize) {
        *self.truncating_reads.lock().unwrap() = Some(bytes);
    }

    /// Makes every read of `location` fail with [`INJECTED_FAILURE`], while `head` still works.
    fn fail_reads(&self, location: Url) {
        *self.failing_reads.lock().unwrap() = Some(location);
    }

    /// Deletes the file at `location` once `reads` reads have returned.
    fn delete_after_reads(&self, reads: usize, location: Url) {
        *self.delete_after_reads.lock().unwrap() = Some((reads, location));
    }

    /// Makes every read return whole files, as an engine that ignores ranges does.
    fn ignore_ranges(&self) {
        self.ignoring_ranges.store(true, Ordering::SeqCst);
    }

    /// Makes every read and `head` of `location` fail with [`INJECTED_FAILURE`].
    fn fail(&self, location: Url) {
        *self.failing.lock().unwrap() = Some(location);
    }

    fn check_failing(&self, location: &Url) -> KernelResult<()> {
        match self.failing.lock().unwrap().as_ref() {
            Some(failing) if failing == location => Err(KernelError::generic(INJECTED_FAILURE)),
            _ => Ok(()),
        }
    }

    fn cancel_after_reads(&self, reads: usize, token: Arc<TestCancellationToken>) {
        *self.cancel_after_reads.lock().unwrap() = Some((reads, token));
    }

    fn cancel_after_heads(&self, heads: usize, token: Arc<TestCancellationToken>) {
        *self.cancel_after_heads.lock().unwrap() = Some((heads, token));
    }

    fn ranges(&self) -> Vec<Range<u64>> {
        self.ranges.lock().unwrap().clone()
    }

    fn heads(&self) -> Vec<Url> {
        self.heads.lock().unwrap().clone()
    }
}

impl StorageHandler for RecordingStorage {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn KernelResultIterator<FileMeta>>> {
        self.inner.list_from(path, end)
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        self.read_files_with_cancellation(files, None)
    }

    /// Reads eagerly, so a token cancelled after a read can't fail that read's own chunks.
    fn read_files_with_cancellation(
        &self,
        files: Vec<FileSlice>,
        cancellation_token: Option<CancellationTokenRef>,
    ) -> KernelResult<Box<dyn KernelResultIterator<Bytes>>> {
        for (location, _) in &files {
            self.check_failing(location)?;
            if self.failing_reads.lock().unwrap().as_ref() == Some(location) {
                return Err(KernelError::generic(INJECTED_FAILURE));
            }
        }
        let ranges: Vec<Option<Range<u64>>> =
            files.iter().map(|(_, range)| range.clone()).collect();
        let files = if self.ignoring_ranges.load(Ordering::SeqCst) {
            files
                .into_iter()
                .map(|(location, _)| (location, None))
                .collect()
        } else {
            files
        };
        let truncate = *self.truncating_reads.lock().unwrap();
        let chunks: Vec<KernelResult<Bytes>> = self
            .inner
            .read_files_with_cancellation(files, cancellation_token)?
            .map(|chunk| match truncate {
                Some(bytes) => chunk.map(|chunk| chunk.slice(..bytes.min(chunk.len()))),
                None => chunk,
            })
            .collect();
        let returned = ranges
            .into_iter()
            .zip(&chunks)
            .filter_map(|(range, chunk)| range.filter(|_| chunk.is_ok()));
        self.ranges.lock().unwrap().extend(returned);
        let reads = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some((after, location)) = self.delete_after_reads.lock().unwrap().as_ref()
            && reads >= *after
        {
            self.inner.delete(location)?;
        }
        if let Some((after, token)) = self.cancel_after_reads.lock().unwrap().as_ref()
            && reads >= *after
        {
            token.cancel();
        }
        Ok(Box::new(chunks.into_iter()))
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.inner.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.inner.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        let heads = {
            let mut heads = self.heads.lock().unwrap();
            heads.push(path.clone());
            heads.len()
        };
        self.check_failing(path)?;
        let file = self.inner.head(path);
        if let Some((after, token)) = self.cancel_after_heads.lock().unwrap().as_ref()
            && heads >= *after
        {
            token.cancel();
        }
        file
    }

    fn delete(&self, path: &Url) -> KernelResult<()> {
        self.inner.delete(path)
    }
}

/// The schema of the commit's actions that the tests read from its `commitInfo` line.
fn read_schema() -> SchemaRef {
    let commit_info = StructType::new_unchecked([
        StructField::nullable("timestamp", DataType::LONG),
        StructField::nullable("operation", DataType::STRING),
    ]);
    Arc::new(StructType::new_unchecked([StructField::nullable(
        "commitInfo",
        commit_info,
    )]))
}

fn commit_info(operation: &str) -> String {
    format!(r#"{{"commitInfo":{{"timestamp":1,"operation":"{operation}"}}}}"#)
}

fn add(path: &str) -> String {
    format!(r#"{{"add":{{"path":"{path}","size":1,"modificationTime":1,"dataChange":true}}}}"#)
}

/// An `add` line of exactly `bytes` bytes, without its newline.
fn add_line_of(bytes: usize) -> String {
    let padding = bytes - add("").len();
    add(&"p".repeat(padding))
}

fn protocol() -> String {
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#.to_string()
}

/// Joins `lines`, each ended by a newline.
fn lines(lines: &[String]) -> Vec<u8> {
    lines
        .iter()
        .flat_map(|line| [line.as_bytes(), b"\n"].concat())
        .collect()
}

/// A staged commit's file name for `version`.
fn staged_name(version: u64) -> String {
    format!("{version:020}.3a0d65cd-4a56-49a8-937b-95f9e3ee90e5.json")
}

fn published_location(table: &TestTable, version: u64) -> KernelResult<Url> {
    Ok(table.root.join(&format!("_delta_log/{version:020}.json"))?)
}

fn location_of(commit: &LogPath) -> Url {
    commit.file_meta().location.clone()
}

fn file_size(table: &TestTable, version: u64) -> KernelResult<u64> {
    Ok(table
        .storage
        .inner
        .head(&published_location(table, version)?)?
        .size)
}

fn describe(outcome: &CommitInfoOutcome) -> String {
    match outcome {
        CommitInfoOutcome::Found(_) => "Found".to_string(),
        CommitInfoOutcome::Absent => "Absent".to_string(),
        CommitInfoOutcome::NotFound => "NotFound".to_string(),
        CommitInfoOutcome::LineTooLong { needed_bytes } => {
            format!("LineTooLong {{ needed_bytes: {needed_bytes} }}")
        }
    }
}

/// The `commitInfo.operation` of a `Found` row.
fn operation(outcome: CommitInfoOutcome) -> KernelResult<String> {
    let data = match outcome {
        CommitInfoOutcome::Found(data) => data,
        outcome => {
            return Err(KernelError::generic(format!(
                "expected Found, got {}",
                describe(&outcome)
            )));
        }
    };
    let data = ArrowEngineData::try_from_engine_data(data)?;
    let batch = data.record_batch();
    let operations = batch
        .column_by_name("commitInfo")
        .and_then(|column| column.as_struct_opt())
        .and_then(|commit_info| commit_info.column_by_name("operation"))
        .and_then(|column| column.as_string_opt::<i32>())
        .filter(|operations| batch.num_rows() == 1 && operations.is_valid(0))
        .ok_or_else(|| KernelError::generic("expected one row with commitInfo.operation"))?;
    Ok(operations.value(0).to_string())
}

/// The error that `parse_json` gives for `line`, parsed on its own.
fn parse_json_error(engine: &dyn Engine, line: &str) -> KernelResult<KernelError> {
    let schema = Arc::new(StructType::new_unchecked([StructField::not_null(
        "line",
        DataType::STRING,
    )]));
    let rows = vec![vec![Scalar::String(line.to_string())]];
    let lines = engine.evaluation_handler().create_many(schema, rows)?;
    match engine.json_handler().parse_json(lines, read_schema()) {
        Ok(_) => Err(KernelError::generic("expected parse_json to fail")),
        Err(error) => Ok(error),
    }
}

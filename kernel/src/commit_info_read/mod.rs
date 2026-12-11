//! Reads the first top-level `commitInfo` action of one commit file, in ranged chunks.
//!
//! A commit's `commitInfo` is usually near the start of its file, and the file can hold many
//! other actions. [`CommitInfoRead`] reads the file one chunk at a time and keeps only the
//! `commitInfo` line, so it holds at most one chunk and the line's limit at once.
#![cfg_attr(not(feature = "internal-api"), allow(dead_code))]

use std::ops::Range;
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use delta_kernel_derive::internal_api;
use url::Url;

use crate::actions::COMMIT_INFO_NAME;
use crate::actions::visitors::SelectionVectorVisitor;
use crate::cancellation::check_cancelled;
use crate::engine_data::RowVisitor as _;
use crate::expressions::col;
use crate::path::{LogPathFileType, ParsedLogPath, published_commit_file_name};
use crate::schema::{SchemaRef, lazy_schema_ref};
use crate::utils::require;
use crate::{
    CancellationTokenRef, Engine, EngineData, FileMeta, KernelError, KernelResult, LogPath,
    PredicateRef, StorageHandler, create_row,
};

/// The bytes that each ranged read of [`CommitInfoRead::read`] asks for. A read holds at most one
/// chunk at a time, beside the `commitInfo` line that it keeps.
#[internal_api]
pub(crate) const COMMIT_INFO_READ_CHUNK_BYTES: usize = 1024 * 1024;

/// The line limit of a [`CommitInfoRead`] that sets none.
const DEFAULT_MAX_LINE_BYTES: usize = COMMIT_INFO_READ_CHUNK_BYTES;

/// The longest form of the key `commitInfo` in a JSON line: each of its 10 characters as a
/// `\uXXXX` escape. A longer first key can't be `commitInfo`, so the scan keeps no more of it.
const MAX_COMMIT_INFO_KEY_BYTES: usize = 60;

/// The start of every `commitInfo` line that the reader keeps. The reader drops the whitespace
/// before the value and writes the key unescaped, which leaves the parsed row unchanged.
const COMMIT_INFO_LINE_START: &[u8] = b"{\"commitInfo\":";

/// The start of a kept line whose `commitInfo` is `null` and is followed by more keys.
const NULL_COMMIT_INFO_LINE_START: &[u8] = b"{\"commitInfo\":null,";

/// The one string column that holds a `commitInfo` line for `parse_json`.
static COMMIT_INFO_LINE_SCHEMA: LazyLock<SchemaRef> = lazy_schema_ref! { not_null "line": STRING };

/// Whether a parsed row's `commitInfo` is present.
static COMMIT_INFO_PRESENT: LazyLock<PredicateRef> =
    LazyLock::new(|| Arc::new(col!(COMMIT_INFO_NAME).is_not_null()));

/// One commit file's first top-level `commitInfo` action, read in ranged chunks.
///
/// [`Self::read`] reads the file in [`COMMIT_INFO_READ_CHUNK_BYTES`] ranges, one range at a time,
/// through [`StorageHandler::read_files_with_cancellation`]. The last range ends at the file's
/// size. Of each line it reads only the first key, and skips any line whose first key isn't
/// `commitInfo` to its newline without keeping it. It keeps the first `commitInfo` line whose
/// value isn't `null`, up to the line limit, and parses it with the caller's read schema.
///
/// A staged commit must be one that the catalog ratified. If its file is gone, it was published, so
/// the read reads the published copy instead, with the size that a `head` of the copy reports.
#[internal_api]
pub(crate) struct CommitInfoRead {
    commit: ParsedLogPath,

    read_schema: SchemaRef,

    max_line_bytes: usize,

    cancellation_token: Option<CancellationTokenRef>,
}

/// The result of [`CommitInfoRead::read`].
#[internal_api]
pub(crate) enum CommitInfoOutcome {
    /// One row of the read schema, parsed from the commit's first `commitInfo` line.
    Found(Box<dyn EngineData>),

    /// The file has no `commitInfo` action, or each of its `commitInfo` actions is `null`.
    Absent,

    /// The file is gone, and a staged commit has no published copy.
    NotFound,

    /// The `commitInfo` line is longer than the line limit.
    LineTooLong {
        /// The bytes that the reader keeps for the line: `{"commitInfo":`, then the line from
        /// its value to its newline. A line limit of this size reads the line.
        needed_bytes: usize,
    },
}

impl CommitInfoRead {
    /// Creates a read of `commit`'s first `commitInfo` action. Performs no I/O.
    ///
    /// `read_schema` is the caller's projection of the commit's actions, with the `commitInfo`
    /// fields that it reads, as in `commitInfo: struct<timestamp: long, operation: string>`. The
    /// row comes from the `commitInfo` line, so any other top-level field is null unless that line
    /// holds it.
    ///
    /// # Errors
    ///
    /// Returns an error if `commit` is not a published or staged commit file, or if `read_schema`
    /// has no top-level `commitInfo` field.
    #[internal_api]
    pub(crate) fn try_new(commit: LogPath, read_schema: SchemaRef) -> KernelResult<Self> {
        let commit = ParsedLogPath::from(commit);
        require!(
            commit.is_commit(),
            KernelError::generic(format!(
                "expected a commit file, got: {:?}",
                commit.file_type
            ))
        );
        require!(
            read_schema.field(COMMIT_INFO_NAME).is_some(),
            KernelError::generic("a commitInfo read schema needs a top-level commitInfo field")
        );
        Ok(Self {
            commit,
            read_schema,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            cancellation_token: None,
        })
    }

    /// Passes `token` to each storage read, and checks it before each `head`. A cancelled read
    /// fails with [`KernelError::Cancelled`]. With `None`, the default, the engine's own
    /// cancellation behavior is unchanged.
    #[internal_api]
    pub(crate) fn with_cancellation_token(
        mut self,
        token: impl Into<Option<CancellationTokenRef>>,
    ) -> Self {
        self.cancellation_token = token.into();
        self
    }

    /// Sets the most bytes that [`Self::read`] keeps for the `commitInfo` line. A longer line
    /// gives [`CommitInfoOutcome::LineTooLong`]. Defaults to [`COMMIT_INFO_READ_CHUNK_BYTES`].
    #[internal_api]
    pub(crate) fn with_max_line_bytes(mut self, max_line_bytes: usize) -> Self {
        self.max_line_bytes = max_line_bytes;
        self
    }

    /// Reads the commit's first top-level `commitInfo` action.
    ///
    /// A line holds one action, as the Delta protocol writes commit files, so a line whose first
    /// key isn't `commitInfo` is skipped. Blank lines, the JSON whitespace before a line's first
    /// key and the end after the last newline are skipped too, as arrow-json skips them. A line
    /// whose `commitInfo` is `null`, alone or as the last of duplicate keys, is skipped, and the
    /// search goes on.
    ///
    /// The read never asks for bytes past the listed size. A file listed with size 0 gets a `head`
    /// first, and is read with the size it reports. When a chunk comes back shorter than its
    /// range, or a range read fails, a `head` decides: if the file ends there, the read ends, so a
    /// listed size that is too large reads to the file's end. A staged commit whose file is gone
    /// reads its published copy instead.
    ///
    /// # Errors
    ///
    /// A parse failure comes back unchanged from its source, and no error that this reader adds
    /// holds any of the file's content:
    /// - the error of [`JsonHandler::parse_json`] for a malformed `commitInfo` line. The reader
    ///   relies on `parse_json` to fail on malformed JSON, rather than to read it as nulls;
    /// - [`KernelError::Utf8Error`] if the `commitInfo` line, or a line's first key, isn't UTF-8;
    /// - [`KernelError::Generic`] if a line doesn't start with a JSON object, or its first key or
    ///   the value of its `commitInfo` key can't be read.
    ///
    /// A chunk longer than its range, or one cut short before the file's end, is an internal error.
    /// Storage errors other than a gone file come from the engine, unchanged.
    /// [`KernelError::Cancelled`] comes from the engine, or from the token check before a
    /// `head`.
    ///
    /// [`JsonHandler::parse_json`]: crate::JsonHandler::parse_json
    #[internal_api]
    pub(crate) fn read(&self, engine: &dyn Engine) -> KernelResult<CommitInfoOutcome> {
        let file = &self.commit.location;
        let outcome = if file.size == 0 {
            self.read_headed(engine, &file.location)?
        } else {
            self.read_lines(engine, file)?
        };
        match outcome {
            Some(outcome) => Ok(outcome),
            None if self.commit.file_type == LogPathFileType::StagedCommit => {
                self.read_published_copy(engine)
            }
            None => Ok(CommitInfoOutcome::NotFound),
        }
    }

    /// Reads the published copy of a gone staged commit, with the copy's own size from a `head`. So
    /// the read never takes the staged file's listed size, and doesn't rely on the two files being
    /// equal.
    fn read_published_copy(&self, engine: &dyn Engine) -> KernelResult<CommitInfoOutcome> {
        let location = self
            .commit
            .location
            .location
            .join("..")?
            .join(&published_commit_file_name(self.commit.version))?;
        let outcome = self.read_headed(engine, &location)?;
        Ok(outcome.unwrap_or(CommitInfoOutcome::NotFound))
    }

    /// Reads the file at `location` with the size that a `head` reports, or `None` if it is gone.
    fn read_headed(
        &self,
        engine: &dyn Engine,
        location: &Url,
    ) -> KernelResult<Option<CommitInfoOutcome>> {
        match self.head(engine, location)? {
            Some(file) if file.size == 0 => Ok(Some(CommitInfoOutcome::Absent)),
            Some(file) => self.read_lines(engine, &file),
            None => Ok(None),
        }
    }

    /// The metadata of the file at `location`, or `None` if it is gone. `head` takes no
    /// cancellation token, so this checks the token first.
    fn head(&self, engine: &dyn Engine, location: &Url) -> KernelResult<Option<FileMeta>> {
        check_cancelled(self.cancellation_token.as_ref())?;
        match engine.storage_handler().head(location) {
            Ok(file) => Ok(Some(file)),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Scans `file`'s lines for the first `commitInfo` line, or `None` if the file is gone.
    fn read_lines(
        &self,
        engine: &dyn Engine,
        file: &FileMeta,
    ) -> KernelResult<Option<CommitInfoOutcome>> {
        let storage = engine.storage_handler();
        let mut scanner = LineScanner::new(self.max_line_bytes);
        let mut start = 0;
        while start < file.size {
            let end = file
                .size
                .min(start.saturating_add(COMMIT_INFO_READ_CHUNK_BYTES as u64));
            let chunk = match self.read_range(storage.as_ref(), &file.location, start..end) {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(None),
                // A store can refuse a range that starts at the file's end, as one past a listed
                // size that is too large does. A `head` tells that from a real failure, and a real
                // failure keeps its own error.
                Err(error) if !matches!(error.without_backtrace(), KernelError::Cancelled) => {
                    match self.head(engine, &file.location) {
                        Ok(Some(now)) if now.size <= start => break,
                        Ok(None) => return Ok(None),
                        _ => return Err(error),
                    }
                }
                Err(error) => return Err(error),
            };
            let mut rest: &[u8] = &chunk;
            while let Some((line, scanned)) = scanner.scan(rest)? {
                if let Some(outcome) = self.outcome(engine, line)? {
                    return Ok(Some(outcome));
                }
                rest = &rest[scanned..];
            }
            let read = chunk.len() as u64;
            if read < end - start {
                match self.head(engine, &file.location)? {
                    Some(now) if now.size <= start + read => break,
                    Some(now) => {
                        return Err(KernelError::internal_error(format!(
                            "the storage handler returned {read} of the {} bytes at offset \
                             {start} of a {}-byte file",
                            end - start,
                            now.size
                        )));
                    }
                    None => return Ok(None),
                }
            }
            start += read;
        }
        let outcome = match scanner.finish()? {
            Some(line) => self.outcome(engine, line)?,
            None => None,
        };
        Ok(Some(outcome.unwrap_or(CommitInfoOutcome::Absent)))
    }

    /// Reads `range` of the file at `location`, or `None` if the file is gone.
    fn read_range(
        &self,
        storage: &dyn StorageHandler,
        location: &Url,
        range: Range<u64>,
    ) -> KernelResult<Option<Bytes>> {
        let range_bytes = range.end - range.start;
        let slices = vec![(location.clone(), Some(range))];
        let chunk = storage
            .read_files_with_cancellation(slices, self.cancellation_token.clone())
            .and_then(|mut chunks| {
                chunks.next().unwrap_or_else(|| {
                    Err(KernelError::internal_error(
                        "the storage handler returned no bytes for a range",
                    ))
                })
            });
        match chunk {
            Ok(chunk) if chunk.len() as u64 > range_bytes => {
                Err(KernelError::internal_error(format!(
                    "the storage handler returned {} bytes for a range of {range_bytes} bytes",
                    chunk.len()
                )))
            }
            Ok(chunk) => Ok(Some(chunk)),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The outcome of a line that ends the scan, or `None` if the line's parsed `commitInfo` is
    /// `null` and the scan goes on.
    fn outcome(
        &self,
        engine: &dyn Engine,
        line: ScannedLine,
    ) -> KernelResult<Option<CommitInfoOutcome>> {
        match line {
            ScannedLine::CommitInfo(line) => {
                Ok(self.parse(engine, line)?.map(CommitInfoOutcome::Found))
            }
            ScannedLine::TooLong { needed_bytes } => {
                Ok(Some(CommitInfoOutcome::LineTooLong { needed_bytes }))
            }
        }
    }

    /// Parses a kept `commitInfo` line with the read schema, or returns `None` if its parsed
    /// `commitInfo` is `null`. arrow-json keeps the last of a line's duplicate keys, so a line
    /// whose first `commitInfo` is an object can still parse to a null one.
    fn parse(
        &self,
        engine: &dyn Engine,
        line: Vec<u8>,
    ) -> KernelResult<Option<Box<dyn EngineData>>> {
        let line =
            String::from_utf8(line).map_err(|error| KernelError::from(error.utf8_error()))?;
        let lines = create_row(engine, COMMIT_INFO_LINE_SCHEMA.clone(), line)?;
        let row = engine
            .json_handler()
            .parse_json(lines, self.read_schema.clone())?;
        let present = engine
            .evaluation_handler()
            .new_predicate_evaluator(self.read_schema.clone(), COMMIT_INFO_PRESENT.clone())?
            .evaluate(row.as_ref())?;
        let mut visitor = SelectionVectorVisitor::default();
        visitor.visit_rows_of(present.as_ref())?;
        let [present] = visitor.selection_vector[..] else {
            return Err(KernelError::internal_error(format!(
                "parsing one commitInfo line gave {} rows",
                visitor.selection_vector.len()
            )));
        };
        Ok(present.then_some(row))
    }
}

/// A line that ends the scan.
enum ScannedLine {
    /// The kept `commitInfo` line.
    CommitInfo(Vec<u8>),

    /// A `commitInfo` line over the limit, and the bytes it needs.
    TooLong { needed_bytes: usize },
}

/// Finds `commitInfo` lines in a file's bytes, one chunk at a time. Its state carries a line
/// across chunk boundaries.
struct LineScanner {
    state: ScanState,

    max_line_bytes: usize,
}

/// Where the scanner is in the current line.
enum ScanState {
    /// Before the line's opening brace.
    LineStart,

    /// After the opening brace, before the first key.
    BeforeKey,

    /// After an empty object, `{}`, before the line's newline.
    EmptyObject,

    /// Inside the first key.
    Key(FirstKey),

    /// After the key `commitInfo`, before its colon.
    BeforeColon,

    /// After the colon, before the value.
    BeforeValue,

    /// Inside a `null` value, after the bytes of `null` that matched.
    Null { matched: usize },

    /// After a `null` value, before the `}` or `,` that ends it.
    AfterNull,

    /// After the `}` of an object whose only key is a `null` `commitInfo`, before the newline.
    NullObjectEnd,

    /// Keeps a `commitInfo` line.
    Keep(Vec<u8>),

    /// Counts the bytes of a `commitInfo` line over the limit.
    Count(usize),

    /// Skips the rest of a line that isn't a `commitInfo` line.
    Skip,
}

/// A line's first key, read to its closing quote.
#[derive(Default)]
struct FirstKey {
    /// The key's bytes while it can still be `commitInfo`. Once it can't (`long`), only the bytes
    /// of an unfinished UTF-8 character, so the key is checked as UTF-8 without keeping it.
    bytes: Vec<u8>,

    long: bool,

    escape: KeyEscape,
}

/// Where the first key is in a JSON escape.
#[derive(Default)]
enum KeyEscape {
    #[default]
    None,

    /// After a backslash.
    Backslash,

    /// Inside a `\u` escape, with this many hex digits left.
    Hex(u8),
}

impl LineScanner {
    fn new(max_line_bytes: usize) -> Self {
        Self {
            state: ScanState::LineStart,
            max_line_bytes,
        }
    }

    /// Scans `chunk`, the file's next bytes. Returns the first line that `chunk` finishes, with
    /// how many bytes of `chunk` the scan took to that line's newline.
    fn scan(&mut self, chunk: &[u8]) -> KernelResult<Option<(ScannedLine, usize)>> {
        let mut scanned = 0;
        while scanned < chunk.len() {
            let (consumed, line) = self.step(&chunk[scanned..])?;
            scanned += consumed;
            if let Some(line) = line {
                return Ok(Some((line, scanned)));
            }
        }
        Ok(None)
    }

    /// Ends the scan at the end of the file. Returns the line that ends there, if any.
    fn finish(self) -> KernelResult<Option<ScannedLine>> {
        match self.state {
            ScanState::LineStart
            | ScanState::Skip
            | ScanState::EmptyObject
            | ScanState::NullObjectEnd => Ok(None),
            ScanState::Keep(line) => Ok(Some(ScannedLine::CommitInfo(line))),
            ScanState::Count(needed_bytes) => Ok(Some(ScannedLine::TooLong { needed_bytes })),
            ScanState::BeforeKey | ScanState::Key(_) => Err(unreadable_key()),
            ScanState::BeforeColon
            | ScanState::BeforeValue
            | ScanState::Null { .. }
            | ScanState::AfterNull => Err(unreadable_value()),
        }
    }

    /// Scans the start of `bytes`. Returns how many bytes it consumed, and the line that ends the
    /// scan if they finish one.
    fn step(&mut self, bytes: &[u8]) -> KernelResult<(usize, Option<ScannedLine>)> {
        let max_line_bytes = self.max_line_bytes;
        match &mut self.state {
            ScanState::Skip => {
                let (consumed, ends) = to_line_end(bytes);
                if ends {
                    self.state = ScanState::LineStart;
                }
                Ok((consumed, None))
            }
            ScanState::Keep(line) => {
                let (consumed, ends) = to_line_end(bytes);
                let part = &bytes[..consumed - usize::from(ends)];
                let kept = line.len() + part.len();
                if kept > max_line_bytes {
                    self.state = ScanState::Count(line.len());
                    return Ok((0, None));
                }
                if kept > line.capacity() {
                    let grown = kept
                        .max(line.capacity().saturating_mul(2))
                        .min(max_line_bytes);
                    line.reserve_exact(grown - line.len());
                }
                line.extend_from_slice(part);
                if !ends {
                    return Ok((consumed, None));
                }
                let line = std::mem::take(line);
                self.state = ScanState::LineStart;
                Ok((consumed, Some(ScannedLine::CommitInfo(line))))
            }
            ScanState::Count(counted) => {
                let (consumed, ends) = to_line_end(bytes);
                *counted += consumed - usize::from(ends);
                let needed_bytes = *counted;
                if !ends {
                    return Ok((consumed, None));
                }
                self.state = ScanState::LineStart;
                Ok((consumed, Some(ScannedLine::TooLong { needed_bytes })))
            }
            _ => self.step_byte(bytes[0]).map(|consumed| (consumed, None)),
        }
    }

    /// Scans one byte of a line's start, before the reader knows whether to keep the line.
    /// Returns how many bytes it consumed: 1, or 0 when the byte starts a kept line.
    fn step_byte(&mut self, byte: u8) -> KernelResult<usize> {
        if let ScanState::Key(key) = &mut self.state {
            if let Some(is_commit_info) = key.step(byte)? {
                self.state = if is_commit_info {
                    ScanState::BeforeColon
                } else {
                    ScanState::Skip
                };
            }
            return Ok(1);
        }
        let in_line_space = matches!(byte, b' ' | b'\t' | b'\r');
        let next = match (&mut self.state, byte) {
            (ScanState::LineStart, b'\n') => ScanState::LineStart,
            (ScanState::LineStart, b'{') => ScanState::BeforeKey,
            (ScanState::LineStart, _) if in_line_space => ScanState::LineStart,
            (ScanState::LineStart, _) => {
                return Err(KernelError::generic(
                    "Malformed JSON: a commit file line doesn't start with a JSON object",
                ));
            }
            (ScanState::BeforeKey, b'"') => ScanState::Key(FirstKey::default()),
            (ScanState::BeforeKey, b'}') => ScanState::EmptyObject,
            (ScanState::BeforeKey, _) if in_line_space => ScanState::BeforeKey,
            (ScanState::BeforeKey, _) => return Err(unreadable_key()),
            (ScanState::EmptyObject | ScanState::NullObjectEnd, b'\n') => ScanState::LineStart,
            (ScanState::EmptyObject, _) if in_line_space => ScanState::EmptyObject,
            (ScanState::EmptyObject, _) => return Err(unreadable_key()),
            (ScanState::BeforeColon, b':') => ScanState::BeforeValue,
            (ScanState::BeforeColon, _) if in_line_space => ScanState::BeforeColon,
            (ScanState::BeforeValue, b'n') => ScanState::Null { matched: 1 },
            (ScanState::BeforeValue, _) if in_line_space => ScanState::BeforeValue,
            (ScanState::BeforeValue, b'\n') => return Err(unreadable_value()),
            (ScanState::BeforeValue, _) => {
                self.state = ScanState::Keep(COMMIT_INFO_LINE_START.to_vec());
                return Ok(0);
            }
            (ScanState::Null { matched }, _) if b"null".get(*matched) == Some(&byte) => {
                match *matched + 1 {
                    4 => ScanState::AfterNull,
                    matched => ScanState::Null { matched },
                }
            }
            (ScanState::AfterNull, b'}') => ScanState::NullObjectEnd,
            (ScanState::AfterNull, b',') => ScanState::Keep(NULL_COMMIT_INFO_LINE_START.to_vec()),
            (ScanState::AfterNull | ScanState::NullObjectEnd, _) if in_line_space => {
                return Ok(1);
            }
            (
                ScanState::BeforeColon
                | ScanState::Null { .. }
                | ScanState::AfterNull
                | ScanState::NullObjectEnd,
                _,
            ) => return Err(unreadable_value()),
            (ScanState::Key(_) | ScanState::Keep(_) | ScanState::Count(_) | ScanState::Skip, _) => {
                return Err(KernelError::internal_error(
                    "the commit line scanner stepped a byte of a line it had already classified",
                ));
            }
        };
        self.state = next;
        Ok(1)
    }
}

impl FirstKey {
    /// Scans one byte of the key. Returns whether the key is `commitInfo` once `byte` closes it,
    /// or `None` while it is open.
    fn step(&mut self, byte: u8) -> KernelResult<Option<bool>> {
        // JSON strings hold no control characters; a newline here leaves the key unclosed.
        require!(byte >= 0x20, unreadable_key());
        match self.escape {
            KeyEscape::Backslash => {
                self.escape = match byte {
                    b'u' => KeyEscape::Hex(4),
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => KeyEscape::None,
                    _ => return Err(unreadable_key()),
                };
            }
            KeyEscape::Hex(left) => {
                require!(byte.is_ascii_hexdigit(), unreadable_key());
                self.escape = match left {
                    1 => KeyEscape::None,
                    left => KeyEscape::Hex(left - 1),
                };
            }
            KeyEscape::None if byte == b'"' => return self.close().map(Some),
            KeyEscape::None if byte == b'\\' => self.escape = KeyEscape::Backslash,
            KeyEscape::None => {}
        }
        self.bytes.push(byte);
        if self.bytes.len() > MAX_COMMIT_INFO_KEY_BYTES {
            self.long = true;
            let unfinished = unfinished_utf8_bytes(&self.bytes)?;
            self.bytes.drain(..self.bytes.len() - unfinished);
        }
        Ok(None)
    }

    /// Whether the closed key is `commitInfo` once unescaped.
    fn close(&self) -> KernelResult<bool> {
        let key = std::str::from_utf8(&self.bytes)?;
        if self.long {
            return Ok(false);
        }
        if !key.contains('\\') {
            return Ok(key == COMMIT_INFO_NAME);
        }
        // The scan has checked each escape's syntax. A key that still doesn't decode, such as one
        // with a lone surrogate, can't be `commitInfo`.
        let key: Option<String> = serde_json::from_str(&format!("\"{key}\"")).ok();
        Ok(key.as_deref() == Some(COMMIT_INFO_NAME))
    }
}

/// Checks that `bytes` are UTF-8, apart from an unfinished character at their end, and returns
/// how many bytes that character has so far.
fn unfinished_utf8_bytes(bytes: &[u8]) -> KernelResult<usize> {
    match std::str::from_utf8(bytes) {
        Ok(_) => Ok(0),
        Err(error) if error.error_len().is_none() => Ok(bytes.len() - error.valid_up_to()),
        Err(error) => Err(error.into()),
    }
}

/// How many bytes of `bytes` the current line takes, with its newline, and whether it ends there.
fn to_line_end(bytes: &[u8]) -> (usize, bool) {
    match bytes.iter().position(|&byte| byte == b'\n') {
        Some(newline) => (newline + 1, true),
        None => (bytes.len(), false),
    }
}

fn is_not_found(error: &KernelError) -> bool {
    matches!(error.without_backtrace(), KernelError::FileNotFound(_))
}

fn unreadable_key() -> KernelError {
    KernelError::generic("Malformed JSON: a commit file line's first key can't be read")
}

fn unreadable_value() -> KernelError {
    KernelError::generic("Malformed JSON: a commit file line's commitInfo value can't be read")
}

#[cfg(test)]
mod tests;

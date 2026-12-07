//! Joined original file occurrences and shared physical observations.

use std::marker::PhantomData;
use std::sync::LazyLock;

use delta_kernel::actions::{Add, Remove};
use delta_kernel::schema::StructType;
use parquet::file::metadata::ParquetMetaData;
use url::Url;

use super::CommitVisitor;
use super::canonical::Cache;
use super::hooks::{Checking, CommitPass, Initialize};
use super::typed::{
    ActionRoot, Diagnostics, EndAssertion, Finished, FunctionRun, Provider, Root, Running, State,
};
use crate::lint::actions::Action;
use crate::lint::metadata::Node;
use crate::lint::physical::footer::Footer;
use crate::lint::rules::RuleRun;
use crate::lint::{EvidenceRef, Fact, Location, Subject};

/// Starts checks over each selected original file reference and its shared observation.
pub(in crate::lint) fn visit_action_files() -> CommitVisitor<(), (), (), (), (), (), PhysicalRoot> {
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

/// Requests actual acquired object length; no modification time or generation is synthesized.
pub(in crate::lint) fn object_length() -> ObjectLength {
    ObjectLength
}

/// File-size checks borrow the same canonical occurrences as original commit visitors.
pub(in crate::lint) fn lengths() -> &'static dyn Finished<PhysicalRoot> {
    static CHECK: LazyLock<Box<dyn Finished<PhysicalRoot> + Send>> = LazyLock::new(|| {
        let mut check = visit_action_files()
            .with_state(object_length())
            .on_add(|add, state, _, d| length(add.size(), state.object_length(), d))
            .on_remove(|remove, state, _, d| {
                if let Some(size) = remove.size() {
                    length(size, state.object_length(), d);
                }
            })
            .finish_file();
        check.partial = Some(partial_length);
        Box::new(check)
    });
    CHECK.as_ref()
}

/// The footer alias observes the same selected references, with no implicit acquisition.
pub(in crate::lint) fn visit_action_footers() -> CommitVisitor<(), (), (), (), (), (), PhysicalRoot>
{
    visit_action_files()
}

/// Requests already decoded original Parquet metadata, independently of canonical action decoding.
pub(in crate::lint) fn parquet_metadata() -> ParquetMetadata {
    ParquetMetadata
}

/// Requests the distinct physical-file schema associated by the existing replay cursor.
pub(in crate::lint) fn physical_file_schema() -> PhysicalFileSchema {
    PhysicalFileSchema
}

/// The complete physical file requirement shares acquisition with every other physical rule.
pub(in crate::lint) fn files(frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
    if let Some((live, _, _)) = frame.missing {
        if live {
            frame.anchor.block(
                run,
                "object absence prevents physical length and footer checking",
            );
        } else {
            frame.anchor.inapplicable(run);
        }
        return;
    }
    if frame.footer.is_some_and(|f| f.metadata.is_some()) {
        let mut frame = frame.borrow_with_related();
        if let Some(schema) = &frame.schema {
            let footer = std::mem::take(&mut frame.related);
            frame.related.extend_from_slice(schema.origins());
            frame.related.extend(footer);
        }
        schema().check(&frame, run);
    }
    if frame.footer.is_some() {
        record_counts().check(frame, run);
    }
    lengths().check(frame, run);
}

/// Requests a typed missing-object observation, including the retained reference's role.
pub(in crate::lint) fn missing_reference() -> MissingReference {
    MissingReference
}

/// Reports missing-reference advice without requiring a constructible canonical file action.
pub(in crate::lint) fn missing(frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
    visit_action_files()
        .with_state(missing_reference())
        .assert_file(|state, d| {
            d.advice_here(
                "referenced object available for inspection",
                format!("missing referenced object {}", state.object_url()),
            );
            d.evaluated_here();
        })
        .check(frame, run);
}

/// Retains the missing live-object generation prerequisite independently of advice.
pub(in crate::lint) fn live(frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
    visit_action_files()
        .with_state(missing_reference())
        .assert_file(|state, d| {
            if state.live_reference() {
                d.gap_here(if state.observed_at_head() {
                    concat!(
                        "typed object absence observed at the selected head; ",
                        "stable object generation is unproved"
                    )
                } else {
                    concat!(
                        "typed object absence observed; ",
                        "current head and stable object generation are unproved"
                    )
                });
            }
        })
        .check(frame, run);
}

/// Borrows decoded bitmap counts, without retaining the bitmap or its whole backing object.
pub(in crate::lint) fn decoded_bitmap() -> DecodedBitmap {
    DecodedBitmap
}

/// Compares qualified descriptor cardinality with the independently decoded bitmap.
pub(in crate::lint) fn cardinality(frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
    // Decode availability is a prerequisite; malformed unrelated action fields are not.
    if DecodedBitmap::get(frame).is_err() {
        frame
            .anchor
            .block(run, "decoded DV cardinality is unavailable");
        return;
    }
    visit_action_files()
        .with_state((declared_cardinality(), decoded_bitmap()))
        .assert_file(|state, d| {
            let declared = state.first().declared_cardinality();
            let actual = state.second().cardinality();
            if declared != actual {
                d.violation(
                    "cardinality",
                    "descriptor cardinality equals decoded bitmap cardinality",
                    format!("declared {declared}; decoded {actual}"),
                );
            }
            d.evaluated("cardinality");
        })
        .check(frame, run);
}

/// Checks bitmap indices against independently qualified physical rows.
pub(in crate::lint) fn bounds(frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
    let mut frame = frame.borrow_with_related();
    if let Some((_, origin)) = frame.rows {
        frame.related.push(origin.clone());
    }
    visit_action_files()
        .with_state(bitmap_bounds())
        .assert_file(|state, d| {
            if let Some((maximum, rows)) = state.maximum_and_rows()
                && maximum >= rows
            {
                d.violation_here(
                    "every decoded DV row index is less than the physical row count",
                    format!("maximum index {maximum}; physical rows {rows}"),
                );
            }
            d.evaluated_here();
        })
        .check(&frame, run);
}

/// Byte self-checks are emitted by the shared decoder even if canonical action construction fails.
pub(in crate::lint) fn bytes(frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
    if frame.bitmap.is_none() {
        frame
            .anchor
            .block(run, "original external DV bytes are unavailable");
    }
}

/// The physical join borrows original occurrences; it never manufactures a commit.
pub(in crate::lint) struct PhysicalRoot;

/// One original reference joined to an independently acquired object and shared canonical cache.
pub(in crate::lint) struct PhysicalFrame<'a> {
    action: Action,
    cache: &'a Cache,
    length: Option<u64>,
    footer: Option<&'a Footer>,
    schema: Option<Node>,
    metadata: Option<Node>,
    bitmap: Option<&'a Fact<(u64, Option<u64>)>>,
    rows: Option<&'a (u64, Location)>,
    missing: Option<(bool, bool, &'a Url)>,
    anchor: Node,
    count: Fact<u64>,
    count_anchor: Node,
    related: Vec<Location>,
}
/// An acquired-byte capability, separate from footer and historical-schema availability.
pub(in crate::lint) struct ObjectLength;
/// A borrowed Parquet metadata capability; it never reads pages or objects.
pub(in crate::lint) struct ParquetMetadata;
/// The original schema and mapping declaration, never the statistics-emission schema.
pub(in crate::lint) struct PhysicalFileSchema;
/// Missing-object facts from classified acquisition, not error-string interpretation.
pub(in crate::lint) struct MissingReference;
/// The compact result of the one shared portable decoder.
pub(in crate::lint) struct DecodedBitmap;
impl State<'_, ObjectLength, PhysicalRoot> {
    /// Returns length observed from the original object bytes.
    pub(in crate::lint) fn object_length(&self) -> u64 {
        self.value
    }
}

impl<P: Provider<PhysicalRoot>, I: Initialize, A, R, C>
    CommitVisitor<P, I, A, R, C, Checking, PhysicalRoot>
{
    /// Finishes this reference's related checks without introducing a commit lifecycle.
    pub(in crate::lint) fn finish_file(self) -> CommitPass<P, I::Local, I, A, R, C, PhysicalRoot> {
        self.finish_commit()
    }
}

impl<P: Provider<PhysicalRoot>> CommitVisitor<P, (), (), (), (), (), PhysicalRoot> {
    /// Finishes an independent observation check without requiring a canonical Add or Remove.
    pub(in crate::lint) fn assert_file<F>(self, check: F) -> EndAssertion<P, F, PhysicalRoot>
    where
        F: Fn(&State<'_, P, PhysicalRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        EndAssertion::new(check)
    }
}
impl State<'_, ParquetMetadata, PhysicalRoot> {
    /// Returns the original independently decoded footer metadata.
    pub(in crate::lint) fn parquet_metadata(&self) -> &ParquetMetaData {
        self.value
    }
}
impl State<'_, PhysicalFileSchema, PhysicalRoot> {
    /// Returns the original physical-file schema, independently of statistics recomputation.
    pub(in crate::lint) fn physical_file_schema(&self) -> &StructType {
        self.value.0
    }
    /// Whether the original physical association uses mapped names and IDs.
    pub(in crate::lint) fn column_mapping(&self) -> bool {
        self.value.1
    }
    /// Returns original logical partition names, which need not occur in the physical footer.
    pub(in crate::lint) fn partition_columns(&self) -> &[String] {
        &self.value.2
    }
}
impl State<'_, MissingReference, PhysicalRoot> {
    /// Whether the selected reference belongs to the live population.
    pub(in crate::lint) fn live_reference(&self) -> bool {
        self.value.0
    }
    /// Whether closed log listings agreed on the selected head around the observation.
    pub(in crate::lint) fn observed_at_head(&self) -> bool {
        self.value.1
    }
    /// Returns the URL requested from the original object store.
    pub(in crate::lint) fn object_url(&self) -> &Url {
        self.value.2
    }
}
impl State<'_, DecodedBitmap, PhysicalRoot> {
    /// Returns the compact cardinality produced by the portable bitmap decoder.
    pub(in crate::lint) fn cardinality(&self) -> u64 {
        self.value.0
    }
}
impl<'a> PhysicalFrame<'a> {
    /// Joins classified object absence without fabricating an object length or metadata.
    pub(in crate::lint) fn missing(
        node: &Node,
        path: &Node,
        live: bool,
        current: bool,
        url: &'a Url,
        cache: &'a Cache,
    ) -> Self {
        let mut frame = Self::new(node, live, cache, None, None);
        frame.missing = Some((live, current, url));
        frame.anchor = path.clone();
        frame
    }
    /// Borrows compact decoder results and independently qualified physical row counts.
    pub(in crate::lint) fn deletion_vector(
        node: &Node,
        live: bool,
        cache: &'a Cache,
        bitmap: Option<&'a Fact<(u64, Option<u64>)>>,
        rows: Option<&'a (u64, Location)>,
    ) -> Self {
        let mut frame = Self::new(node, live, cache, None, None);
        frame.bitmap = bitmap;
        frame.rows = rows;
        frame.anchor = node.field("deletionVector");
        frame.related = bitmap.map_or_else(Vec::new, |value| value.origins().to_vec());
        frame
    }
}

impl<'a> PhysicalFrame<'a> {
    /// Joins one original reference to actual acquired length and retained footer evidence.
    pub(in crate::lint) fn observed(
        node: &Node,
        live: bool,
        cache: &'a Cache,
        length: u64,
        footer: Option<&'a Footer>,
    ) -> Self {
        Self::new(node, live, cache, Some(length), footer)
    }

    fn new(
        node: &Node,
        live: bool,
        cache: &'a Cache,
        length: Option<u64>,
        footer: Option<&'a Footer>,
    ) -> Self {
        let count = crate::lint::stats::num_records(node);
        let count_anchor = Node {
            subject: match &count {
                Fact::Usable { origins, .. } => origins.first().map_or_else(
                    || node.subject.clone(),
                    |origin| {
                        Subject::Occurrence(EvidenceRef {
                            origin: origin.clone(),
                            ordinals: Vec::new(),
                        })
                    },
                ),
                _ => node.subject.clone(),
            },
            fact: Fact::Absent {
                origins: count.origins().to_vec(),
            },
        };
        Self {
            action: Action {
                name: if live { "add" } else { "remove" }.into(),
                node: node.clone(),
            },
            cache,
            length,
            footer,
            schema: crate::lint::stats::file_schema(node),
            metadata: crate::lint::stats::file_metadata(node),
            bitmap: None,
            rows: None,
            missing: None,
            anchor: node.clone(),
            count,
            count_anchor,
            related: footer.map_or_else(Vec::new, |f| vec![f.origin.clone()]),
        }
    }
}

impl Root for PhysicalRoot {
    type Frame<'a> = PhysicalFrame<'a>;
    fn actions<'a>(frame: &'a PhysicalFrame<'_>) -> &'a [Action] {
        std::slice::from_ref(&frame.action)
    }
    fn anchor<'a>(frame: &'a PhysicalFrame<'_>) -> &'a Node {
        &frame.anchor
    }
    fn closed(_: &PhysicalFrame<'_>) -> bool {
        true
    }
    fn related<'a>(frame: &'a PhysicalFrame<'_>) -> &'a [Location] {
        &frame.related
    }
}
impl ActionRoot for PhysicalRoot {
    fn add<'a>(frame: &'a PhysicalFrame<'_>, subject: &Subject) -> Option<&'a Result<Add, String>> {
        frame.cache.adds.get(subject)
    }
    fn remove<'a>(
        frame: &'a PhysicalFrame<'_>,
        subject: &Subject,
    ) -> Option<&'a Result<Remove, String>> {
        frame.cache.removes.get(subject)
    }
    fn protocol<'a>(frame: &'a PhysicalFrame<'_>) -> &'a Node {
        &frame.action.node
    }
}
impl Provider<PhysicalRoot> for ObjectLength {
    type Value<'a> = u64;
    fn get(frame: &PhysicalFrame<'_>) -> Result<u64, String> {
        frame
            .length
            .ok_or_else(|| "original object length is unavailable".into())
    }
}

fn partial_length(
    action: &Action,
    state: &State<'_, ObjectLength, PhysicalRoot>,
    _: &mut (),
    d: &mut Diagnostics<'_, '_>,
) {
    let size = action.node.field("size");
    if let Some(size) = size.integer() {
        length(size, state.object_length(), d);
    } else if !size.absent() && !size.null() || action.name == "add" {
        size.block(d.run, "a qualified declared file length is unavailable");
    }
}

fn length(declared: i64, actual: u64, d: &mut Diagnostics<'_, '_>) {
    let Ok(declared) = u64::try_from(declared) else {
        d.gap("size", "a qualified declared file length is unavailable");
        return;
    };
    if declared != actual {
        d.physical_violation(
            "size",
            "declared size equals actual object length",
            format!("declared length {declared}, actual length {actual}"),
        );
    }
    d.evaluated("size");
}
impl Provider<PhysicalRoot> for ParquetMetadata {
    type Value<'a> = &'a ParquetMetaData;
    fn get<'a>(frame: &'a PhysicalFrame<'_>) -> Result<Self::Value<'a>, String> {
        frame
            .footer
            .and_then(|f| f.metadata.as_deref())
            .ok_or_else(|| "original Parquet metadata is unavailable".into())
    }
}
impl Provider<PhysicalRoot> for PhysicalFileSchema {
    type Value<'a> = (&'a StructType, bool, Vec<String>);
    fn get<'a>(frame: &'a PhysicalFrame<'_>) -> Result<Self::Value<'a>, String> {
        let metadata = frame
            .metadata
            .as_ref()
            .ok_or("historical physical-file schema association is unavailable")?;
        let schema = frame
            .schema
            .as_ref()
            .ok_or("original canonical physical-file schema is unavailable")?;
        let schema = schema
            .struct_type()
            .ok_or("qualified original physical-file schema is unavailable")?;
        let mapping = metadata
            .field("configuration")
            .field("delta.columnMapping.mode");
        let mapped = match mapping.string() {
            Some("name" | "id") => true,
            Some("none") => false,
            None if mapping.absent() => false,
            _ => return Err("column mapping mode is not qualified".into()),
        };
        let partitions = metadata
            .field("partitionColumns")
            .elements()
            .iter()
            .filter_map(|p| p.string().map(str::to_owned))
            .collect();
        Ok((schema, mapped, partitions))
    }
    fn block(frame: &PhysicalFrame<'_>, node: &Node, run: &mut RuleRun<'_>, reason: String) {
        let anchor = if let Some(schema) = &frame.schema {
            if schema.struct_type().is_none() {
                schema.clone()
            } else if let Some(metadata) = &frame.metadata {
                let mapping = metadata
                    .field("configuration")
                    .field("delta.columnMapping.mode");
                if !(mapping.absent() || matches!(mapping.string(), Some("none" | "name" | "id"))) {
                    mapping
                } else {
                    node.clone()
                }
            } else {
                node.clone()
            }
        } else {
            node.clone()
        };
        anchor.block(run, reason);
    }
}

fn schema() -> &'static dyn Finished<PhysicalRoot> {
    static CHECK: LazyLock<Box<dyn Finished<PhysicalRoot> + Send>> = LazyLock::new(|| {
        Box::new(
            visit_action_footers()
                .with_state((physical_file_schema(), parquet_metadata()))
                .assert_file(|state, d| {
                    let expected = state.first();
                    crate::lint::physical::schema::check(
                        expected.physical_file_schema(),
                        state.second().parquet_metadata(),
                        expected.column_mapping(),
                        expected.partition_columns(),
                        d,
                    );
                }),
        )
    });
    CHECK.as_ref()
}

impl<'a> PhysicalFrame<'a> {
    fn borrow_with_related(&self) -> Self {
        Self {
            action: Action {
                name: self.action.name.clone(),
                node: self.action.node.clone(),
            },
            cache: self.cache,
            length: self.length,
            footer: self.footer,
            schema: self.schema.clone(),
            metadata: self.metadata.clone(),
            bitmap: self.bitmap,
            rows: self.rows,
            missing: self.missing,
            anchor: self.anchor.clone(),
            count: self.count.clone(),
            count_anchor: self.count_anchor.clone(),
            related: self.related.clone(),
        }
    }
}

impl Finished<PhysicalRoot> for fn(&PhysicalFrame<'_>, &mut RuleRun<'_>) {
    fn check(&self, frame: &PhysicalFrame<'_>, run: &mut RuleRun<'_>) {
        self(frame, run);
    }
    fn start<'a>(&'a self, _: &'a PhysicalFrame<'_>) -> Box<dyn Running<PhysicalRoot> + 'a> {
        Box::new(FunctionRun(*self))
    }
}
impl Provider<PhysicalRoot> for MissingReference {
    type Value<'a> = (bool, bool, &'a Url);
    fn get<'a>(frame: &'a PhysicalFrame<'_>) -> Result<Self::Value<'a>, String> {
        frame
            .missing
            .ok_or_else(|| "typed object absence is unavailable".into())
    }
}
impl Provider<PhysicalRoot> for DecodedBitmap {
    type Value<'a> = (u64, Option<u64>);
    fn get<'a>(frame: &'a PhysicalFrame<'_>) -> Result<Self::Value<'a>, String> {
        match frame.bitmap {
            Some(Fact::Usable { value, .. }) => Ok(*value),
            _ => Err("decoded DV cardinality is unavailable".into()),
        }
    }
}

fn declared_cardinality() -> DeclaredCardinality {
    DeclaredCardinality
}
struct DeclaredCardinality;
impl Provider<PhysicalRoot> for DeclaredCardinality {
    type Value<'a> = u64;
    fn get(frame: &PhysicalFrame<'_>) -> Result<u64, String> {
        frame
            .anchor
            .field("cardinality")
            .integer()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| "qualified descriptor cardinality is unavailable".into())
    }
    fn block(frame: &PhysicalFrame<'_>, _: &Node, run: &mut RuleRun<'_>, reason: String) {
        frame.anchor.field("cardinality").block(run, reason);
    }
}
impl State<'_, DeclaredCardinality, PhysicalRoot> {
    fn declared_cardinality(&self) -> u64 {
        self.value
    }
}

fn bitmap_bounds() -> BitmapBounds {
    BitmapBounds
}
struct BitmapBounds;
impl Provider<PhysicalRoot> for BitmapBounds {
    type Value<'a> = Option<(u64, u64)>;
    fn get<'a>(frame: &'a PhysicalFrame<'_>) -> Result<Self::Value<'a>, String> {
        let maximum = match frame.bitmap {
            Some(Fact::Usable {
                value: (_, maximum),
                ..
            }) => *maximum,
            _ => return Err("decoded DV row indices are unavailable".into()),
        };
        let Some(maximum) = maximum else {
            return Ok(None);
        };
        let rows = frame
            .rows
            .ok_or("qualified physical footer row count is unavailable")?
            .0;
        Ok(Some((maximum, rows)))
    }
}
impl State<'_, BitmapBounds, PhysicalRoot> {
    fn maximum_and_rows(&self) -> Option<(u64, u64)> {
        self.value
    }
}

/// The statistics query owns presence and historical origins before comparing qualified counts.
struct RecordCounts;
impl Provider<PhysicalRoot> for RecordCounts {
    type Value<'a> = Option<(u64, u64)>;
    fn get<'a>(frame: &'a PhysicalFrame<'_>) -> Result<Self::Value<'a>, String> {
        match &frame.count {
            Fact::Usable { value, .. } => {
                let rows = frame
                    .footer
                    .and_then(|f| f.metadata.as_ref())
                    .and_then(|m| u64::try_from(m.file_metadata().num_rows()).ok())
                    .ok_or("valid footer record counts are unavailable")?;
                Ok(Some((*value, rows)))
            }
            Fact::Absent { .. } => Ok(None),
            _ => Err("prepared original statistics record count is unavailable".into()),
        }
    }
    fn anchor<'a>(frame: &'a PhysicalFrame<'_>) -> &'a Node {
        &frame.count_anchor
    }
    fn block(frame: &PhysicalFrame<'_>, _: &Node, run: &mut RuleRun<'_>, reason: String) {
        run.block(
            frame.count_anchor.subject.clone(),
            frame.count.origins(),
            reason,
        );
    }
}
impl State<'_, RecordCounts, PhysicalRoot> {
    fn statistics_and_footer_rows(&self) -> Option<(u64, u64)> {
        self.value
    }
}

fn record_counts() -> &'static dyn Finished<PhysicalRoot> {
    static CHECK: LazyLock<Box<dyn Finished<PhysicalRoot> + Send>> =
        LazyLock::new(|| {
            Box::new(
                visit_action_footers()
                    .with_state(RecordCounts)
                    .assert_file(|state, d| {
                        if let Some((statistics, footer)) = state.statistics_and_footer_rows()
                            && statistics != footer
                        {
                            d.violation_here(concat!("statistics physical record count equals ",
                    "the declared footer record count"),
                    format!("statistics record count {statistics}; footer record count {footer}"));
                        }
                    }),
            )
        });
    CHECK.as_ref()
}

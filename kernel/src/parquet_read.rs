//! Options for exact, single-file Parquet reads.

use std::ops::Range;
use std::sync::Arc;

use roaring::RoaringTreemap;

use crate::cancellation::check_cancelled;
use crate::schema::{DataType, SchemaRef, StructType};
use crate::{
    CancellationTokenRef, FileDataReadResultIterator, FileMeta, KernelError, KernelResult,
    ParquetHandler, PredicateRef, Result,
};

/// Eligible rows in original, zero-based physical file coordinates.
///
/// Engines inspect a selection through [`Self::ranges`], using the file footer's row count.
/// Empty ranges or a keep mask with no set bits keep no rows. An empty exclusion set keeps all
/// rows, as does omitting a selection from [`ParquetReadOptions`]. Result offsets count matching
/// rows and do not change these coordinates.
#[derive(Debug, Clone)]
pub struct FileRowSelection(Selection);

#[derive(Debug, Clone)]
enum Selection {
    Ranges(Arc<[Range<u64>]>),
    KeepMask { bytes: Arc<[u8]>, row_count: u64 },
    Exclusions(Arc<RoaringTreemap>),
}

impl FileRowSelection {
    /// Selects ordered, disjoint half-open ranges.
    /// Returns [`KernelError::MalformedRowSelection`] for reversed or overlapping ranges.
    pub fn from_ranges(ranges: impl IntoIterator<Item = Range<u64>>) -> Result<Self> {
        let ranges: Vec<_> = ranges.into_iter().collect();
        let mut end = 0;
        for range in &ranges {
            if range.start < end || range.start > range.end {
                return Err(KernelError::MalformedRowSelection(
                    "Row ranges must be ordered and disjoint".into(),
                )
                .into());
            }
            end = range.end;
        }
        Ok(Self(Selection::Ranges(ranges.into())))
    }

    /// Selects set bits in a packed mask, with the least significant bit first in each byte.
    ///
    /// The mask must cover exactly `row_count` rows. Unused bits in the last byte must be zero.
    /// The declared count must equal the file's row count when read.
    pub fn from_keep_mask(bytes: Vec<u8>, row_count: u64) -> Result<Self> {
        if bytes.len() as u64 != row_count.div_ceil(8)
            || (!row_count.is_multiple_of(8)
                && bytes
                    .last()
                    .is_some_and(|last| last >> (row_count % 8) != 0))
        {
            return Err(KernelError::MalformedRowSelection(
                "Keep mask length or padding is invalid".into(),
            )
            .into());
        }
        Ok(Self(Selection::KeepMask {
            bytes: bytes.into(),
            row_count,
        }))
    }

    /// Validates this selection against the file's row count without expanding it.
    /// Returns [`KernelError::InvalidSelectionVector`] for ranges or exclusions beyond `row_count`
    /// or a mask with a different row count.
    pub fn validate(&self, row_count: u64) -> KernelResult<()> {
        match &self.0 {
            Selection::Ranges(ranges)
                if ranges.last().is_some_and(|range| range.end > row_count) =>
            {
                Err(KernelError::InvalidSelectionVector(
                    "Row selection exceeds the file row count".into(),
                ))
            }
            Selection::KeepMask {
                row_count: mask_rows,
                ..
            } if *mask_rows != row_count => Err(KernelError::InvalidSelectionVector(format!(
                "Keep mask covers {mask_rows} rows but the file has {row_count}"
            ))),
            Selection::Exclusions(exclusions)
                if exclusions.max().is_some_and(|last| last >= row_count) =>
            {
                Err(KernelError::InvalidSelectionVector(
                    "Excluded row exceeds the file row count".into(),
                ))
            }
            _ => Ok(()),
        }
    }

    /// Iterates eligible ranges without expanding them to row indexes.
    /// Checks file bounds with [`Self::validate`] before constructing the iterator.
    pub fn ranges(
        &self,
        row_count: u64,
    ) -> KernelResult<Box<dyn Iterator<Item = Range<u64>> + Send + '_>> {
        self.validate(row_count)?;
        match &self.0 {
            Selection::Ranges(ranges) => Ok(Box::new(
                ranges.iter().filter(|range| !range.is_empty()).cloned(),
            )),
            Selection::KeepMask { bytes, .. } => {
                let mut position = 0;
                Ok(Box::new(std::iter::from_fn(move || {
                    let keep = |index: u64| bytes[(index / 8) as usize] & (1 << (index % 8)) != 0;
                    while position < row_count && !keep(position) {
                        position += 1;
                    }
                    let start = position;
                    while position < row_count && keep(position) {
                        position += 1;
                    }
                    (start < position).then_some(start..position)
                })))
            }
            Selection::Exclusions(exclusions) => {
                // Treat the end of the file as a final exclusion so we also yield the live tail.
                let mut start = 0;
                let ranges = exclusions.iter().chain([row_count]).filter_map(move |end| {
                    let range = start..end;
                    start = end.saturating_add(1);
                    (!range.is_empty()).then_some(range)
                });
                Ok(Box::new(ranges))
            }
        }
    }

    /// Borrows packed keep-mask bytes and their declared row count, when available.
    /// Bits use the layout described by [`Self::from_keep_mask`]. Use [`Self::validate`] to
    /// check file bounds and [`Self::ranges`] for representation-independent access.
    pub fn as_keep_mask(&self) -> Option<(&[u8], u64)> {
        match &self.0 {
            Selection::KeepMask { bytes, row_count } => Some((bytes, *row_count)),
            _ => None,
        }
    }

    pub(crate) fn from_exclusions(exclusions: RoaringTreemap) -> Self {
        Self(Selection::Exclusions(Arc::new(exclusions)))
    }
}

/// Configures an exact read through [`crate::ParquetHandler::read_parquet_file_with_options`].
///
/// The reader selects physical rows, keeps rows where the predicate is true, skips the
/// requested offset and returns up to the limit. By default it returns every row and every
/// column in the read schema. [`crate::scan::Scan::execute`] does not use these options.
///
/// Built-in Arrow engines support zero output columns but reject empty nested structs.
/// They share the Arrow evaluator's limitations for conditionals, IN and JSON expressions.
/// Schema reconciliation can fail for mismatched field IDs, nested collections or reordered
/// FILE fields.
///
/// With Arrow 59, built-in engines return [`KernelError::Unsupported`] before emitting batches
/// if a file has more than 32,768 row groups and the output or predicate needs row indexes.
/// Arrow 60 does not have this limit.
///
/// # Splitting filtered rows across workers
///
/// Offsets and limits apply to one file. A connector can divide the matches across workers
/// by counting live rows that pass the filter in each file, keeping the snapshot, file order
/// and predicate fixed. It only needs the counts to plan the split.
///
/// For example, files A and B have 70 and 50 matches. Three workers each get 40 matches.
/// The middle worker owns `40..80` in the combined result. It reads A with offset 40 and
/// limit 30, then B with offset 0 and limit 10. For each read it supplies the file's
/// [deletion vector](crate::scan::state::DvInfo::get_file_row_selection) if present and
/// the same filter used for counting. Deleted rows and rejected rows consume neither bound.
///
/// If the connector already knows the physical positions, use [`FileRowSelection`] directly.
/// An empty result cannot tell the caller how many matches an offset skipped.
#[derive(Default, Clone)]
pub struct ParquetReadOptions {
    output_schema: Option<SchemaRef>,
    row_filter: Option<PredicateRef>,
    row_selection: Option<FileRowSelection>,
    result_offset: u64,
    result_limit: Option<u64>,
    cancellation_token: Option<CancellationTokenRef>,
}

impl ParquetReadOptions {
    /// Returns a projection of the read schema in the specified field order.
    ///
    /// Retain each field's nullability and metadata. Structs can be projected recursively.
    /// Other types must match apart from nested field order. An empty top-level schema
    /// returns batches with no columns and the correct row count.
    ///
    /// To project a nested struct, copy its parent field and replace only its children.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use delta_kernel::ParquetReadOptions;
    /// use delta_kernel::schema::{DataType, StructField, StructType};
    ///
    /// let children = StructType::try_new([
    ///     StructField::nullable("payload", DataType::STRING),
    ///     StructField::nullable("unused", DataType::INTEGER),
    /// ])?;
    /// let parent = StructField::not_null("s", children.clone());
    /// let read_schema = StructType::try_new([parent.clone()])?;
    /// let output = StructType::try_new([StructField {
    ///     data_type: children.project_as_struct(&["payload"])?.into(),
    ///     ..parent
    /// }])?;
    /// assert!(!output.field("s").unwrap().is_nullable());
    /// let options = ParquetReadOptions::default().with_output_schema(Arc::new(output));
    /// options.validate(&read_schema)?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn with_output_schema(mut self, schema: SchemaRef) -> Self {
        self.output_schema = Some(schema);
        self
    }

    /// Keeps only rows for which the predicate evaluates to true. False and NULL exclude a row.
    /// References and literal types must agree with the physical read schema. For predicates
    /// on a FILE leaf, built-in Arrow engines read the complete FILE value to validate its locator.
    pub fn with_row_filter(mut self, predicate: PredicateRef) -> Self {
        self.row_filter = Some(predicate);
        self
    }

    /// Restricts eligible rows using original physical file positions.
    pub fn with_row_selection(mut self, selection: FileRowSelection) -> Self {
        self.row_selection = Some(selection);
        self
    }

    /// Skips this many rows after physical selection and exact filtering.
    pub fn with_result_offset(mut self, offset: u64) -> Self {
        self.result_offset = offset;
        self
    }

    /// Returns at most this many rows after selection, filtering, and result offset.
    pub fn with_result_limit(mut self, limit: u64) -> Self {
        self.result_limit = Some(limit);
        self
    }

    /// Applies the [engine cancellation contract](crate::cancellation#engine-operation-contract).
    pub fn with_cancellation_token(mut self, token: CancellationTokenRef) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Returns the output projection, or `None` to return the complete read schema.
    pub fn output_schema(&self) -> Option<&SchemaRef> {
        self.output_schema.as_ref()
    }

    /// Returns the exact predicate, or `None` to retain every eligible row.
    pub fn row_filter(&self) -> Option<&PredicateRef> {
        self.row_filter.as_ref()
    }

    /// Returns the physical selection, or `None` to select the complete file.
    pub fn row_selection(&self) -> Option<&FileRowSelection> {
        self.row_selection.as_ref()
    }

    /// Returns the number of matching rows to skip.
    pub fn result_offset(&self) -> u64 {
        self.result_offset
    }

    /// Returns the maximum number of matching rows to return after the offset.
    pub fn result_limit(&self) -> Option<u64> {
        self.result_limit
    }

    /// Returns this read's cancellation token, when supplied.
    pub fn cancellation_token(&self) -> Option<&CancellationTokenRef> {
        self.cancellation_token.as_ref()
    }

    /// Checks that output fields are a compatible projection and filter references resolve.
    /// Engines must also validate selection bounds before returning data. Predicate support and
    /// type errors may be reported during iteration.
    pub fn validate(&self, read_schema: &StructType) -> KernelResult<()> {
        if let Some(output) = self.output_schema.as_deref() {
            validate_projection(read_schema, output)?;
        }
        if let Some(predicate) = &self.row_filter {
            for column in predicate.references() {
                read_schema.field_at(column)?;
            }
        }
        Ok(())
    }

    pub(crate) fn is_plain(&self) -> bool {
        self.row_filter.is_none()
            && self.row_selection.is_none()
            && self.result_offset == 0
            && self.result_limit.is_none()
            && self.output_schema.is_none()
    }

    pub(crate) fn read_with_legacy_handler(
        self,
        handler: &(impl ParquetHandler + ?Sized),
        file: &FileMeta,
        read_schema: SchemaRef,
    ) -> KernelResult<FileDataReadResultIterator> {
        check_cancelled(self.cancellation_token())?;
        self.validate(&read_schema)?;
        if !self.is_plain() {
            return Err(KernelError::unsupported(
                "Exact Parquet read options are not supported",
            ));
        }
        handler.read_parquet_files_with_cancellation(
            std::slice::from_ref(file),
            read_schema,
            None,
            self.cancellation_token,
        )
    }
}

fn validate_projection(read_schema: &StructType, output_schema: &StructType) -> KernelResult<()> {
    for output in output_schema.fields() {
        let read = read_schema
            .field(output.name())
            .ok_or_else(|| KernelError::missing_column(output.name()))?;
        let compatible = match (read.data_type(), output.data_type()) {
            (DataType::Struct(read), DataType::Struct(output)) => {
                validate_projection(read, output)?;
                true
            }
            (read, output) => read == output,
        };
        if !compatible
            || read.is_nullable() != output.is_nullable()
            || read.metadata() != output.metadata()
        {
            return Err(KernelError::schema(format!(
                "Output field {} is not a compatible read-schema projection",
                output.name()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;
    use crate::schema::{
        ArrayType, ColumnMetadataKey, MapType, MetadataValue, StructField, schema_ref,
    };

    #[rstest]
    #[case::identity(true, 1, "a", true)]
    #[case::nullability(false, 1, "a", false)]
    #[case::field_id(true, 2, "a", false)]
    #[case::metadata(true, 1, "b", false)]
    fn output_projection_preserves_field_attributes(
        #[case] nullable: bool,
        #[case] id: i64,
        #[case] annotation: &str,
        #[case] valid: bool,
        #[values(false, true)] nested: bool,
    ) {
        let schema = |nullable, id, annotation: &str| {
            let field = StructField::new("x", DataType::INTEGER, nullable).with_metadata([
                (
                    ColumnMetadataKey::ParquetFieldId.as_ref(),
                    MetadataValue::Number(id),
                ),
                ("annotation", MetadataValue::String(annotation.into())),
            ]);
            if nested {
                schema_ref! { nullable "s": { (field) } }
            } else {
                schema_ref! { (field) }
            }
        };
        let options =
            ParquetReadOptions::default().with_output_schema(schema(nullable, id, annotation));
        assert_eq!(options.validate(&schema(true, 1, "a")).is_ok(), valid);
    }

    #[rstest]
    fn output_projection_preserves_complete_container_types(
        #[values(
            "struct",
            "array",
            "map",
            "map_key",
            "nested_array",
            "array_map",
            "map_array"
        )]
        container: &str,
        #[values("identity", "subset", "reorder")] projection: &str,
    ) {
        // GIVEN: The same pair of fields appears directly in a struct or inside a collection.
        let children = schema_ref! { nullable "a": INTEGER, nullable "b": STRING };
        let projected = match projection {
            "subset" => children.project(&["b"]).unwrap(),
            "reorder" => children.project(&["b", "a"]).unwrap(),
            _ => children.clone(),
        };
        let wrap = |children: &SchemaRef| {
            let child_type = DataType::from(children.as_ref().clone());
            let data_type = match container {
                "array" => DataType::from(ArrayType::new(child_type, true)),
                "map" => DataType::from(MapType::new(DataType::STRING, child_type, true)),
                "map_key" => DataType::from(MapType::new(child_type, DataType::STRING, true)),
                "nested_array" => {
                    DataType::from(ArrayType::new(ArrayType::new(child_type, true), true))
                }
                "array_map" => DataType::from(ArrayType::new(
                    MapType::new(DataType::STRING, child_type, true),
                    true,
                )),
                "map_array" => DataType::from(MapType::new(
                    DataType::STRING,
                    ArrayType::new(child_type, true),
                    true,
                )),
                _ => child_type,
            };
            Arc::new(StructType::try_new([StructField::nullable("value", data_type)]).unwrap())
        };
        // WHEN: Validate a projection that may reorder or drop a field.
        let result = ParquetReadOptions::default()
            .with_output_schema(wrap(&projected))
            .validate(&wrap(&children));
        // THEN: Only direct struct children may be dropped.
        assert_eq!(
            result.is_ok(),
            container == "struct" || projection != "subset"
        );
    }

    #[rstest]
    #[case::separated_runs(vec![0b10001001, 0b00000101], 11, vec![0..1, 3..4, 7..9, 10..11])]
    #[case::no_kept_rows(vec![0, 0], 11, vec![])]
    #[case::empty_file(vec![], 0, vec![])]
    fn packed_mask_ranges(
        #[case] bytes: Vec<u8>,
        #[case] row_count: u64,
        #[case] expected: Vec<Range<u64>>,
    ) {
        let selection = FileRowSelection::from_keep_mask(bytes, row_count).unwrap();
        assert_eq!(
            selection.ranges(row_count).unwrap().collect::<Vec<_>>(),
            expected
        );
    }

    #[rstest]
    #[case::range(FileRowSelection::from_ranges(std::iter::once(0..13)).unwrap())]
    #[case::excluded(FileRowSelection::from_exclusions(RoaringTreemap::from_iter([12])))]
    #[case::short_mask(FileRowSelection::from_keep_mask(vec![0], 8).unwrap())]
    #[case::long_mask(FileRowSelection::from_keep_mask(vec![0, 0], 16).unwrap())]
    fn selections_reject_invalid_bounds(#[case] selection: FileRowSelection) {
        let error = selection.validate(12).unwrap_err();
        assert!(matches!(
            error.without_backtrace(),
            KernelError::InvalidSelectionVector(_)
        ));
    }

    #[rstest]
    #[case::overlap(FileRowSelection::from_ranges([4..8, 7..9]))]
    #[case::padding(FileRowSelection::from_keep_mask(vec![255], 7))]
    #[case::length(FileRowSelection::from_keep_mask(vec![], 1))]
    fn selections_reject_invalid_ranges_and_masks(#[case] result: Result<FileRowSelection>) {
        let crate::Error::Kernel(error) = result.unwrap_err() else {
            panic!("Expected a kernel error");
        };
        assert!(matches!(
            error.without_backtrace(),
            KernelError::MalformedRowSelection(_)
        ));
    }

    #[test]
    fn exclusions_preserve_live_tail() {
        let selection = FileRowSelection::from_exclusions(RoaringTreemap::from_iter([0, 1, 4]));
        assert_eq!(
            selection.ranges(10).unwrap().collect::<Vec<_>>(),
            vec![2..4, 5..10]
        );
        assert!(
            FileRowSelection::from_exclusions(RoaringTreemap::new())
                .ranges(0)
                .unwrap()
                .next()
                .is_none()
        );
    }
}

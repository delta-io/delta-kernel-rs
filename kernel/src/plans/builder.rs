//! Fluent builder for declarative [`Plan`]s: a source, chained transforms, then
//! [`PlanBuilder::build`] / [`PlanBuilder::build_opt`]. Each transform consumes `self` and returns
//! a new builder; clone a builder (cheap) to feed it into more than one transform. Validating
//! methods return [`KernelResult`] and surface errors at the call site.
//!
//! A source with no rows (e.g. a scan over no files) is the *absent* relation. The builder treats
//! it as dead code: transforms validate as usual but propagate absence, eliminating the parts of
//! the plan that cannot contribute rows (a union drops absent arms, an anti-join with an absent
//! build forwards its probe, etc.). [`build`](PlanBuilder::build) collapses the plan to its
//! minimal correct shape, emitting a single empty [`Values`] node when the whole relation is
//! absent, so it always yields a runnable plan; [`build_opt`](PlanBuilder::build_opt) yields
//! `None` for it.
//!
//! ```
//! use std::sync::Arc;
//! use delta_kernel::PlanBuilder;
//! use delta_kernel::expressions::col;
//! use delta_kernel::plans::ir::nodes::Operator;
//! use delta_kernel::schema::{DataType, StructField, StructType};
//!
//! let schema = Arc::new(StructType::try_new([StructField::not_null("id", DataType::INTEGER)])?);
//!
//! // A source with no rows is the *absent* relation: it produces no rows, so the builder
//! // eliminates it as dead code, collapsing the plan to its minimal correct shape. Downstream
//! // transforms still validate and chain exactly as they would over a populated source.
//! let scan = PlanBuilder::values(schema, vec![])?
//!     .filter(col!("id").is_not_null())?;
//!
//! // `build_opt` reports the eliminated plan as `None` ...
//! assert!(scan.clone().build_opt()?.is_none());
//! // ... while `build` keeps the plan runnable, replacing the absent relation with a single
//! // empty `Values` node.
//! let plan = scan.build()?;
//! let [node] = plan.nodes.as_slice() else { panic!("expected one node") };
//! assert!(matches!(&node.op, Operator::Values(values) if values.rows.is_empty()));
//! # Ok::<(), delta_kernel::KernelError>(())
//! ```

use std::collections::HashMap;
use std::sync::Arc;

use delta_kernel_derive::internal_api;
use url::Url;

use super::ir::nodes::{
    Aggregate, AggregateBuilder, DynamicScan, FILE_META_SCHEMA, FileType, Filter, InnerJoin,
    JoinKey, LIST_FILES_SCHEMA, ListFiles, Operator, PrefixSum, Project, RelationRef, ScanFile,
    ScanJson, ScanParquet, SemiJoin, UnionAll, Values, WriteJson, WriteMultiFileParquet,
    WriteParquet, derive_write_output_schema, validate_base_url,
};
use super::ir::plan::{Plan, PlanNode};
use crate::expressions::{
    ColumnName, Expression, ExpressionRef, PredicateRef, Scalar, StructData, col,
};
use crate::schema::{DataType, SchemaRef, StructField, ToSchema};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::utils::CollectInto;
use crate::{KernelError, KernelResult};

/// One node of a plan DAG: an operator, its inputs, and its output schema. Node identity is the
/// `Arc`'s address ([`PlanBuilder::build`] dedups shared subgraphs by pointer). Inputs are always
/// present nodes -- combinators drop or forward an absent input.
#[derive(Debug)]
struct BuilderNode {
    op: Operator,
    inputs: Vec<BuilderNodeRef>,
    schema: SchemaRef,
}

type BuilderNodeRef = Arc<BuilderNode>;

/// A present node, or the *absent* (uninhabited) relation, which still carries its output schema.
#[derive(Clone, Debug)]
enum PlanBuilderRoot {
    Present(BuilderNodeRef),
    Absent(SchemaRef),
}

/// A [`Plan`] under construction. See the module docs.
#[derive(Clone, Debug)]
#[must_use]
pub struct PlanBuilder(PlanBuilderRoot);

impl PlanBuilder {
    /// A present relation applying `op` (output `schema`) over `inputs`.
    fn present(schema: SchemaRef, op: impl Into<Operator>, inputs: Vec<BuilderNodeRef>) -> Self {
        PlanBuilder(PlanBuilderRoot::Present(Arc::new(BuilderNode {
            op: op.into(),
            inputs,
            schema,
        })))
    }

    /// The uninhabited relation over `schema`.
    fn absent(schema: SchemaRef) -> Self {
        PlanBuilder(PlanBuilderRoot::Absent(schema))
    }

    /// The output schema of this relation -- carried whether present or absent.
    pub(crate) fn schema(&self) -> &SchemaRef {
        match &self.0 {
            PlanBuilderRoot::Present(node) => &node.schema,
            PlanBuilderRoot::Absent(schema) => schema,
        }
    }

    /// Apply a single-input transform: wrap `op` (output `schema`) over a present input, or stay
    /// absent. Callers validate against [`Self::schema`] first.
    fn unary_op_or_absent(self, schema: SchemaRef, op: impl Into<Operator>) -> Self {
        match self.0 {
            PlanBuilderRoot::Present(node) => Self::present(schema, op, vec![node]),
            PlanBuilderRoot::Absent(_) => Self::absent(schema),
        }
    }

    /// A Parquet scan source over `files` producing rows matching `schema`.
    ///
    /// `file_constant_columns` names the per-file-constant output columns (see [`ScanParquet`]);
    /// pass `&[]` when there are none. An empty `files` yields the absent relation.
    ///
    /// Produces an error when any file's constant count differs from `file_constant_columns`'s
    /// length, or a `file_constant_columns` entry is absent from `schema`.
    pub fn scan_parquet(
        files: impl IntoIterator<Item = impl Into<ScanFile>>,
        file_constant_columns: &[&str],
        schema: impl Into<SchemaRef>,
    ) -> KernelResult<Self> {
        Self::scan_source(FileType::Parquet, files, file_constant_columns, schema)
    }

    /// A newline-delimited JSON scan source over `files` producing rows matching `schema`. See
    /// [`ScanJson`]. Exhibits same behaviour as [`Self::scan_parquet`].
    pub fn scan_json(
        files: impl IntoIterator<Item = impl Into<ScanFile>>,
        file_constant_columns: &[&str],
        schema: impl Into<SchemaRef>,
    ) -> KernelResult<Self> {
        Self::scan_source(FileType::Json, files, file_constant_columns, schema)
    }

    /// Recursively lists files beneath a table-root directory URL.
    ///
    /// The engine performs the listing and emits the fixed [`LIST_FILES_SCHEMA`]. The root URL must
    /// be hierarchical and end in `/`. The source is present even when the directory is empty; its
    /// executor returns zero rows in that case.
    pub fn list_files(base_url: Url) -> KernelResult<Self> {
        if base_url.cannot_be_a_base()
            || !base_url.path().ends_with('/')
            || base_url.query().is_some()
            || base_url.fragment().is_some()
        {
            return Err(KernelError::generic(
                "list_files base_url must be a hierarchical directory URL ending in `/`",
            ));
        }
        let schema = Arc::clone(&LIST_FILES_SCHEMA);
        Ok(Self::present(
            Arc::clone(&schema),
            Operator::ListFiles(ListFiles { base_url, schema }),
            vec![],
        ))
    }

    /// Shared body of [`Self::scan_parquet`] / [`Self::scan_json`]. Normalizes and validates the
    /// inputs, then yields the absent relation for an empty file set, else the scan source node for
    /// `file_type`.
    fn scan_source(
        file_type: FileType,
        files: impl IntoIterator<Item = impl Into<ScanFile>>,
        file_constant_columns: &[&str],
        schema: impl Into<SchemaRef>,
    ) -> KernelResult<Self> {
        let schema = schema.into();
        let files = Vec::from_iter(files.into_iter().map(Into::into));
        let cols = Vec::from_iter(file_constant_columns.iter().map(|&c| c.to_string()));
        for (i, file) in files.iter().enumerate() {
            if file.file_constants.len() != cols.len() {
                return Err(KernelError::generic(format!(
                    "scan: file {i} has {} constant value(s) {:?} for {} file-constant column(s) {:?}",
                    file.file_constants.len(),
                    file.file_constants,
                    cols.len(),
                    cols,
                )));
            }
        }
        check_file_constant_columns(&schema, &cols, "scan file_constant_columns")?;
        if files.is_empty() {
            return Ok(Self::absent(schema));
        }
        let file_constant_columns = cols;
        let op = match file_type {
            FileType::Parquet => Operator::from(ScanParquet {
                files,
                file_constant_columns,
                schema: Arc::clone(&schema),
            }),
            FileType::Json => Operator::from(ScanJson {
                files,
                file_constant_columns,
                schema: Arc::clone(&schema),
            }),
        };
        Ok(Self::present(schema, op, vec![]))
    }

    /// Inline literal rows. See [`Values`] for the row encoding. Empty `rows` yields the absent
    /// relation.
    ///
    /// Produces an error when any row's width differs from `schema`'s top-level field count.
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([StructField::not_null("id", DataType::INTEGER)])?);
    /// let plan = PlanBuilder::values(schema, vec![vec![1.into()], vec![2.into()]])?.build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn values(schema: impl Into<SchemaRef>, rows: Vec<Vec<Scalar>>) -> KernelResult<Self> {
        let schema = schema.into();
        let width = schema.fields().count();
        for (i, row) in rows.iter().enumerate() {
            if row.len() != width {
                return Err(KernelError::generic(format!(
                    "values: row {i} has {} value(s) {row:?} but schema has {width} field(s) {:?}",
                    row.len(),
                    Vec::from_iter(schema.fields().map(|f| f.name())),
                )));
            }
        }
        Ok(Values::new(schema, rows).into())
    }

    /// Infallible sibling of [`Self::values`] containing rows of `T` converted to scalar data.
    ///
    /// Schema is [`ToSchema::to_schema`] for `T`. Each row converts via [`Into<StructData>`] and is
    /// peeled into top-level field scalars (nested fields remain [`Scalar::Struct`]); see
    /// [`Values`]'s [`FromIterator`]. Empty `rows` yields the absent relation.
    ///
    /// # Example
    /// ```
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::Scalar;
    /// # use delta_kernel::plans::ir::nodes::Operator;
    /// # use delta_kernel_derive::{IntoStructData, ToSchema};
    /// #
    /// #[derive(ToSchema, IntoStructData)]
    /// struct Row {
    ///     id: i32,
    /// }
    ///
    /// let plan = PlanBuilder::values_from([Row { id: 1 }, Row { id: 2 }]).build()?;
    /// let Operator::Values(values) = &plan.nodes[0].op else { panic!("expected Values") };
    /// assert_eq!(
    ///     values.rows,
    ///     vec![vec![Scalar::Integer(1)], vec![Scalar::Integer(2)]],
    /// );
    /// assert!(PlanBuilder::values_from(std::iter::empty::<Row>())
    ///     .build_opt()?
    ///     .is_none());
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    #[internal_api]
    pub(crate) fn values_from<T>(rows: impl IntoIterator<Item = T>) -> Self
    where
        T: Into<StructData> + ToSchema,
    {
        Values::from_iter(rows).into()
    }

    /// A source reading all rows of a relation the engine previously retained, identified by
    /// `relation_ref`. Output schema is the handle's schema. See [`Operator::RelationSource`] and
    /// [`RelationRef`].
    ///
    /// Unlike an empty file scan or empty `Values`, a `RelationSource` is never treated as the
    /// absent relation: kernel cannot know whether the retained relation holds any rows, so it
    /// always builds a present source node.
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::{KernelResult, PlanBuilder};
    /// # use delta_kernel::expressions::col;
    /// # use delta_kernel::plans::PlanExecutor;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// # fn build_plan(executor: &dyn PlanExecutor) -> KernelResult<()> {
    /// let schema = Arc::new(StructType::try_new([
    ///     StructField::not_null("id", DataType::INTEGER),
    /// ])?);
    /// let source = PlanBuilder::values(schema, vec![vec![1i32.into()]])?.build()?;
    /// let relation_ref = executor.execute_and_retain("example", source)?;
    /// let plan = PlanBuilder::relation_source(relation_ref)
    ///     .filter(col!("id").is_not_null())?
    ///     .build()?;
    /// # let _ = plan;
    /// # Ok(())
    /// # }
    /// ```
    pub fn relation_source(relation_ref: RelationRef) -> Self {
        let schema = Arc::clone(relation_ref.schema());
        Self::present(schema, relation_ref, vec![])
    }

    /// Writes `inputs` to one newline-delimited JSON file with the supplied configuration.
    ///
    /// Every input must have the first input's schema, including the order of fields at every
    /// nesting level; that schema becomes the write schema. Absent inputs are dropped; no
    /// remaining inputs is an error. Returns one row of [`FILE_META_SCHEMA`] followed by the
    /// named statistics. Missing operands and duplicate output names are errors.
    /// See [`WriteJson`] for the execution contract.
    pub fn write_json(
        inputs: impl IntoIterator<Item = PlanBuilder>,
        mut write: WriteJson,
    ) -> KernelResult<Self> {
        let mut inputs = inputs.into_iter().peekable();
        let Some(schema) = inputs.peek().map(|input| input.schema().clone()) else {
            return Err(KernelError::generic(
                "WriteJson requires at least one input",
            ));
        };
        let inputs = validate_write_inputs(inputs, &schema, "WriteJson")?;
        let Some((first, remaining)) = inputs.split_first() else {
            return Err(KernelError::generic(
                "WriteJson requires at least one input row",
            ));
        };
        write.write_schema = schema;
        write.output_schema = derive_write_output_schema(
            &first.schema,
            remaining.iter().map(|input| &input.schema),
            &write.stats_agg,
            &FILE_META_SCHEMA,
        )?;
        Ok(Self::present(write.output_schema.clone(), write, inputs))
    }

    /// Writes `inputs` to one Parquet file with the supplied configuration.
    ///
    /// The write schema must match every input column, but may supply different file metadata.
    /// Absent inputs are dropped; no remaining inputs is an error. Returns one row of
    /// [`FILE_META_SCHEMA`] followed by the named statistics. Missing operands, inconsistent
    /// statistics schemas, and duplicate output names are errors. See [`WriteParquet`] for the
    /// execution contract.
    pub fn write_parquet(
        inputs: impl IntoIterator<Item = PlanBuilder>,
        mut write: WriteParquet,
    ) -> KernelResult<Self> {
        if write.write_schema.num_fields() == 0 {
            return Err(KernelError::schema(
                "WriteParquet requires at least one field",
            ));
        }
        let present = validate_write_inputs(inputs, &write.write_schema, "WriteParquet")?;
        let Some((first, remaining)) = present.split_first() else {
            return Err(KernelError::generic(
                "WriteParquet requires at least one input row",
            ));
        };
        write.output_schema = derive_write_output_schema(
            &first.schema,
            remaining.iter().map(|input| &input.schema),
            &write.stats_agg,
            &FILE_META_SCHEMA,
        )?;
        Ok(Self::present(write.output_schema.clone(), write, present))
    }

    /// Writes engine-sized Parquet files with file metadata and per-file statistics.
    /// Requires at least one present input. Inputs that execute zero rows produce no files or
    /// output rows.
    /// The write schema must match every input column, with metadata as in
    /// [`Self::write_parquet`]. See [`WriteMultiFileParquet`] for naming and execution
    /// requirements.
    pub fn write_multi_file_parquet(
        inputs: impl IntoIterator<Item = PlanBuilder>,
        mut write: WriteMultiFileParquet,
    ) -> crate::Result<Self> {
        validate_base_url(&write.base_url)?;
        if write.write_schema.num_fields() == 0 {
            return Err(
                KernelError::schema("WriteMultiFileParquet requires at least one field").into(),
            );
        }
        let inputs = validate_write_inputs(inputs, &write.write_schema, "WriteMultiFileParquet")?;
        let Some((first, remaining)) = inputs.split_first() else {
            return Err(KernelError::generic(
                "WriteMultiFileParquet requires at least one present input",
            )
            .into());
        };
        write.output_schema = derive_write_output_schema(
            &first.schema,
            remaining.iter().map(|input| &input.schema),
            &write.stats_agg,
            &FILE_META_SCHEMA,
        )?;
        Ok(Self::present(write.output_schema.clone(), write, inputs))
    }

    /// Keep rows where `predicate` holds. Output schema is unchanged. See [`Filter`].
    ///
    /// Produces an error when `predicate` references a column absent from the input schema.
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::col;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([StructField::not_null("id", DataType::INTEGER)])?);
    /// let plan = PlanBuilder::values(schema, vec![vec![1.into()], vec![2.into()]])?
    ///     .filter(col!("id").is_not_null())?
    ///     .build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn filter(self, predicate: impl Into<PredicateRef>) -> KernelResult<Self> {
        let predicate = predicate.into();
        check_columns_resolve(self.schema(), predicate.references(), "filter")?;
        let schema = Arc::clone(self.schema());
        Ok(self.unary_op_or_absent(schema, Filter { predicate }))
    }

    /// Project `self` through `expr` into rows of the caller-declared `schema`. `expr` must be a
    /// struct constructor / patch matching `schema`. See [`Project`].
    ///
    /// Produces an error when `expr` references a column absent from the input schema. References
    /// inside a `StructPatch` are validated by [`ProjectionStructPatchBuilder`] when the patch is
    ///
    /// [`ProjectionStructPatchBuilder`]: crate::struct_patch::ProjectionStructPatchBuilder
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::{col, Expression};
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let input = Arc::new(StructType::try_new([
    ///     StructField::not_null("id", DataType::INTEGER),
    ///     StructField::nullable("name", DataType::STRING),
    /// ])?);
    /// let out = Arc::new(StructType::try_new([StructField::not_null("id", DataType::INTEGER)])?);
    /// // Keep only `id`.
    /// let plan = PlanBuilder::values(input, vec![vec![1.into(), "a".into()]])?
    ///     .project(Expression::struct_from([col!("id")]), out)?
    ///     .build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn project(
        self,
        expr: impl Into<ExpressionRef>,
        schema: impl Into<SchemaRef>,
    ) -> KernelResult<Self> {
        let schema = schema.into();
        let expr = expr.into();
        check_columns_resolve(self.schema(), expr.references(), "project")?;
        Ok(self.unary_op_or_absent(Arc::clone(&schema), Project { expr, schema }))
    }

    /// Project `self` by editing its columns. `edit` receives a [`ProjectionStructPatchBuilder`]
    /// rooted at `self`'s schema and records field edits (replace/drop/append); the lowered patch
    /// and the resulting output schema feed the [`Project`] node together. See [`Project`].
    ///
    /// Produces an error when the patch fails to build -- e.g. a replaced or dropped field is
    /// absent from the input schema, or a nested path does not resolve.
    pub fn project_patch(
        self,
        patch: impl FnOnce(ProjectionStructPatchBuilder<'_>) -> ProjectionStructPatchBuilder<'_>,
    ) -> KernelResult<Self> {
        let (out, expr) = patch(ProjectionStructPatchBuilder::new(self.schema())).build()?;
        match expr.as_ref() {
            Expression::StructPatch(patch) if patch.is_empty() && patch.input_path().is_none() => {
                Ok(self)
            }
            _ => self.project(expr, out),
        }
    }

    /// Read data files named by `self`'s rows. Output schema is `dynamic_scan.schema`. See
    /// [`DynamicScan`].
    ///
    /// Applies [`DynamicScan::validate_input`]'s validation against `self`'s schema.
    pub fn dynamic_scan(self, dynamic_scan: DynamicScan) -> KernelResult<Self> {
        dynamic_scan.validate_input(self.schema())?;
        let schema = Arc::clone(&dynamic_scan.schema);
        Ok(self.unary_op_or_absent(schema, dynamic_scan))
    }

    /// Aggregate `self` into `aggregate` (build one with [`Aggregate::group_by`]). The output
    /// schema is the group keys followed by the aggregate columns. See [`Aggregate`].
    ///
    /// Over an absent input the result is group-arity dependent: a **grouped** aggregate yields
    /// zero groups and so is absent; a **global** aggregate (no group keys) still yields one row,
    /// so it aggregates an empty [`Values`] input and lets the engine produce that row.
    ///
    /// Produces an error when building `aggregate` fails: a group key or an aggregate's operand
    /// column is absent from its input schema, or two output columns would share a name.
    pub fn aggregate(
        self,
        aggregate: impl TryInto<Aggregate, Error = KernelError>,
    ) -> KernelResult<Self> {
        let aggregate = aggregate.try_into()?;
        let schema = Arc::clone(&aggregate.schema);
        match self.0 {
            PlanBuilderRoot::Present(node) => Ok(Self::present(schema, aggregate, vec![node])),
            // A grouped aggregate over the empty relation has zero groups, hence absent.
            PlanBuilderRoot::Absent(_) if !aggregate.group_by.is_empty() => {
                Ok(Self::absent(schema))
            }
            // A global aggregate always emits one row, even over no input: aggregate an empty
            // Values relation and let the engine produce that row.
            PlanBuilderRoot::Absent(input_schema) => {
                let input = Self::present(
                    Arc::clone(&input_schema),
                    Values::new(input_schema, vec![]),
                    vec![],
                );
                Ok(input.unary_op_or_absent(schema, aggregate))
            }
        }
    }

    /// Aggregate `self`, grouped by `keys`. `aggs` receives an [`AggregateBuilder`] rooted at
    /// `self`'s schema and adds the aggregate columns (see e.g. [`AggregateBuilder::max`]).
    ///
    /// Mirrors [`Self::aggregate`] but spares the caller from naming the input schema, just as
    /// [`Self::project_patch`] does for [`Self::project`]. See [`Aggregate`].
    ///
    /// Produces an error under the same conditions as [`Self::aggregate`].
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::column_name;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([
    ///     StructField::not_null("id", DataType::INTEGER),
    ///     StructField::nullable("version", DataType::LONG),
    /// ])?);
    /// // Latest `version` per `id`.
    /// let plan = PlanBuilder::values(schema, vec![vec![1.into(), 7i64.into()]])?
    ///     .aggregate_by([column_name!("id")], |a| a.max(column_name!("version")))?
    ///     .build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn aggregate_by(
        self,
        keys: impl CollectInto<Vec<ColumnName>>,
        aggs: impl FnOnce(AggregateBuilder) -> AggregateBuilder,
    ) -> KernelResult<Self> {
        let builder = Aggregate::group_by(Arc::clone(self.schema()), keys);
        self.aggregate(aggs(builder))
    }

    /// Aggregate `self` without grouping. `aggs` receives an [`AggregateBuilder`] rooted at
    /// `self`'s schema and adds aggregate columns (see e.g. [`AggregateBuilder::max`]).
    ///
    /// Mirrors [`Self::aggregate`] but infers the input schema and uses
    /// [`Aggregate::ungrouped`] as the builder root.
    ///
    /// Produces an error under the same conditions as [`Self::aggregate`].
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::column_name;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([
    ///     StructField::not_null("id", DataType::INTEGER),
    ///     StructField::nullable("version", DataType::LONG),
    /// ])?);
    /// // Latest version across all rows.
    /// let plan = PlanBuilder::values(schema, vec![vec![1.into(), 7i64.into()]])?
    ///     .aggregate_ungrouped(|a| a.max(column_name!("version")))?
    ///     .build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn aggregate_ungrouped(
        self,
        aggs: impl FnOnce(AggregateBuilder) -> AggregateBuilder,
    ) -> KernelResult<Self> {
        let builder = Aggregate::ungrouped(Arc::clone(self.schema()));
        self.aggregate(aggs(builder))
    }

    /// Append exclusive prefixes of `input` as a new LONG column named `output`, starting at
    /// `start` (`0` if `None`). See [`PrefixSum`].
    ///
    /// Over an absent input the result stays absent (with the prefix-sum output schema).
    ///
    /// # Errors
    ///
    /// Returns an error under the same conditions as [`PrefixSum::try_new`].
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::column_name;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([
    ///     StructField::not_null("path", DataType::STRING),
    ///     StructField::not_null("numRecords", DataType::LONG),
    /// ])?);
    /// let plan = PlanBuilder::values(
    ///     schema,
    ///     vec![vec!["a".into(), 10i64.into()], vec!["b".into(), 5i64.into()]],
    /// )?
    /// .prefix_sum(column_name!("numRecords"), "offset", None)?
    /// .build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn prefix_sum(
        self,
        input: impl Into<ColumnName>,
        output: impl Into<String>,
        start: Option<i64>,
    ) -> KernelResult<Self> {
        let prefix_sum =
            PrefixSum::try_new(self.schema(), input, output)?.with_start(start.unwrap_or_default());
        let schema = Arc::clone(&prefix_sum.schema);
        Ok(self.unary_op_or_absent(schema, prefix_sum))
    }

    /// Semi join: emit the `self` (probe) rows that have a match in `build` on the join keys.
    /// Output schema mirrors `self`. Inputs are recorded as `[probe, build]`. See [`SemiJoin`].
    ///
    /// Keys are columns (e.g. [`column_name!`](crate::expressions::column_name)), matched pairwise.
    ///
    /// Produces an error when the probe and build key counts differ, or a key pair does not form a
    /// valid [`JoinKey`] (see [`JoinKey::try_new`]).
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::column_name;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([StructField::not_null("id", DataType::INTEGER)])?);
    /// let probe = PlanBuilder::values(Arc::clone(&schema), vec![vec![1.into()], vec![2.into()]])?;
    /// let allow = PlanBuilder::values(schema, vec![vec![2.into()]])?;
    /// // Probe rows whose `id` appears in `allow`.
    /// let plan = probe.semi_join(allow, [column_name!("id")], [column_name!("id")])?.build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn semi_join(
        self,
        build: PlanBuilder,
        probe_keys: impl IntoIterator<Item = ColumnName>,
        build_keys: impl IntoIterator<Item = ColumnName>,
    ) -> KernelResult<Self> {
        self.semi_join_impl(build, false, probe_keys, build_keys)
    }

    /// Anti join: emit the `self` (probe) rows that have *no* match in `build` on the join keys.
    /// An inverted [`SemiJoin`]; otherwise as [`Self::semi_join`].
    pub fn anti_join(
        self,
        build: PlanBuilder,
        probe_keys: impl IntoIterator<Item = ColumnName>,
        build_keys: impl IntoIterator<Item = ColumnName>,
    ) -> KernelResult<Self> {
        self.semi_join_impl(build, true, probe_keys, build_keys)
    }

    fn semi_join_impl(
        self,
        build: PlanBuilder,
        inverted: bool,
        probe_keys: impl IntoIterator<Item = ColumnName>,
        build_keys: impl IntoIterator<Item = ColumnName>,
    ) -> KernelResult<Self> {
        let probe_keys = Vec::from_iter(probe_keys);
        let build_keys = Vec::from_iter(build_keys);
        // Resolve the keys first so a missing column names its side and lists that side's schema;
        // `JoinKey::try_new_from_pairs` then checks the key counts and types.
        check_columns_resolve(self.schema(), &probe_keys, "join probe")?;
        check_columns_resolve(build.schema(), &build_keys, "join build")?;
        let keys =
            JoinKey::try_new_from_pairs(probe_keys, build_keys, self.schema(), build.schema())?;
        // An uninhabited probe always produces an uninhabited result; forward it unchanged.
        let PlanBuilderRoot::Present(probe) = self.0 else {
            return Ok(self);
        };
        let build = match build.0 {
            PlanBuilderRoot::Present(build) => build,
            // An absent build side matches nothing, so an anti-join forwards an unfiltered
            // probe side while a semi-join is uninhabited.
            PlanBuilderRoot::Absent(_) if inverted => {
                return Ok(PlanBuilder(PlanBuilderRoot::Present(probe)));
            }
            PlanBuilderRoot::Absent(_) => return Ok(Self::absent(Arc::clone(&probe.schema))),
        };
        let node = SemiJoin { inverted, keys };
        let schema = Arc::clone(&probe.schema);
        Ok(Self::present(schema, node, vec![probe, build]))
    }

    /// Inner join: emit one row per key present in both `self` (probe) and `build`, holding the
    /// probe columns followed by the build columns. Inputs are recorded as `[probe, build]`. See
    /// [`InnerJoin`] for the unique-key contract and NULL key semantics.
    ///
    /// Joining with an absent input yields an absent result with the joined schema.
    ///
    /// # Errors
    ///
    /// Returns an error under the same conditions as [`InnerJoin::try_new`].
    ///
    /// # Example
    /// ```
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::expressions::column_name;
    /// # use delta_kernel::schema::schema_ref;
    /// let files = schema_ref! { not_null "path": STRING, not_null "size": LONG };
    /// let dvs = schema_ref! { not_null "file": STRING, nullable "dv": STRING };
    /// let files = PlanBuilder::values(files, vec![vec!["a".into(), 10i64.into()]])?;
    /// let dvs = PlanBuilder::values(dvs, vec![vec!["a".into(), "x".into()]])?;
    /// let plan = files
    ///     .inner_join(dvs, [column_name!("path")], [column_name!("file")])?
    ///     .build()?;
    /// let names = Vec::from_iter(plan.schema.fields().map(|field| field.name().as_str()));
    /// assert_eq!(names, ["path", "size", "file", "dv"]);
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn inner_join(
        self,
        build: PlanBuilder,
        probe_keys: impl IntoIterator<Item = ColumnName>,
        build_keys: impl IntoIterator<Item = ColumnName>,
    ) -> KernelResult<Self> {
        let probe_keys = Vec::from_iter(probe_keys);
        let build_keys = Vec::from_iter(build_keys);
        check_columns_resolve(self.schema(), &probe_keys, "inner join probe")?;
        check_columns_resolve(build.schema(), &build_keys, "inner join build")?;
        let join = InnerJoin::try_new(self.schema(), build.schema(), probe_keys, build_keys)?;
        let schema = Arc::clone(&join.schema);
        match (self.0, build.0) {
            (PlanBuilderRoot::Present(probe), PlanBuilderRoot::Present(build)) => {
                Ok(Self::present(schema, join, vec![probe, build]))
            }
            _ => Ok(Self::absent(schema)),
        }
    }

    /// Unordered bag union of `inputs` into a [`UnionAll`]. All inputs must share the same schema;
    /// absent inputs are dropped, and a lone present input is forwarded unchanged.
    ///
    /// Produces an error when `inputs` is empty, or two inputs have differing schemas.
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use delta_kernel::PlanBuilder;
    /// # use delta_kernel::schema::{DataType, StructField, StructType};
    /// let schema = Arc::new(StructType::try_new([StructField::not_null("id", DataType::INTEGER)])?);
    /// let a = PlanBuilder::values(Arc::clone(&schema), vec![vec![1.into()]])?;
    /// let b = PlanBuilder::values(schema, vec![vec![2.into()]])?;
    /// let plan = PlanBuilder::union_all([a, b])?.build()?;
    /// # Ok::<(), delta_kernel::KernelError>(())
    /// ```
    pub fn union_all(inputs: impl IntoIterator<Item = PlanBuilder>) -> KernelResult<Self> {
        let inputs = Vec::from_iter(inputs);
        let Some(schema) = inputs.first().map(|b| Arc::clone(b.schema())) else {
            return Err(KernelError::generic(
                "union_all: requires at least one input",
            ));
        };
        if let Some(i) = inputs.iter().position(|b| b.schema() != &schema) {
            return Err(KernelError::generic(format!(
                "union_all: input {i} has a schema differing from input 0: {:?} vs {:?}",
                inputs[i].schema(),
                schema,
            )));
        }
        let mut present = Vec::from_iter(inputs.into_iter().filter_map(|b| match b.0 {
            PlanBuilderRoot::Present(node) => Some(node),
            PlanBuilderRoot::Absent(_) => None,
        }));
        Ok(match present.len() {
            0 => Self::absent(schema),
            1 => PlanBuilder(PlanBuilderRoot::Present(present.swap_remove(0))),
            _ => Self::present(schema, UnionAll, present),
        })
    }

    /// Linearize the DAG reachable from `self` into a [`Plan`]. An absent relation builds to a
    /// single empty [`Values`] node carrying its schema, so the result is always a runnable plan.
    pub fn build(&self) -> KernelResult<Plan> {
        Ok(match &self.0 {
            PlanBuilderRoot::Present(root) => Self::build_plan(root),
            PlanBuilderRoot::Absent(schema) => Plan {
                schema: Arc::clone(schema),
                nodes: vec![PlanNode::new(
                    Values::new(Arc::clone(schema), vec![]),
                    vec![],
                )],
            },
        })
    }

    /// Like [`Self::build`], but yields `None` for an absent relation instead of an empty plan.
    pub fn build_opt(&self) -> KernelResult<Option<Plan>> {
        Ok(match &self.0 {
            PlanBuilderRoot::Present(root) => Some(Self::build_plan(root)),
            PlanBuilderRoot::Absent(_) => None,
        })
    }

    /// Aligns writer metadata with [`FileMeta`](crate::FileMeta)'s derived schema.
    pub(crate) fn project_file_meta(self) -> KernelResult<Self> {
        self.project_patch(|patch| {
            patch.replace(
                "last_modified",
                StructField::not_null("lastModified", DataType::LONG),
                col!("last_modified"),
            )
        })
    }

    /// Linearize the DAG rooted at `root` into a topologically sorted [`Plan`] with `root` as the
    /// last (terminal) node. A node's inputs always precede it, referenced by their index in
    /// [`Plan::nodes`]. Shared subgraphs are emitted once; multiple nodes can reference them.
    fn build_plan(root: &BuilderNodeRef) -> Plan {
        // Maps a node's Arc pointer to its index, deduping shared subgraphs. Pointers are stable
        // because `root` pins all reachable nodes for the lifetime of `build_plan`.
        fn emit(
            node: &BuilderNodeRef,
            nodes: &mut Vec<PlanNode>,
            emitted: &mut HashMap<*const BuilderNode, usize>,
        ) -> usize {
            let key = Arc::as_ptr(node);
            if let Some(&index) = emitted.get(&key) {
                return index;
            }
            // Recurse before `entry` so the closure borrows only `nodes`, not `emitted`.
            let inputs = Vec::from_iter(node.inputs.iter().map(|i| emit(i, nodes, emitted)));
            *emitted.entry(key).or_insert_with(|| {
                nodes.push(PlanNode::new(node.op.clone(), inputs));
                nodes.len() - 1
            })
        }
        let mut nodes = Vec::new();
        emit(root, &mut nodes, &mut HashMap::new());
        Plan {
            schema: Arc::clone(&root.schema),
            nodes,
        }
    }
}

/// A literal relation. Empty rows is the absent relation, which the builder eliminates as dead
/// code (see the module docs).
impl From<Values> for PlanBuilder {
    fn from(values: Values) -> Self {
        match values.rows.is_empty() {
            true => Self::absent(values.schema),
            false => Self::present(values.schema.clone(), values, vec![]),
        }
    }
}

/// Error if any of `cols` fails to resolve against `schema` (nested paths supported).
fn check_columns_resolve<'a>(
    schema: &SchemaRef,
    cols: impl IntoIterator<Item = &'a ColumnName>,
    ctx: &str,
) -> KernelResult<()> {
    for col in cols {
        schema.field_at(col).map_err(|_| {
            KernelError::generic(format!(
                "{ctx}: column `{col}` not found; schema has {:?}",
                Vec::from_iter(schema.fields().map(|f| f.name())),
            ))
        })?;
    }
    Ok(())
}

/// Validates every supplied schema, including those of absent inputs, then returns the
/// present inputs in their original order. Mismatch errors name the writer.
fn validate_write_inputs(
    inputs: impl IntoIterator<Item = PlanBuilder>,
    write_schema: &SchemaRef,
    writer: &str,
) -> KernelResult<Vec<BuilderNodeRef>> {
    let mut present = Vec::new();
    for (i, input) in inputs.into_iter().enumerate() {
        if !input.schema().equals_ignoring_metadata(write_schema) {
            return Err(KernelError::schema(format!(
                "{writer} input {i} has a schema differing from the write schema"
            )));
        }
        if let PlanBuilderRoot::Present(node) = input.0 {
            present.push(node);
        }
    }
    Ok(present)
}

/// Error unless each of `names` is a top-level, non-metadata field of `schema`. A file-constant is
/// one scalar broadcast into a top-level field, so nested paths and engine-generated metadata
/// columns are rejected.
fn check_file_constant_columns<'a>(
    schema: &SchemaRef,
    names: impl IntoIterator<Item = &'a String>,
    ctx: &str,
) -> KernelResult<()> {
    for name in names {
        let Some(field) = schema.field(name.as_str()) else {
            return Err(KernelError::generic(format!(
                "{ctx}: column `{name}` not found; schema has {:?}",
                Vec::from_iter(schema.fields().map(|f| f.name())),
            )));
        };
        if field.is_metadata_column() {
            return Err(KernelError::generic(format!(
                "{ctx}: column `{name}` is a metadata column"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::LazyLock;

    use test_utils::assert_result_error_with_message;
    use url::Url;

    use super::*;
    use crate::FileMeta;
    use crate::actions::deletion_vector::DeletionVectorDescriptor;
    use crate::expressions::{Expression, Predicate, col, column_name, expr, lit};
    use crate::plans::ir::nodes::{Agg, FileType, JoinKeyField, JoinKeyType, StatsAgg};
    #[cfg(feature = "udt-in-dev")]
    use crate::schema::UserDefinedType;
    use crate::schema::{
        ArrayType, DataType, MapType, MetadataColumnSpec, StructField, StructType, schema,
        schema_ref,
    };

    /// A single-file scan (present), no file-constant columns -- the trivial scan fixture.
    fn scan(schema: SchemaRef) -> PlanBuilder {
        PlanBuilder::scan_parquet([test_file("file:///a.parquet")], &[], schema).unwrap()
    }

    fn test_file(path: &str) -> FileMeta {
        FileMeta {
            location: url::Url::parse(path).unwrap(),
            last_modified: 0,
            size: 0,
        }
    }

    fn id_schema() -> SchemaRef {
        schema_ref! {
            nullable "id": STRING,
        }
    }

    fn x_schema() -> SchemaRef {
        schema_ref! {
            nullable "x": LONG,
        }
    }

    fn key_schema() -> SchemaRef {
        schema_ref! {
            nullable "key": STRING,
        }
    }

    /// A one-row (all-null) `Values` source over `schema` -- the common present-source fixture.
    /// (Empty rows would collapse to absent.)
    fn vals(schema: SchemaRef) -> PlanBuilder {
        let row = Vec::from_iter(schema.fields().map(|f| Scalar::null(f.data_type().clone())));
        PlanBuilder::values(schema, vec![row]).unwrap()
    }

    /// The absent (uninhabited) relation over `schema`.
    fn absent_over(schema: SchemaRef) -> PlanBuilder {
        PlanBuilder::values(schema, vec![]).unwrap()
    }

    /// The absent (uninhabited) relation over `id_schema`.
    fn absent_src() -> PlanBuilder {
        absent_over(id_schema())
    }

    /// Joins two `{ k: key_type }` sources on `k`, so the key type alone decides acceptance.
    fn self_join_on(key_type: DataType) -> KernelResult<PlanBuilder> {
        let schema = Arc::new(StructType::try_new([StructField::nullable("k", key_type)])?);
        vals(Arc::clone(&schema)).semi_join(vals(schema), [column_name!("k")], [column_name!("k")])
    }

    /// Build `builder` and assert its nodes match `expected` one-for-one in order, each described
    /// by its `(inputs, op)`: the indices of the nodes it references and its operator
    /// tag. A node is identified by its index in `nodes`. Returns the built [`Plan`] for further
    /// inspection.
    fn assert_plan(builder: PlanBuilder, expected: &[(&[usize], &str)]) -> Plan {
        let plan = builder.build().unwrap();
        assert_eq!(&plan.schema, builder.schema(), "output schema");
        assert_eq!(plan.nodes.len(), expected.len(), "node count");
        for (i, (node, &(inputs, op))) in plan.nodes.iter().zip(expected).enumerate() {
            assert_eq!(node.inputs.as_slice(), inputs, "node {i} inputs");
            assert_eq!(node.op.to_string(), op, "node {i} op");
        }
        plan
    }

    /// A source records its declared schema and builds to a single node.
    #[test]
    fn source_builds_single_node() {
        let src = scan(id_schema());
        assert_eq!(src.schema(), &id_schema());
        assert_plan(src, &[(&[], "scan_parquet")]);
    }

    /// `list_files` records the root and declared schema on a single source node.
    #[test]
    fn list_files_builds_single_source_node() {
        let base_url = url::Url::parse("memory:///table/").unwrap();
        let source = PlanBuilder::list_files(base_url.clone()).unwrap();
        assert_eq!(source.schema(), &*LIST_FILES_SCHEMA);
        let plan = assert_plan(source, &[(&[], "list_files")]);
        let Operator::ListFiles(list_files) = &plan.nodes[0].op else {
            panic!("expected ListFiles");
        };
        assert_eq!(list_files.base_url, base_url);
        assert_eq!(list_files.schema, *LIST_FILES_SCHEMA);
    }

    #[test]
    fn list_files_requires_a_hierarchical_directory_url() {
        for invalid_url in [
            "memory:///table",
            "mailto:user@example.com",
            "memory:///table/?query=1",
            "memory:///table/#fragment",
        ] {
            let url = url::Url::parse(invalid_url).unwrap();
            assert_result_error_with_message(
                PlanBuilder::list_files(url),
                "list_files base_url must be a hierarchical directory URL ending in `/`",
            );
        }
    }

    /// `relation_source` records the handle's id and schema and builds to a single source node.
    #[test]
    fn relation_source_builds_single_node_with_ref_schema() {
        let src = PlanBuilder::relation_source(RelationRef::new("relation-3", id_schema()));
        assert_eq!(src.schema(), &id_schema());
        let plan = assert_plan(src, &[(&[], "relation_source")]);
        let Operator::RelationSource(relation_ref) = &plan.nodes[0].op else {
            panic!("expected RelationSource");
        };
        assert_eq!(relation_ref.id(), "relation-3");
        assert_eq!(relation_ref.schema(), &id_schema());
    }

    /// A `relation_source` feeds downstream transforms, which validate against its schema.
    #[test]
    fn relation_source_supports_downstream_transforms() -> KernelResult<()> {
        let filtered = PlanBuilder::relation_source(RelationRef::new("relation-1", id_schema()))
            .filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?;
        assert_eq!(filtered.schema(), &id_schema());
        assert_plan(filtered, &[(&[], "relation_source"), (&[0], "filter")]);
        Ok(())
    }

    /// `{ id, part }`, with `part` used as a file-constant column.
    fn part_schema() -> SchemaRef {
        schema_ref! {
            nullable "id": STRING,
            nullable "part": STRING,
        }
    }

    /// A single-file scan with one file constant `"p1"` for the `part` column.
    fn one_constant_file(path: &str) -> ScanFile {
        ScanFile {
            meta: test_file(path),
            file_constants: vec!["p1".into()],
        }
    }

    /// Both scan sources carry file-constant columns and record them on the node.
    #[test]
    fn scans_record_file_constant_columns() -> KernelResult<()> {
        let part = vec!["part".to_string()];

        let parquet = PlanBuilder::scan_parquet(
            vec![one_constant_file("file:///a.parquet")],
            &["part"],
            part_schema(),
        )?;
        assert_eq!(parquet.schema(), &part_schema());
        let plan = assert_plan(parquet, &[(&[], "scan_parquet")]);
        let Operator::ScanParquet(node) = &plan.nodes[0].op else {
            panic!("expected ScanParquet");
        };
        assert_eq!(node.file_constant_columns, part);

        let json = PlanBuilder::scan_json(
            vec![one_constant_file("file:///a.json")],
            &["part"],
            part_schema(),
        )?;
        let plan = assert_plan(json, &[(&[], "scan_json")]);
        let Operator::ScanJson(node) = &plan.nodes[0].op else {
            panic!("expected ScanJson");
        };
        assert_eq!(node.file_constant_columns, part);
        Ok(())
    }

    /// Filter passes the input schema through unchanged.
    #[test]
    fn filter_preserves_schema() -> KernelResult<()> {
        let filtered =
            vals(id_schema()).filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?;
        assert_eq!(filtered.schema(), &id_schema());
        Ok(())
    }

    /// A method chain linearizes in topological order with the terminal last.
    #[test]
    fn monadic_chain_is_topological() -> KernelResult<()> {
        assert_plan(
            scan(id_schema())
                .filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?
                .filter(Predicate::from_expr(expr!(is_null(col("id")))))?,
            &[(&[], "scan_parquet"), (&[0], "filter"), (&[1], "filter")],
        );
        Ok(())
    }

    /// A value reused by two consumers (SSA style) is emitted exactly once: the shared source
    /// node appears a single time and both consumers reference its index.
    #[test]
    fn shared_source_emitted_once() -> KernelResult<()> {
        let a = vals(id_schema());
        let b = a
            .clone()
            .filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?;
        let c = a.filter(Predicate::from_expr(expr!(is_null(col("id")))))?;

        // `a` is emitted once as node 0; both filters reference it.
        assert_plan(
            PlanBuilder::union_all([b, c])?,
            &[
                (&[], "values"),
                (&[0], "filter"),
                (&[0], "filter"),
                (&[1, 2], "union_all"),
            ],
        );
        Ok(())
    }

    /// Nodes not reachable from the terminal are dropped (dead-code elimination).
    #[test]
    fn unreachable_nodes_are_dropped() -> KernelResult<()> {
        let src = vals(id_schema());
        let _dead = src
            .clone()
            .filter(Predicate::from_expr(expr!(is_null(col("id")))))?; // never reaches the terminal
        let kept = src.filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?;

        // Only src(0) and the kept filter(1) survive.
        assert_plan(kept, &[(&[], "values"), (&[0], "filter")]);
        Ok(())
    }

    /// A shared *intermediate* (a node with its own input) feeding two consumers is emitted once,
    /// and both consumers reference its single index.
    #[test]
    fn shared_intermediate_emitted_once_diamond() -> KernelResult<()> {
        let mid = vals(id_schema()).filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?;
        let left = mid
            .clone()
            .filter(Predicate::from_expr(expr!(is_not_null(col("id")))))?;
        let right = mid.filter(Predicate::from_expr(expr!(is_null(col("id")))))?;

        // src(0) and mid(1) each emitted once; left(2) and right(3) both reference mid.
        assert_plan(
            PlanBuilder::union_all([left, right])?,
            &[
                (&[], "values"),
                (&[0], "filter"),
                (&[1], "filter"),
                (&[1], "filter"),
                (&[2, 3], "union_all"),
            ],
        );
        Ok(())
    }

    /// `union_all` over two or more present inputs keeps `self`'s schema and records all inputs.
    #[test]
    fn union_all_records_present_inputs() -> KernelResult<()> {
        let inputs = Vec::from_iter((0..3).map(|_| vals(id_schema())));
        assert_plan(
            PlanBuilder::union_all(inputs)?,
            &[
                (&[], "values"),
                (&[], "values"),
                (&[], "values"),
                (&[0, 1, 2], "union_all"),
            ],
        );
        Ok(())
    }

    /// `union_all` with a single present input forwards it unchanged -- no `UnionAll` node.
    #[test]
    fn union_all_of_one_forwards() -> KernelResult<()> {
        assert_plan(
            PlanBuilder::union_all([vals(id_schema())])?,
            &[(&[], "values")],
        );
        Ok(())
    }

    #[rstest::rstest]
    fn write_json_preserves_inputs_and_resolves_write_schema(
        #[values(false, true)] overwrite: bool,
        #[values(false, true)] ordered: bool,
    ) -> KernelResult<()> {
        let first = vals(id_schema());
        let second = vals(id_schema());
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;
        let builder = PlanBuilder::write_json(
            [first.clone(), absent_src(), second, first],
            WriteJson::new(path.clone())
                .with_overwrite(overwrite)
                .with_ordered(ordered),
        )?;
        assert_eq!(builder.schema(), &*FILE_META_SCHEMA);
        let plan = assert_plan(
            builder,
            &[(&[], "values"), (&[], "values"), (&[0, 1, 0], "write_json")],
        );
        let Operator::WriteJson(node) = &plan.nodes[2].op else {
            panic!("expected WriteJson");
        };
        assert_eq!(node.write_schema, id_schema());
        assert_eq!(node.output_schema.as_ref(), FILE_META_SCHEMA.as_ref());
        assert!(node.stats_agg.is_empty());
        assert_eq!(node.file_path, path);
        assert_eq!(node.overwrite, overwrite);
        assert_eq!(node.ordered, ordered);
        Ok(())
    }

    #[rstest::rstest]
    fn write_resolves_statistics_after_file_metadata(
        #[values(FileType::Json, FileType::Parquet)] file_type: FileType,
    ) -> KernelResult<()> {
        // GIVEN: two present inputs around an absent one, and statistics whose output nullability
        // differs: counts are never null, while MAX over a nullable column can be.
        let schema = schema_ref! { nullable "id": STRING, nullable "n": LONG };
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;
        let stats = [
            StatsAgg::new("rows", Agg::CountStar),
            StatsAgg::new("ids", Agg::count(column_name!("id"))),
            StatsAgg::new("peak", Agg::max(column_name!("n"))),
        ];
        let inputs = [
            vals(schema.clone()),
            absent_over(schema.clone()),
            vals(schema.clone()),
        ];

        // WHEN: the builder resolves the write
        let builder = match file_type {
            FileType::Json => {
                PlanBuilder::write_json(inputs, WriteJson::new(path).with_stats_agg(stats))
            }
            FileType::Parquet => PlanBuilder::write_parquet(
                inputs,
                WriteParquet::new(schema, path).with_stats_agg(stats),
            ),
        }?;

        // THEN: the relation and the node's output schema are the file metadata followed by the
        // statistics in list order
        let expected = FILE_META_SCHEMA.add([
            StructField::not_null("rows", DataType::LONG),
            StructField::not_null("ids", DataType::LONG),
            StructField::nullable("peak", DataType::LONG),
        ])?;
        assert_eq!(builder.schema().as_ref(), &expected);
        let plan = builder.build()?;
        let output_schema = match &plan.nodes.last().unwrap().op {
            Operator::WriteJson(write) => &write.output_schema,
            Operator::WriteParquet(write) => &write.output_schema,
            _ => panic!("expected a write"),
        };
        assert_eq!(output_schema, &plan.schema);
        Ok(())
    }

    #[rstest::rstest]
    #[case::no_inputs(vec![])]
    #[case::absent_inputs(vec![absent_src(), absent_src()])]
    fn write_rejects_empty_inputs(
        #[case] inputs: Vec<PlanBuilder>,
        #[values("json", "parquet", "multi_file_parquet")] writer: &str,
    ) -> crate::Result<()> {
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;
        let result = match writer {
            "json" => {
                PlanBuilder::write_json(inputs, WriteJson::new(path)).map_err(crate::Error::from)
            }
            "parquet" => PlanBuilder::write_parquet(inputs, WriteParquet::new(id_schema(), path))
                .map_err(crate::Error::from),
            "multi_file_parquet" => PlanBuilder::write_multi_file_parquet(
                inputs,
                WriteMultiFileParquet::try_new(
                    id_schema(),
                    Url::parse("memory:///files/").map_err(KernelError::from)?,
                    crate::plans::FileNamer::UuidParquet { prefix: None },
                    [],
                )?,
            ),
            _ => panic!("unexpected writer {writer}"),
        };
        let Err(error) = result else {
            panic!("expected an error")
        };
        assert!(matches!(
            error,
            crate::Error::Kernel(KernelError::Generic(_))
        ));
        assert!(error.to_string().contains("at least one"));
        Ok(())
    }

    #[rstest::rstest]
    #[case::present(vals(x_schema()))]
    #[case::absent(absent_over(x_schema()))]
    #[case::wrong_type(vals(schema_ref! { nullable "id": LONG }))]
    #[case::wrong_nullability(vals(schema_ref! { not_null "id": STRING }))]
    #[case::skipped_field(vals(schema_ref! { nullable "extra": LONG, nullable "id": STRING }))]
    #[case::absent_skipped_field(absent_over(schema_ref! { nullable "extra": LONG, nullable "id": STRING }))]
    #[case::unwritten_field(vals(schema_ref! { nullable "id": STRING, nullable "extra": LONG }))]
    #[case::absent_unwritten_field(absent_over(schema_ref! { nullable "id": STRING, nullable "extra": LONG }))]
    fn write_rejects_mismatched_input_schema(
        #[case] other: PlanBuilder,
        #[values("json", "parquet", "multi_file_parquet")] writer: &str,
    ) -> crate::Result<()> {
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;
        let inputs = [vals(id_schema()), other];
        let result = match writer {
            "json" => {
                PlanBuilder::write_json(inputs, WriteJson::new(path)).map_err(crate::Error::from)
            }
            "parquet" => PlanBuilder::write_parquet(inputs, WriteParquet::new(id_schema(), path))
                .map_err(crate::Error::from),
            "multi_file_parquet" => PlanBuilder::write_multi_file_parquet(
                inputs,
                WriteMultiFileParquet::try_new(
                    id_schema(),
                    Url::parse("memory:///files/").map_err(KernelError::from)?,
                    crate::plans::FileNamer::UuidParquet { prefix: None },
                    [],
                )?,
            ),
            _ => panic!("unexpected writer {writer}"),
        };
        assert!(matches!(
            result,
            Err(crate::Error::Kernel(KernelError::Schema(_)))
        ));
        Ok(())
    }

    // Inputs match the write schema, so only statistics resolution can reject the write.
    #[rstest::rstest]
    #[case::missing_operand(vec![StatsAgg::new("count", Agg::count(column_name!("missing")))],
        "Could not resolve column 'missing'")]
    #[case::unsupported_sum(vec![StatsAgg::new("sum", Agg::sum(column_name!("id")))],
        "SUM requires a LONG operand")]
    #[case::duplicate_alias(vec![StatsAgg::new("count", Agg::CountStar); 2],
        "Duplicate field name (case-insensitive): 'count'")]
    #[case::file_column_collision(vec![StatsAgg::new("SIZE", Agg::CountStar)],
        "Duplicate field name (case-insensitive): 'SIZE'")]
    fn write_rejects_invalid_statistics(
        #[case] stats: Vec<StatsAgg>,
        #[case] expected: &str,
        #[values(FileType::Json, FileType::Parquet)] file_type: FileType,
    ) -> KernelResult<()> {
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;
        let inputs = [vals(id_schema())];
        let result = match file_type {
            FileType::Json => {
                PlanBuilder::write_json(inputs, WriteJson::new(path).with_stats_agg(stats))
            }
            FileType::Parquet => PlanBuilder::write_parquet(
                inputs,
                WriteParquet::new(id_schema(), path).with_stats_agg(stats),
            ),
        };
        assert_result_error_with_message(result, expected);
        Ok(())
    }

    #[rstest::rstest]
    fn write_schema_comparison_ignores_metadata(
        #[values(FileType::Json, FileType::Parquet)] file_type: FileType,
        #[values(false, true)] first_absent: bool,
        #[values(false, true)] different_metadata: bool,
        #[values(false, true)] nested: bool,
    ) -> KernelResult<()> {
        // GIVEN: two inputs with matching logical fields. The first input may be absent.
        let tagged_schema = |tag| {
            if nested {
                schema_ref! {
                    nullable "s": {
                        (StructField::nullable("id", DataType::STRING).with_metadata([("tag", tag)])),
                    }
                }
            } else {
                schema_ref! {
                    (StructField::nullable("id", DataType::STRING).with_metadata([("tag", tag)])),
                }
            }
        };
        let first_schema = tagged_schema("first");
        let first = if first_absent {
            absent_over(first_schema.clone())
        } else {
            vals(first_schema.clone())
        };
        let second_schema = if different_metadata {
            tagged_schema("second")
        } else {
            first_schema.clone()
        };
        let write_schema = if nested { first_schema } else { id_schema() };
        let inputs = [first, vals(second_schema)];
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;

        // WHEN: either writer validates the supplied input schemas.
        let result = match file_type {
            FileType::Json => PlanBuilder::write_json(inputs, WriteJson::new(path)),
            FileType::Parquet => {
                PlanBuilder::write_parquet(inputs, WriteParquet::new(write_schema, path))
            }
        };

        // THEN: the builder accepts the metadata difference and resolves the output to
        // FILE_META_SCHEMA.
        assert_eq!(result?.schema(), &*FILE_META_SCHEMA);
        Ok(())
    }

    #[rstest::rstest]
    #[case::missing_operand(id_schema(), vec![StatsAgg::new("count", Agg::count(column_name!("missing")))],
        "Could not resolve column 'missing'")]
    #[case::unsupported_sum(id_schema(), vec![StatsAgg::new("sum", Agg::sum(column_name!("id")))],
        "SUM requires a LONG operand")]
    #[case::duplicate_alias(id_schema(), vec![StatsAgg::new("count", Agg::CountStar); 2],
        "Duplicate field name (case-insensitive)")]
    #[case::file_column_collision(id_schema(), vec![StatsAgg::new("SIZE", Agg::CountStar)],
        "Duplicate field name (case-insensitive)")]
    #[case::unwritten_column(schema_ref! { nullable "id": STRING, nullable "n": LONG },
        vec![StatsAgg::new("count", Agg::CountStar)], "differing from the write schema")]
    fn write_parquet_rejects_invalid_statistics(
        #[case] input_schema: SchemaRef,
        #[case] stats: Vec<StatsAgg>,
        #[case] expected: &str,
        #[values(false, true)] multiple_files: bool,
    ) -> crate::Result<()> {
        let result = if multiple_files {
            WriteMultiFileParquet::try_new(
                id_schema(),
                Url::parse("memory:///files/").map_err(KernelError::from)?,
                crate::plans::FileNamer::UuidParquet { prefix: None },
                stats,
            )
            .and_then(|write| PlanBuilder::write_multi_file_parquet([vals(input_schema)], write))
        } else {
            PlanBuilder::write_parquet(
                [vals(input_schema)],
                WriteParquet::new(
                    id_schema(),
                    Url::parse("memory:///output").map_err(KernelError::from)?,
                )
                .with_stats_agg(stats),
            )
            .map_err(crate::Error::from)
        };
        assert_result_error_with_message(result, expected);
        Ok(())
    }

    #[rstest::rstest]
    #[case::file_name("file_name", true)]
    #[case::location("location", false)]
    #[case::size("size", false)]
    #[case::last_modified("last_modified", false)]
    #[case::case_insensitive("LOCATION", false)]
    fn write_multi_file_parquet_validates_statistic_names(
        #[case] name: &str,
        #[case] valid: bool,
    ) -> crate::Result<()> {
        let result = WriteMultiFileParquet::try_new(
            id_schema(),
            Url::parse("memory:///files/").map_err(KernelError::from)?,
            crate::plans::FileNamer::UuidParquet { prefix: None },
            [StatsAgg::new(name, Agg::CountStar)],
        )
        .and_then(|write| PlanBuilder::write_multi_file_parquet([vals(id_schema())], write));
        if valid {
            assert!(result.is_ok());
        } else {
            assert_result_error_with_message(result, "Duplicate field name (case-insensitive)");
        }
        Ok(())
    }

    #[rstest::rstest]
    #[case::top_level(|schema| schema)]
    #[case::struct_field(|schema| schema! { nullable "value": (schema) })]
    #[case::array_element(|schema| schema! { nullable "value": (ArrayType::new(schema, true)) })]
    #[case::map_key(|schema| schema! { nullable "value": (MapType::new(schema, DataType::LONG, true)) })]
    #[case::map_value(|schema| schema! { nullable "value": (MapType::new(DataType::STRING, schema, true)) })]
    fn write_rejects_incompatible_fields(
        #[case] wrap: fn(StructType) -> StructType,
        #[values(
            schema! { nullable "b": LONG, nullable "a": LONG },
            schema! { nullable "a": LONG, nullable "b": LONG, nullable "c": LONG },
            schema! { nullable "a": STRING, nullable "b": LONG },
            schema! { not_null "a": LONG, nullable "b": LONG }
        )]
        target: StructType,
        #[values("json", "parquet", "multi_file_parquet")] writer: &str,
    ) -> crate::Result<()> {
        // GIVEN: an input over fields `a, b`, and another schema that reorders them, adds a field,
        // or changes a type or nullability, either at the top level or within a struct, array, or
        // map. `StructType` equality accepts the reordered variant, so it exercises the ordered
        // comparison at every nesting level.
        let source = Arc::new(wrap(schema! { nullable "a": LONG, nullable "b": LONG }));
        let target = Arc::new(wrap(target));
        let path = Url::parse("memory:///output").map_err(KernelError::from)?;

        // WHEN: a JSON write combines the input with a second input of the other schema, or a
        // Parquet write declares the other schema as its write schema
        let result = match writer {
            "json" => PlanBuilder::write_json([vals(source), vals(target)], WriteJson::new(path))
                .map_err(crate::Error::from),
            "parquet" => {
                PlanBuilder::write_parquet([vals(source)], WriteParquet::new(target, path))
                    .map_err(crate::Error::from)
            }
            "multi_file_parquet" => PlanBuilder::write_multi_file_parquet(
                [vals(source)],
                WriteMultiFileParquet::try_new(
                    target,
                    Url::parse("memory:///").map_err(KernelError::from)?,
                    crate::plans::FileNamer::UuidParquet { prefix: None },
                    [],
                )?,
            ),
            _ => panic!("unexpected writer {writer}"),
        };

        // THEN: the builder rejects the mismatch as a schema error
        assert!(matches!(
            result,
            Err(crate::Error::Kernel(KernelError::Schema(_)))
        ));
        Ok(())
    }

    #[rstest::rstest]
    #[case::valid("memory:///files/", true)]
    #[case::base_file("memory:///files", false)]
    #[case::base_query("memory:///files/?x", false)]
    #[case::base_fragment("memory:///files/#x", false)]
    #[case::opaque_base("data:files/", false)]
    fn write_multi_file_parquet_constructor_validates_base(
        #[case] base_url: &str,
        #[case] valid: bool,
    ) -> crate::Result<()> {
        let result = WriteMultiFileParquet::try_new(
            id_schema(),
            Url::parse(base_url).map_err(KernelError::from)?,
            crate::plans::FileNamer::UuidParquet { prefix: None },
            [],
        );
        assert_eq!(result.is_ok(), valid);
        if valid {
            assert_eq!(result?.base_url.as_str(), base_url);
        }
        Ok(())
    }

    // === Absent (uninhabited) relation =======================================

    /// Empty sources and transforms over an absent input all collapse to the absent relation, which
    /// `build_opt` reports as `None`.
    #[rstest::rstest]
    #[case::empty_parquet(PlanBuilder::scan_parquet(Vec::<FileMeta>::new(), &[], id_schema()))]
    #[case::empty_json(PlanBuilder::scan_json(Vec::<FileMeta>::new(), &[], id_schema()))]
    #[case::empty_values(PlanBuilder::values(id_schema(), vec![]))]
    #[case::filter(absent_src().filter(Predicate::from_expr(expr!(is_not_null(col("id"))))))]
    #[case::project(absent_src().project(Expression::struct_from([col!("id")]), id_schema()))]
    #[case::project_patch(absent_src().project_patch(|p| p.drop("id")))]
    #[case::dynamic_scan({
        let input = dynamic_scan_input_schema();
        dynamic_scan_node(&input, dynamic_scan_output_schema())
            .and_then(|dynamic_scan| absent_over(input).dynamic_scan(dynamic_scan))
    })]
    #[case::grouped_aggregate(absent_src().aggregate(
        Aggregate::group_by(part_schema(), [column_name!("id")]).max(column_name!("part"))))]
    #[case::prefix_sum(absent_over(x_schema()).prefix_sum(column_name!("x"), "offset", None))]
    #[case::semi_join_absent_build(
        vals(id_schema()).semi_join(absent_src(), [column_name!("id")], [column_name!("id")]))]
    #[case::semi_join_absent_probe(
        absent_src().semi_join(vals(id_schema()), [column_name!("id")], [column_name!("id")]))]
    #[case::anti_join_absent_probe(
        absent_src().anti_join(vals(id_schema()), [column_name!("id")], [column_name!("id")]))]
    #[case::inner_join_absent_probe(
        absent_src().inner_join(vals(key_schema()), [column_name!("id")], [column_name!("key")]))]
    #[case::inner_join_absent_build(vals(id_schema())
        .inner_join(absent_over(key_schema()), [column_name!("id")], [column_name!("key")]))]
    #[case::union_all_of_absent(PlanBuilder::union_all([absent_src(), absent_src()]))]
    fn collapses_to_absent(#[case] builder: KernelResult<PlanBuilder>) -> KernelResult<()> {
        assert!(builder?.build_opt()?.is_none()); // absent has no plan to run
        Ok(())
    }

    /// An absent relation still carries its schema, and `build` materializes it as an empty
    /// `Values` node.
    #[test]
    fn absent_carries_schema_and_builds_empty_values() -> KernelResult<()> {
        let absent = absent_src();
        assert_eq!(absent.schema(), &id_schema());
        let plan = assert_plan(absent, &[(&[], "values")]);
        let Operator::Values(values) = &plan.nodes[0].op else {
            panic!("expected Values");
        };
        assert!(values.rows.is_empty());
        assert_eq!(values.schema, id_schema());
        Ok(())
    }

    /// `union_all` drops absent arms, so a lone present arm survives and is forwarded unchanged --
    /// no `UnionAll` node.
    #[test]
    fn union_all_forwards_lone_present_arm() -> KernelResult<()> {
        assert_plan(
            PlanBuilder::union_all([absent_src(), vals(id_schema())])?,
            &[(&[], "values")],
        );
        Ok(())
    }

    /// An anti join with an absent build forwards its probe unchanged: it subtracts nothing.
    #[test]
    fn anti_join_over_absent_build_forwards_probe() -> KernelResult<()> {
        let anti = vals(id_schema()).anti_join(
            absent_src(),
            [column_name!("id")],
            [column_name!("id")],
        )?;
        assert_plan(anti, &[(&[], "values")]);
        Ok(())
    }

    #[test]
    fn semi_join_records_struct_key_type_ignoring_nested_nullability() -> KernelResult<()> {
        // GIVEN: struct keys shaped like kernel's replay action key, whose nested fields are
        // nullable on the probe side and non-nullable on the build side.
        let probe = schema_ref! {
            nullable "key": {
                nullable "path": STRING,
                nullable "dv": { nullable "offset": INTEGER },
                nullable "metadata": BOOLEAN,
            },
        };
        let build = schema_ref! {
            nullable "key": {
                not_null "path": STRING,
                not_null "dv": { not_null "offset": INTEGER },
                not_null "metadata": BOOLEAN,
            },
        };

        // WHEN: the two sides are semi-joined on the struct key.
        let join =
            vals(probe).semi_join(vals(build), [column_name!("key")], [column_name!("key")])?;

        // THEN: the join is accepted and records the struct's fields, in order, as its key type.
        let plan = assert_plan(
            join,
            &[(&[], "values"), (&[], "values"), (&[0, 1], "semi_join")],
        );
        let Operator::SemiJoin(node) = &plan.nodes[2].op else {
            panic!("expected SemiJoin");
        };
        let field = |name: &str, key_type| JoinKeyField {
            name: name.to_string(),
            key_type,
        };
        let dv = JoinKeyType::Struct(vec![field("offset", JoinKeyType::Integer)]);
        let expected = JoinKeyType::Struct(vec![
            field("path", JoinKeyType::String),
            field("dv", dv),
            field("metadata", JoinKeyType::Boolean),
        ]);
        assert_eq!(node.keys.len(), 1);
        assert_eq!(node.keys[0].key_type(), &expected);
        Ok(())
    }

    #[rstest::rstest]
    #[case::boolean(DataType::BOOLEAN, JoinKeyType::Boolean)]
    #[case::byte(DataType::BYTE, JoinKeyType::Byte)]
    #[case::short(DataType::SHORT, JoinKeyType::Short)]
    #[case::integer(DataType::INTEGER, JoinKeyType::Integer)]
    #[case::long(DataType::LONG, JoinKeyType::Long)]
    #[case::string(DataType::STRING, JoinKeyType::String)]
    fn semi_join_records_primitive_key_type(
        #[case] data_type: DataType,
        #[case] expected: JoinKeyType,
    ) -> KernelResult<()> {
        let plan = self_join_on(data_type)?.build()?;
        let Operator::SemiJoin(node) = &plan.nodes[2].op else {
            panic!("expected SemiJoin");
        };
        assert_eq!(node.keys[0].key_type(), &expected);
        Ok(())
    }

    #[cfg(feature = "udt-in-dev")]
    #[test]
    fn semi_join_rejects_user_defined_key_type() {
        let udt = UserDefinedType::try_new(DataType::STRING, HashMap::new()).unwrap();
        assert_result_error_with_message(
            self_join_on(udt.into()),
            "is not a supported join key type",
        );
    }

    /// `aggregate` outputs the group keys followed by the aggregate columns.
    #[test]
    fn aggregate_outputs_keys_then_aggs() -> KernelResult<()> {
        // Group by `id`, take the latest `part` by version -- output is `{id, part}`.
        let agg = vals(part_schema()).aggregate(
            Aggregate::group_by(part_schema(), [column_name!("id")]).max_non_null_by(
                column_name!("part"),
                column_name!("part"),
                column_name!("id"),
            ),
        )?;
        assert_eq!(agg.schema(), &part_schema());
        assert_plan(agg, &[(&[], "values"), (&[0], "aggregate")]);
        Ok(())
    }

    /// `aggregate_by` roots the `AggregateBuilder` at the input schema, yielding the same plan as
    /// `aggregate` with an explicitly schema'd builder.
    #[test]
    fn aggregate_by_infers_input_schema() -> KernelResult<()> {
        let agg = vals(part_schema()).aggregate_by([column_name!("id")], |a| {
            a.max_non_null_by(
                column_name!("part"),
                column_name!("part"),
                column_name!("id"),
            )
        })?;
        assert_eq!(agg.schema(), &part_schema());
        assert_plan(agg, &[(&[], "values"), (&[0], "aggregate")]);
        Ok(())
    }

    /// `aggregate_ungrouped` roots the `AggregateBuilder` at the input schema without grouping.
    #[test]
    fn aggregate_ungrouped_infers_input_schema() -> KernelResult<()> {
        let agg = vals(part_schema()).aggregate_ungrouped(|a| a.max(column_name!("part")))?;
        let schema = agg.schema();
        assert_eq!(schema.fields().count(), 1);
        assert!(schema.field("part").is_some());
        assert_plan(agg, &[(&[], "values"), (&[0], "aggregate")]);
        Ok(())
    }

    /// A global (no group keys) aggregate over an absent input aggregates an empty `Values`
    /// relation, so the engine produces the single output row.
    #[test]
    fn aggregate_global_over_absent_aggregates_empty_values() -> KernelResult<()> {
        let agg = absent_src().aggregate(
            Aggregate::group_by(id_schema(), Vec::<ColumnName>::new()).max(column_name!("id")),
        )?;
        let plan = assert_plan(agg, &[(&[], "values"), (&[0], "aggregate")]);
        let Operator::Values(values) = &plan.nodes[0].op else {
            panic!("expected Values input");
        };
        assert!(values.rows.is_empty());
        Ok(())
    }

    /// A global (no group keys) aggregate over a present input outputs just the aggregate columns.
    #[test]
    fn aggregate_global_over_present_outputs_aggs_only() -> KernelResult<()> {
        let agg = vals(part_schema()).aggregate(
            Aggregate::group_by(part_schema(), Vec::<ColumnName>::new()).max(column_name!("part")),
        )?;
        let schema = agg.schema();
        assert_eq!(schema.fields().count(), 1);
        assert!(schema.field("part").is_some());
        let plan = assert_plan(agg, &[(&[], "values"), (&[0], "aggregate")]);
        let Operator::Aggregate(node) = &plan.nodes[1].op else {
            panic!("expected Aggregate");
        };
        assert!(node.group_by.is_empty());
        Ok(())
    }

    /// `prefix_sum` appends the exclusive-prefix column and records a unary PrefixSum node.
    #[rstest::rstest]
    #[case::default_start(None, 0)]
    #[case::explicit_start(Some(7), 7)]
    fn prefix_sum_appends_output_column(
        #[case] start: Option<i64>,
        #[case] expected_start: i64,
    ) -> KernelResult<()> {
        let plan = vals(x_schema()).prefix_sum(column_name!("x"), "offset", start)?;
        let schema = plan.schema();
        assert_eq!(
            schema
                .fields()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["x", "offset"]
        );
        let built = assert_plan(plan, &[(&[], "values"), (&[0], "prefix_sum")]);
        let Operator::PrefixSum(node) = &built.nodes[1].op else {
            panic!("expected PrefixSum");
        };
        assert_eq!(node.input, column_name!("x"));
        assert_eq!(node.output, "offset");
        assert_eq!(node.start, expected_start);
        Ok(())
    }

    /// `{ outer: { a, b }, c }` -- a nested schema for exercising `project_patch`.
    fn nested_ab_c() -> SchemaRef {
        schema_ref! {
            nullable "outer": {
                nullable "a": LONG,
                nullable "b": STRING,
            },
            nullable "c": LONG,
        }
    }

    /// `project_patch` lowers field edits and the output schema together: a nested replace, a
    /// top-level append, and a drop are all reflected in the resulting schema.
    #[test]
    fn project_patch_edits_track_schema() -> KernelResult<()> {
        let patched = vals(nested_ab_c()).project_patch(|p| {
            p.replace_at(
                ["outer"],
                "b",
                StructField::nullable("b2", DataType::LONG),
                lit(0i64),
            )
            .append(StructField::nullable("d", DataType::LONG), lit(1i64))
            .drop("c")
        })?;

        let expected: SchemaRef = schema_ref! {
            nullable "outer": {
                nullable "a": LONG,
                nullable "b2": LONG,
            },
            nullable "d": LONG,
        };
        assert_eq!(patched.schema(), &expected);
        assert_plan(patched, &[(&[], "values"), (&[0], "project")]);
        Ok(())
    }

    /// A shared edit `fn` can be reused across multiple `project_patch` sites: it is higher-ranked
    /// over the patch-builder lifetime, which a `let` closure cannot express.
    #[test]
    fn project_patch_accepts_shared_fn() -> KernelResult<()> {
        fn drop_c(p: ProjectionStructPatchBuilder<'_>) -> ProjectionStructPatchBuilder<'_> {
            p.drop("c")
        }
        let a = vals(nested_ab_c()).project_patch(drop_c)?;
        let b = vals(nested_ab_c()).project_patch(drop_c)?;
        assert_eq!(a.schema(), b.schema());
        Ok(())
    }

    #[test]
    fn project_patch_elides_empty_projection() -> KernelResult<()> {
        let patched = vals(nested_ab_c()).project_patch(|patch| patch)?;
        assert_plan(patched, &[(&[], "values")]);
        Ok(())
    }

    #[test]
    fn project_patch_preserves_empty_nested_projection() -> KernelResult<()> {
        // The non-const schema needs a static lifetime for project_patch's higher-ranked closure.
        static INPUT: LazyLock<SchemaRef> = LazyLock::new(nested_ab_c);
        let patched = vals(Arc::clone(&INPUT))
            .project_patch(|_| ProjectionStructPatchBuilder::new_nested(&INPUT, ["outer"]))?;
        let expected = schema_ref! {
            nullable "a": LONG,
            nullable "b": STRING,
        };
        assert_eq!(patched.schema(), &expected);
        assert_plan(patched, &[(&[], "values"), (&[0], "project")]);
        Ok(())
    }

    /// `project` records the caller's declared output schema verbatim.
    #[test]
    fn project_records_declared_schema() -> KernelResult<()> {
        let out = x_schema();
        let p = vals(id_schema()).project(Expression::struct_from([col!("id")]), out.clone())?;
        assert_eq!(p.schema(), &out);
        assert_plan(p, &[(&[], "values"), (&[0], "project")]);
        Ok(())
    }

    /// `semi_join`/`anti_join` mirror the probe schema, record `[probe, build]` inputs in order,
    /// pair each probe key with its build key in order, and set `inverted` accordingly.
    #[rstest::rstest]
    fn join_mirrors_probe_and_orders_inputs(
        #[values(false, true)] inverted: bool,
    ) -> KernelResult<()> {
        let probe_schema = schema_ref! { nullable "id": STRING, nullable "n": LONG };
        let probe = vals(Arc::clone(&probe_schema));
        // Differently named keys show the output schema comes from the probe side alone.
        let build = vals(schema_ref! { nullable "key": STRING, nullable "m": LONG });
        let probe_keys = [column_name!("id"), column_name!("n")];
        let build_keys = [column_name!("key"), column_name!("m")];
        let joined = if inverted {
            probe.anti_join(build, probe_keys, build_keys)?
        } else {
            probe.semi_join(build, probe_keys, build_keys)?
        };
        assert_eq!(joined.schema(), &probe_schema);

        let plan = assert_plan(
            joined,
            &[(&[], "values"), (&[], "values"), (&[0, 1], "semi_join")],
        );
        let Operator::SemiJoin(node) = &plan.nodes[2].op else {
            panic!("expected SemiJoin");
        };
        assert_eq!(node.inverted, inverted);
        let parts = |k: &JoinKey| (k.probe().clone(), k.build().clone(), k.key_type().clone());
        assert_eq!(
            Vec::from_iter(node.keys.iter().map(parts)),
            [
                (column_name!("id"), column_name!("key"), JoinKeyType::String),
                (column_name!("n"), column_name!("m"), JoinKeyType::Long),
            ]
        );
        Ok(())
    }

    #[rstest::rstest]
    fn inner_join_appends_build_schema(
        #[values(false, true)] build_absent: bool,
    ) -> KernelResult<()> {
        let build = if build_absent {
            absent_over(key_schema())
        } else {
            vals(key_schema())
        };
        let joined =
            vals(id_schema()).inner_join(build, [column_name!("id")], [column_name!("key")])?;
        let expected_schema = schema_ref! { nullable "id": STRING, nullable "key": STRING };
        assert_eq!(joined.schema(), &expected_schema);
        Ok(())
    }

    #[test]
    fn inner_join_records_keys_and_orders_inputs() -> KernelResult<()> {
        let joined = vals(id_schema()).inner_join(
            vals(key_schema()),
            [column_name!("id")],
            [column_name!("key")],
        )?;
        let plan = assert_plan(
            joined,
            &[(&[], "values"), (&[], "values"), (&[0, 1], "inner_join")],
        );
        let Operator::InnerJoin(node) = &plan.nodes[2].op else {
            panic!("expected InnerJoin");
        };
        let keys = Vec::from_iter(node.keys.iter().map(|key| (key.probe(), key.build())));
        assert_eq!(keys, [(&column_name!("id"), &column_name!("key"))]);
        Ok(())
    }

    fn dynamic_scan_node(
        input_schema: &SchemaRef,
        out_schema: SchemaRef,
    ) -> KernelResult<DynamicScan> {
        DynamicScan::try_new(
            input_schema,
            out_schema,
            FileType::Parquet,
            url::Url::parse("memory:///").unwrap(),
            ["version"],
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
            Some(column_name!("dv")),
        )
    }

    fn dynamic_scan_input_schema() -> SchemaRef {
        schema_ref! {
            not_null "path": STRING,
            not_null "size": LONG,
            not_null "filemod": LONG,
            nullable "dv": (DeletionVectorDescriptor::to_schema()),
            nullable "version": LONG,
        }
    }

    fn dynamic_scan_output_schema() -> SchemaRef {
        schema_ref! {
            nullable "id": STRING,
            nullable "version": LONG,
        }
    }

    #[test]
    fn dynamic_scan_sets_output_schema_and_records_input() -> KernelResult<()> {
        let input = dynamic_scan_input_schema();
        let out = dynamic_scan_output_schema();
        let node = dynamic_scan_node(&input, out.clone())?;
        let dynamic_scan = vals(input).dynamic_scan(node)?;
        assert_eq!(dynamic_scan.schema(), &out);
        assert_plan(dynamic_scan, &[(&[], "values"), (&[0], "dynamic_scan")]);
        Ok(())
    }

    fn dynamic_scan_input_missing(omit: &str) -> SchemaRef {
        let schema = dynamic_scan_input_schema();
        let fields = schema
            .fields()
            .filter(|field| field.name() != omit)
            .cloned();
        Arc::new(StructType::new_unchecked(fields))
    }

    fn schema_with_field(schema: SchemaRef, replacement: StructField) -> SchemaRef {
        let fields = schema.fields().map(|field| {
            if field.name() == replacement.name() {
                replacement.clone()
            } else {
                field.clone()
            }
        });
        Arc::new(StructType::new_unchecked(fields))
    }

    fn dynamic_scan_input_with(field: StructField) -> SchemaRef {
        schema_with_field(dynamic_scan_input_schema(), field)
    }

    fn construct_dynamic_scan(input: SchemaRef) -> KernelResult<DynamicScan> {
        dynamic_scan_node(&input, dynamic_scan_output_schema())
    }

    fn build_dynamic_scan_with_schemas(
        input: SchemaRef,
        output: SchemaRef,
    ) -> KernelResult<PlanBuilder> {
        let dynamic_scan = dynamic_scan_node(&input, output)?;
        vals(input).dynamic_scan(dynamic_scan)
    }

    #[test]
    fn dynamic_scan_accepts_no_dv_column() {
        let input = dynamic_scan_input_missing("dv");
        let node = DynamicScan::try_new(
            &input,
            dynamic_scan_output_schema(),
            FileType::Parquet,
            url::Url::parse("memory:///").unwrap(),
            ["version"],
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
            None,
        );
        assert!(node.is_ok(), "None dv should validate: {:?}", node.err());
    }

    #[rstest::rstest]
    #[case::path("path", 0)]
    #[case::size("size", 1)]
    #[case::filemod("filemod", 2)]
    fn dynamic_scan_validates_nested_metadata(
        #[case] column: &str,
        #[case] index: usize,
        #[values(false, true)] parent_nullable: bool,
    ) {
        let base_schema = dynamic_scan_input_schema();
        let metadata = StructField::new(
            "metadata",
            schema! {
                not_null "path": STRING,
                not_null "size": LONG,
                not_null "filemod": LONG,
            },
            parent_nullable,
        );
        let input = schema_ref! {
            ..(base_schema.fields()),
            (metadata),
        };
        let mut columns = [
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
        ];
        columns[index] = ColumnName::new(["metadata", column]);
        let [path_column, file_size_column, last_modified_column] = columns;
        let result = DynamicScan::try_new(
            &input,
            dynamic_scan_output_schema(),
            FileType::Parquet,
            url::Url::parse("memory:///").unwrap(),
            ["version"],
            path_column,
            file_size_column,
            last_modified_column,
            Some(column_name!("dv")),
        )
        .and_then(|dynamic_scan| vals(input).dynamic_scan(dynamic_scan));

        if parent_nullable {
            assert_result_error_with_message(result, &format!("`metadata.{column}` is nullable"));
        } else {
            let plan = result.unwrap();
            assert_eq!(plan.schema(), &dynamic_scan_output_schema());
        }
    }

    #[rstest::rstest]
    fn dynamic_scan_accepts_dv_with_nullable_ancestor(
        #[values(false, true)] parent_nullable: bool,
    ) {
        let metadata = StructField::new(
            "metadata",
            schema! { nullable "dv": (DeletionVectorDescriptor::to_schema()) },
            parent_nullable,
        );
        let base_schema = dynamic_scan_input_schema();
        let input = schema_ref! {
            ..(base_schema.fields()),
            (metadata),
        };

        DynamicScan::try_new(
            &input,
            dynamic_scan_output_schema(),
            FileType::Parquet,
            url::Url::parse("memory:///").unwrap(),
            ["version"],
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
            Some(column_name!("metadata.dv")),
        )
        .unwrap();
    }

    /// Every validating method surfaces its malformed input as an error at the call site, with a
    /// message that names the offending column or mismatch.
    #[rstest::rstest]
    // sources
    #[case::scan_file_constant_arity("constant value",
        || PlanBuilder::scan_parquet(vec![one_constant_file("file:///a.parquet")], &[], part_schema()))]
    #[case::scan_unknown_file_constant("`nope` not found",
        || PlanBuilder::scan_parquet(vec![one_constant_file("file:///a.parquet")], &["nope"], part_schema()))]
    #[case::values_row_width("schema has 1 field",
        || PlanBuilder::values(id_schema(), vec![vec!["a".into(), "b".into()]]))]
    // transforms referencing an absent column
    #[case::filter_unknown_column("`nope` not found",
        || vals(id_schema()).filter(Predicate::from_expr(expr!(is_not_null(col("nope"))))))]
    #[case::relation_source_unknown_column("`nope` not found",
        || PlanBuilder::relation_source(RelationRef::new("relation-0", id_schema()))
            .filter(Predicate::from_expr(expr!(is_not_null(col("nope"))))))]
    #[case::project_unknown_column("`nope` not found",
        || vals(id_schema()).project(Expression::struct_from([col!("nope")]), id_schema()))]
    #[case::project_patch_missing_field("does not exist",
        || vals(id_schema()).project_patch(|p| p.drop("nope")))]
    #[case::aggregate_unknown_value("not found in schema",
        || vals(id_schema()).aggregate(Aggregate::group_by(id_schema(), Vec::<ColumnName>::new()).max(column_name!("nope"))))]
    #[case::aggregate_unknown_group_by("not found in schema",
        || vals(id_schema()).aggregate(Aggregate::group_by(id_schema(), [column_name!("nope")]).max(column_name!("id"))))]
    #[case::prefix_sum_unknown_input("not found in schema",
        || vals(x_schema()).prefix_sum(column_name!("nope"), "offset", None))]
    #[case::prefix_sum_non_long("must be LONG",
        || vals(id_schema()).prefix_sum(column_name!("id"), "offset", None))]
    #[case::prefix_sum_duplicate_output("Duplicate field name",
        || vals(x_schema()).prefix_sum(column_name!("x"), "x", None))]
    // union
    #[case::union_schema_disagrees("differing",
        || PlanBuilder::union_all([vals(id_schema()), vals(x_schema())]))]
    #[case::union_empty("at least one input", || PlanBuilder::union_all([]))]
    // semi-join keys
    #[case::join_unknown_probe_key("join probe: column `nope`",
        || vals(id_schema()).semi_join(vals(x_schema()), [column_name!("nope")], [column_name!("x")]))]
    #[case::join_unknown_build_key("join build: column `nope`",
        || vals(id_schema()).anti_join(vals(x_schema()), [column_name!("id")], [column_name!("nope")]))]
    #[case::join_key_arity("must match",
        || vals(id_schema()).semi_join(vals(x_schema()), [column_name!("id")], [column_name!("x"), column_name!("x")]))]
    #[case::join_key_type_mismatch("key types must match exactly",
        || vals(id_schema()).semi_join(vals(x_schema()), [column_name!("id")], [column_name!("x")]))]
    #[case::anti_join_key_type_mismatch("key types must match exactly",
        || vals(id_schema()).anti_join(vals(x_schema()), [column_name!("id")], [column_name!("x")]))]
    #[case::join_key_integer_vs_long("key types must match exactly",
        || vals(schema_ref! { nullable "i": INTEGER }).semi_join(vals(x_schema()), [column_name!("i")], [column_name!("x")]))]
    #[case::join_build_key_unsupported("key `d` has type double; double is not a supported",
        || vals(x_schema()).semi_join(vals(schema_ref! { nullable "d": DOUBLE }), [column_name!("x")], [column_name!("d")]))]
    #[case::join_key_reordered_struct("key types must match exactly", || {
        let probe = schema_ref! { nullable "s": { nullable "a": LONG, nullable "b": LONG } };
        let build = schema_ref! { nullable "s": { nullable "b": LONG, nullable "a": LONG } };
        vals(probe).semi_join(vals(build), [column_name!("s")], [column_name!("s")])
    })]
    #[case::join_key_float("float is not a supported join key type",
        || self_join_on(DataType::FLOAT))]
    #[case::join_key_double("double is not a supported join key type",
        || self_join_on(DataType::DOUBLE))]
    #[case::join_key_date("date is not a supported join key type", || self_join_on(DataType::DATE))]
    #[case::join_key_array("array<string> is not a supported join key type",
        || self_join_on(DataType::from(ArrayType::new(DataType::STRING, true))))]
    #[case::join_key_struct_with_double("struct<f: double>; double is not a supported",
        || self_join_on(DataType::from(schema! { nullable "f": DOUBLE })))]
    #[case::join_key_map("map<string, string> is not a supported join key type",
        || self_join_on(DataType::from(MapType::new(DataType::STRING, DataType::STRING, false))))]
    #[case::join_key_variant("variant is not a supported join key type",
        || self_join_on(DataType::unshredded_variant()))]
    #[case::join_key_float_absent_probe("float is not a supported join key type",
        || absent_over(schema_ref! { nullable "k": FLOAT }).semi_join(
            vals(schema_ref! { nullable "k": FLOAT }), [column_name!("k")], [column_name!("k")]))]
    // inner-join keys and output schema
    #[case::inner_join_unknown_probe_key("inner join probe: column `nope`",
        || vals(id_schema()).inner_join(vals(key_schema()), [column_name!("nope")], [column_name!("key")]))]
    #[case::inner_join_unknown_build_key("inner join build: column `nope`",
        || vals(id_schema()).inner_join(vals(key_schema()), [column_name!("id")], [column_name!("nope")]))]
    #[case::inner_join_key_arity("1 probe key(s)",
        || vals(id_schema()).inner_join(vals(key_schema()), [column_name!("id")], [column_name!("key"), column_name!("key")]))]
    #[case::inner_join_no_keys("at least one key",
        || vals(id_schema()).inner_join(vals(key_schema()), [], []))]
    #[case::inner_join_key_type_mismatch("key types must match exactly",
        || vals(id_schema()).inner_join(vals(x_schema()), [column_name!("id")], [column_name!("x")]))]
    #[case::inner_join_unsupported_key_type("double is not a supported join key type", || {
        let probe = schema_ref! { nullable "a": DOUBLE };
        let build = schema_ref! { nullable "b": DOUBLE };
        vals(probe).inner_join(vals(build), [column_name!("a")], [column_name!("b")])
    })]
    #[case::inner_join_duplicate_output_name("Duplicate field name",
        || vals(id_schema()).inner_join(vals(id_schema()), [column_name!("id")], [column_name!("id")]))]
    // dynamic scan file constants
    #[case::dynamic_scan_missing_source("`version`", || build_dynamic_scan_with_schemas(
        dynamic_scan_input_missing("version"),
        dynamic_scan_output_schema(),
    ))]
    #[case::dynamic_scan_absent_from_output("`version`", || {
        let input = dynamic_scan_input_schema();
        let dynamic_scan = dynamic_scan_node(&input, id_schema())?;
        vals(input).dynamic_scan(dynamic_scan)
    })]
    #[case::dynamic_scan_type_mismatch("same type and nullability", || {
        let output = schema_with_field(
            dynamic_scan_output_schema(),
            StructField::nullable("version", DataType::STRING),
        );
        build_dynamic_scan_with_schemas(dynamic_scan_input_schema(), output)
    })]
    #[case::dynamic_scan_input_nullable("same type and nullability", || {
        let output = schema_with_field(
            dynamic_scan_output_schema(),
            StructField::not_null("version", DataType::LONG),
        );
        build_dynamic_scan_with_schemas(dynamic_scan_input_schema(), output)
    })]
    #[case::dynamic_scan_output_nullable("same type and nullability", || {
        let input = dynamic_scan_input_with(StructField::not_null("version", DataType::LONG));
        build_dynamic_scan_with_schemas(input, dynamic_scan_output_schema())
    })]
    #[case::dynamic_scan_metadata_source("metadata column", || {
        let input = dynamic_scan_input_with(
            StructField::create_metadata_column("version", MetadataColumnSpec::RowIndex),
        );
        build_dynamic_scan_with_schemas(input, dynamic_scan_output_schema())
    })]
    #[case::dynamic_scan_metadata_output("metadata column", || {
        let output = schema_with_field(
            dynamic_scan_output_schema(),
            StructField::create_metadata_column("version", MetadataColumnSpec::RowIndex),
        );
        build_dynamic_scan_with_schemas(dynamic_scan_input_schema(), output)
    })]
    fn rejects(#[case] needle: &str, #[case] make: impl Fn() -> KernelResult<PlanBuilder>) {
        assert_result_error_with_message(make(), needle);
    }

    #[rstest::rstest]
    #[case::missing_path("path", || construct_dynamic_scan(dynamic_scan_input_missing("path")))]
    #[case::missing_size("size", || construct_dynamic_scan(dynamic_scan_input_missing("size")))]
    #[case::missing_filemod("filemod", || construct_dynamic_scan(dynamic_scan_input_missing("filemod")))]
    #[case::nullable_path("required column `path` is nullable", || construct_dynamic_scan(dynamic_scan_input_with(StructField::nullable("path", DataType::STRING))))]
    #[case::nullable_size("required column `size` is nullable", || construct_dynamic_scan(dynamic_scan_input_with(StructField::nullable("size", DataType::LONG))))]
    #[case::nullable_filemod("required column `filemod` is nullable", || construct_dynamic_scan(dynamic_scan_input_with(StructField::nullable("filemod", DataType::LONG))))]
    #[case::wrong_path_type("must have type string", || construct_dynamic_scan(dynamic_scan_input_with(StructField::not_null("path", DataType::BOOLEAN))))]
    #[case::wrong_size_type("must have type long", || construct_dynamic_scan(dynamic_scan_input_with(StructField::not_null("size", DataType::STRING))))]
    #[case::wrong_filemod_type("must have type long", || construct_dynamic_scan(dynamic_scan_input_with(StructField::not_null("filemod", DataType::STRING))))]
    #[case::missing_dv("`dv`", || construct_dynamic_scan(dynamic_scan_input_missing("dv")))]
    #[case::wrong_dv_type("deletion-vector column `dv` must have type", || construct_dynamic_scan(dynamic_scan_input_with(StructField::nullable("dv", DataType::STRING))))]
    #[case::non_nullable_dv("deletion-vector column `dv` must be nullable", || construct_dynamic_scan(dynamic_scan_input_with(StructField::not_null("dv", DeletionVectorDescriptor::to_schema()))))]
    #[case::opaque_base_url("must be hierarchical and end in `/`", || {
        let input = dynamic_scan_input_schema();
        DynamicScan::try_new(
            &input,
            dynamic_scan_output_schema(),
            FileType::Parquet,
            url::Url::parse("mailto:user@example.com").unwrap(),
            ["version"],
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
            Some(column_name!("dv")),
        )
    })]
    #[case::base_url_without_trailing_slash("must be hierarchical and end in `/`", || {
        let input = dynamic_scan_input_schema();
        DynamicScan::try_new(
            &input,
            dynamic_scan_output_schema(),
            FileType::Parquet,
            url::Url::parse("s3://bucket/table/data").unwrap(),
            ["version"],
            column_name!("path"),
            column_name!("size"),
            column_name!("filemod"),
            Some(column_name!("dv")),
        )
    })]
    fn dynamic_scan_constructor_rejects_invalid_configuration(
        #[case] needle: &str,
        #[case] make: impl Fn() -> KernelResult<DynamicScan>,
    ) {
        assert_result_error_with_message(make(), needle);
    }

    #[test]
    fn dynamic_scan_attachment_revalidates_input_schema() {
        let input = dynamic_scan_input_with(StructField::nullable("size", DataType::LONG));
        let valid_input = dynamic_scan_input_schema();
        let dynamic_scan = dynamic_scan_node(&valid_input, dynamic_scan_output_schema()).unwrap();
        assert_result_error_with_message(
            vals(input).dynamic_scan(dynamic_scan),
            "required column `size` is nullable",
        );
    }

    #[test]
    fn dynamic_scan_attachment_revalidates_base_url() {
        let input = dynamic_scan_input_schema();
        let mut dynamic_scan = dynamic_scan_node(&input, dynamic_scan_output_schema()).unwrap();
        dynamic_scan.base_url = url::Url::parse("s3://bucket/table/data").unwrap();

        assert_result_error_with_message(
            vals(input).dynamic_scan(dynamic_scan),
            "must be hierarchical and end in `/`",
        );
    }
}

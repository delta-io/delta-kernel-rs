use std::sync::Arc;

use super::action_set::{ACTION_KEY, ActionSet, ActionSource};
use super::{VERSION, sources};
use crate::action_reconciliation::file_metadata::{
    PARTITION_VALUES_FIELD as PARTITION_VALUES,
    PARTITION_VALUES_PARSED_FIELD as PARTITION_VALUES_PARSED, STATS_FIELD as STATS,
};
use crate::actions::{
    ADD_FIELD, ADD_NAME, ADD_SCHEMA, Add, COLLATION_STATS, NUM_RECORDS, REMOVE_NAME, STATS_PARSED,
    TIGHT_BOUNDS, get_all_actions_schema,
};
use crate::checkpoint::CheckpointInfo;
use crate::checkpoint::collation_stats::source_collation_stats;
use crate::expressions::{
    ColumnName, Expression as Expr, Predicate, UnaryExpressionOp, col, column_name, expr, lit,
    null_lit,
};
use crate::log_segment::LogSegment;
use crate::metrics::{MetadataPlanningReport, ReplayBase};
use crate::plans::RelationRef;
use crate::scan::{PartitionValuesOptions, StatsOptions, map_to_struct_options};
use crate::schema::compare::data_types_equal_ignoring_metadata;
use crate::schema::{
    CheckpointFieldKind, DataType, SchemaRef, SchemaStructPatchBuilder, StructField, StructType,
};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::utils::FoldWithOption as _;
use crate::{KernelError, KernelResult, PlanBuilder, Version, version_as_i64};

const IS_ADD: &str = "is_add";

/// This planner centralizes schema and projection decisions shared by commits and checkpoints.
/// For each source, it constructs a plan that:
///
/// 1. Derives action reads and identity keys from the replay intent and source. A file may contain
///    structured stats, JSON stats, or both; the planner selects the representation to read.
/// 2. Projects metadata before filtering, parsing JSON stats or deserializing partition values from
///    `map<string, string>` when needed for filtering or requested output.
/// 3. Applies data skipping unless the user requests JSON stats without structured output.
/// 4. Projects metadata after filtering into the stats and partition shape requested by the user.
#[derive(Clone)]
pub(crate) struct MetadataPlanner<'a> {
    pub(crate) segment: &'a LogSegment,
    use_compactions: bool,
    prefer_reading_json_over_structured_stats: bool,
    pub(crate) actions: ActionSet,
    pub(crate) checkpoint_info: Option<Arc<CheckpointInfo>>,
    pub(crate) stats: StatsOptions,
    pub(crate) partitions: PartitionValuesOptions,
    pub(crate) stats_schema: Option<SchemaRef>,
    pub(crate) output_stats_schema: Option<SchemaRef>,
    pub(crate) parsed_partition_schema: Option<SchemaRef>,
    pub(crate) read_collations: bool,
    pub(crate) stats_filter: Option<Predicate>,
    report: MetadataPlanningReport,
}

/// The statistics representation present in a metadata plan.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StatsKind {
    None,
    Json,
    Struct,
    Both,
}

impl<'a> MetadataPlanner<'a> {
    /// Binds the source context for one metadata plan. Callers supply resolved metadata schemas.
    pub(crate) fn new(segment: &'a LogSegment, actions: ActionSet, use_compactions: bool) -> Self {
        Self {
            segment,
            use_compactions,
            prefer_reading_json_over_structured_stats: false,
            actions,
            checkpoint_info: None,
            stats: StatsOptions::none(),
            partitions: PartitionValuesOptions::default(),
            stats_schema: None,
            output_stats_schema: None,
            parsed_partition_schema: None,
            read_collations: false,
            stats_filter: None,
            report: MetadataPlanningReport::default(),
        }
    }

    /// Returns metadata planning metrics, including partial state on error.
    pub(crate) fn report(&self) -> MetadataPlanningReport {
        MetadataPlanningReport {
            stats: self.stats.clone(),
            partition_values: self.partitions.clone(),
            read_collations: self.read_collations,
            has_filter: self.stats_filter.is_some(),
            ..self.report.clone()
        }
    }

    pub(crate) fn with_checkpoint_info(
        mut self,
        checkpoint_info: impl Into<Option<Arc<CheckpointInfo>>>,
    ) -> Self {
        self.checkpoint_info = checkpoint_info.into();
        self
    }

    pub(crate) fn with_stats(mut self, stats: StatsOptions) -> Self {
        self.stats = stats;
        self
    }

    /// Prefers the source JSON column over structured stats, including rows where JSON is NULL.
    pub(crate) fn with_prefer_reading_json_over_structured_stats(mut self) -> Self {
        self.prefer_reading_json_over_structured_stats = true;
        self
    }

    /// Sets the resolved schemas used to read statistics and project structured output.
    pub(crate) fn with_stats_schemas(
        mut self,
        read: Option<SchemaRef>,
        output: Option<SchemaRef>,
    ) -> Self {
        self.stats_schema = read;
        self.output_stats_schema = output;
        self
    }

    pub(crate) fn with_partition_values(
        mut self,
        options: PartitionValuesOptions,
        parsed_schema: Option<SchemaRef>,
    ) -> Self {
        self.partitions = options;
        self.parsed_partition_schema = parsed_schema;
        self
    }

    pub(crate) fn with_read_collations(mut self, read_collations: bool) -> Self {
        self.read_collations = read_collations;
        self
    }

    /// Enables scan pruning before replay; only use when a conservative superset is acceptable.
    pub(crate) fn with_stats_filter(mut self, predicate: Option<Predicate>) -> Self {
        self.stats_filter = predicate;
        self
    }

    // TODO(#4107): Consume the configured planner in replay instead of mutating source builders.
    /// Reconstructs requested actions with the configured stats and partition representations.
    /// Uses the caller's resolved schemas and options; sources supply `version`.
    /// Checkpoint file actions require a resolved shape. Winning domain deletions are retained.
    pub(crate) fn replay(&mut self) -> KernelResult<PlanBuilder> {
        self.report.replay_base = Some(if self.segment.checkpoint_version.is_some() {
            ReplayBase::Checkpoint
        } else {
            ReplayBase::Empty
        });
        self.report.base_version = self.segment.checkpoint_version;
        let commits = self.commit_actions(self.segment.checkpoint_version)?;
        let checkpoint = self.checkpoint_actions()?;
        self.replay_actions(commits, checkpoint)
    }

    /// Builds normalized live adds from a CRC with the supplied version and action key.
    /// Requires [`ActionSet::live_adds`].
    pub(crate) fn crc_adds(
        &mut self,
        version: Version,
        files: Vec<Add>,
    ) -> KernelResult<PlanBuilder> {
        self.report.replay_base = Some(ReplayBase::Crc);
        self.report.base_version = Some(version);
        self.build_metadata_plan(ActionSource::Crc, None, |schema| {
            sources::crc_arm(files, version, self.actions, schema)
        })
    }

    /// Normalizes a complete live-add relation without reading its rows into Kernel.
    /// Returns `None` when its retained statistics cannot serve the requested output.
    pub(crate) fn relation_adds(
        &self,
        version: Version,
        relation: RelationRef,
    ) -> KernelResult<Option<PlanBuilder>> {
        let schema = relation.schema().clone();
        let add = schema
            .field(ADD_NAME)
            .ok_or_else(|| KernelError::schema("metadata relation must contain an 'add' struct"))?;
        let DataType::Struct(add) = add.data_type() else {
            return Err(KernelError::schema(
                "metadata relation 'add' must be a struct",
            ));
        };
        // These are required action payloads even when a permissive read schema marks them
        // nullable.
        for field in ADD_SCHEMA.fields().filter(|field| {
            matches!(
                field.name().as_str(),
                "path" | "size" | "partitionValues" | "modificationTime" | "dataChange"
            )
        }) {
            let source = add.field(field.name()).ok_or_else(|| {
                KernelError::schema(format!(
                    "metadata relation is missing required field 'add.{}'",
                    field.name(),
                ))
            })?;
            if !data_types_equal_ignoring_metadata(source.data_type(), field.data_type()) {
                return Err(KernelError::schema(format!(
                    "metadata relation field 'add.{}' has type {}, expected {}",
                    field.name(),
                    source.data_type(),
                    field.data_type(),
                )));
            }
        }
        let has_json = match add.field(STATS).map(StructField::data_type) {
            Some(data_type) if data_type == &DataType::STRING => true,
            None => false,
            Some(_) => {
                return Err(KernelError::schema(
                    "metadata relation 'add.stats' must be STRING",
                ));
            }
        };
        let native = match add.field(STATS_PARSED).map(StructField::data_type) {
            Some(DataType::Struct(stats)) => Some(stats.as_ref()),
            None => None,
            Some(_) => {
                return Err(KernelError::schema(
                    "metadata relation 'add.stats_parsed' must be a struct",
                ));
            }
        };
        let native_serves_output = native.is_some_and(|native| {
            native.contains(NUM_RECORDS)
                && self.stats_schema.as_ref().is_none_or(|required| {
                    relation_fields_cover(native, required, true /* file_level */)
                })
        });
        let needs_stats = self.stats.synthesize_json || self.stats_schema.is_some();
        if self.read_collations
            && !has_json
            && native.is_none_or(|stats| !stats.contains(COLLATION_STATS))
        {
            return Ok(None);
        }
        if needs_stats && !has_json && !native_serves_output {
            return Ok(None);
        }
        let mut planner = self.clone();
        if has_json && !native_serves_output {
            planner.prefer_reading_json_over_structured_stats = true;
        }
        planner
            .build_metadata_plan(ActionSource::Relation, Some(&schema), |required| {
                let version = version_as_i64(version)?;
                let fields = required
                    .fields()
                    .map(|field| {
                        if field.name() == VERSION {
                            Ok(lit(version))
                        } else {
                            relation_field(&schema, field, &column_name!(ADD_NAME))
                        }
                    })
                    .collect::<KernelResult<Vec<_>>>()?;
                PlanBuilder::relation_source(relation).project(Expr::struct_from(fields), required)
            })
            .map(Some)
    }

    /// Builds checkpoint actions for the replay intent, reading tombstones only when requested.
    /// Returns an empty relation when no checkpoint exists.
    ///
    /// ## SQL equivalent (live adds with tombstones):
    ///
    /// SELECT STRUCT(
    ///          add.* EXCEPT (
    ///            stats_parsed, partitionValues_parsed
    ///          ),
    ///          add.stats_parsed AS stats_parsed,
    ///          add.partitionValues_parsed AS partitionValues_parsed
    ///        ) AS add,
    ///        remove,
    ///        version,
    ///        action_key(add, remove) AS action_key
    /// FROM checkpoint_actions
    /// WHERE add.path IS NOT NULL OR remove.path IS NOT NULL
    ///
    /// When JSON stats are preferred or native parsed stats are absent, stats are parsed with
    /// `FROM_JSON(add.stats, physical_stats)`. Missing native partition values are parsed with
    /// `MAP_TO_STRUCT(add.partitionValues, physical_partitions)`. Parsed fields are omitted when
    /// unrequested or their schema is absent.
    /// JSON stats are retained or synthesized only when requested.
    /// Without tombstones, remove fields are omitted from the read, filter, and key.
    pub(crate) fn checkpoint_actions(&mut self) -> KernelResult<PlanBuilder> {
        self.report.replay_base = Some(if self.segment.checkpoint_version.is_some() {
            ReplayBase::Checkpoint
        } else {
            ReplayBase::Empty
        });
        self.report.base_version = self.segment.checkpoint_version;
        let checkpoint_info = self.checkpoint_info.as_deref();
        let mut report = std::mem::take(&mut self.report);
        let result = self.build_metadata_plan(
            ActionSource::Checkpoint,
            checkpoint_info.map(|info| info.leaf_checkpoint_schema.as_ref()),
            |schema| {
                sources::checkpoint_actions(
                    self.segment,
                    checkpoint_info,
                    self.actions,
                    schema,
                    &mut report,
                )
            },
        );
        self.report = report;
        result
    }

    /// Builds commit actions and identity keys needed to reconstruct the requested state.
    /// When `base_version` is set, only commits newer than that base are read.
    /// Reconstructing live adds always reads commit removes, even when tombstones are not
    /// requested.
    ///
    /// ## SQL equivalent (live adds with tombstones):
    ///
    /// SELECT STRUCT(
    ///          add.* EXCEPT (stats_parsed, partitionValues_parsed),
    ///          FROM_JSON(add.stats, physical_stats) AS stats_parsed,
    ///          MAP_TO_STRUCT(add.partitionValues, physical_partitions) AS partitionValues_parsed
    ///        ) AS add,
    ///        remove,
    ///        version,
    ///        action_key(add, remove) AS action_key
    /// FROM json_commits
    /// WHERE add.path IS NOT NULL OR remove.path IS NOT NULL
    ///
    /// Parsed fields are omitted when unrequested or their schema is absent.
    /// JSON stats are retained or synthesized only when requested.
    /// Unrequested tombstones retain their rows and keys for replay without the remove payload.
    pub(crate) fn commit_actions(
        &mut self,
        base_version: Option<Version>,
    ) -> KernelResult<PlanBuilder> {
        let mut report = std::mem::take(&mut self.report);
        let result = self.build_metadata_plan(ActionSource::Commit, None, |schema| {
            sources::commit_arm(
                self.segment,
                base_version,
                schema,
                self.use_compactions,
                &mut report,
            )
        });
        self.report = report;
        result
    }

    /// Reads and filters selected actions, attaches their identity key, then prepares metadata.
    /// Representation is determined from the source shape and the requested options.
    fn build_metadata_plan(
        &self,
        source: ActionSource,
        source_schema: Option<&StructType>,
        read_source: impl FnOnce(SchemaRef) -> KernelResult<PlanBuilder>,
    ) -> KernelResult<PlanBuilder> {
        let (read_schema, current_stats_kind, has_struct_partitions) =
            self.read_schema(source, source_schema)?;
        let (key_field, key_expr) = self.actions.key(source)?;
        let plan = read_source(read_schema)?
            .filter(self.actions.predicate_from_source(source))?
            .project_patch(|patch| {
                let patch = patch.append(key_field, key_expr);
                if self.actions.reads_removes(source) && !self.actions.include_tombstones {
                    // The key still cancels older adds without carrying the remove payload.
                    patch.drop(REMOVE_NAME)
                } else {
                    patch
                }
            })?;
        if !self.actions.live_adds {
            return Ok(plan);
        }
        let (plan, current_stats_kind) =
            self.prepare_metadata(plan, current_stats_kind, has_struct_partitions)?;
        let plan = plan.try_fold_with(self.stats_filter.as_ref(), |plan, predicate| {
            plan.filter(Predicate::or(col!(ADD_NAME).is_null(), predicate.clone()))
        })?;
        self.project_output(plan, current_stats_kind)
    }

    /// Prunes reads to selected actions and the required metadata representations.
    ///
    /// # Returns
    ///
    /// `(read_schema, stats_kind, has_struct_partitions)`: the requested read schema, its stats
    /// representation, and whether the schema includes native `add.partitionValues_parsed`.
    fn read_schema(
        &self,
        source: ActionSource,
        source_schema: Option<&StructType>,
    ) -> KernelResult<(SchemaRef, StatsKind, bool)> {
        let selected = self.actions.schema(source)?;
        let action_patch =
            SchemaStructPatchBuilder::new().append(StructField::nullable(VERSION, DataType::LONG));
        // Only file actions require resolving checkpoint information and statistics.
        // If there are no file actions, exit early.
        if !self.actions.live_adds {
            return Ok((
                Arc::new(action_patch.build(&selected)?),
                StatsKind::None,
                false,
            ));
        }
        let file_schema = source_schema.unwrap_or(get_all_actions_schema());
        let add_field = file_schema.field(ADD_NAME).unwrap_or(&ADD_FIELD);
        let file_add_schema = match add_field.data_type() {
            DataType::Struct(add) => add,
            data_type => {
                return Err(KernelError::schema(format!(
                    "metadata source field '{ADD_NAME}' must be a struct, found {}",
                    data_type.kind_name(),
                )));
            }
        };
        let get_type_of = |name: &str| file_add_schema.field(name).map(StructField::data_type);

        // A schema patch to apply to `ADD_SCHEMA`
        let patch = SchemaStructPatchBuilder::new();

        // Decide what kind of stats to read from the file by transforming `ADD_SCHEMA` based on the
        // `file_schema` and table-derived stats schema.
        let has_json_stats = get_type_of(STATS) == Some(&DataType::STRING);
        let needs_only_json_stats = self.stats.synthesize_json
            && self.output_stats_schema.is_none()
            && self.stats_filter.is_none();
        let read_json_stats = has_json_stats
            && (self.prefer_reading_json_over_structured_stats || needs_only_json_stats);
        let (patch, stats_kind) = match (self.stats_schema.as_ref(), get_type_of(STATS_PARSED)) {
            // Parsed statistics are requested and present in the file
            (Some(required_stats), Some(DataType::Struct(file_parsed_stats)))
                if !read_json_stats
                    && file_parsed_stats.contains(NUM_RECORDS)
                    && LogSegment::structs_have_compatible_types(
                        file_parsed_stats,
                        required_stats,
                        STATS_PARSED,
                        CheckpointFieldKind::Stats,
                    ) =>
            {
                let stats_schema = required_stats.clone().try_fold_with(
                    source_collation_stats(file_schema).filter(|_| self.read_collations),
                    |stats, field| {
                        SchemaStructPatchBuilder::new()
                            .append(field.clone())
                            .build(&stats)
                            .map(Arc::new)
                    },
                )?;
                let stats_parsed_field = StructField::nullable(STATS_PARSED, stats_schema);
                let patch = patch.insert_after(STATS, stats_parsed_field);
                if self.stats.synthesize_json && has_json_stats {
                    (patch, StatsKind::Both)
                } else {
                    (patch.drop(STATS), StatsKind::Struct)
                }
            }
            // Json stats are used either by the dataskipping filter or are requested by the user
            _ if self.stats.synthesize_json || self.stats_schema.is_some() => {
                (patch, StatsKind::Json)
            }
            // Neither the user nor the data skipping filter needs stats. Drop them.
            _ => (patch.drop(STATS), StatsKind::None),
        };

        // Decide what kind of partition values to read from the file by transforming `ADD_SCHEMA`
        // based on `file_schema` and `parsed_partition_schema`.
        let (add_patch, has_struct_partitions) = match (
            self.parsed_partition_schema.as_ref(),
            get_type_of(PARTITION_VALUES_PARSED),
        ) {
            (Some(required), Some(DataType::Struct(native)))
                if match source {
                    // A retained projection can omit values still available in the string map.
                    ActionSource::Relation => {
                        relation_fields_cover(native, required, false /* file_level */)
                    }
                    _ => LogSegment::structs_have_compatible_types(
                        native,
                        required,
                        PARTITION_VALUES_PARSED,
                        CheckpointFieldKind::PartitionValues,
                    ),
                } =>
            {
                let field = StructField::nullable(PARTITION_VALUES_PARSED, required.clone());
                (patch.insert_after(PARTITION_VALUES, field), true)
            }
            _ => (patch, false),
        };

        let read_schema = action_patch
            .replace(
                ADD_NAME,
                StructField::nullable(ADD_NAME, add_patch.build(&ADD_SCHEMA)?),
            )
            .build(&selected)?;
        Ok((Arc::new(read_schema), stats_kind, has_struct_partitions))
    }

    /// Adds structured metadata needed by the stats filter or requested output when the source
    /// could not provide compatible native fields.
    ///
    /// * JSON stats are parsed with `stats_schema`, retaining JSON when requested alongside them.
    /// * `add.partitionValues_parsed` is inserted when parsed partition values is not already
    ///   present; the string map remains.
    /// * Dataskipping adds top-level `is_add`
    fn prepare_metadata(
        &self,
        plan: PlanBuilder,
        mut stats: StatsKind,
        has_struct_partitions: bool,
    ) -> KernelResult<(PlanBuilder, StatsKind)> {
        let parse_for_filter = self.stats_filter.is_some();
        let should_parse_stats =
            stats == StatsKind::Json && (!self.stats.synthesize_json || parse_for_filter);
        let stats_schema_to_parse = self.stats_schema.as_ref().filter(|_| should_parse_stats);
        let partition_schema_to_parse = self
            .parsed_partition_schema
            .as_ref()
            .filter(|_| !has_struct_partitions);
        let plan = plan.project_patch(|patch| {
            patch
                .fold_with(stats_schema_to_parse, |patch, schema| {
                    let field = StructField::nullable(STATS_PARSED, schema.clone());
                    let expr = Expr::parse_json(col!(ADD_NAME, STATS), Arc::clone(schema));
                    let patch = if self.stats.synthesize_json {
                        stats = StatsKind::Both;
                        patch
                    } else {
                        stats = StatsKind::Struct;
                        patch.drop_at([ADD_NAME], STATS)
                    };
                    patch.insert_after_at([ADD_NAME], STATS, field, expr)
                })
                .fold_with(partition_schema_to_parse, |patch, schema| {
                    let field = StructField::nullable(PARTITION_VALUES_PARSED, schema.clone());
                    let expr = Expr::map_to_struct(
                        col!(ADD_NAME, PARTITION_VALUES),
                        map_to_struct_options(self.partitions.timestamp_timezone.as_deref()),
                    );
                    patch.insert_after_at([ADD_NAME], PARTITION_VALUES, field, expr)
                })
                .fold_with(parse_for_filter.then_some(()), |patch, _| {
                    let field = StructField::not_null(IS_ADD, DataType::BOOLEAN);
                    patch.append(field, expr!(is_not_null(col("add.path"))))
                })
        })?;
        Ok((plan, stats))
    }

    /// Reconciles version-tagged commits with an already-reconciled checkpoint or CRC base.
    /// Inputs must carry the action key and the same schema, normalized by metadata planning.
    /// Commit versions must be strictly newer than the base. Retention is left to the consumer.
    /// Non-content actions aggregate together. Content actions aggregate the tail and anti-join the
    /// base; when only JSON commits exist, the builder eliminates the empty base and anti-join.
    pub(crate) fn replay_actions(
        &self,
        commits: PlanBuilder,
        checkpoint: PlanBuilder,
    ) -> KernelResult<PlanBuilder> {
        if !self.actions.contains_content_actions() {
            return self
                .latest_by_key(PlanBuilder::union_all([checkpoint, commits])?)?
                .project_patch(|patch| patch.drop(ACTION_KEY));
        }
        // Winning deletions cancel base keys even if retention will later expire them.
        let winners = self.latest_by_key(commits)?;
        let base = checkpoint
            .anti_join(
                winners.clone(),
                [column_name!(ACTION_KEY)],
                [column_name!(ACTION_KEY)],
            )?
            .project_patch(|patch| patch.drop(ACTION_KEY))?;
        let tail = if self.actions.include_tombstones {
            winners
        } else {
            winners.filter(self.actions.output_predicate())?
        };
        let tail = tail.project_patch(|patch| patch.drop(ACTION_KEY))?;
        PlanBuilder::union_all([tail, base])
    }

    /// Selects winning action payloads per identity, keeping deletion keys even without tombstones.
    fn latest_by_key(&self, input: PlanBuilder) -> KernelResult<PlanBuilder> {
        input.aggregate_by([column_name!(ACTION_KEY)], |mut aggs| {
            for name in self.actions.output_action_names().chain([VERSION]) {
                // Each file-identity group contains the adds and removes for a given file; winning
                // adds pass through unchanged while winning removes produce NULL adds. Non-file
                // actions have a NULL file-identity lane and group by their own identity lanes.
                // Select every payload from the winning row, including its NULL add for a remove.
                aggs = aggs.max_non_null_by(
                    ColumnName::new([name]),
                    column_name!(ACTION_KEY),
                    column_name!(VERSION),
                );
            }
            aggs
        })
    }

    /// Projects the requested stats and partition representations after pruning. Stats may contain
    /// JSON only, parsed only, both, or neither; parsed partitions are independent and omitted for
    /// unpartitioned tables. Removes filter-only fields and `is_add`, retaining the requested
    /// actions and `version` for replay.
    fn project_output(&self, plan: PlanBuilder, stats: StatsKind) -> KernelResult<PlanBuilder> {
        let output_stats_schema = self.output_stats_schema.as_ref();

        let input_schema = plan.schema().clone();
        let read_stats = get_parsed_stats_field(stats, &input_schema)?;
        plan.project_patch(|mut patch| {
            let mut patch = match stats {
                StatsKind::None => patch,
                StatsKind::Json => patch.fold_with(output_stats_schema, |patch, schema| {
                    let field = StructField::nullable(STATS_PARSED, schema.clone());
                    let expr = Expr::parse_json(col!(ADD_NAME, STATS), Arc::clone(schema));
                    patch.insert_after_at([ADD_NAME], STATS, field, expr)
                }),
                StatsKind::Struct | StatsKind::Both => {
                    if stats == StatsKind::Struct && self.stats.synthesize_json {
                        let field = StructField::nullable(STATS, DataType::STRING);
                        let expr =
                            Expr::unary(UnaryExpressionOp::TO_JSON, col!(ADD_NAME, STATS_PARSED));
                        // Match ADD_SCHEMA's field order without moving native structured stats.
                        patch = patch.insert_after_at([ADD_NAME], "dataChange", field, expr)
                    }
                    // TODO(#3535): Remove support for outputting both structured and JSON stats.
                    match (read_stats, output_stats_schema) {
                        (_, None) => patch.drop_at([ADD_NAME], STATS_PARSED),
                        (Some(read), Some(output)) if read != output.as_ref() => {
                            let mut parent = vec![ADD_NAME.into(), STATS_PARSED.into()];
                            Self::project_filter_only_stats(patch, read, output, &mut parent)
                        }
                        _ => patch,
                    }
                }
            };

            // If parsed partitions is present but was not requested, drop it.
            if self.parsed_partition_schema.is_some() && !self.partitions.parsed_struct {
                patch = patch.drop_at([ADD_NAME], PARTITION_VALUES_PARSED);
            }

            // drop the `IS_ADD` field that is only used in dataskipping filtering
            patch.fold_with(self.stats_filter.as_ref(), |patch, _| patch.drop(IS_ADD))
        })
    }

    /// Projects away stats fields omitted from structured output beneath `parent`.
    /// Missing fields are dropped as whole subtrees; only retained structs are visited.
    ///
    /// Example, showing only `minValues` for nested table columns `a.{b,c}` and `d.{e,f}`:
    /// ```text
    /// read:    minValues { a: { b, c }, d: { e, f } }
    /// output:  minValues { a: { b } }
    /// drops:   add.stats_parsed.minValues.a.c, add.stats_parsed.minValues.d
    /// ```
    /// `a` is retained, so only `a.c` is dropped. `d` is absent, so its children are not visited.
    fn project_filter_only_stats<'s>(
        mut patch: ProjectionStructPatchBuilder<'s>,
        read: &StructType,
        output: &StructType,
        parent: &mut Vec<String>,
    ) -> ProjectionStructPatchBuilder<'s> {
        for field in read.fields() {
            let output = output.field(field.name()).map(StructField::data_type);
            match (field.data_type(), output) {
                (_, None) => patch = patch.drop_at(parent.as_slice(), field.name()),
                (DataType::Struct(read), Some(DataType::Struct(output))) => {
                    parent.push(field.name().to_owned());
                    patch = Self::project_filter_only_stats(patch, read, output, parent);
                    parent.pop();
                }
                _ => {}
            }
        }
        patch
    }
}

fn get_parsed_stats_field(
    stats: StatsKind,
    schema: &StructType,
) -> KernelResult<Option<&StructType>> {
    match stats {
        StatsKind::Struct | StatsKind::Both => match schema
            .field_at(&column_name!(ADD_NAME, STATS_PARSED))?
            .data_type()
        {
            DataType::Struct(read) => Ok(Some(read.as_ref())),
            _ => Err(KernelError::schema(
                "Parsed statistics must have a struct type",
            )),
        },
        StatsKind::None | StatsKind::Json => Ok(None),
    }
}

/// Checks retained field coverage before choosing native structured metadata.
fn relation_fields_cover(input: &StructType, output: &StructType, file_level: bool) -> bool {
    output.fields().all(|field| {
        let Some(source) = input.field(field.name()) else {
            // Older metadata readers can omit this optional file-level tightness flag.
            return file_level && field.name() == TIGHT_BOUNDS;
        };
        match (source.data_type(), field.data_type()) {
            (DataType::Struct(source), DataType::Struct(target)) => {
                relation_fields_cover(source, target, false /* file_level */)
            }
            (source, target) => data_types_equal_ignoring_metadata(source, target),
        }
    })
}

/// Projects declared relation fields by name, retaining null structs and optional metadata.
fn relation_field(
    input: &StructType,
    field: &StructField,
    path: &ColumnName,
) -> KernelResult<Expr> {
    let Some(source) = input.field(field.name()) else {
        return if field.is_nullable() {
            Ok(null_lit(field.data_type().clone()))
        } else {
            Err(KernelError::schema(format!(
                "metadata relation is missing required field '{path}'",
            )))
        };
    };
    match (source.data_type(), field.data_type()) {
        (DataType::Struct(source), DataType::Struct(target)) => {
            let fields = target
                .fields()
                .map(|field| {
                    let child = path.join(&ColumnName::new([field.name()]));
                    relation_field(source, field, &child)
                })
                .collect::<KernelResult<Vec<_>>>()?;
            Ok(Expr::struct_with_nullability_from(
                fields,
                Expr::from_pred(Expr::column(path.clone()).is_not_null()),
            ))
        }
        (source, target) if data_types_equal_ignoring_metadata(source, target) => {
            Ok(Expr::column(path.clone()))
        }
        (source, target) => Err(KernelError::schema(format!(
            "metadata relation field '{path}' has type {source}, expected {target}",
        ))),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::schema::{ArrayType, MapType, schema};

    #[rstest]
    #[case::array(|schema| DataType::from(ArrayType::new(schema, true)))]
    #[case::map(|schema| DataType::from(MapType::new(DataType::STRING, schema, true)))]
    #[case::variant(|schema| DataType::Variant(Box::new(schema)))]
    #[case::file(|schema| DataType::File(Box::new(schema)))]
    fn relation_projection_checks_order_inside_non_struct_containers(
        #[case] wrap: fn(StructType) -> DataType,
        #[values(false, true)] reordered: bool,
    ) -> KernelResult<()> {
        // GIVEN: collection/wrapper cells whose nested fields have equal names and types.
        let target = schema! { nullable "x": LONG, nullable "y": LONG };
        let source = if reordered {
            schema! { nullable "y": LONG, nullable "x": LONG }
        } else {
            target.clone()
        };
        let input = StructType::try_new([StructField::nullable("cell", wrap(source))])?;
        let output = StructType::try_new([StructField::nullable("cell", wrap(target))])?;

        // WHEN: metadata normalization checks native coverage and constructs its projection.
        let covered = relation_fields_cover(&input, &output, false /* file_level */);
        let projected =
            relation_field(&input, output.field("cell").unwrap(), &column_name!("cell"));

        // THEN: unsupported nested reordering cannot relabel positional values silently.
        assert_eq!(covered, !reordered);
        assert_eq!(projected.is_ok(), !reordered);
        Ok(())
    }
}

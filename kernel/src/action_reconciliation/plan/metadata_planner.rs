use std::sync::Arc;

use super::action_set::{ACTION_KEY, ActionSet, ActionSource};
use super::{VERSION, sources};
use crate::action_reconciliation::file_metadata::{
    PARTITION_VALUES_FIELD as PARTITION_VALUES,
    PARTITION_VALUES_PARSED_FIELD as PARTITION_VALUES_PARSED, STATS_FIELD as STATS,
};
use crate::actions::{
    ADD_FIELD, ADD_NAME, ADD_SCHEMA, Add, NUM_RECORDS, REMOVE_NAME, STATS_PARSED,
    get_all_actions_schema,
};
use crate::checkpoint::CheckpointInfo;
use crate::checkpoint::collation_stats::{COLLATION_STATS, source_collation_stats};
use crate::expressions::{
    ColumnName, Expression as Expr, Predicate, UnaryExpressionOp, col, column_name, expr,
};
use crate::log_segment::LogSegment;
use crate::metrics::{MetadataPlanningReport, ReplayBase};
use crate::scan::{PartitionValuesOptions, StatsOptions, map_to_struct_options};
use crate::schema::{
    CheckpointFieldKind, DataType, SchemaRef, SchemaStructPatchBuilder, StructField, StructType,
};
use crate::struct_patch::ProjectionStructPatchBuilder;
use crate::utils::FoldWithOption as _;
use crate::{KernelError, KernelResult, PlanBuilder, Version};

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
    permissive_partition_parsing: bool,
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
            permissive_partition_parsing: false,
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

    /// Allows obsolete partition values to become null before replay removes their Adds.
    pub(crate) fn with_permissive_partition_parsing(mut self) -> Self {
        self.permissive_partition_parsing = true;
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
    /// When the checkpoint lacks native parsed metadata, `FROM_JSON(add.stats, physical_stats)`
    /// and `MAP_TO_STRUCT(add.partitionValues, physical_partitions)` replace the corresponding
    /// fields above. Parsed fields are omitted when unrequested or their schema is absent.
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
        let result =
            self.build_metadata_plan(ActionSource::Checkpoint, checkpoint_info, |schema| {
                sources::checkpoint_actions(
                    self.segment,
                    checkpoint_info,
                    self.actions,
                    schema,
                    &mut report,
                )
            });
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
    /// Native stats take precedence when usable for collation bounds and deletion-vector counts.
    fn build_metadata_plan(
        &self,
        source: ActionSource,
        checkpoint_info: Option<&CheckpointInfo>,
        read_source: impl FnOnce(SchemaRef) -> KernelResult<PlanBuilder>,
    ) -> KernelResult<PlanBuilder> {
        let (read_schema, mut current_stats_kind, has_struct_partitions) =
            self.read_schema(source, checkpoint_info)?;
        let native_stats_schema = if current_stats_kind == StatsKind::Both {
            get_parsed_stats_field(current_stats_kind, &read_schema)?
                .map(|schema| Arc::new(schema.clone()))
        } else {
            None
        };
        let (key_field, key_expr) = self.actions.key(source)?;
        let plan = read_source(read_schema)?
            .filter(self.actions.predicate_from_source(source))?
            .project_patch(|patch| {
                let patch = patch.append(key_field, key_expr).fold_with(
                    native_stats_schema.as_ref(),
                    |patch, schema| {
                        let native = col!(ADD_NAME, STATS_PARSED);
                        // Deletion vectors require a record count even when other stats are
                        // present.
                        let use_native = if schema.contains(NUM_RECORDS) {
                            Predicate::and(
                                native.clone().is_not_null(),
                                Predicate::or(
                                    col!(ADD_NAME, "deletionVector").is_null(),
                                    col!(ADD_NAME, STATS_PARSED, NUM_RECORDS).is_not_null(),
                                ),
                            )
                        } else {
                            Predicate::and(
                                native.clone().is_not_null(),
                                col!(ADD_NAME, "deletionVector").is_null(),
                            )
                        };
                        // Preserve JSON collation bounds without losing native-only rows.
                        let use_native =
                            if self.read_collations && !schema.contains(COLLATION_STATS) {
                                Predicate::and(use_native, col!(ADD_NAME, STATS).is_null())
                            } else {
                                use_native
                            };
                        let patch = if self.stats.synthesize_json {
                            let json = Expr::case_when(
                                [(
                                    use_native.clone(),
                                    Expr::unary(UnaryExpressionOp::TO_JSON, native.clone()),
                                )],
                                col!(ADD_NAME, STATS),
                            );
                            patch.replace_expr_at([ADD_NAME], STATS, json)
                        } else {
                            current_stats_kind = StatsKind::Struct;
                            patch.drop_at([ADD_NAME], STATS)
                        };
                        if !self.stats.synthesize_json
                            || self.stats_filter.is_some()
                            || self.output_stats_schema.is_some()
                        {
                            let parsed = Expr::case_when(
                                [(use_native, native)],
                                Expr::parse_json(col!(ADD_NAME, STATS), Arc::clone(schema)),
                            );
                            patch.replace_expr_at([ADD_NAME], STATS_PARSED, parsed)
                        } else {
                            patch
                        }
                    },
                );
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
        checkpoint_info: Option<&CheckpointInfo>,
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
        let file_schema = checkpoint_info
            .map(|checkpoint_info| checkpoint_info.leaf_checkpoint_schema.as_ref())
            .unwrap_or(get_all_actions_schema());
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
        // Source collation identifiers and bound types can differ from the sampled output schema.
        let stats_schema = self
            .stats_schema
            .as_ref()
            .map(|stats| {
                if self.read_collations && stats.contains(COLLATION_STATS) {
                    SchemaStructPatchBuilder::new()
                        .drop(COLLATION_STATS)
                        .build(stats)
                        .map(Arc::new)
                } else {
                    Ok(stats.clone())
                }
            })
            .transpose()?;
        let (patch, stats_kind) = match (stats_schema.as_ref(), get_type_of(STATS_PARSED)) {
            // Parsed statistics are requested and present in the file
            (Some(required_stats), Some(DataType::Struct(file_parsed_stats)))
                if LogSegment::structs_have_compatible_types(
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
                if get_type_of(STATS) == Some(&DataType::STRING) {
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
                if self.permissive_partition_parsing =>
            {
                // Read only present, compatible fields; missing values come from the raw map.
                let fields = required
                    .fields()
                    .filter(|field| {
                        native.contains(field.name())
                            && LogSegment::structs_have_compatible_types(
                                native,
                                &StructType::new_unchecked([(*field).clone()]),
                                PARTITION_VALUES_PARSED,
                                CheckpointFieldKind::PartitionValues,
                            )
                    })
                    .cloned();
                let schema = StructType::try_new(fields)?;
                if schema.num_fields() == 0 {
                    (patch, false)
                } else {
                    let field = StructField::nullable(PARTITION_VALUES_PARSED, schema);
                    (patch.insert_after(PARTITION_VALUES, field), true)
                }
            }
            (Some(required), Some(DataType::Struct(native)))
                if LogSegment::structs_have_compatible_types(
                    native,
                    required,
                    PARTITION_VALUES_PARSED,
                    CheckpointFieldKind::PartitionValues,
                ) =>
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

    /// Normalizes statistics and prepares structured metadata needed by the stats filter or
    /// requested output.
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
                        map_to_struct_options(self.partitions.timestamp_timezone.as_deref())
                            .with_null_on_invalid(self.permissive_partition_parsing),
                    );
                    patch.insert_after_at([ADD_NAME], PARTITION_VALUES, field, expr)
                })
                .fold_with(parse_for_filter.then_some(()), |patch, _| {
                    let field = StructField::not_null(IS_ADD, DataType::BOOLEAN);
                    patch.append(field, expr!(is_not_null(col("add.path"))))
                })
        })?;
        let plan = if has_struct_partitions && self.permissive_partition_parsing {
            self.fill_missing_partition_values(plan)?
        } else {
            plan
        };
        Ok((plan, stats))
    }

    // Preserve native timestamp instants while parsing only absent or incompatible fields.
    fn fill_missing_partition_values(&self, plan: PlanBuilder) -> KernelResult<PlanBuilder> {
        let Some(required) = self.parsed_partition_schema.as_ref() else {
            return Ok(plan);
        };
        let native = plan
            .schema()
            .field_at(&column_name!(ADD_NAME, PARTITION_VALUES_PARSED))?;
        let DataType::Struct(native) = native.data_type() else {
            unreachable!("resolved partition schema")
        };
        let missing = StructType::try_new(
            required
                .fields()
                .filter(|field| !native.contains(field.name()))
                .cloned(),
        )?;
        if missing.num_fields() == 0 {
            return Ok(plan);
        }
        const MISSING: &str = "partitionValues_missing";
        let exprs = required
            .fields()
            .map(|field| {
                Expr::column([
                    ADD_NAME,
                    if native.contains(field.name()) {
                        PARTITION_VALUES_PARSED
                    } else {
                        MISSING
                    },
                    field.name(),
                ])
            })
            .collect::<Vec<_>>();
        plan.project_patch(|patch| {
            patch.insert_after_at(
                [ADD_NAME],
                PARTITION_VALUES_PARSED,
                StructField::nullable(MISSING, missing),
                Expr::map_to_struct(
                    col!(ADD_NAME, PARTITION_VALUES),
                    map_to_struct_options(self.partitions.timestamp_timezone.as_deref())
                        .with_null_on_invalid(true),
                ),
            )
        })?
        .project_patch(|patch| {
            patch
                .replace_at(
                    [ADD_NAME],
                    PARTITION_VALUES_PARSED,
                    StructField::nullable(PARTITION_VALUES_PARSED, required.clone()),
                    Expr::struct_from(exprs),
                )
                .drop_at([ADD_NAME], MISSING)
        })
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
                            if self.read_collations && output.contains(COLLATION_STATS) {
                                // Parse to the sampled shape without relabeling source identifiers.
                                let json = Expr::unary(
                                    UnaryExpressionOp::TO_JSON,
                                    col!(ADD_NAME, STATS_PARSED),
                                );
                                patch.replace_at(
                                    [ADD_NAME],
                                    STATS_PARSED,
                                    StructField::nullable(STATS_PARSED, output.clone()),
                                    Expr::parse_json(json, output.clone()),
                                )
                            } else {
                                let mut parent = vec![ADD_NAME.into(), STATS_PARSED.into()];
                                Self::project_filter_only_stats(patch, read, output, &mut parent)
                            }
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

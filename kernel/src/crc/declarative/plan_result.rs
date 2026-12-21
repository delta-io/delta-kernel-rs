//! Decoding and folding the CRC aggregate's scalar rows and bounded action lists.

use std::sync::LazyLock;

use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::CrcLimits;
use super::all_files::{ADDED_FILE_TYPE, CollectedFiles, REMOVED_FILE_TYPE};
use super::common::{
    ADDED_FILES, DOMAIN_ENTRY_TYPE, DOMAINS, HISTOGRAM, KIND, REMOVED_FILES, TXN_ENTRY_TYPE, TXNS,
    histogram, kind,
};
use crate::action_reconciliation::plan::VERSION;
use crate::actions::{DomainMetadata, SetTransaction, fields};
use crate::crc::{DeletionVectorStatsDelta, FileSizeHistogram, FileStatsDelta};
use crate::engine_data::{GetData, RowVisitor, TypedGetData as _};
use crate::expressions::TryFromStructRows;
use crate::plans::{Plan, PlanExecutor};
use crate::schema::{
    ArrayType, ColumnName, ColumnNamesAndTypes, DataType, StructType, ToSchema as _, schema,
};
use crate::{KernelError, KernelResult, Version};

/// Scalar columns of one aggregate group.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct DeclarativeCrcPlanResult {
    pub(super) kind: Option<i64>,
    pub(super) size_bucket: Option<i64>,
    pub(super) dv_bucket: Option<i64>,
    version: Option<i64>,
    pub(super) files: Option<i64>,
    bytes: Option<i64>,
    deleted_rows: Option<i64>,
    pub(super) operation: Option<String>,
    pub(super) histogram: Option<i64>,
}

impl DeclarativeCrcPlanResult {
    pub(super) fn commit_version(&self) -> KernelResult<Version> {
        let version = self
            .version
            .ok_or_else(|| KernelError::missing_data("Missing CRC commit version"))?;
        to_version(version)
    }

    fn in_size_histogram(&self) -> bool {
        matches!(self.histogram, None | Some(histogram::SIZE))
    }

    fn in_dv_histogram(&self) -> bool {
        matches!(self.histogram, None | Some(histogram::DV))
    }

    pub(super) fn invalid_file_stats(&self) -> Option<&'static str> {
        if self.in_size_histogram() && self.size_bucket.is_none_or(|bin| bin < 0) {
            Some("a live file has a missing or negative size")
        } else if self.in_dv_histogram() && self.dv_bucket == Some(-1) {
            Some("a live file has a deletion vector with a negative cardinality")
        } else {
            None
        }
    }
}

#[derive(Default)]
pub(super) struct PlanRows {
    pub(super) rows: Vec<DeclarativeCrcPlanResult>,
    pub(super) txns: Entries<SetTransaction>,
    pub(super) domains: Entries<DomainMetadata>,
    pub(super) files: Option<CollectedFiles>,
    /// The limits the plan's lists were collected with.
    pub(super) limits: CrcLimits,
}

pub(super) struct Entries<T> {
    pub(super) entries: Vec<(Option<Version>, T)>,
    pub(super) dropped: bool,
}

impl<T> Default for Entries<T> {
    fn default() -> Self {
        Self {
            entries: vec![],
            dropped: false,
        }
    }
}

/// Runs `plan`, whose lists were collected with `limits`.
pub(super) fn execute(
    executor: &dyn PlanExecutor,
    plan: Plan,
    limits: &CrcLimits,
) -> KernelResult<PlanRows> {
    let mut result = PlanRows {
        limits: *limits,
        files: plan
            .schema
            .field(ADDED_FILES)
            .map(|_| CollectedFiles::default()),
        ..Default::default()
    };
    // The typed decoder handles scalar columns. Struct lists need a nested visitor on the
    // same batch, before ownership passes to the decoder.
    let batches = executor.execute_plan(plan)?.into_data()?.map(|batch| {
        let batch = batch?;
        result.visit_rows_of(batch.as_ref())?;
        Ok(batch)
    });
    result.rows = Vec::collect_batches(batches)?;
    Ok(result)
}

impl RowVisitor for PlanRows {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static BASE: LazyLock<StructType> = LazyLock::new(|| {
            schema! {
                nullable KIND: LONG,
                nullable VERSION: LONG,
                nullable HISTOGRAM: LONG,
                nullable TXNS: (ArrayType::new(DataType::from(TXN_ENTRY_TYPE.clone()), false)),
                nullable DOMAINS: (ArrayType::new(DataType::from(DOMAIN_ENTRY_TYPE.clone()), false)),
            }
        });
        static COLUMNS: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| BASE.leaves(None));
        static WITH_FILES: LazyLock<ColumnNamesAndTypes> = LazyLock::new(|| {
            let files = schema! {
                nullable ADDED_FILES: (ArrayType::new(ADDED_FILE_TYPE.clone(), false)),
                nullable REMOVED_FILES: (ArrayType::new(REMOVED_FILE_TYPE.clone(), false)),
            };
            StructType::new_unchecked(BASE.fields().chain(files.fields()).cloned()).leaves(None)
        });
        if self.files.is_some() {
            WITH_FILES.as_ref()
        } else {
            COLUMNS.as_ref()
        }
    }

    fn visit<'a>(&mut self, count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [kind, version, histogram, txns, domains, file_lists @ ..] = getters else {
            return Err(KernelError::internal_error("Wrong CRC list getter count"));
        };
        let mut file_lists = match (&mut self.files, file_lists) {
            (Some(files), [adds, removes]) => Some((files, *adds, *removes)),
            (None, []) => None,
            _ => return Err(KernelError::internal_error("Wrong CRC file getter count")),
        };
        for row in 0..count {
            let version = version.get_opt(row, VERSION)?.map(to_version).transpose()?;
            let limits = self.limits;
            // File-size bins carry no lists.
            let file_lists = match histogram.get_opt(row, HISTOGRAM)? {
                Some(histogram::SIZE) => None,
                _ => file_lists.as_mut(),
            };
            match (kind.get_opt(row, KIND)?, file_lists) {
                (Some(kind::LISTS), _) => {
                    let limit = limits.set_transactions;
                    self.txns.read_versioned(*txns, row, TXNS, limit)?;
                    let limit = limits.domain_metadata;
                    self.domains.read_versioned(*domains, row, DOMAINS, limit)?;
                }
                (Some(kind::ADD), Some((files, adds, _))) => {
                    let limit = limits.all_files;
                    files.added.read(*adds, row, ADDED_FILES, version, limit)?;
                }
                (Some(kind::REMOVE), Some((files, _, removes))) => {
                    let limit = limits.all_files;
                    files
                        .removed
                        .read(*removes, row, REMOVED_FILES, version, limit)?;
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl<T> Entries<T> {
    fn read<'a>(
        &mut self,
        getter: &'a dyn GetData<'a>,
        row: usize,
        name: &str,
        version: Option<Version>,
        limit: usize,
    ) -> KernelResult<()>
    where
        List<T>: RowVisitor,
    {
        let mut list = List(vec![]);
        if let Some(values) = getter.get_struct_list(row, name)? {
            values.visit_with(&mut list)?;
        }
        // Lists are collected up to one more than `limit`, so a longer list means more values.
        self.dropped |= list.0.len() > limit;
        self.entries
            .extend(list.0.into_iter().map(|value| (version, value)));
        Ok(())
    }

    /// Like [`Self::read`], for a list whose entries carry their own version.
    fn read_versioned<'a>(
        &mut self,
        getter: &'a dyn GetData<'a>,
        row: usize,
        name: &str,
        limit: usize,
    ) -> KernelResult<()>
    where
        Versioned<T>: RowVisitor,
    {
        let mut list = Versioned(vec![]);
        if let Some(values) = getter.get_struct_list(row, name)? {
            values.visit_with(&mut list)?;
        }
        self.dropped |= list.0.len() > limit;
        self.entries.extend(list.0);
        Ok(())
    }
}

/// List entries with their commit version: a `version` leaf followed by the action's leaves.
pub(super) struct Versioned<T>(Vec<(Option<Version>, T)>);

impl<T> Versioned<T>
where
    List<T>: RowVisitor,
{
    fn visit_entries<'a>(
        &mut self,
        count: usize,
        getters: &[&'a dyn GetData<'a>],
    ) -> KernelResult<()> {
        let [version, action @ ..] = getters else {
            return Err(KernelError::internal_error(
                "Missing CRC list entry version",
            ));
        };
        let mut actions = List(vec![]);
        actions.visit(count, action)?;
        for (row, action) in actions.0.into_iter().enumerate() {
            let version = version.get_opt(row, VERSION)?.map(to_version).transpose()?;
            self.0.push((version, action));
        }
        Ok(())
    }
}

impl RowVisitor for Versioned<SetTransaction> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| TXN_ENTRY_TYPE.leaves(None));
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.visit_entries(count, getters)
    }
}

impl RowVisitor for Versioned<DomainMetadata> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static LEAVES: LazyLock<ColumnNamesAndTypes> =
            LazyLock::new(|| DOMAIN_ENTRY_TYPE.leaves(None));
        LEAVES.as_ref()
    }

    fn visit<'a>(&mut self, count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        self.visit_entries(count, getters)
    }
}

pub(super) struct List<T>(pub(super) Vec<T>);

impl RowVisitor for List<SetTransaction> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        SetTransaction::leaf_columns().as_ref()
    }

    fn visit<'a>(&mut self, count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [id, version, updated] = getters else {
            return Err(KernelError::internal_error(
                "Wrong transaction getter count",
            ));
        };
        for row in 0..count {
            self.0.push(SetTransaction::new(
                id.get(row, fields::APP_ID)?,
                version.get(row, fields::VERSION)?,
                updated.get_opt(row, fields::LAST_UPDATED)?,
            ));
        }
        Ok(())
    }
}

impl RowVisitor for List<DomainMetadata> {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        DomainMetadata::leaf_columns().as_ref()
    }

    fn visit<'a>(&mut self, count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        let [domain, configuration, removed] = getters else {
            return Err(KernelError::internal_error("Wrong domain getter count"));
        };
        for row in 0..count {
            let domain: String = domain.get(row, fields::DOMAIN)?;
            let configuration: String = configuration.get(row, fields::CONFIGURATION)?;
            self.0
                .push(if removed.get_opt(row, fields::REMOVED)?.unwrap_or(false) {
                    DomainMetadata::remove(domain, configuration)
                } else {
                    DomainMetadata::new(domain, configuration)
                });
        }
        Ok(())
    }
}

fn to_version(version: i64) -> KernelResult<Version> {
    Version::try_from(version).map_err(|_| KernelError::internal_error("negative commit version"))
}

/// Folds the size and DV buckets into independent histograms, each row into the ones its
/// `histogram` code names. A full plan has only adds.
pub(super) fn file_stats_delta(
    added: &[DeclarativeCrcPlanResult],
    removed: &[DeclarativeCrcPlanResult],
    size_boundaries: Option<&[i64]>,
) -> KernelResult<FileStatsDelta> {
    let mut histogram = size_boundaries
        .map(|boundaries| FileSizeHistogram::create_empty_with_boundaries(boundaries.to_vec()))
        .transpose()?;
    let mut dv = DeletionVectorStatsDelta::default();
    let mut delta = FileStatsDelta::default();
    for (rows, sign) in [(added, 1i64), (removed, -1i64)] {
        let (mut files, mut bytes) = (0i64, 0i64);
        for row in rows {
            let count = non_negative(row.files.unwrap_or(0))?;
            if row.in_size_histogram() {
                let size = non_negative(row.bytes.unwrap_or(0))?;
                add_checked(&mut files, count)?;
                add_checked(&mut bytes, size)?;
                if let Some(histogram) = &mut histogram {
                    add_to_bin(&mut histogram.file_counts, row.size_bucket, sign * count)?;
                    add_to_bin(&mut histogram.total_bytes, row.size_bucket, sign * size)?;
                }
            }
            if !row.in_dv_histogram() {
                continue;
            }
            // Files without a DV belong to bin zero but don't count towards the DV total.
            add_to_bin(
                &mut dv.net_histogram,
                row.dv_bucket.or(Some(0)),
                sign * count,
            )?;
            if row.dv_bucket.is_some() {
                add_checked(&mut dv.net_deletion_vectors, sign * count)?;
                let deleted = non_negative(row.deleted_rows.unwrap_or(0))?;
                add_checked(&mut dv.net_deleted_records, sign * deleted)?;
            }
        }
        if sign > 0 {
            (delta.gross_add_files, delta.gross_add_bytes) = (files as u64, bytes as u64);
        } else {
            (delta.gross_remove_files, delta.gross_remove_bytes) = (files as u64, bytes as u64);
        }
    }
    delta.net_histogram = histogram;
    delta.deletion_vector_stats = Some(dv);
    Ok(delta)
}

fn add_to_bin(bins: &mut [i64], index: Option<i64>, value: i64) -> KernelResult<()> {
    let bin = index
        .and_then(|index| usize::try_from(index).ok())
        .and_then(|index| bins.get_mut(index))
        .ok_or_else(|| KernelError::internal_error("CRC bin out of range"))?;
    add_checked(bin, value)
}

fn add_checked(total: &mut i64, value: i64) -> KernelResult<()> {
    *total = total.checked_add(value).ok_or_else(overflow)?;
    Ok(())
}

// A negative sum of non-negative values means the executor wrapped.
fn non_negative(value: i64) -> KernelResult<i64> {
    if value < 0 {
        Err(overflow())
    } else {
        Ok(value)
    }
}

fn overflow() -> KernelError {
    KernelError::ChecksumWriteUnsupported(
        "Cannot resolve a CRC to write: the table's file statistics overflow".to_owned(),
    )
}

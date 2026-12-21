//! Write-path integration tests.

mod append;
mod cdf;
#[cfg(feature = "check-constraints-in-dev")]
mod check_constraints;
mod checkpoint_protection;
mod clustered;
mod column_defaults;
mod column_mapping;
mod commit_info;
mod conflict_retry;
mod domain_metadata;
#[cfg(feature = "arrow-60")]
mod file;
mod generated_columns;
#[cfg(feature = "geo-type-in-dev")]
mod geospatial;
mod ict;
mod interval;
mod nested_field_ids;
mod partitioned;
mod post_commit;
mod relative_paths;
mod remove_dv;
mod root_manifest_file;
mod row_tracking;
mod stats;
mod txn;
mod types;

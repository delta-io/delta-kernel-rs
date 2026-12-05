//! Declarative action sources and newest-action-wins replay shared by scans and checkpoints.
//!
//! Metadata planning filters and keys each source, then prepares its stats and partition values
//! before replay. Consumers apply pruning and retention at their required boundaries.

// Declarative callers land in separate stack layers.
#![allow(dead_code)]

pub(crate) mod action_set;
mod checkpoint_source;
mod metadata_planner;
pub(crate) mod sources;
pub(crate) use checkpoint_source::CheckpointSource;
pub(crate) use metadata_planner::MetadataPlanner;

pub(crate) const VERSION: &str = "version";

#[cfg(test)]
mod tests;

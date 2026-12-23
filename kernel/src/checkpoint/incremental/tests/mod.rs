mod eligibility;

use std::collections::HashMap;
use std::time::Duration;

use rstest::rstest;
use serde_json::{Value, json};
use url::Url;

use super::SIDECAR_REUSE_WINDOW_MS;
use super::eligibility::SidecarReuseTailValidator;
use crate::checkpoint::tests::{create_metadata_action_with_config, new_in_memory_store};
use crate::engine::arrow_data::ArrowEngineData;
use crate::engine::sync::SyncEngine;
use crate::log_replay::ActionsBatch;
use crate::object_store::ObjectStoreExt as _;
use crate::object_store::path::Path;
use crate::path::ParsedLogPath;
use crate::unit_test_utils::Action;
use crate::{Engine, KernelResult};

fn create_metadata_action() -> Action {
    create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "true".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
    ]))
}

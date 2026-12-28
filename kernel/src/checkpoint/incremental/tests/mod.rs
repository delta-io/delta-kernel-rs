mod eligibility;

use std::collections::HashMap;
use std::time::Duration;

use rstest::rstest;
use serde_json::{Value, json};

use super::SIDECAR_REUSE_WINDOW_MS;
use super::eligibility::SidecarReuseTailValidator;
use crate::KernelResult;
use crate::checkpoint::tests::create_metadata_action_with_config;
use crate::log_replay::ActionsBatch;
use crate::unit_test_utils::Action;

fn create_metadata_action() -> Action {
    create_metadata_action_with_config(HashMap::from([
        ("delta.enableRowTracking".into(), "true".into()),
        ("delta.checkpointPolicy".into(), "v2".into()),
    ]))
}

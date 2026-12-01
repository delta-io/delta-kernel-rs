use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use itertools::Itertools;
use rstest::rstest;
use url::Url;

use super::test_utils::{row_tracking_properties, test_deletion_vector};
use super::{
    ReplayReservation, TableChanges, TableChangesListingMode, TableChangesMemoryReservation,
    TableChangesReplayMemory,
};
use crate::actions::{Add, Metadata, Protocol, Remove};
use crate::engine::sync::SyncEngine;
use crate::path::published_commit_file_name;
use crate::schema::schema_ref;
use crate::table_features::TableFeature;
use crate::table_properties::ENABLE_DELETION_VECTORS;
use crate::unit_test_utils::recording_reads::{Read, RecordingReads};
use crate::unit_test_utils::{Action, assert_result_error_with_message, serialize_actions};
use crate::{Engine, Error, KernelError, KernelResult, Snapshot, SnapshotRef, Version};

const REFUSED: &str = "test CDF admission refused";
const DV_A: &str = "aaaaaaaaaaaaaaaaaaaa";
const DV_B: &str = "bbbbbbbbbbbbbbbbbbbb";

#[derive(Debug, Default)]
struct Pool {
    bytes: usize,
    grows: usize,
    refuse_at: Option<usize>,
    max_bytes: Option<usize>,
}

#[derive(Clone, Debug, Default)]
struct TestMemory(Arc<Mutex<Pool>>);

impl TestMemory {
    fn refusing_at(grow: usize) -> Self {
        Self(Arc::new(Mutex::new(Pool {
            refuse_at: Some(grow),
            ..Pool::default()
        })))
    }

    fn bytes(&self) -> usize {
        self.0.lock().unwrap().bytes
    }

    fn limited_to(bytes: usize) -> Self {
        Self(Arc::new(Mutex::new(Pool {
            max_bytes: Some(bytes),
            ..Pool::default()
        })))
    }

    fn grows(&self) -> usize {
        self.0.lock().unwrap().grows
    }
}

#[derive(Debug)]
struct Reservation {
    memory: TestMemory,
    bytes: usize,
}

impl TableChangesReplayMemory for TestMemory {
    fn new_reservation(&self) -> Box<dyn TableChangesMemoryReservation> {
        Box::new(Reservation {
            memory: self.clone(),
            bytes: 0,
        })
    }
}

impl TableChangesMemoryReservation for Reservation {
    fn resize(&mut self, bytes: usize) -> KernelResult<()> {
        let mut pool = self.memory.0.lock().unwrap();
        if bytes > self.bytes {
            pool.grows += 1;
            if pool.refuse_at == Some(pool.grows)
                || pool
                    .max_bytes
                    .is_some_and(|max| pool.bytes - self.bytes + bytes > max)
            {
                return Err(KernelError::generic(REFUSED));
            }
        }
        pool.bytes = pool.bytes - self.bytes + bytes;
        self.bytes = bytes;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.memory.0.lock().unwrap().bytes -= self.bytes;
    }
}

fn add(path: &str, version: i64) -> Add {
    Add {
        path: path.into(),
        partition_values: HashMap::from([("group".into(), "north".into())]),
        size: 10,
        data_change: true,
        stats: Some(r#"{"numRecords":2}"#.into()),
        base_row_id: Some(0),
        default_row_commit_version: Some(version),
        ..Default::default()
    }
}

fn replay_table() -> (Arc<dyn Engine>, Url) {
    let engine: Arc<dyn Engine> = Arc::new(SyncEngine::in_memory());
    let root = Url::parse("memory:///").unwrap();
    let storage = engine.storage_handler();
    let commit = |version, actions: Vec<Action>| {
        let path = root
            .join(&format!(
                "_delta_log/{}",
                published_commit_file_name(version)
            ))
            .unwrap();
        storage
            .put(&path, serialize_actions(actions).into(), false)
            .unwrap();
    };
    let mut properties = row_tracking_properties();
    properties.insert(ENABLE_DELETION_VECTORS.into(), "true".into());
    let metadata = Metadata::try_new(
        None,
        None,
        schema_ref! {
            nullable "id": INTEGER,
            nullable "group": STRING,
        },
        vec!["group".into()],
        0,
        properties,
    )
    .unwrap();
    let protocol = Protocol::try_new_modern(
        [TableFeature::DeletionVectors],
        [
            TableFeature::DeletionVectors,
            TableFeature::RowTracking,
            TableFeature::DomainMetadata,
        ],
    )
    .unwrap();
    commit(
        0,
        vec![Action::Protocol(protocol), Action::Metadata(metadata)],
    );
    commit(
        1,
        vec![Action::Add(Add {
            deletion_vector: Some(test_deletion_vector(DV_A, 1)),
            ..add("updated.parquet", 1)
        })],
    );
    commit(
        2,
        vec![
            Action::Remove(Remove {
                path: "updated.parquet".into(),
                size: Some(10),
                data_change: true,
                deletion_vector: Some(test_deletion_vector(DV_A, 1)),
                base_row_id: Some(0),
                default_row_commit_version: Some(1),
                ..Default::default()
            }),
            Action::Add(Add {
                deletion_vector: Some(test_deletion_vector(DV_B, 1)),
                ..add("updated.parquet", 1)
            }),
            Action::Add(Add {
                base_row_id: Some(2),
                ..add("transient.parquet", 2)
            }),
        ],
    );
    commit(
        3,
        vec![Action::Remove(Remove {
            path: "transient.parquet".into(),
            size: Some(10),
            data_change: true,
            ..Default::default()
        })],
    );
    let ignored = root
        .join("_delta_log/00000000000000000002.ignored")
        .unwrap();
    storage.put(&ignored, "ignored".into(), false).unwrap();
    (engine, root)
}

fn prepare(
    memory: &TestMemory,
    engine: &dyn Engine,
    start: Version,
    end: &SnapshotRef,
    start_snapshot: Option<SnapshotRef>,
) -> crate::Result<Arc<TableChanges>> {
    TableChanges::try_new_row_tracking_cdf_listing_from_snapshot(
        end.table_root().clone(),
        engine,
        start,
        end.version(),
        end.clone(),
        start_snapshot,
        Arc::new(memory.clone()),
        None,
    )
    .map(Arc::new)
}

#[rstest]
#[case(TableChangesListingMode::AllChanges)]
#[case(TableChangesListingMode::NetChanges)]
fn admission_preserves_listing_and_releases_after_each_refusal(
    #[case] mode: TableChangesListingMode,
    #[values(false, true)] retain_start: bool,
) {
    let (engine, root) = replay_table();
    let end = Snapshot::builder_for(root).build(engine.as_ref()).unwrap();
    let expected: Vec<_> = Arc::new(
        TableChanges::try_new_row_tracking_cdf_listing(
            end.table_root().clone(),
            engine.as_ref(),
            2,
            Some(end.version()),
        )
        .unwrap(),
    )
    .scan_file_listing(engine.clone(), mode)
    .unwrap()
    .try_collect()
    .unwrap();

    let memory = TestMemory::default();
    let start_snapshot = retain_start.then(|| {
        Snapshot::builder_for(end.table_root().clone())
            .at_version(2)
            .build(engine.as_ref())
            .unwrap()
    });
    let mut reads = RecordingReads::new(None);
    Arc::get_mut(&mut reads).unwrap().inner = engine.clone();
    let changes = Arc::new(
        TableChanges::try_new_row_tracking_cdf_listing_from_snapshot(
            end.table_root().clone(),
            &reads.engine(),
            2,
            end.version(),
            end.clone(),
            start_snapshot.clone(),
            Arc::new(memory.clone()),
            Some(reads.token.clone()),
        )
        .unwrap(),
    );
    if retain_start {
        assert_eq!(*reads.events.lock().unwrap(), [Read::List]);
    } else {
        assert!(reads.events.lock().unwrap().contains(&Read::Json));
    }
    let discovery_bytes = memory.bytes();
    assert_eq!(
        discovery_bytes,
        changes.log_segment.listed.estimated_heap_size_bytes()
    );
    assert_result_error_with_message(
        changes.clone().scan_file_listing(engine.clone(), mode),
        "requires scan_file_listing_with_admission",
    );
    let (actions, reservation) = changes
        .clone()
        .scan_file_listing_with_admission(engine.clone(), mode)
        .unwrap();
    assert_eq!(actions, expected);
    let update = actions
        .iter()
        .find(|action| action.add.is_some() && action.remove.is_some())
        .unwrap();
    let preimage = update.remove.as_ref().unwrap();
    let postimage = update.add.as_ref().unwrap();
    assert_eq!(
        preimage.deletion_vector,
        Some(test_deletion_vector(DV_A, 1))
    );
    assert_eq!(
        postimage.deletion_vector,
        Some(test_deletion_vector(DV_B, 1))
    );
    assert_eq!(preimage.default_row_commit_version, Some(1));
    assert_eq!(postimage.default_row_commit_version, Some(1));
    let output_bytes = actions.capacity() * size_of_val(&actions[0])
        + actions
            .iter()
            .map(|action| action.heap_bytes())
            .sum::<usize>();
    assert_eq!(memory.bytes(), discovery_bytes + output_bytes);
    drop(changes);
    assert_eq!(memory.bytes(), output_bytes);
    drop((actions, reservation));
    assert_eq!(memory.bytes(), 0);

    for grow in 1..=memory.grows() {
        let limited = TestMemory::refusing_at(grow);
        let result = prepare(&limited, engine.as_ref(), 2, &end, start_snapshot.clone())
            .and_then(|changes| changes.scan_file_listing_with_admission(engine.clone(), mode));
        assert_result_error_with_message(result, REFUSED);
        assert_eq!(limited.bytes(), 0, "retained charge after refusal {grow}");
    }
}

#[rstest]
fn admission_releases_discovery_charge_when_boundary_validation_fails(
    #[values(false, true)] retain_start: bool,
) {
    let engine = SyncEngine::new();
    let root = crate::try_parse_uri("./tests/data/table-with-cdf").unwrap();
    let end = Snapshot::builder_for(root)
        .at_version(1)
        .build(&engine)
        .unwrap();
    let memory = TestMemory::default();
    let start_snapshot = retain_start.then(|| {
        Snapshot::builder_for(end.table_root().clone())
            .at_version(0)
            .build(&engine)
            .unwrap()
    });

    assert!(matches!(
        prepare(&memory, &engine, 0, &end, start_snapshot),
        Err(Error::Kernel(
            KernelError::RowTrackingChangeFeedUnsupported(0)
        ))
    ));
    assert!(memory.grows() > 0);
    assert_eq!(memory.bytes(), 0);
}

#[rstest]
#[case::wrong_version(true, "does not match start version")]
#[case::different_table_id(false, "different table IDs")]
fn admission_releases_charge_when_supplied_start_is_invalid(
    #[case] wrong_version: bool,
    #[case] message: &str,
) {
    let (engine, root) = replay_table();
    let end = Snapshot::builder_for(root.clone())
        .build(engine.as_ref())
        .unwrap();
    let (other_engine, _) = replay_table();
    let start = if wrong_version {
        end.clone()
    } else {
        Snapshot::builder_for(root)
            .at_version(2)
            .build(other_engine.as_ref())
            .unwrap()
    };
    let memory = TestMemory::default();
    assert_result_error_with_message(
        prepare(&memory, engine.as_ref(), 2, &end, Some(start)),
        message,
    );
    assert_eq!(memory.bytes(), 0);
    assert_eq!(memory.grows() > 0, !wrong_version);
}

#[test]
fn admission_ignores_unrecognized_log_artifacts_without_growing_reservations() {
    let (engine, root) = replay_table();
    let end = Snapshot::builder_for(root.clone())
        .build(engine.as_ref())
        .unwrap();
    let ignored = root
        .join("_delta_log/00000000000000000002.ignored")
        .unwrap();
    engine.storage_handler().delete(&ignored).unwrap();
    let baseline = TestMemory::default();
    let changes = prepare(&baseline, engine.as_ref(), 0, &end, None).unwrap();
    let bytes = baseline.bytes();
    let grows = baseline.grows();
    drop(changes);
    assert_eq!(baseline.bytes(), 0);

    let ignored_after = root.join("_delta_log/00000000000000000003.zzz").unwrap();
    engine
        .storage_handler()
        .put(&ignored_after, "ignored".into(), false)
        .unwrap();
    let memory = TestMemory::default();
    let changes = prepare(&memory, engine.as_ref(), 0, &end, None).unwrap();
    assert_eq!(memory.bytes(), bytes);
    assert_eq!(memory.grows(), grows);
    drop(changes);
    assert_eq!(memory.bytes(), 0);
}

#[rstest]
fn admission_releases_discovery_charge_when_replay_is_cancelled(
    #[values(false, true)] retain_start: bool,
) {
    let (engine, root) = replay_table();
    let end = Snapshot::builder_for(root).build(engine.as_ref()).unwrap();
    let mut reads = RecordingReads::new(None);
    Arc::get_mut(&mut reads).unwrap().inner = engine.clone();
    let memory = TestMemory::default();
    let changes = Arc::new(
        TableChanges::try_new_row_tracking_cdf_listing_from_snapshot(
            end.table_root().clone(),
            &reads.engine(),
            end.version(),
            end.version(),
            end.clone(),
            retain_start.then_some(end),
            Arc::new(memory.clone()),
            Some(reads.token.clone()),
        )
        .unwrap(),
    );
    assert!(memory.bytes() > 0);
    let mut replay_reads = RecordingReads::new(Some(Read::Json));
    let recorder = Arc::get_mut(&mut replay_reads).unwrap();
    recorder.inner = engine;
    recorder.token = reads.token.clone();
    recorder.expected_token = Some(reads.token.clone());
    let error = changes.scan_file_listing_with_admission(
        Arc::new(replay_reads.engine()),
        TableChangesListingMode::AllChanges,
    );
    assert!(matches!(error, Err(Error::Kernel(KernelError::Cancelled))));
    assert_eq!(memory.bytes(), 0);
}

#[test]
fn admission_counts_both_vector_allocations_during_growth() {
    let memory = TestMemory::limited_to(size_of::<[u64; 8]>());
    let pool: Arc<dyn TableChangesReplayMemory> = Arc::new(memory.clone());
    let mut reservation = ReplayReservation::new(Some(&pool));
    let mut values = Vec::new();
    for _ in 0..4 {
        reservation.ensure_push_capacity(&mut values).unwrap();
        values.push(0_u64);
    }
    assert_result_error_with_message(reservation.ensure_push_capacity(&mut values), REFUSED);
    assert_eq!(memory.bytes(), 4 * size_of::<u64>());
    drop((values, reservation));
    assert_eq!(memory.bytes(), 0);
}

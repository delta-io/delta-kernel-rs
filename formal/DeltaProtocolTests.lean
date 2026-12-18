import DeltaProtocol
import DeltaProtocolTests.ColumnWrites
import DeltaProtocolTests.Legality
import DeltaProtocolTests.Rearrangement
import DeltaProtocolTests.Artifacts
import DeltaProtocolTests.ReplayPlans
import DeltaProtocolTests.Histograms
import DeltaProtocolTests.ReadRows
import DeltaProtocolTests.Snapshot

/-! Executable regression examples for the supported protocol subset. -/

namespace DeltaProtocol.Tests

deriving instance DecidableEq for Except

private def protocol : Protocol := {
  minReaderVersion := 3
  minWriterVersion := 7
  readerFeatures := some ["deletionVectors"]
  writerFeatures := some ["deletionVectors", "domainMetadata"]
}

private def create : Commit := {
  version := 0
  actions := [.protocol protocol, .metadata "metadata-v1"]
  commitInfo := some "CREATE TABLE"
}

private def plain : FileKey := ⟨"part.parquet", none⟩
private def dv1 : FileKey := ⟨"part.parquet", some "dv-1"⟩
private def dv2 : FileKey := ⟨"part.parquet", some "dv-2"⟩

private def observe {α : Type} (history : List Commit) (query : TableState → α) :
    Except ModelError α :=
  (replay history).map query

private def outcome (history : List Commit) : Except ModelError (Option Nat) :=
  observe history TableState.version

private theorem empty_history_has_no_table : outcome [] = .ok none := by decide

private theorem creation_establishes_snapshot :
    observe [create] (fun state =>
      (state.version, state.protocol, state.metadata, state.commitInfo)) =
      .ok (some 0, some protocol, some "metadata-v1", some "CREATE TABLE") := by decide

private theorem creation_actions_can_be_reordered :
    outcome [{ create with actions := create.actions.reverse }] = .ok (some 0) := by decide

private theorem creation_requires_protocol :
    outcome [{ version := 0, actions := [.metadata "metadata-v1"] }] =
      .error .invalidState := by decide

private theorem creation_requires_metadata :
    outcome [{ version := 0, actions := [.protocol protocol] }] =
      .error .invalidState := by decide

private theorem empty_initial_commit_does_not_create_table :
    outcome [{ version := 0, actions := [] }] = .error .invalidState := by decide

private theorem creation_starts_at_zero :
    outcome [{ create with version := 1 }] = .error (.wrongVersion 0 1) := by decide

private theorem skipped_version_is_rejected :
    outcome [create, { version := 2, actions := [] }] =
      .error (.wrongVersion 1 2) := by decide

private theorem repeated_version_is_rejected :
    outcome [create, create] = .error (.wrongVersion 1 0) := by decide

private theorem empty_commit_advances_and_clears_commit_info :
    observe [create, { version := 1, actions := [] }] (fun state =>
      (state.version, state.metadata, state.commitInfo)) =
      .ok (some 1, some "metadata-v1", none) := by decide

private theorem protocol_and_metadata_latest_wins :
    let upgrade : Protocol := { protocol with
      readerFeatures := some ["deletionVectors", "timestampNtz"]
      writerFeatures := some ["deletionVectors", "domainMetadata", "timestampNtz"] }
    observe [create, { version := 1, actions :=
       [.metadata "metadata-v2", .protocol upgrade] }]
      (fun state => (state.protocol, state.metadata)) =
      .ok (some upgrade, some "metadata-v2") := by decide

private theorem add_metadata_update_replaces_payload :
    observe [create,
      { version := 1, actions := [.add plain "stats-v1"] },
      { version := 2, actions := [.add plain "stats-v2"] }]
      (fun state => (state.activeFile plain, state.tombstone plain)) =
      .ok (some "stats-v2", none) := by decide

private theorem remove_suppresses_earlier_add :
    observe [create,
      { version := 1, actions := [.add plain "stats"] },
      { version := 2, actions := [.remove plain "removed-at-t"] }]
      (fun state => (state.activeFile plain, state.tombstone plain)) =
      .ok (none, some "removed-at-t") := by decide

private theorem readd_clears_earlier_tombstone :
    observe [create,
      { version := 1, actions := [.add plain "stats-v1"] },
      { version := 2, actions := [.remove plain "removed-at-t"] },
      { version := 3, actions := [.add plain "stats-v2"] }]
      (fun state => (state.activeFile plain, state.tombstone plain)) =
      .ok (some "stats-v2", none) := by decide

private def dvHistory (replacement : List Action) : List Commit := [create,
  { version := 1, actions := [.add plain "original"] },
  { version := 2, actions := replacement }]

private theorem dv_replacement_retains_old_identity_tombstone :
    observe (dvHistory [.remove plain "old-dv", .add dv1 "new-dv"])
      (fun state => (state.activeFile plain, state.tombstone plain,
        state.activeFile dv1, state.tombstone dv1)) =
      .ok (none, some "old-dv", some "new-dv", none) := by decide

private theorem dv_replacement_accepts_add_before_remove :
    observe (dvHistory [.add dv1 "new-dv", .remove plain "old-dv"])
      (fun state => (state.activeFile plain, state.tombstone plain, state.activeFile dv1)) =
      .ok (none, some "old-dv", some "new-dv") := by decide

private theorem removing_another_dv_does_not_remove_live_file :
    observe [create,
      { version := 1, actions := [.add dv1 "live"] },
      { version := 2, actions := [.remove dv2 "other-identity"] }]
      (fun state => (state.activeFile dv1, state.tombstone dv2)) =
      .ok (some "live", some "other-identity") := by decide

private theorem dv_change_requires_removing_previous_live_identity :
    outcome (dvHistory [.add dv1 "new-dv"]) = .error .invalidState := by decide

private theorem one_path_can_have_multiple_historical_tombstones :
    observe [create,
      { version := 1, actions := [.add plain "original"] },
      { version := 2, actions := [.add dv1 "next", .remove plain "removed-plain"] },
      { version := 3, actions := [.remove dv1 "removed-dv1", .add dv2 "latest"] }]
      (fun state => (state.tombstone plain, state.tombstone dv1, state.activeFile dv2)) =
      .ok (some "removed-plain", some "removed-dv1", some "latest") := by decide

private theorem duplicate_add_key_is_rejected :
    outcome [create, { version := 1, actions := [.add plain "a", .add plain "a"] }] =
      .error .conflictingActions := by decide

private theorem duplicate_add_path_with_different_dvs_is_rejected :
    outcome [create, { version := 1, actions := [.add dv1 "a", .add dv2 "b"] }] =
      .error .conflictingActions := by decide

private theorem duplicate_remove_path_with_different_dvs_is_rejected :
    outcome [create, { version := 1, actions := [.remove dv1 "a", .remove dv2 "b"] }] =
      .error .conflictingActions := by decide

private theorem add_remove_same_logical_key_is_rejected :
    outcome [create, { version := 1, actions := [.add plain "a", .remove plain "b"] }] =
      .error .conflictingActions := by decide

private theorem duplicate_protocol_is_rejected :
    outcome [{ create with actions := create.actions ++ [.protocol protocol] }] =
      .error .conflictingActions := by decide

private theorem duplicate_metadata_is_rejected :
    outcome [{ create with actions := create.actions ++ [.metadata "other"] }] =
      .error .conflictingActions := by decide

private theorem duplicate_application_id_is_rejected :
    outcome [create, { version := 1, actions :=
       [.transaction "app" 4, .transaction "app" 5] }] =
      .error .conflictingActions := by decide

private theorem transaction_version_can_decrease :
    observe [create,
      { version := 1, actions := [.transaction "app" 10 (some 100)] },
      { version := 2, actions := [.transaction "app" 3 (some 200)] }]
      (fun state => state.transactionVersion "app") = .ok (some 3) := by decide

private theorem independent_application_ids_are_preserved :
    observe [create, { version := 1, actions :=
       [.transaction "first" 2, .transaction "second" 7] }]
      (fun state => (state.transactionVersion "first", state.transactionVersion "second")) =
      .ok (some 2, some 7) := by decide

private theorem domain_latest_configuration_wins :
    observe [create,
      { version := 1, actions := [.domain "example" "old"] },
      { version := 2, actions := [.domain "example" "new"] }]
      (fun state => state.domain "example") = .ok (some "new") := by decide

private theorem removed_domain_is_hidden_from_snapshot :
    observe [create,
      { version := 1, actions := [.domain "example" "configuration"] },
      { version := 2, actions := [.domain "example" "configuration" true] }]
      (fun state => (state.domain "example",
        state.snapshotActions.filterMap fun action =>
          match action with
          | .domain name _ _ => some name
          | _ => none)) = .ok (none, []) := by decide

private theorem domain_can_be_recreated_after_removal :
    observe [create,
      { version := 1, actions := [.domain "example" "old" true] },
      { version := 2, actions := [.domain "example" "new"] }]
      (fun state => state.domain "example") = .ok (some "new") := by decide

private theorem duplicate_domain_is_rejected :
    outcome [create, { version := 1, actions :=
       [.domain "example" "a", .domain "example" "b"] }] =
      .error .conflictingActions := by decide

private theorem missing_observations_are_absent :
    observe [create] (fun state =>
      (state.activeFile plain, state.tombstone plain,
        state.transactionVersion "missing", state.domain "missing")) =
      .ok (none, none, none, none) := by decide

private theorem independent_file_paths_survive_reconciliation :
    let other : FileKey := ⟨"other.parquet", none⟩
    observe [create,
      { version := 1, actions := [.add plain "first", .add other "second"] },
      { version := 2, actions := [.remove plain "removed"] }]
      (fun state => (state.activeFile plain, state.activeFile other, state.tombstone plain)) =
      .ok (none, some "second", some "removed") := by decide

private theorem reconciliation_namespaces_do_not_collide :
    observe [create, { version := 1, actions := [
      .add ⟨"same", none⟩ "file", .domain "same" "domain", .transaction "same" 5] }]
      (fun state => (state.activeFile ⟨"same", none⟩,
        state.domain "same", state.transactionVersion "same")) =
      .ok (some "file", some "domain", some 5) := by decide

private theorem v1_checkpoints_remain_legal_when_v2_feature_is_enabled :
    (Checkpoint.mk 3 .v1 [] create.actions []).validLayout true = true := by decide

private theorem v1_rejects_sidecars :
    (Checkpoint.mk 3 .v1 [] create.actions [[.add plain "file"]]).validLayout true = false := by
  decide

private theorem v2_requires_feature_activation_and_exact_metadata_version :
    ((Checkpoint.mk 3 .v2 [3] create.actions []).validLayout false,
     (Checkpoint.mk 3 .v2 [2] create.actions []).validLayout true,
     (Checkpoint.mk 3 .v2 [3, 3] create.actions []).validLayout true) =
      (false, false, false) := by decide

private theorem v2_sidecars_cannot_mix_file_placement_or_contain_nonfile_actions :
    ((Checkpoint.mk 3 .v2 [3] [.add plain "file"] [[.remove dv1 "old"]]).validLayout true,
     (Checkpoint.mk 3 .v2 [3] create.actions [[.metadata "metadata"]]).validLayout true) =
      (false, false) := by decide

private theorem v2_supports_inline_files_or_all_files_in_sidecars :
    ((Checkpoint.mk 3 .v2 [3] (create.actions ++ [.add plain "file"]) []).validLayout true,
     (Checkpoint.mk 3 .v2 [3] create.actions [[.add plain "file"], [.remove dv1 "old"]]).validLayout
       true) = (true, true) := by decide

private theorem expired_tombstones_do_not_resurrect_older_adds :
    checkpointRecords [.add plain "old", .remove plain "removed"] 101 10 (fun _ => some 90) =
      [] := by decide

private theorem retention_boundary_and_missing_timestamp_preserve_tombstones :
    (checkpointRecords [.remove plain "removed"] 100 10 (fun _ => some 90),
     checkpointRecords [.remove plain "undated"] 100 10 (fun _ => none)) =
      ([.remove plain "removed"], [.remove plain "undated"]) := by decide

private theorem compacted_ranges_keep_removed_domain_suppression :
    compactActions [.domain "example" "old", .domain "example" "old" true] =
      [.domain "example" "old" true] := by decide

private theorem vacuum_never_deletes_a_readded_or_dv_replaced_physical_path :
    vacuumEligible [.remove plain "old", .add dv1 "new"] plain.path 100 10 1 true =
      false := by decide

private theorem vacuum_requires_expiry_and_writer_protocol_check :
    (vacuumEligible [] plain.path 100 10 90 true,
     vacuumEligible [] plain.path 101 10 90 false,
     vacuumEligible [] plain.path 101 10 90 true) = (false, false, true) := by decide

private theorem log_cleanup_drops_overlapping_compactions_but_keeps_cutoff_json :
    (retainLogVersion 5 4, retainLogVersion 5 5,
     retainCompactedRange 5 5, retainCompactedRange 5 6) =
      (false, true, false, true) := by decide

private theorem checksum_counts_only_reconciled_live_file_sizes :
    fileSizeTotals [100, 200, 0] = (3, 300) := by decide

private def createdStorage : TransactionStorage := { durableLog := [create] }

private def appendAndProgress : Commit := {
  version := 1
  actions := [.add plain "new data", .transaction "writer" 7]
}

private theorem staged_files_cannot_be_published_before_persistence :
    (publish { createdStorage with stagedFiles := [plain] } appendAndProgress).map
      (fun storage => storage.visibleLog.length) = .error .dataNotDurable := by decide

private theorem persisted_data_and_transaction_progress_publish_in_one_atomic_version :
    (publish (flushFiles { createdStorage with stagedFiles := [plain] }) appendAndProgress).map
      (fun storage => (storage.visibleLog.length,
        (replay storage.visibleLog).map fun state =>
          (state.activeFile plain, state.transactionVersion "writer"))) =
      .ok (2, .ok (some "new data", some 7)) := by decide

private theorem publication_cannot_overwrite_an_existing_version :
    (publish createdStorage create).map (fun storage => storage.visibleLog.length) =
      .error (.versionConflict 1 0) := by decide

private theorem conflicting_batch_cannot_partially_publish :
    (publish createdStorage {
      version := 1
      actions := [.transaction "writer" 1, .transaction "writer" 2] }).map
      (fun storage => storage.visibleLog.length) =
      .error (.invalidHistory .conflictingActions) := by decide

private theorem unacknowledged_publication_may_survive_or_disappear_as_a_whole :
    let storage : TransactionStorage := {
      durableLog := [create], pendingLog := [appendAndProgress], durableFiles := [plain] }
    ((replay (recover storage 0).visibleLog).map (fun state =>
        (state.activeFile plain, state.transactionVersion "writer")),
     (replay (recover storage 1).visibleLog).map (fun state =>
        (state.activeFile plain, state.transactionVersion "writer"))) =
      (.ok (none, none), .ok (some "new data", some 7)) := by decide

private theorem acknowledgment_prevents_later_crashes_from_losing_the_transaction :
    let storage : TransactionStorage := {
      durableLog := [create], pendingLog := [appendAndProgress], durableFiles := [plain] }
    (replay (recover (recover (acknowledge storage) 0) 0).visibleLog).map
      (fun state => (state.activeFile plain, state.transactionVersion "writer")) =
      .ok (some "new data", some 7) := by decide

private theorem writers_must_understand_reader_features_as_well_as_writer_features :
    let writer : ClientCapabilities := {
      readerVersion := 3
      writerVersion := 7
      writerFeatures := ["deletionVectors", "domainMetadata"] }
    (writer.canRead protocol, writer.canWrite protocol) = (false, false) := by decide

private theorem writer_only_features_do_not_block_a_compatible_reader :
    let reader : ClientCapabilities := {
      readerVersion := 3
      writerVersion := 7
      readerFeatures := ["deletionVectors"] }
    (reader.canRead protocol, reader.canWrite protocol) = (true, false) := by decide

private theorem invalid_feature_declarations_are_rejected :
    let wrongWriter : Protocol := { protocol with minWriterVersion := 6 }
    let missingReaderFeature : Protocol := {
      protocol with writerFeatures := some ["domainMetadata"] }
    let missingReaderList : Protocol := { protocol with readerFeatures := none }
    (wrongWriter.validFeatureDeclarations, missingReaderFeature.validFeatureDeclarations,
     missingReaderList.validFeatureDeclarations) =
      (false, false, false) := by decide

private theorem legacy_and_feature_based_append_only_support_do_not_imply_activation :
    let legacy : Protocol := { minReaderVersion := 1, minWriterVersion := 2 }
    let modern : Protocol := {
      protocol with writerFeatures := some ["deletionVectors", "appendOnly"] }
    (legacy.appendOnlyActive true, modern.appendOnlyActive false,
     protocol.appendOnlyActive true, modern.appendOnlyActive true) =
      (true, false, false, true) := by decide

private theorem append_only_allows_rearrangement_but_not_data_changing_removes :
    (appendOnlyAllows [.remove plain false, .add dv1 false],
     appendOnlyAllows [.remove plain true], appendOnlyAllows [.add plain true]) =
      (true, false, true) := by decide

private theorem sql_null_and_false_do_not_satisfy_row_constraints :
    ¬RowsSatisfy [(fun _ : Nat => none)] [0] ∧
    ¬RowsSatisfy [(fun _ : Nat => some false)] [0] := by
  constructor
  · intro valid
    have impossible := valid 0 (by simp) (fun _ => none) (by simp)
    contradiction
  · intro valid
    have impossible := valid 0 (by simp) (fun _ => some false) (by simp)
    contradiction

private theorem system_domains_require_the_implementing_feature_and_overlap_conflicts :
    (domainWriteAllowed .user "delta.clustering",
     domainWriteAllowed (.feature ["delta.other"]) "delta.clustering",
     domainWriteAllowed (.feature ["delta.clustering"]) "delta.clustering",
     domainWriteAllowed .user "example.settings",
     domainWriteConflict [.domain "example" "old"] [.domain "example" "old" true]) =
      (false, false, true, true, true) := by decide

private theorem gap_error_preserves_catalog_identity :
    let failure := DeltaFailure.versionsNotContiguous [0, 2] 0 2 2
    (failure.code, failure.sqlState, failure.parameters) =
      ("DELTA_VERSIONS_NOT_CONTIGUOUS", some "KD00C",
        [("versionList", "0, 2"), ("startVersion", "0"),
         ("endVersion", "2"), ("versionToLoad", "2")]) := by decide

private def checkpointZero : StoredCheckpoint := {
  version := 0
  spec := .v1
  parts := [some create.actions]
}

private theorem inventory_keeps_all_valid_replay_sources :
    (loadPaths { commits := [create], checkpoints := [checkpointZero] } 0).map
      LoadedPath.source = [.creation, .checkpoint 0 0] := by decide

private theorem inventory_ignores_incomplete_multipart_checkpoints :
    let incomplete := { checkpointZero with parts := [some create.actions, none] }
    (loadPaths { commits := [create], checkpoints := [incomplete] } 0).map
      LoadedPath.source = [.creation] := by decide

private theorem inventory_cannot_use_a_checkpoint_newer_than_target :
    let future := { checkpointZero with version := 1 }
    (loadPaths { commits := [create], checkpoints := [future] } 0).map
      LoadedPath.source = [.creation] := by decide

private theorem inventory_can_load_after_prefix_cleanup_from_a_complete_checkpoint :
    (loadPaths {
      commits := [{ version := 1, actions := [] }, { version := 2, actions := [] }]
      checkpoints := [{ checkpointZero with version := 1 }] } 2).map LoadedPath.source =
      [.checkpoint 0 1] := by decide

private theorem cleanup_cannot_replace_the_checkpoint_anchor_json_with_checkpoint_records :
    (loadPaths { commits := [], checkpoints := [checkpointZero] } 0).map
      LoadedPath.source = [] := by decide

private theorem inventory_rejects_a_gap_after_every_replay_root :
    (loadPaths {
      commits := [create, { version := 2, actions := [] }]
      checkpoints := [checkpointZero] } 2).map LoadedPath.source = [] := by decide

private theorem a_fully_retained_logical_snapshot_is_an_independent_replay_root :
    (loadPaths { commits := [], base := some checkpointZero.state } 0).map
      LoadedPath.source = [.snapshot 0] := by decide

private theorem ratified_and_published_entries_form_one_contiguous_history :
    let ratified : Commit := { version := 1, actions := [.metadata "catalog-metadata"] }
    let view : CatalogView := ⟨1, [ratified], [create]⟩
    (loadPaths { commits := view.commits } 1).map (fun path => path.state.metadata) =
      [some "catalog-metadata"] := by decide

private theorem catalog_reference_precedes_a_conflicting_published_copy :
    let ratified : Commit := { version := 1, actions := [.metadata "catalog-metadata"] }
    let published : Commit := { version := 1, actions := [.metadata "other-metadata"] }
    let view : CatalogView := ⟨1, [ratified], [create, published]⟩
    (loadPaths { commits := view.commits } 1).map (fun path => path.state.metadata) =
      [some "catalog-metadata"] := by decide

private theorem catalog_bound_and_missing_ratification_do_not_fabricate_history :
    let later : Commit := { version := 2, actions := [] }
    let bounded : CatalogView := ⟨0, [], [create, later]⟩
    let gap : CatalogView := ⟨2, [later], [create]⟩
    (bounded.commits.map Commit.version,
      (loadPaths { commits := gap.commits } 2).map LoadedPath.source) =
      ([0], []) := by decide

end DeltaProtocol.Tests

import DeltaProtocol.CheckpointProjection
import DeltaProtocol.ReadRows

/-!
Declarative snapshot observations from PROTOCOL.md Action Reconciliation, Checkpoints, and
Version Checksum File Schema. A view chooses retained information, not a replay algorithm.
Its payload interpretation and retention policy must be justified separately against the protocol.
-/

namespace DeltaProtocol

/-- Exactly the latest observable action at every key, with no duplicate output keys.

Filtering follows reconciliation: discarding a later removal must never reveal an earlier Add.
Payload projection preserves logical keys and can omit details absent from checkpoint schemas.
-/
def SnapshotResult (source : List Action) (projection : ActionProjection)
    (keep : Action → Bool) (records : List Action) : Prop :=
  (records.map Action.key).Nodup ∧ ∀ key,
    latestAction key records = ((latestAction key source).map projection.project).filter keep

/-- Observed snapshot records and required live-file totals at one table version. -/
structure SnapshotOutput where
  version : Option Nat
  records : List Action
  numFiles : Nat
  tableSizeBytes : Nat

/-- A measurement for every live Add in an unordered snapshot representation. -/
def snapshotFileSizes (fileSize : FileKey → String → Nat) (records : List Action) : List Nat :=
  records.filterMap fun action => match action with
    | .add file payload => some (fileSize file payload)
    | _ => none

/-- A snapshot has the authoritative target version, the exact latest-reference view, and totals
for its live Adds. Sizes interpret projected payloads; byte decoding is outside this relation. -/
def SnapshotOutput.Correct (output : SnapshotOutput) (history : List Commit)
    (projection : ActionProjection) (keep : Action → Bool)
    (fileSize : FileKey → String → Nat) : Prop :=
  output.version = history.getLast?.map Commit.version ∧
  SnapshotResult (history.flatMap Commit.actions) projection keep output.records ∧
  output.numFiles = (snapshotFileSizes fileSize output.records).length ∧
  output.tableSizeBytes = (snapshotFileSizes fileSize output.records).sum

/-- Reconciliation followed by observation filtering satisfies the snapshot contract for every
source history. Correct output is proved, not supplied as a premise. -/
theorem SnapshotResult.of_compactActions (source : List Action)
    (projection : ActionProjection) (keep : Action → Bool) :
    SnapshotResult source projection keep
      ((compactActions (source.map projection.project)).filter keep) := by
  refine ⟨compactActions_filter_unique _ keep, fun key => ?_⟩
  rw [compactActions_filter_latest, projection.latest]

/-- Updating a correct prefix view with an ordered tail preserves snapshot correctness.
The tail is reconciled before filtering, so hidden tombstones still suppress older values. -/
theorem SnapshotResult.append {earlier records : List Action}
    {projection : ActionProjection} {keep : Action → Bool}
    (earlierCorrect : SnapshotResult earlier projection keep records) (tail : List Action) :
    SnapshotResult (earlier ++ tail) projection keep
      ((compactActions (records ++ tail.map projection.project)).filter keep) := by
  refine ⟨compactActions_filter_unique _ keep, fun key => ?_⟩
  rw [compactActions_filter_latest, latestAction_append, earlierCorrect.2, projection.latest,
    latestAction_append]
  cases latestAction key tail <;> simp

/-- Any finite sequence of ordered incremental batches preserves snapshot correctness.
Induction composes the single-tail proof; empty batches and repeated keys need no special rules. -/
theorem SnapshotResult.incremental {earlier records : List Action}
    {projection : ActionProjection} {keep : Action → Bool}
    (earlierCorrect : SnapshotResult earlier projection keep records)
    (batches : List (List Action)) :
    SnapshotResult (earlier ++ batches.flatten) projection keep
      (batches.foldl (fun current batch =>
        (compactActions (current ++ batch.map projection.project)).filter keep) records) := by
  induction batches generalizing earlier records with
  | nil => simpa using earlierCorrect
  | cons batch rest remaining =>
    have restCorrect := remaining (earlierCorrect.append batch)
    simpa only [List.foldl_cons, List.flatten_cons, List.append_assoc] using restCorrect

/-- Every history has a snapshot view satisfying the record, version, and live-total contract.
This is existence of a view, not a claim that the history is a legal Delta transaction history. -/
theorem SnapshotOutput.exists_correct (history : List Commit) (projection : ActionProjection)
    (keep : Action → Bool) (fileSize : FileKey → String → Nat) :
    ∃ output : SnapshotOutput, output.Correct history projection keep fileSize := by
  let records := (compactActions ((history.flatMap Commit.actions).map projection.project)).filter
    keep
  exact ⟨⟨history.getLast?.map Commit.version, records,
    (snapshotFileSizes fileSize records).length, (snapshotFileSizes fileSize records).sum⟩,
    rfl, SnapshotResult.of_compactActions _ projection keep, rfl, rfl⟩

/-- Correct snapshot records contain an action exactly when it is the retained latest value.
This derives both completeness and absence of fabricated records from pointwise correctness. -/
theorem SnapshotResult.member_iff {source records : List Action}
    {projection : ActionProjection} {keep : Action → Bool}
    (correct : SnapshotResult source projection keep records) (action : Action) :
    action ∈ records ↔
      ((latestAction action.key source).map projection.project).filter keep = some action := by
  constructor
  · intro present
    rw [← correct.2 action.key]
    exact latestAction_of_unique correct.1 present
  · intro latest
    exact latestAction_mem _ _ action ((correct.2 action.key).trans latest)

/-- Any two correct representations of a view agree as multisets, independently of record order. -/
theorem SnapshotResult.unique {source first second : List Action}
    {projection : ActionProjection} {keep : Action → Bool}
    (firstCorrect : SnapshotResult source projection keep first)
    (secondCorrect : SnapshotResult source projection keep second) : first.Perm second := by
  have firstUnique : first.Nodup := by
    apply List.Pairwise.imp _ (List.pairwise_map.mp firstCorrect.1)
    intro first second different same
    exact different (congrArg Action.key same)
  have secondUnique : second.Nodup := by
    apply List.Pairwise.imp _ (List.pairwise_map.mp secondCorrect.1)
    intro first second different same
    exact different (congrArg Action.key same)
  apply List.perm_iff_count.mpr
  intro action
  have sameMembers := (firstCorrect.member_iff action).trans (secondCorrect.member_iff action).symm
  simp only [firstUnique.count, secondUnique.count, sameMembers]

/-- Equal observed latest references transfer correctness between histories or representations. -/
theorem SnapshotResult.transport {before after records : List Action}
    {projection : ActionProjection} {keep : Action → Bool}
    (same : ∀ key, ((latestAction key before).map projection.project).filter keep =
      ((latestAction key after).map projection.project).filter keep)
    (correct : SnapshotResult before projection keep records) :
    SnapshotResult after projection keep records :=
  ⟨correct.1, fun key => (correct.2 key).trans (same key)⟩

private theorem project_filter (projection : ActionProjection) (keep : Action → Bool)
    (preservesKeep : ∀ action, keep (projection.project action) = keep action)
    (value : Option Action) :
    (value.filter keep).map projection.project = (value.map projection.project).filter keep := by
  cases value with
  | none => rfl
  | some action => simp [Option.filter, preservesKeep]

/-- Certified creation/checkpoint/CRC roots and arbitrary whole-commit/compacted tails transfer
snapshot correctness to the authoritative history. An omitted CRC field supplies no root witness. -/
theorem SnapshotResult.of_reconstruction {earlier tail : List Commit}
    {keep : Action → Bool} {projection : ActionProjection} {records : List Action}
    (witness : ReconstructionWitness earlier tail keep)
    (preservesKeep : ∀ action, keep (projection.project action) = keep action)
    (represented : SnapshotResult (witness.rootRecords ++ witness.tailBatches.flatten)
      projection keep records) :
    SnapshotResult ((earlier ++ tail).flatMap Commit.actions) projection keep records := by
  apply represented.transport
  intro key
  simpa only [project_filter projection keep preservesKeep] using
    congrArg (Option.map projection.project) (witness.matches_history key)

/-- A checkpoint that omits permitted payload information composes with an arbitrary represented
suffix. The prefix and every tail range remain tied to the same authoritative history. -/
theorem SnapshotResult.of_projected_checkpoint {checkpoint : StoredCheckpoint}
    {earlier tail : List Commit} {projection : ActionProjection} {keep : Action → Bool}
    {batches : List (List Action)} {records : List Action}
    (root : checkpoint.validProjectedForHistory earlier projection keep = true)
    (suffix : ReplayWitness tail batches)
    (represented : SnapshotResult (checkpoint.decoded.actions ++ batches.flatten)
      projection keep records) :
    SnapshotResult ((earlier ++ tail).flatMap Commit.actions) projection keep records := by
  apply represented.transport
  intro key
  rw [suffix.latest]
  simpa only [List.flatMap_append] using checkpoint.projected_with_tail root
    (tail.flatMap Commit.actions) key

/-- Full and incremental views of one target have the same live-file count and byte total.
The proof uses representation uniqueness, so refreshing an Add cannot contribute a second file. -/
theorem SnapshotOutput.totals_unique {first second : SnapshotOutput} {history : List Commit}
    {projection : ActionProjection} {keep : Action → Bool} {fileSize : FileKey → String → Nat}
    (firstCorrect : first.Correct history projection keep fileSize)
    (secondCorrect : second.Correct history projection keep fileSize) :
    first.numFiles = second.numFiles ∧ first.tableSizeBytes = second.tableSizeBytes := by
  have records := firstCorrect.2.1.unique secondCorrect.2.1
  have sizes : (snapshotFileSizes fileSize first.records).Perm
      (snapshotFileSizes fileSize second.records) := records.filterMap _
  exact ⟨firstCorrect.2.2.1.trans (sizes.length_eq.trans secondCorrect.2.2.1.symm),
    firstCorrect.2.2.2.trans (sizes.sum_nat.trans secondCorrect.2.2.2.symm)⟩

/-- Only an Add denotes a live logical file; a tombstone does not. -/
def Action.isLiveAdd : Action → Bool
  | .add .. => true
  | _ => false

private theorem activeFile_present (state : TableState) (file : FileKey) :
    state.activeFile file ≠ none ↔
      state.entries[ActionKey.file file]?.any Action.isLiveAdd = true := by
  cases found : state.entries[ActionKey.file file]? with
  | none => simp [TableState.activeFile, found]
  | some action => cases action <;> simp [TableState.activeFile, found, Action.isLiveAdd]

/-- Snapshot correctness preserves exactly the live-file domain needed by row reads.
The view retains Adds and preserves Add versus non-Add identity; payload equality is unnecessary. -/
theorem SnapshotResult.same_live_files {source records : List Action}
    {projection : ActionProjection} {keep : Action → Bool} {observed canonical : TableState}
    (correct : SnapshotResult source projection keep records)
    (observedEntries : observed.entries = reconcile ∅ records)
    (canonicalEntries : canonical.entries = reconcile ∅ source)
    (preservesFiles : ∀ action,
      ((some (projection.project action)).filter keep).any Action.isLiveAdd = action.isLiveAdd)
    (file : FileKey) : observed.activeFile file ≠ none ↔ canonical.activeFile file ≠ none := by
  rw [activeFile_present, activeFile_present, observedEntries, canonicalEntries]
  simp only [reconcile_lookup_latest, Std.ExtTreeMap.getElem?_empty,
    Option.orElse_eq_or, Option.or_none]
  rw [correct.2]
  cases latest : latestAction (.file file) source with
  | none => rfl
  | some action => simp only [Option.map_some, Option.any_some, preservesFiles]

/-- A correct reconstructed snapshot followed by a correct read gives a correct read of the
original history. Replay supplies the canonical state; physical interpretation is shared. -/
theorem SnapshotResult.reads_sound {history : List Commit} {records : List Action}
    {projection : ActionProjection} {keep : Action → Bool} {observed canonical : TableState}
    {Row : Type} {meaning : PhysicalRows Row} {rows : List Row}
    (correct : SnapshotResult (history.flatMap Commit.actions) projection keep records)
    (observedEntries : observed.entries = reconcile ∅ records)
    (replayed : replay history = .ok canonical)
    (preservesFiles : ∀ action,
      ((some (projection.project action)).filter keep).any Action.isLiveAdd = action.isLiveAdd)
    (read : observed.CorrectRead meaning rows) : canonical.CorrectRead meaning rows := by
  have canonicalEntries : canonical.entries = reconcile ∅ (history.flatMap Commit.actions) := by
    simpa only [TableState.empty] using replayFrom_entries history replayed
  apply ReadResult.congr _ read
  intro occurrence
  simp only [TableState.rowVisible,
    correct.same_live_files observedEntries canonicalEntries preservesFiles occurrence.file]

end DeltaProtocol

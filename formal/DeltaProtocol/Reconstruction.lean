import DeltaProtocol.Proofs

/-!
Semantic storage representations, from PROTOCOL.md sections Log Compaction Files, Checkpoints,
Checkpoint Specs, Add File and Remove File, and Metadata Cleanup. These definitions describe
actions after decoding, independently of JSON/Parquet codecs or any client implementation.
-/

namespace DeltaProtocol

/-- Keeps the last action at each reconciliation key, including suppressing tombstones. -/
def compactActions : List Action → List Action
  | [] => []
  | action :: rest =>
    if latestAction action.key rest = none then action :: compactActions rest
    else compactActions rest

/-- Compaction followed by observation filtering cannot resurrect a superseded action. -/
theorem compactActions_filter_latest (actions : List Action) (keep : Action → Bool)
    (key : ActionKey) :
    latestAction key ((compactActions actions).filter keep) =
      (latestAction key actions).filter keep := by
  induction actions with
  | nil => rfl
  | cons action rest compactRest =>
    by_cases noLaterAction : latestAction action.key rest = none
    · simp only [compactActions, noLaterAction, ↓reduceIte]
      by_cases sameKey : action.key = key
      · subst key
        cases retained : keep action <;>
          simp [retained, latestAction, compactRest, noLaterAction, Option.filter]
      · cases retained : keep action <;>
          simp [retained, latestAction_cons_of_ne _ sameKey, compactRest]
    · simp only [compactActions, noLaterAction, ↓reduceIte, compactRest]
      by_cases sameKey : action.key = key
      · subst key
        cases later : latestAction action.key rest with
        | none => exact False.elim (noLaterAction later)
        | some value => simp [latestAction, later]
      · rw [latestAction_cons_of_ne _ sameKey]

/-- A compacted range has the same latest action as its original commits at every key. -/
theorem compactActions_latest (actions : List Action) (key : ActionKey) :
    latestAction key (compactActions actions) = latestAction key actions := by
  have filtered := compactActions_filter_latest actions (fun _ => true) key
  rw [List.filter_eq_self.mpr (by simp)] at filtered
  -- With every action retained, the projection is the identity.
  cases latest : latestAction key actions <;> simpa [latest, Option.filter] using filtered

/-- Compaction retains at most one action per logical key, including suppressing tombstones. -/
theorem compactActions_unique (actions : List Action) :
    ((compactActions actions).map Action.key).Nodup := by
  induction actions with
  | nil => simp [compactActions]
  | cons action rest restUnique =>
    by_cases noLaterAction : latestAction action.key rest = none
    · have absent : action.key ∉ (compactActions rest).map Action.key :=
        (latestAction_eq_none_iff _ _).mp
          ((compactActions_latest rest action.key).trans noLaterAction)
      simpa [compactActions, noLaterAction] using And.intro absent restUnique
    · simpa [compactActions, noLaterAction] using restUnique

/-- Filtering a compacted view cannot introduce a duplicate reconciliation key. -/
theorem compactActions_filter_unique (actions : List Action) (keep : Action → Bool) :
    (((compactActions actions).filter keep).map Action.key).Nodup := by
  exact (List.filter_sublist.map Action.key).nodup (compactActions_unique actions)

/-- Replacing a commit range by its compaction preserves replay from every prior action map. -/
theorem reconcile_compacted_range (entries : ActionMap) (actions : List Action) :
    reconcile entries (compactActions actions) = reconcile entries actions := by
  exact reconcile_eq_of_latest_eq entries (compactActions_latest actions)

/-- Recompacting an already compacted range changes neither its records nor their order. -/
theorem compactActions_idempotent (actions : List Action) :
    compactActions (compactActions actions) = compactActions actions := by
  induction actions with
  | nil => rfl
  | cons action rest compactRest =>
    by_cases noLaterAction : latestAction action.key rest = none
    · simp [compactActions, noLaterAction, compactActions_latest, compactRest]
    · simp [compactActions, noLaterAction, compactRest]

/-- Splitting an action stream does not change reconciliation, including prior table state. -/
theorem reconcile_append (entries : ActionMap) (earlier laterActions : List Action) :
    reconcile entries (earlier ++ laterActions) =
      reconcile (reconcile entries earlier) laterActions := by
  simp [reconcile, List.foldl_append]

/-- Successful atomic replay reconciles exactly the flattened action history, from any base. -/
theorem replayFrom_entries (history : List Commit) {state next : TableState}
    (accepted : replayFrom state history = .ok next) :
    next.entries = reconcile state.entries (history.flatMap Commit.actions) := by
  induction history generalizing state with
  | nil =>
    have sameState : state = next := Except.ok.inj accepted
    subst next
    rfl
  | cons commit rest replayRest =>
    obtain ⟨middle, applied, replayed⟩ := replayFrom_cons_ok accepted
    rw [replayRest replayed, applyCommit_entries applied]
    simp [List.flatMap_cons, reconcile_append]

/-- A compacted valid commit history reconstructs the same map as atomic replay, from any base. -/
theorem compacted_history_matches_replay (history : List Commit) {state next : TableState}
    (accepted : replayFrom state history = .ok next) :
    reconcile state.entries (compactActions (history.flatMap Commit.actions)) = next.entries := by
  rw [reconcile_compacted_range, ← replayFrom_entries history accepted]

/-- The right segment wins when it mentions a key; otherwise the left segment supplies it. -/
theorem latestAction_append (key : ActionKey) (earlier laterActions : List Action) :
    latestAction key (earlier ++ laterActions) =
      (latestAction key laterActions).orElse (fun _ => latestAction key earlier) := by
  induction earlier with
  | nil =>
    simp only [List.nil_append, latestAction]
    cases latestAction key laterActions <;> rfl
  | cons action rest appendRest =>
    simp only [List.cons_append, latestAction, appendRest]
    cases latestAction key laterActions <;> rfl

/-- Reconstructing a checkpoint and replaying its tail preserves every retained observation.

`keep` describes the snapshot projection, such as hiding domain tombstones or expired removes.
Filtering happens after compaction: dropping a tombstone from the unreconciled history could
incorrectly reveal an older Add or domain configuration.
-/
theorem checkpoint_then_tail (history tail : List Action) (keep : Action → Bool)
    (key : ActionKey) :
    (latestAction key (((compactActions history).filter keep) ++ tail)).filter keep =
      (latestAction key (history ++ tail)).filter keep := by
  rw [latestAction_append, latestAction_append, compactActions_filter_latest]
  cases latestAction key tail with
  | some action => rfl
  | none => simp

/-- The two checkpoint specs; V2 requires one checkpointMetadata record and may use sidecars. -/
inductive CheckpointSpec where
  | v1
  | v2
  deriving DecidableEq, Repr

/-- Decoded checkpoint records; provenance and CDC have no constructors in this subset. -/
structure Checkpoint where
  version : Nat
  spec : CheckpointSpec
  metadataVersions : List Nat := []
  inlineActions : List Action
  sidecars : List (List Action) := []
  deriving DecidableEq, Repr

/-- Recognizes file actions, the only action kinds allowed inside V2 sidecars. -/
def Action.isFile : Action → Bool
  | .add .. | .remove .. => true
  | _ => false

/-- Flattens sidecar references after their contents have been decoded. -/
def Checkpoint.actions (checkpoint : Checkpoint) : List Action :=
  checkpoint.inlineActions ++ checkpoint.sidecars.flatten

/-- Checks the V1/V2 layout rules from Checkpoint Specs, independently of snapshot contents. -/
def Checkpoint.validLayout (checkpoint : Checkpoint) (v2FeatureEnabled : Bool) : Bool :=
  match checkpoint.spec with
  | .v1 => checkpoint.metadataVersions.isEmpty && checkpoint.sidecars.isEmpty
  | .v2 => v2FeatureEnabled && checkpoint.metadataVersions == [checkpoint.version] &&
      checkpoint.sidecars.flatten.all Action.isFile &&
      (checkpoint.sidecars.isEmpty || !checkpoint.inlineActions.any Action.isFile)

/-- A tombstone expires strictly after its removal time plus the chosen retention interval. -/
def tombstoneExpired (now : Int) (retention : Nat) (removedAt : Int) : Bool :=
  removedAt + (retention : Int) < now

/-- A projection hides removed domains and expired file tombstones while retaining live Adds.

Removal timestamps are supplied separately because core action payloads are opaque. Missing
timestamps are conservatively retained; this model does not infer an age for an undated remove.
-/
def retainedAction (now retention : Nat) (removedAt : FileKey → Option Nat) : Action → Bool
  | .domain _ _ true => false
  | .remove key _ => !(removedAt key).any (tombstoneExpired now retention)
  | _ => true

/-- Projects a history to checkpoint-visible records after latest-action reconciliation. -/
def checkpointRecords (actions : List Action) (now retention : Nat)
    (removedAt : FileKey → Option Nat) : List Action :=
  (compactActions actions).filter (retainedAction now retention removedAt)

/-- Retention cleanup preserves the latest live Add, at any time and retention interval. -/
theorem retention_preserves_live_add (actions : List Action) (file : FileKey) (payload : String)
    (now retention : Nat) (removedAt : FileKey → Option Nat)
    (live : latestAction (.file file) actions = some (.add file payload)) :
    latestAction (.file file) (checkpointRecords actions now retention removedAt) =
      some (.add file payload) := by
  rw [checkpointRecords, compactActions_filter_latest, live]
  rfl

/-- Records exactly at their retention boundary have not expired. -/
theorem tombstone_retained_at_boundary (retention removedAt : Nat) :
    tombstoneExpired (removedAt + retention) retention removedAt = false := by
  simp [tombstoneExpired]

/-- Eligibility for deleting a removed physical path, excluding any still-live DV incarnation.

The caller supplies the most recent removal time for the physical path. This models removed
data files, not orphan discovery, directories, deletion-vector blobs, or catalog authorization.
-/
def vacuumEligible (actions : List Action) (path : String)
    (now retention lastRemovedAt : Nat) (writerProtocolChecked : Bool) : Bool :=
  writerProtocolChecked && tombstoneExpired now retention lastRemovedAt &&
    !(actions.filterMap Action.addPath).contains path

/-- VACUUM cannot delete a physical path protected by any live logical file, regardless of DV. -/
theorem vacuum_protects_live_path (actions : List Action) (file : FileKey) (payload : String)
    (now retention lastRemovedAt : Nat) (writerProtocolChecked : Bool)
    (live : Action.add file payload ∈ actions) :
    vacuumEligible actions file.path now retention lastRemovedAt writerProtocolChecked = false := by
  have livePathPresent : file.path ∈ actions.filterMap Action.addPath :=
    List.mem_filterMap.mpr ⟨.add file payload, live, rfl⟩
  unfold vacuumEligible
  rw [List.contains_iff_mem.mpr livePathPresent]
  simp

/-- Metadata cleanup retains its cutoff checkpoint's JSON commit and every later commit. -/
def retainLogVersion (cutoffCheckpoint version : Nat) : Bool := cutoffCheckpoint ≤ version

/-- Compacted files whose start overlaps the cutoff checkpoint are removed during log cleanup. -/
def retainCompactedRange (cutoffCheckpoint startVersion : Nat) : Bool :=
  cutoffCheckpoint < startVersion

/-- File-count and byte totals required by Version Checksum File Schema, over live Adds only. -/
def fileSizeTotals : List Nat → Nat × Nat
  | [] => (0, 0)
  | size :: rest =>
    let totals := fileSizeTotals rest
    (totals.1 + 1, totals.2 + size)

/-- CRC totals can be combined across arbitrary disjoint batches of live-file sizes. -/
theorem fileSizeTotals_append (firstBatch secondBatch : List Nat) :
    fileSizeTotals (firstBatch ++ secondBatch) =
      ((fileSizeTotals firstBatch).1 + (fileSizeTotals secondBatch).1,
       (fileSizeTotals firstBatch).2 + (fileSizeTotals secondBatch).2) := by
  induction firstBatch with
  | nil => simp [fileSizeTotals]
  | cons size rest totalRest =>
    simp [fileSizeTotals, totalRest, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]

/-- Cleanup cannot discard the JSON commit carrying the cutoff checkpoint's provenance. -/
theorem cleanup_retains_cutoff_commit (cutoffCheckpoint : Nat) :
    retainLogVersion cutoffCheckpoint cutoffCheckpoint = true := by
  simp [retainLogVersion]

end DeltaProtocol

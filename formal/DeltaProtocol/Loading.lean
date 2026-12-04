import DeltaProtocol.Reconstruction

/-!
Snapshot reconstruction from an available storage inventory, derived from PROTOCOL.md Delta Log
Entries, Checkpoints, Checkpoint Specs, Action Reconciliation, and Metadata Cleanup.

An inventory contains decoded authoritative commits and checkpoint parts. Filesystem commits are
published; catalog authority is resolved separately in Catalog.lean. Missing multipart pieces
exclude a checkpoint; a usable replay root still needs every subsequent commit through the target.
All successful roots are retained, without prescribing a client's optional selection algorithm.
Checkpoint contents and supplied logical states must correspond to the same table history.
An optional base is a complete logical state, independent of how a client represents snapshots.
-/

namespace DeltaProtocol

/-- Decoded checkpoint pieces; `none` denotes a missing physical part or referenced sidecar. -/
structure StoredCheckpoint where
  version : Nat
  spec : CheckpointSpec
  parts : List (Option (List Action))
  metadataVersions : List Nat := []
  sidecars : List (Option (List Action)) := []
  deriving DecidableEq, Repr

/-- All referenced pieces must exist before a checkpoint can supply a replay root. -/
def StoredCheckpoint.complete (stored : StoredCheckpoint) : Bool :=
  !stored.parts.isEmpty && stored.parts.all Option.isSome && stored.sidecars.all Option.isSome

/-- Combines decoded parts after checking their availability separately. -/
def StoredCheckpoint.decoded (stored : StoredCheckpoint) : Checkpoint := {
  version := stored.version
  spec := stored.spec
  metadataVersions := stored.metadataVersions
  inlineActions := (stored.parts.filterMap id).flatten
  sidecars := stored.sidecars.filterMap id
}

/-- Restores checkpoint state; commit provenance is obtained separately from the target JSON. -/
def StoredCheckpoint.state (stored : StoredCheckpoint) : TableState := {
  nextVersion := stored.version + 1
  entries := reconcile ∅ stored.decoded.actions
}

/-- Availability, decoded layout, and structural contents are distinct checkpoint obligations. -/
def StoredCheckpoint.usable (stored : StoredCheckpoint) : Bool :=
  let protocol := stored.state.protocol
  let v2Enabled := protocol.any fun value =>
    (value.readerFeatures.getD []).contains "v2Checkpoint" &&
    (value.writerFeatures.getD []).contains "v2Checkpoint"
  stored.complete && (stored.spec == .v1 || stored.parts.length == 1) &&
    stored.decoded.validLayout v2Enabled && decide stored.state.WellFormed

/-- An incomplete checkpoint cannot be used, irrespective of the contents of its existing pieces. -/
theorem incomplete_checkpoint_is_unusable (stored : StoredCheckpoint)
    (incomplete : stored.complete = false) : stored.usable = false := by
  simp [StoredCheckpoint.usable, incomplete]

/-- A load failure describes unavailable history, not a public catalog error identity. -/
inductive LoadError where
  | missingCommit (version : Nat)
  | rejectedCommit (reason : ModelError)
  deriving DecidableEq, Repr

/-- Replays exactly the next requested number of versions from authoritative available commits. -/
def loadTail (available : List Commit) : Nat → TableState → Except LoadError TableState
  | 0, state => .ok state
  | remaining + 1, state =>
    match available.find? (fun commit => commit.version == state.nextVersion) with
    | none => .error (.missingCommit state.nextVersion)
    | some commit =>
      match applyCommit state commit with
      | .error reason => .error (.rejectedCommit reason)
      | .ok next => loadTail available remaining next

/-- Successful loading is replay of whole available entries; it never skips or fabricates a commit.

The proof follows the number of required versions. At each successor step the next entry must
be found in the inventory and accepted atomically before the inductive tail can be replayed.
-/
theorem loadTail_replays_available (available : List Commit) (count : Nat)
    {root loaded : TableState} (accepted : loadTail available count root = .ok loaded) :
    ∃ history, history.length = count ∧ (∀ commit ∈ history, commit ∈ available) ∧
      replayFrom root history = .ok loaded := by
  induction count generalizing root with
  | zero =>
    have sameState : root = loaded := Except.ok.inj accepted
    exact ⟨[], rfl, by simp, by simp [replayFrom, sameState]⟩
  | succ count loadRest =>
    cases found : available.find? (fun commit => commit.version == root.nextVersion) with
    | none => simp [loadTail, found] at accepted
    | some commit =>
      cases applied : applyCommit root commit with
      | error reason => simp [loadTail, found, applied] at accepted
      | ok next =>
        have tailAccepted : loadTail available count next = .ok loaded := by
          simpa [loadTail, found, applied] using accepted
        obtain ⟨tail, lengthMatches, availableTail, replayTail⟩ := loadRest tailAccepted
        refine ⟨commit :: tail, by simp [lengthMatches], ?_, ?_⟩
        · intro entry present
          rcases List.mem_cons.mp present with rfl | inTail
          · exact List.mem_of_find?_eq_some found
          · exact availableTail entry inTail
        · simpa [replayFrom, applied] using replayTail

/-- Inventory loading reaches exactly the requested cursor, with no lost or extra versions. -/
theorem loadTail_advances_exactly (available : List Commit) (count : Nat)
    {root loaded : TableState} (accepted : loadTail available count root = .ok loaded) :
    loaded.nextVersion = root.nextVersion + count := by
  obtain ⟨history, lengthMatches, _, replayed⟩ :=
    loadTail_replays_available available count accepted
  rw [replayFrom_nextVersion history replayed, lengthMatches]

/-- Every required gap stops replay; an available entry at a later version cannot fill it. -/
theorem loadTail_cannot_skip_gap (available : List Commit) (remaining : Nat) (root : TableState)
    (gap : available.find? (fun commit => commit.version == root.nextVersion) = none) :
    loadTail available (remaining + 1) root = .error (.missingCommit root.nextVersion) := by
  simp [loadTail, gap]

/-- Identifies a replay source without choosing a preferred implementation strategy. -/
inductive ReplaySource where
  | creation
  | checkpoint (index version : Nat)
  | snapshot (version : Nat)
  deriving DecidableEq, Repr

/-- A successful path records both its source and its resulting logical snapshot. -/
structure LoadedPath where
  source : ReplaySource
  state : TableState

/-- Authoritative history, checkpoint candidates, and an optional complete same-table state. -/
structure LoadInventory where
  commits : List Commit
  checkpoints : List StoredCheckpoint := []
  base : Option TableState := none

private def attemptLoad (available : List Commit) (target : Nat)
    (source : ReplaySource) (root : TableState) : Option LoadedPath :=
  if root.nextVersion > target + 1 then none
  else match loadTail available (target + 1 - root.nextVersion) root with
    | .error _ => none
    | .ok state => some ⟨source, state⟩

/-- Available replay roots, independently of a target or a client's selection policy.

A retained anchor supplies checkpoint-version provenance. Permissive mode also describes recovery
from producer storage that violates the cleanup contract; it does not require reader acceptance.
-/
def LoadInventory.replayRoots (inventory : LoadInventory)
    (requireRetainedAnchor : Bool := true) : List LoadedPath :=
  let checkpoints := inventory.checkpoints.zipIdx |>.filterMap fun (stored, index) =>
    if stored.usable then
      match inventory.commits.find? (fun commit => commit.version == stored.version) with
      | none =>
        if requireRetainedAnchor then none
        else some ⟨.checkpoint index stored.version, stored.state⟩
      | some anchor => some ⟨.checkpoint index stored.version,
          { stored.state with commitInfo := anchor.commitInfo }⟩
    else none
  let retained := inventory.base.toList.map fun state =>
    LoadedPath.mk (.snapshot (state.nextVersion - 1)) state
  [⟨.creation, .empty⟩] ++ checkpoints ++ retained

/-- Enumerates roots that reach the target using contiguous authoritative individual commits.

Checksums and hints remain optional accelerators, not authoritative history. This entry point
uses individual commits. ReplayPlans.lean separately enumerates whole compacted-range choices.
Complete supplied bases are logical states, independent of a client's in-memory representation.
-/
def loadPaths (inventory : LoadInventory) (target : Nat)
    (requireRetainedAnchor : Bool := true) : List LoadedPath :=
  (inventory.replayRoots requireRetainedAnchor).filterMap fun root =>
    attemptLoad inventory.commits target root.source root.state

/-- Snapshot projection suppresses domain tombstones and retains file removals in this slice. -/
def snapshotRecord : Action → Bool
  | .domain _ _ true => false
  | _ => true

/-- Every successful checkpoint path preserves all snapshot observations of its source history.

The checkpoint must represent the reconciled prefix after snapshot projection, and its tail
must represent the remaining history. The proof uses the independent latest-action semantics
and the checkpoint/tail theorem, rather than a loader's acceptance predicate.
-/
theorem checkpoint_load_matches_history (earlier tail : List Action)
    (checkpoint : StoredCheckpoint) (key : ActionKey)
    (representsPrefix : checkpoint.state.entries =
      reconcile ∅ ((compactActions earlier).filter snapshotRecord)) :
    (reconcile checkpoint.state.entries tail)[key]?.filter snapshotRecord =
      (latestAction key (earlier ++ tail)).filter snapshotRecord := by
  rw [representsPrefix, ← reconcile_append, reconcile_lookup_latest]
  simpa using checkpoint_then_tail earlier tail snapshotRecord key

/-- An accepted inventory load from a checkpoint matches its prefix followed by available commits.

This connects executable loading to checkpoint equivalence. The selected tail consists entirely
of whole inventory entries accepted in version order by atomic replay.
-/
theorem checkpoint_load_sound (available : List Commit) (count : Nat) (earlier : List Action)
    (checkpoint : StoredCheckpoint) {loaded : TableState}
    (representsPrefix : checkpoint.state.entries =
      reconcile ∅ ((compactActions earlier).filter snapshotRecord))
    (accepted : loadTail available count checkpoint.state = .ok loaded) :
    ∃ tail : List Commit, tail.length = count ∧ (∀ commit ∈ tail, commit ∈ available) ∧
      ∀ key, loaded.entries[key]?.filter snapshotRecord =
        (latestAction key (earlier ++ tail.flatMap Commit.actions)).filter snapshotRecord := by
  obtain ⟨tail, lengthMatches, availableTail, replayTail⟩ :=
    loadTail_replays_available available count accepted
  refine ⟨tail, lengthMatches, availableTail, ?_⟩
  intro key
  rw [replayFrom_entries tail replayTail]
  exact checkpoint_load_matches_history earlier _ checkpoint key representsPrefix

end DeltaProtocol

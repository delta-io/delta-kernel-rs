import ReplayGenerated
import DeltaProtocol.Reconstruction

/-! File identity from PROTOCOL.md Action Reconciliation, applied to extracted production equality.
Paths and deletion-vector IDs are already decoded; their derivation is a separate obligation. -/

namespace ReplayProof

open Aeneas Aeneas.Std ReplayKernel DeltaProtocol

abbrev RustKey := log_replay.FileActionKey

private theorem string_beq_decide (left right : String) :
    (left == right) = decide (left = right) := by
  apply Bool.eq_iff_iff.mpr
  simp

/-- Observe both components of a logical file identity without normalizing or repairing them. -/
def identity (key : RustKey) : FileKey := ⟨key.path, key.dv_unique_id⟩

/-- Production equality terminates and agrees exactly with the protocol's logical-file identity.
Matching identities must compare equal; distinct logical files must compare unequal. -/
theorem equality_result (left right : RustKey) :
    log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq left right =
      .ok (decide (identity left = identity right)) := by
  cases left with
  | mk leftPath leftDv =>
    cases right with
    | mk rightPath rightDv =>
      by_cases samePath : leftPath = rightPath <;>
        by_cases sameDv : leftDv = rightDv <;>
        cases leftDv <;> cases rightDv <;>
        simp_all [log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq,
          core.option.Option.Insts.CoreCmpPartialEqOption.eq,
          alloc.string.String.Insts.CoreCmpPartialEqString.eq,
          identity, FileKey.mk.injEq, string_beq_decide]

/-- Total-correctness contract for the production equality operation. -/
@[step]
theorem equality_refines_identity (left right : RustKey) :
    log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq left right
      ⦃ result => result = decide (identity left = identity right) ⦄ := by
  rw [equality_result, WP.spec_ok]

/-- One physical path with different deletion-vector IDs denotes distinct logical files. -/
theorem distinct_vectors_do_not_alias (left right : RustKey)
    (different : left.dv_unique_id ≠ right.dv_unique_id) :
    log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq left right
      ⦃ result => result = false ⦄ := by
  apply WP.spec_mono (equality_refines_identity left right)
  intro result agrees
  rw [agrees]
  simp only [decide_eq_false_iff_not]
  intro same
  exact different (congrArg FileKey.dvId same)

/-- Distinct data paths cannot collide even when their deletion-vector IDs match. -/
theorem distinct_paths_do_not_alias (left right : RustKey)
    (different : left.path ≠ right.path) :
    log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq left right
      ⦃ result => result = false ⦄ := by
  apply WP.spec_mono (equality_refines_identity left right)
  intro result agrees
  rw [agrees]
  simp only [decide_eq_false_iff_not]
  intro same
  exact different (congrArg FileKey.path same)

/-- A Rust key match is exactly a match between Add and Remove reconciliation keys. -/
theorem equality_matches_add_remove (left right : RustKey) (addPayload removePayload : String) :
    log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq left right
      ⦃ result => result = decide
        ((Action.add (identity left) addPayload).key =
          (Action.remove (identity right) removePayload).key) ⦄ := by
  simpa [Action.key] using equality_refines_identity left right

/-- Logical membership using extracted equality agrees with protocol file identity. -/
theorem contains_result (entries : List RustKey) (query : RustKey) :
    SetModel.contains
      (fun entry => log_replay.FileActionKey.Insts.CoreCmpPartialEqFileActionKey.eq entry query)
      entries = .ok (decide (identity query ∈ entries.map identity)) := by
  induction entries with
  | nil => simp [SetModel.contains]
  | cons entry rest remaining =>
    rw [SetModel.contains, equality_result]
    simp only [bind_ok]
    by_cases same : identity entry = identity query
    · simp [same]
    · simp [same, remaining, Ne.symm same]

abbrev CheckpointState := log_replay.deduplicator.CheckpointDeduplicator

open log_replay.deduplicator.CheckpointDeduplicator.Insts
open Delta_kernelLog_replayDeduplicatorDeduplicator

/-- Checkpoint deduplication rejects exactly seen logical files and preserves all state. -/
@[step]
theorem checkpoint_membership (state : CheckpointState) (query : RustKey) :
    check_and_record_seen state query
      ⦃ result => result.1 = decide (identity query ∈ state.seen_file_keys.map identity) ∧
        result.2 = state ⦄ := by
  unfold check_and_record_seen
  simp only [std.collections.hash.set.HashSet.contains, core.borrow.Borrow.Blanket.borrow,
    bind_ok]
  rw [contains_result]
  simp

/-- Input invariant: seen logical files are exactly the file keys mentioned by the newer history.
Both Adds and Removes contribute keys. This does not assume anything about checkpoint output. -/
def SeenFor (state : CheckpointState) (newer : List Action) : Prop :=
  ∀ file, file ∈ state.seen_file_keys.map identity ↔ .file file ∈ newer.map Action.key

/-- The production checkpoint decision suppresses a key exactly when a newer action supersedes it.
The caller must supply a seen set representing its newer history, independently of this result. -/
theorem checkpoint_refines_protocol (state : CheckpointState) (query : RustKey)
    (newer : List Action) (seen : SeenFor state newer) :
    check_and_record_seen state query
      ⦃ result => result.1 = decide (latestAction (.file (identity query)) newer ≠ none) ∧
        result.2 = state ⦄ := by
  apply WP.spec_mono (checkpoint_membership state query)
  intro result correct
  refine ⟨?_, correct.2⟩
  rw [correct.1]
  simp only [ne_eq, latestAction_eq_none_iff, not_not, seen (identity query)]

/-- A newer Remove suppresses an older checkpoint Add with the same logical identity. -/
theorem newer_remove_suppresses_checkpoint (state : CheckpointState) (query : RustKey)
    (newer : List Action) (seen : SeenFor state newer) (payload : String)
    (removed : latestAction (.file (identity query)) newer =
      some (.remove (identity query) payload)) :
    check_and_record_seen state query
      ⦃ result => result.1 = true ∧ result.2 = state ⦄ := by
  apply WP.spec_mono (checkpoint_refines_protocol state query newer seen)
  intro result correct
  simpa [removed] using correct

/-- Deduplication does not suppress a checkpoint file absent from all newer file actions. -/
theorem unmentioned_checkpoint_not_suppressed (state : CheckpointState) (query : RustKey)
    (newer : List Action) (seen : SeenFor state newer)
    (unmentioned : latestAction (.file (identity query)) newer = none) :
    check_and_record_seen state query
      ⦃ result => result.1 = false ∧ result.2 = state ⦄ := by
  apply WP.spec_mono (checkpoint_refines_protocol state query newer seen)
  intro result correct
  simpa [unmentioned] using correct

end ReplayProof

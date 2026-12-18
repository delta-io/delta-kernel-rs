import ReplayProof

/-! Composition of extracted deduplicator calls. The supplied keys must cover the decoded history;
the surrounding Rust visitor, its decoding, and its scheduling are separate obligations. -/

namespace MutableReplay

open Aeneas Aeneas.Std ReplayKernel DeltaProtocol ReplayProof

abbrev State := log_replay.FileActionDeduplicator

open log_replay.FileActionDeduplicator.Insts
open Delta_kernelLog_replayDeduplicatorDeduplicator

/-- Call the extracted method and end its mutable reborrow using the generated continuation. -/
def record (state : State) (key : RustKey) : Result (Bool × State) := do
  let (duplicate, borrowed, endBorrow) ←
    check_and_record_seen state key
  .ok (duplicate, endBorrow borrowed)

private theorem record_result (state : State) (key : RustKey) :
    record state key = .ok
      (decide (identity key ∈ state.seen_file_keys.map identity),
       if identity key ∈ state.seen_file_keys.map identity then state
       else if state.is_log_batch then {state with seen_file_keys := key :: state.seen_file_keys}
       else state) := by
  unfold record
    check_and_record_seen
  simp only [std.collections.hash.set.HashSet.contains, core.borrow.Borrow.Blanket.borrow, bind_ok]
  rw [contains_result]
  by_cases present : identity key ∈ state.seen_file_keys.map identity
  · simp [present]
  · cases state with
    | mk entries mode ap az rp ad rd root =>
      cases mode <;>
        simp_all only [Bool.false_eq_true, ↓reduceIte, std.collections.hash.set.HashSet.insert,
          contains_result, decide_false, bind_ok, uncurry_apply_pair]

/-- The decision reports prior membership. Commit mode records the queried identity, preserves
every other identity, and leaves all configuration fields unchanged. Checkpoint mode is read-only. -/
@[step]
theorem record_spec (state : State) (key : RustKey) :
    record state key ⦃ result =>
      result.1 = decide (identity key ∈ state.seen_file_keys.map identity) ∧
      (∀ file, file ∈ result.2.seen_file_keys.map identity ↔
        file ∈ state.seen_file_keys.map identity ∨
          state.is_log_batch = true ∧ file = identity key) ∧
      result.2 = {state with seen_file_keys := result.2.seen_file_keys} ∧
      (state.is_log_batch = false → result.2 = state) ⦄ := by
  rw [record_result, WP.spec_ok]
  by_cases present : identity key ∈ state.seen_file_keys.map identity
  · have membership : ∀ file, file ∈ state.seen_file_keys.map identity ↔
        file ∈ state.seen_file_keys.map identity ∨
          state.is_log_batch = true ∧ file = identity key := by
      intro file
      constructor
      · exact Or.inl
      · rintro (member | ⟨_, same⟩)
        · exact member
        · simpa [same] using present
    simpa only [ite_eq_left present, true_and, and_true, implies_true] using membership
  · simp only [ite_eq_right present]
    cases state with
    | mk entries mode ap az rp ad rd root =>
      cases mode <;> simp [or_comm]

/-- A finite call sequence invokes the extracted method for each supplied key, retaining its state.
This is a composition driver, not an extraction of the production visitor loop. -/
def recordKeys (state : State) : List RustKey → Result State
  | [] => .ok state
  | key :: rest => do
    let (_, next) ← record state key
    recordKeys next rest

/-- Commit-mode calls accumulate exactly their input identities, including repeated keys.
Induction uses the single-call contract without unfolding the generated implementation. -/
theorem recordKeys_spec (state : State) (keys : List RustKey)
    (commitMode : state.is_log_batch = true) :
    recordKeys state keys ⦃ after =>
      (∀ file, file ∈ after.seen_file_keys.map identity ↔
        file ∈ state.seen_file_keys.map identity ∨ file ∈ keys.map identity) ∧
      after = {state with seen_file_keys := after.seen_file_keys} ⦄ := by
  induction keys generalizing state with
  | nil => simp [recordKeys]
  | cons key rest remaining =>
    unfold recordKeys
    apply WP.spec_bind (record_spec state key)
    intro result stepCorrect
    have nextMode : result.2.is_log_batch = true := by
      rw [stepCorrect.2.2.1]
      exact commitMode
    apply WP.spec_mono (remaining result.2 nextMode)
    intro after restCorrect
    refine ⟨?_, ?_⟩
    · intro file
      rw [restCorrect.1, stepCorrect.2.1]
      simp [commitMode, or_assoc, or_left_comm]
    · calc
        after = {result.2 with seen_file_keys := after.seen_file_keys} := restCorrect.2
        _ = {state with seen_file_keys := after.seen_file_keys} := by rw [stepCorrect.2.2.1]

/-- Splitting the supplied stream across batches preserves the complete resulting state,
including failures. The same state is threaded across the boundary. -/
theorem recordKeys_append (state : State) (first second : List RustKey) :
    recordKeys state (first ++ second) =
      (do let middle ← recordKeys state first; recordKeys middle second) := by
  induction first generalizing state with
  | nil => simp [recordKeys]
  | cons key rest remaining =>
    simp only [List.cons_append, recordKeys, Aeneas.Std.bind_assoc]
    congr 1
    funext result
    exact remaining result.2

/-- Observe the same seen set and checkpoint-relevant configuration after mutable replay.
The production phase handoff must supply this state; its constructor is not extracted here. -/
def checkpointView (state : State) : CheckpointState := {
  seen_file_keys := state.seen_file_keys
  add_path_index := state.add_path_index
  add_size_index := state.add_size_index
  add_dv_start_index := state.add_dv_start_index
  dv_normalization_root := state.dv_normalization_root
}

/-- Starting empty, recording all decoded file keys establishes the checkpoint input invariant.
`covers` relates only inputs: Adds and Removes both supply keys; non-file actions supply none. -/
theorem establishes_seen (state : State) (keys : List RustKey) (history : List Action)
    (commitMode : state.is_log_batch = true) (empty : state.seen_file_keys = [])
    (covers : ∀ file, file ∈ keys.map identity ↔ .file file ∈ history.map Action.key) :
    recordKeys state keys ⦃ after => SeenFor (checkpointView after) history ⦄ := by
  apply WP.spec_mono (recordKeys_spec state keys commitMode)
  intro after recorded file
  change file ∈ after.seen_file_keys.map identity ↔ _
  rw [recorded.1]
  simpa [empty] using covers file

/-- Execute mutable recording followed by the extracted read-only checkpoint decision. -/
def checkpointAfter (state : State) (keys : List RustKey) (query : RustKey) : Result Bool := do
  let after ← recordKeys state keys
  let (duplicate, _) ←
    log_replay.deduplicator.CheckpointDeduplicator.Insts.Delta_kernelLog_replayDeduplicatorDeduplicator.check_and_record_seen (checkpointView after) query
  .ok duplicate

/-- The checkpoint decision after recording agrees with the history, without assuming a correct
output seen set. Decoding/coverage, an empty initial set, and commit mode remain caller obligations. -/
theorem checkpoint_after_recording (state : State) (keys : List RustKey) (history : List Action)
    (query : RustKey) (commitMode : state.is_log_batch = true)
    (empty : state.seen_file_keys = [])
    (covers : ∀ file, file ∈ keys.map identity ↔ .file file ∈ history.map Action.key) :
    checkpointAfter state keys query ⦃ duplicate =>
      duplicate = decide (latestAction (.file (identity query)) history ≠ none) ⦄ := by
  unfold checkpointAfter
  apply WP.spec_bind (establishes_seen state keys history commitMode empty covers)
  intro after seen
  apply WP.spec_bind (checkpoint_refines_protocol (checkpointView after) query history seen)
  intro result correct
  rcases result with ⟨duplicate, preserved⟩
  change (Result.ok duplicate) ⦃ value =>
    value = decide (latestAction (.file (identity query)) history ≠ none) ⦄
  rw [WP.spec_ok]
  exact correct.1

/-- A newer Remove is recorded by mutable replay and suppresses the older checkpoint Add. -/
theorem recorded_remove_suppresses_checkpoint (state : State) (keys : List RustKey)
    (history : List Action) (query : RustKey) (payload : String)
    (commitMode : state.is_log_batch = true) (empty : state.seen_file_keys = [])
    (covers : ∀ file, file ∈ keys.map identity ↔ .file file ∈ history.map Action.key)
    (removed : latestAction (.file (identity query)) history =
      some (.remove (identity query) payload)) :
    checkpointAfter state keys query ⦃ duplicate => duplicate = true ⦄ := by
  apply WP.spec_mono (checkpoint_after_recording state keys history query commitMode empty covers)
  intro duplicate correct
  simpa [removed] using correct

/-- A checkpoint file absent from newer history remains eligible after mutable recording. -/
theorem unmentioned_checkpoint_survives_recording (state : State) (keys : List RustKey)
    (history : List Action) (query : RustKey)
    (commitMode : state.is_log_batch = true) (empty : state.seen_file_keys = [])
    (covers : ∀ file, file ∈ keys.map identity ↔ .file file ∈ history.map Action.key)
    (unmentioned : latestAction (.file (identity query)) history = none) :
    checkpointAfter state keys query ⦃ duplicate => duplicate = false ⦄ := by
  apply WP.spec_mono (checkpoint_after_recording state keys history query commitMode empty covers)
  intro duplicate correct
  simpa [unmentioned] using correct

end MutableReplay

import Generated
import DeltaProtocol.ReplayPlans

/-! Implementation contracts for version continuity. Protocol coverage is supplied by PlanCovers. -/

namespace LogSegmentContracts

open Aeneas Aeneas.Std
open KernelCrc.log_segment.commit_versions

/-- Projects only version numbers from the caller's records. -/
def versions {T : Type} (commits : Slice T) (project : T → U64) (index : Nat) : Nat :=
  ((commits.val[index]?).map fun entry => (project entry).val).getD 0

private theorem versions_at {T : Type} (commits : Slice T) (project : T → U64)
    (index : Nat) (within : index < commits.length) :
    versions commits project index = (project commits.val[index]).val := by
  simp [versions, List.getElem?_eq_getElem within]

/-- A successful check accepts every adjacency or reports the first failing one.
Overflow is distinguished from a representable missing successor. -/
def GapResult (value : Nat → Nat) (length : Nat)
    (result : Option (Usize × Option U64)) : Prop :=
  match result with
  | none => ∀ j, j + 1 < length → value (j + 1) = value j + 1
  | some (index, expected) =>
    index.val + 1 < length ∧
    (∀ j, j < index.val → value (j + 1) = value j + 1) ∧
    value (index.val + 1) ≠ value index.val + 1 ∧
    match expected with
    | none => U64.max < value index.val + 1
    | some version => version.val = value index.val + 1

/-- Total correctness of the extracted production loop, for a total immutable version accessor.
The decreasing measure is the number of remaining records; the invariant records checked edges. -/
@[step]
theorem first_gap_spec {T Closure : Type}
    (accessor : core.ops.function.Fn Closure T U64) (commits : Slice T) (closure : Closure)
    (project : T → U64)
    (readsVersion : ∀ entry, accessor.call closure entry = .ok (project entry)) :
    first_gap accessor commits closure ⦃ result => GapResult (versions commits project) commits.length result ⦄ := by
  unfold first_gap first_gap_loop
  apply loop.spec_decr_nat (fun index => commits.length - index.val)
    (fun index => 1 ≤ index.val ∧ ∀ j, j + 1 < index.val → j + 1 < commits.length →
      versions commits project (j + 1) = versions commits project j + 1)
  · intro index invariant
    obtain ⟨positive, checkedEdges⟩ := invariant
    unfold first_gap_loop.body
    dsimp only
    split
    · rename_i within
      have indexWithin : index.val < commits.length := by simpa using within
      step as ⟨previous, previousValue⟩
      step as ⟨previousEntry, previousEntryValue⟩
      rw [readsVersion]
      simp only [bind_ok]
      step as ⟨expected, expectedValue⟩
      cases expected with
      | none =>
        simp only [WP.spec_ok, GapResult]
        have prevObserved := versions_at commits project previous.val (by omega)
        have nextObserved := versions_at commits project index.val indexWithin
        have nextBound : (project commits.val[index.val]).val ≤ U64.max := by scalar_tac
        simp only [previousEntryValue] at expectedValue
        refine ⟨by omega, ?_, ?_, ?_⟩
        · intro j before
          exact checkedEdges j (by omega) (by omega)
        · rw [show previous.val + 1 = index.val by omega, nextObserved, prevObserved]
          omega
        · rw [prevObserved]
          simpa using expectedValue
      | some expected =>
        step as ⟨nextEntry, nextEntryValue⟩
        rw [readsVersion]
        simp only [bind_ok]
        have prevObserved := versions_at commits project previous.val (by omega)
        have nextObserved := versions_at commits project index.val indexWithin
        simp only [previousEntryValue] at expectedValue
        split
        · rename_i different
          simp only [WP.spec_ok, GapResult]
          refine ⟨by omega, ?_, ?_, ?_⟩
          · intro j before
            exact checkedEdges j (by omega) (by omega)
          · simp only [bne_iff_ne, nextEntryValue] at different
            have differentValues := UScalar.neq_to_neq_val.mp different
            rw [show previous.val + 1 = index.val by omega, nextObserved, prevObserved]
            omega
          · rw [prevObserved]
            exact expectedValue.2.1
        · rename_i equal
          step as ⟨nextIndex, nextIndexValue⟩
          refine ⟨by omega, ?_, by omega⟩
          intro j before inBounds
          by_cases earlier : j + 1 < index.val
          · exact checkedEdges j earlier inBounds
          · have current : j = previous.val := by omega
            subst j
            simp only [bne_iff_ne, not_not, nextEntryValue] at equal
            have equalValues := congrArg UScalar.val equal
            rw [show previous.val + 1 = index.val by omega, nextObserved, prevObserved]
            omega
    · rename_i finished
      simp only [WP.spec_ok, GapResult]
      intro j within
      exact checkedEdges j (by simp only [UScalar.lt_equiv, Slice.len_val] at finished; omega) within
  · simp

/-- The extracted check terminates and accepts exactly consecutive version sequences.
In particular, returning an error for every input cannot satisfy this contract. -/
theorem first_gap_accepts_iff {T Closure : Type}
    (accessor : core.ops.function.Fn Closure T U64) (commits : Slice T) (closure : Closure)
    (project : T → U64)
    (readsVersion : ∀ entry, accessor.call closure entry = .ok (project entry)) :
    first_gap accessor commits closure ⦃ result => result = none ↔
      ∀ j, j + 1 < commits.length →
        versions commits project (j + 1) = versions commits project j + 1 ⦄ := by
  apply WP.spec_mono (first_gap_spec accessor commits closure project readsVersion)
  intro result contract
  cases result with
  | none => simpa [GapResult] using contract
  | some gap =>
    simp only [GapResult] at contract
    simp only [Option.some_ne_none, false_iff]
    intro consecutive
    exact contract.2.2.1 (consecutive gap.1.val contract.1)

/-- Accepted original commits cover exactly the interval starting at their first version.
Decoding must preserve versions; this does not certify action contents or requested endpoints. -/
theorem accepted_commits_cover {T Closure : Type}
    (accessor : core.ops.function.Fn Closure T U64) (commits : Slice T) (closure : Closure)
    (project : T → U64) (decode : T → DeltaProtocol.Commit) (start : Nat)
    (readsVersion : ∀ entry, accessor.call closure entry = .ok (project entry))
    (decodesVersion : ∀ entry, (decode entry).version = (project entry).val)
    (starts : 0 < commits.length → versions commits project 0 = start)
    (accepted : first_gap accessor commits closure = .ok none) :
    DeltaProtocol.PlanCovers start (start + commits.length)
      ((commits.val.map decode).map DeltaProtocol.ReplaySegment.commit) := by
  have contract := first_gap_spec accessor commits closure project readsVersion
  rw [accepted, WP.spec_ok] at contract
  have numbered : ∀ i, i < commits.length → versions commits project i = start + i := by
    intro i
    induction i with
    | zero => intro within; simpa using starts within
    | succ i numberedEarlier =>
      intro within
      have adjacent := contract i within
      rw [adjacent, numberedEarlier (by omega)]
      omega
  suffices covered : DeltaProtocol.PlanCovers start (start + (commits.val.map decode).length)
      ((commits.val.map decode).map DeltaProtocol.ReplaySegment.commit) by
    simpa using covered
  apply DeltaProtocol.PlanCovers.of_commit_versions
  intro i within
  have inputBound : i < commits.length := by simpa using within
  have observed := versions_at commits project i inputBound
  simpa [decodesVersion, ← observed] using numbered i inputBound

end LogSegmentContracts

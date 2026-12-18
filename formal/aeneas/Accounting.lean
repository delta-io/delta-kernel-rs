import KernelContracts

/-! Local contracts for gross accounting. These do not assert live-file reconciliation. -/

namespace Accounting

open Aeneas Aeneas.Std KernelInterface

/-- Mathematical observations of the gross counters, independent of machine representation. -/
structure Totals where
  adds : Nat
  removes : Nat
  addedBytes : Nat
  removedBytes : Nat
  deriving DecidableEq

/-- Reads counters without reconstructing or repairing their contents. -/
def view (state : FileStatsDelta) : Totals :=
  ⟨state.gross_add_files.val, state.gross_remove_files.val,
   state.gross_add_bytes.val, state.gross_remove_bytes.val⟩

/-- One gross Add contributes one occurrence and its size. -/
def Totals.add (before : Totals) (size : Nat) : Totals :=
  { before with adds := before.adds + 1, addedBytes := before.addedBytes + size }

/-- One gross Remove contributes one occurrence and its size. -/
def Totals.remove (before : Totals) (size : Nat) : Totals :=
  { before with removes := before.removes + 1, removedBytes := before.removedBytes + size }

/-- The production Add helper implements gross accounting and preserves unrelated fields.
The bounds establish absence of overflow, not validity of any Delta history. -/
@[step]
theorem record_add_spec (state : FileStatsDelta) (size : U64)
    (countFits : state.gross_add_files.val + 1 ≤ U64.max)
    (bytesFit : state.gross_add_bytes.val + size.val ≤ U64.max) :
    state.record_add size ⦃ after =>
      view after = (view state).add size.val ∧ after.net_histogram = state.net_histogram ⦄ := by
  unfold KernelCrc.crc.file_stats.FileStatsDelta.record_add
  step as ⟨count, countValue⟩
  step as ⟨bytes, byteValue⟩
  simp [view, Totals.add, countValue, byteValue]

/-- The production Remove helper implements gross accounting and preserves unrelated fields. -/
@[step]
theorem record_remove_spec (state : FileStatsDelta) (size : U64)
    (countFits : state.gross_remove_files.val + 1 ≤ U64.max)
    (bytesFit : state.gross_remove_bytes.val + size.val ≤ U64.max) :
    state.record_remove size ⦃ after =>
      view after = (view state).remove size.val ∧ after.net_histogram = state.net_histogram ⦄ := by
  unfold KernelCrc.crc.file_stats.FileStatsDelta.record_remove
  step as ⟨count, countValue⟩
  step as ⟨bytes, byteValue⟩
  simp [view, Totals.remove, countValue, byteValue]

/-- Calls to actual extracted Add helpers, with explicit arithmetic bounds.
This relation describes helper invocations, not the unverified production replay loop. -/
inductive AddCalls : FileStatsDelta → List U64 → FileStatsDelta → Prop where
  | nil (state) : AddCalls state [] state
  | cons {before middle after : FileStatsDelta} {size : U64} {rest : List U64}
      (countFits : before.gross_add_files.val + 1 ≤ U64.max)
      (bytesFit : before.gross_add_bytes.val + size.val ≤ U64.max)
      (called : before.record_add size = .ok middle)
      (tail : AddCalls middle rest after) : AddCalls before (size :: rest) after

/-- Every finite sequence of bounded production Add calls has the expected gross observation.
The proof composes the local contract without unfolding any generated function body. -/
theorem add_calls_totals {before after : FileStatsDelta} {sizes : List U64}
    (calls : AddCalls before sizes after) :
    (view after).adds = (view before).adds + sizes.length ∧
    (view after).addedBytes = (view before).addedBytes + (sizes.map UScalar.val).sum ∧
    (view after).removes = (view before).removes ∧
    (view after).removedBytes = (view before).removedBytes := by
  induction calls with
  | nil => simp
  | @cons before middle after size rest countFits bytesFit called tail earlier =>
    have localContract := record_add_spec before size countFits bytesFit
    rw [called, WP.spec_ok] at localContract
    rcases earlier with ⟨counts, bytes, removes, removedBytes⟩
    simp only [counts, bytes, removes, removedBytes, localContract.1, Totals.add,
      List.length_cons, List.map_cons, List.sum_cons]
    simp [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]

end Accounting

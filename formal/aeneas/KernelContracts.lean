import KernelInterface

/-!
Implementation contracts proved from the generated Rust bodies and existing library models.
Protocol-facing proofs can use these contracts without unfolding generated code.
-/

namespace KernelContracts

open Aeneas Aeneas.Std KernelInterface

/-- Casts and subtraction agree with mathematical subtraction when both inputs fit in `i64`.

The bounds are arithmetic preconditions, not restrictions on legal Delta action histories.
-/
theorem cast_sub_spec (added removed : U64)
    (addedFits : (added.val : Int) ≤ IScalar.max .I64)
    (removedFits : (removed.val : Int) ≤ IScalar.max .I64) :
    (do
      let addedInt ← lift (UScalar.hcast .I64 added)
      let removedInt ← lift (UScalar.hcast .I64 removed)
      addedInt - removedInt) ⦃ result => result.val = (added.val : Int) - removed.val ⦄ := by
  step with UScalar.hcast_inBounds_spec .I64 added addedFits as ⟨addedInt, addedValue⟩
  step with UScalar.hcast_inBounds_spec .I64 removed removedFits as ⟨removedInt, removedValue⟩
  step with IScalar.sub_spec (x := addedInt) (y := removedInt)
    (by scalar_tac) (by scalar_tac)
  scalar_tac

/-- The extracted Rust file-count method returns gross additions minus gross removals. -/
theorem net_files_spec (delta : FileStatsDelta)
    (addedFits : (delta.gross_add_files.val : Int) ≤ IScalar.max .I64)
    (removedFits : (delta.gross_remove_files.val : Int) ≤ IScalar.max .I64) :
    delta.net_files ⦃ result =>
      result.val = (delta.gross_add_files.val : Int) - delta.gross_remove_files.val ⦄ := by
  exact cast_sub_spec _ _ addedFits removedFits

/-- The extracted Rust byte-count method returns gross added bytes minus removed bytes. -/
theorem net_bytes_spec (delta : FileStatsDelta)
    (addedFits : (delta.gross_add_bytes.val : Int) ≤ IScalar.max .I64)
    (removedFits : (delta.gross_remove_bytes.val : Int) ≤ IScalar.max .I64) :
    delta.net_bytes ⦃ result =>
      result.val = (delta.gross_add_bytes.val : Int) - delta.gross_remove_bytes.val ⦄ := by
  exact cast_sub_spec _ _ addedFits removedFits

/-- The stable interface returns the two actual Rust deltas, with no unsigned coercion. -/
theorem fileTotalsDelta_spec (delta : FileStatsDelta)
    (addedFilesFit : (delta.gross_add_files.val : Int) ≤ IScalar.max .I64)
    (removedFilesFit : (delta.gross_remove_files.val : Int) ≤ IScalar.max .I64)
    (addedBytesFit : (delta.gross_add_bytes.val : Int) ≤ IScalar.max .I64)
    (removedBytesFit : (delta.gross_remove_bytes.val : Int) ≤ IScalar.max .I64) :
    fileTotalsDelta delta ⦃ result => result =
      ((delta.gross_add_files.val : Int) - delta.gross_remove_files.val,
       (delta.gross_add_bytes.val : Int) - delta.gross_remove_bytes.val) ⦄ := by
  unfold fileTotalsDelta
  step with net_files_spec delta addedFilesFit removedFilesFit as ⟨files, fileValue⟩
  step with net_bytes_spec delta addedBytesFit removedBytesFit as ⟨bytes, byteValue⟩
  simp [fileValue, byteValue]

end KernelContracts

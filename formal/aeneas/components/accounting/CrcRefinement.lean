import Accounting
import DeltaProtocol.Reconstruction

/-!
Protocol output obligations, kept separate from gross-counter implementation contracts.
Library reasoning uses Aeneas's existing models. No Delta actions are reconciled in this layer.
-/

namespace CrcRefinement

open Aeneas Aeneas.Std KernelInterface

attribute [local irreducible] fileTotalsDelta

/-- Observes live Add sizes from the protocol's already-reconciled snapshot.

The protocol core leaves payloads opaque. A decoded size is supplied for each Add; this
projection neither chooses the winning action nor changes any Rust result.
-/
def protocolTotals (sizeOf : DeltaProtocol.FileKey → String → Nat)
    (state : DeltaProtocol.TableState) : Nat × Nat :=
  DeltaProtocol.fileSizeTotals (state.snapshotActions.filterMap fun action =>
    match action with
    | .add file payload => some (sizeOf file payload)
    | _ => none)

/-- A reported delta must equal the difference of live protocol observations.
This contract has no Rust counters, operation policy, or implementation-correctness premise. -/
def CorrectDelta (before after : Nat × Nat) (reported : Int × Int) : Prop :=
  reported = ((after.1 : Int) - before.1, (after.2 : Int) - before.2)

open DeltaProtocol in
private def create : Commit := {
  version := 0
  actions := [.protocol { minReaderVersion := 1, minWriterVersion := 2 }, .metadata "metadata"]
}

private def fileA : DeltaProtocol.FileKey := ⟨"A.parquet", none⟩

private def addA : DeltaProtocol.Commit := {
  version := 1
  actions := [.add fileA "initial metadata"]
}

private def refreshA : DeltaProtocol.Commit := {
  version := 2
  actions := [.add fileA "refreshed metadata; dataChange=false"]
}

private def removeA : DeltaProtocol.Commit := {
  version := 2
  actions := [.remove fileA "removed"]
}

private def historyTotals (history : List DeltaProtocol.Commit) :=
  (DeltaProtocol.replay history).map (protocolTotals (fun _ _ => 101))

/-- The protocol accepts an Add refresh and retains one live file of the same size.

`dataChange` is opaque in this action-reconciliation model. It does not alter the file key.
-/
theorem refresh_preserves_protocol_totals :
    historyTotals [create, addA] = .ok (1, 101) ∧
    historyTotals [create, addA, refreshA] = .ok (1, 101) := by decide

/-- Ordinary append and remove controls exercise both changes to the protocol totals. -/
theorem append_remove_protocol_totals :
    historyTotals [create] = .ok (0, 0) ∧
    historyTotals [create, addA, removeA] = .ok (0, 0) := by decide

/-- A concrete zero-counter state supplied to the extracted helper.
Construction and invocation by the surrounding Rust caller remain outside this proof. -/
def zeroCounters : FileStatsDelta := {
  gross_add_files := 0#u64
  gross_remove_files := 0#u64
  gross_add_bytes := 0#u64
  gross_remove_bytes := 0#u64
  net_histogram := none
}

/-- Executes the actual production update, then observes its actual signed results. -/
def singleAdd (size : U64) : Result (Int × Int) := do
  let after ← zeroCounters.record_add size
  fileTotalsDelta after

/-- For any representable nonnegative size, one gross Add reports one occurrence.
The protocol relation stays independent of this implementation contract. -/
theorem single_add_output (size : U64) (sizeFits : (size.val : Int) ≤ I64.max) :
    singleAdd size ⦃ reported => reported = (1, (size.val : Int)) ⦄ := by
  unfold singleAdd
  step with Accounting.record_add_spec zeroCounters size
    (by simp [zeroCounters]; scalar_tac) (by simp [zeroCounters]; scalar_tac)
      as ⟨after, counters, histogram⟩
  have count := congrArg Accounting.Totals.adds counters
  have removed := congrArg Accounting.Totals.removes counters
  have bytes := congrArg Accounting.Totals.addedBytes counters
  have removedBytes := congrArg Accounting.Totals.removedBytes counters
  simp only [Accounting.view, Accounting.Totals.add, zeroCounters] at count removed bytes removedBytes
  step with KernelContracts.fileTotalsDelta_spec after
    (by scalar_tac) (by scalar_tac) (by scalar_tac) (by scalar_tac)
  simp_all

/-- The same gross result meets the append contract and violates the refresh contract.
The size-only helper lacks the identity information needed to distinguish the two transitions.
This is not an extraction of the caller's policy or a proof about Snapshot::build. -/
theorem single_add_distinguishes_append_from_refresh :
    singleAdd 101#u64 ⦃ reported =>
      CorrectDelta (0, 0) (1, 101) reported ∧
      ¬CorrectDelta (1, 101) (1, 101) reported ⦄ := by
  step with single_add_output 101#u64 (by scalar_tac)
  simp_all [CorrectDelta]

/-- An out-of-range Rust `as i64` cast wraps; it cannot be treated as a natural-number cast. -/
theorem large_unsigned_cast_wraps :
    (UScalar.hcast .I64 9223372036854775808#u64).val = -9223372036854775808 := by
  decide

end CrcRefinement

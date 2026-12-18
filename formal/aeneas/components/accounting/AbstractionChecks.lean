import CrcRefinement

/-!
Checks that candidate snapshot abstractions retain distinctions needed by future operations.
The histories below use only the independent protocol state machine.
-/

namespace AbstractionChecks

open DeltaProtocol

private def fileA : FileKey := ⟨"A.parquet", none⟩
private def fileB : FileKey := ⟨"B.parquet", none⟩

private def create : Commit := {
  version := 0
  actions := [.protocol { minReaderVersion := 1, minWriterVersion := 2 }, .metadata "metadata"]
}

private def historyWith (file : FileKey) : List Commit := [create, {
  version := 1
  actions := [.add file "size=101"]
}]

private def addA : Commit := {
  version := 2
  actions := [.add fileA "size=101"]
}

private def totals (history : List Commit) : Except ModelError (Nat × Nat) :=
  (replay history).map (CrcRefinement.protocolTotals (fun _ _ => 101))

/-- Equal totals do not imply equal snapshot behavior under the same next commit.

Both accepted histories have one 101-byte file at version 1. Adding A at version 2 refreshes
the first table's existing file, while adding a second live file to the other table.
-/
theorem equal_totals_distinguished_by_same_commit :
    totals (historyWith fileA) = .ok (1, 101) ∧
    totals (historyWith fileB) = .ok (1, 101) ∧
    totals (historyWith fileA ++ [addA]) = .ok (1, 101) ∧
    totals (historyWith fileB ++ [addA]) = .ok (2, 202) := by decide

/-- A proposed totals-only updater must match every accepted protocol history and next commit.

The updater receives the full next commit, but only aggregate totals from the prior snapshot.
This property deliberately includes both new-file Adds and existing-file refreshes.
-/
def CorrectTotalsUpdate (update : (Nat × Nat) → Commit → (Nat × Nat)) : Prop :=
  ∀ (history : List Commit) (commit : Commit) (before after : Nat × Nat),
    totals history = .ok before → totals (history ++ [commit]) = .ok after →
    update before commit = after

/-- No updater can implement all protocol transitions using only the prior count and bytes.

The contradiction uses identical updater inputs: the same prior totals and the same next Add.
The independently replayed protocol histories require different results. This establishes an
abstraction limit, not a claim about any particular Rust function.
-/
theorem no_totals_only_snapshot_refinement
    (update : (Nat × Nat) → Commit → (Nat × Nat)) : ¬CorrectTotalsUpdate update := by
  intro correct
  obtain ⟨baseA, baseB, afterA, afterB⟩ := equal_totals_distinguished_by_same_commit
  have refreshResult : update (1, 101) addA = (1, 101) :=
    correct (historyWith fileA) addA (1, 101) (1, 101) baseA afterA
  have appendResult : update (1, 101) addA = (2, 202) :=
    correct (historyWith fileB) addA (1, 101) (2, 202) baseB afterB
  have incompatibleTotals : (1, 101) = (2, 202) := refreshResult.symm.trans appendResult
  have incompatibleCounts : (1 : Nat) = 2 := congrArg Prod.fst incompatibleTotals
  contradiction

end AbstractionChecks

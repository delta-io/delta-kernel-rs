import DeltaProtocol.Snapshot
import Conformance.SnapshotCertificate

/-! Concrete witnesses and rejection examples for the latest-reference snapshot contract. -/

namespace DeltaProtocol.Tests

private def identityProjection : ActionProjection := ⟨id, fun _ => rfl⟩
private def keepAll (_ : Action) : Bool := true
private def file : FileKey := ⟨"A.parquet", none⟩

private theorem refreshed_snapshot (old fresh : String) :
    SnapshotResult [.add file old, .add file fresh] identityProjection keepAll
      [.add file fresh] := by
  refine ⟨by simp, fun key => ?_⟩
  by_cases atFile : ActionKey.file file = key <;>
    simp [latestAction, Action.key, identityProjection, Option.filter, keepAll, atFile]

private theorem refresh_cannot_keep_stale_payload :
    ¬ SnapshotResult [.add file "old", .add file "fresh"] identityProjection keepAll
      [.add file "old"] := by
  intro stale
  have latest := stale.2 (.file file)
  simp [latestAction, Action.key, identityProjection, Option.filter, keepAll] at latest

private theorem refresh_cannot_be_counted_twice :
    ¬ SnapshotResult [.add file "old", .add file "fresh"] identityProjection keepAll
      [.add file "fresh", .add file "fresh"] := by
  intro duplicated
  have unique := duplicated.1
  simp [Action.key] at unique

private theorem live_add_cannot_be_omitted :
    ¬ SnapshotResult [.add file "fresh"] identityProjection keepAll [] := by
  intro omitted
  have latest := omitted.2 (.file file)
  simp [latestAction, Action.key, identityProjection, Option.filter, keepAll] at latest

-- Projection/expiry happens after reconciliation, so dropping the tombstone cannot expose its Add.
private def liveAdds : Action → Bool
  | .add .. => true
  | _ => false

private theorem removing_then_filtering_does_not_resurrect :
    SnapshotResult [.add file "old", .remove file "expired"] identityProjection liveAdds [] := by
  refine ⟨by simp, fun key => ?_⟩
  by_cases atFile : ActionKey.file file = key <;>
    simp [latestAction, Action.key, identityProjection, Option.filter, liveAdds, atFile]

private theorem transaction_uses_latest_version_not_maximum :
    SnapshotResult [.transaction "app" 9, .transaction "app" 2] identityProjection keepAll
      [.transaction "app" 2] := by
  refine ⟨by simp, fun key => ?_⟩
  by_cases atApp : ActionKey.transaction "app" = key <;>
    simp [latestAction, Action.key, identityProjection, Option.filter, keepAll, atApp]

private theorem any_two_certified_builds_have_identical_totals
    (full incremental : SnapshotOutput) (history : List Commit)
    (size : FileKey → String → Nat)
    (fullAccepted : Conformance.checkSnapshot history identityProjection keepAll size full = true)
    (incrementalAccepted : Conformance.checkSnapshot history identityProjection keepAll size
      incremental = true) :
    full.numFiles = incremental.numFiles ∧ full.tableSizeBytes = incremental.tableSizeBytes :=
  SnapshotOutput.totals_unique
    ((Conformance.checkSnapshot_iff ..).mp fullAccepted)
    ((Conformance.checkSnapshot_iff ..).mp incrementalAccepted)

end DeltaProtocol.Tests

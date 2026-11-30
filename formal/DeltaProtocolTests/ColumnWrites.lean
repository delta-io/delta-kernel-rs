import DeltaProtocol.ColumnValidation

/-! Nonempty connected column writes and boundary regressions derived from the protocol. -/

namespace DeltaProtocol.Tests.ColumnWrites

private def ascending : IdentityConfig := ⟨1, 2, false⟩
private def descending : IdentityConfig := ⟨1, -2, false⟩

private def succeeds (config : IdentityConfig) (old : Option Int)
    (candidates : List IdentityCandidate) (expected : Option Int) : Bool :=
  match generateIdentityBatch config old candidates with
  | .ok actual => actual == expected
  | .error _ => false

private theorem generation_accepts_gaps_and_arbitrary_batch_order :
    succeeds ascending (some 1) [⟨3, 7⟩, ⟨1, 3⟩, ⟨2, 5⟩] (some 7) = true ∧
    succeeds descending (some 1) [⟨3, -5⟩, ⟨1, -1⟩, ⟨2, -3⟩] (some (-5)) = true := by decide

private theorem generation_rejects_repetition_old_values_misalignment_and_overflow :
    succeeds ascending none [⟨0, 1⟩, ⟨0, 1⟩] (some 1) = false ∧
    succeeds ascending (some 3) [⟨1, 3⟩] (some 3) = false ∧
    succeeds ascending none [⟨1, 4⟩] (some 4) = false ∧
    succeeds ⟨0, 1, false⟩ none [⟨2^63, 2^63⟩] (some (2^63)) = false ∧
    succeeds ⟨0, 0, false⟩ none [⟨0, 0⟩] (some 0) = false := by decide

private theorem defaults_distinguish_explicit_null_omitted_and_default :
    (resolveDefault (some (42 : Int)) .omitted,
     resolveDefault (some (42 : Int)) .useDefault,
     resolveDefault (some (42 : Int)) (.explicit none)) = (some 42, some 42, none) := by decide

private def protocol : Protocol := {
  minReaderVersion := 1, minWriterVersion := 7
  writerFeatures := some ["generatedColumns", "allowColumnDefaults", "identityColumns"] }

private def client : ClientCapabilities := {
  readerVersion := 1, writerVersion := 7
  writerFeatures := ["generatedColumns", "allowColumnDefaults", "identityColumns"] }

private def meaning : ProtocolSemantics (Option Int) := {
  metadata := fun _ => {}
  rows := fun _ _ => [some 1]
  dataChange := fun _ => true
  insertedRows := fun _ => [some 1] }

private def columns : ColumnWriteSemantics (Option Int) Int := {
  metadata := fun _ => {
    generated := [⟨id, id⟩]
    defaults := ["other"]
    identities := [("id", ⟨ascending, some 1⟩)] }
  writtenRows := fun _ => [some 1]
  defaultAssignments := fun _ => [⟨.explicit none, some 42, none⟩]
  addedColumns := fun _ => []
  identityWrites := fun _ _ => { generated := [⟨0, 1⟩] }
  identityValue := fun _ row => row }

private def creation : Commit := {
  version := 0
  actions := [.protocol protocol, .metadata "columns", .add ⟨"a.parquet", none⟩ "row"] }

private def created : TableState := {
  nextVersion := 1, entries := reconcile ∅ creation.actions }

/-- The augmented relation admits a real nonempty write, including atomic identity metadata. -/
private theorem nonempty_column_write_is_legal :
    ColumnLegalCommit meaning columns client .user .empty creation created := by
  have base : ProtocolLegalCommit meaning client .user .empty creation created :=
    (Commit.checks_iff_legal rfl).mp (by decide)
  exact (Commit.columnChecks_iff_legal base).mp (by decide)

/-- NULL-safe generated equality accepts both NULLs, and rejects a non-NULL expression result. -/
private theorem generated_nulls_are_compared_null_safely :
    (GenerationRule.accepts (⟨id, id⟩ : GenerationRule (Option Int) Int) none,
     GenerationRule.accepts (⟨id, fun _ => some 1⟩ : GenerationRule (Option Int) Int) none) =
      (true, false) := by decide

/-- Identity metadata cannot advance without generation or change its immutable attributes. -/
private theorem identity_metadata_is_part_of_the_atomic_write :
    identityWriteAllowed (some ⟨ascending, some 1⟩) ⟨ascending, some 7⟩
      { generated := [⟨1, 3⟩] } = false ∧
    identityWriteAllowed (some ⟨ascending, some 1⟩) ⟨descending, some (-1)⟩
      { generated := [⟨1, -1⟩] } = false ∧
    identityWriteAllowed (some ⟨ascending, some 1⟩) ⟨ascending, some 1⟩
      { explicitValues := [42] } = false := by decide

end DeltaProtocol.Tests.ColumnWrites

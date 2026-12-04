import DeltaProtocol.Validation

/-! Row-sensitive examples for the Add/Remove dataChange rule, independent of file encodings. -/

namespace DeltaProtocol.Tests.Rearrangement

private def protocol : Protocol := { minReaderVersion := 1, minWriterVersion := 3 }
private def writer : ClientCapabilities := { readerVersion := 1, writerVersion := 3 }
private def original : FileKey := ⟨"a.parquet", none⟩
private def compacted : FileKey := ⟨"b.parquet", none⟩
private def lostDuplicate : FileKey := ⟨"c.parquet", none⟩
private def changedValue : FileKey := ⟨"d.parquet", none⟩
private def appended : FileKey := ⟨"e.parquet", none⟩
private def sameDV : FileKey := ⟨"a.parquet", some "same-rows"⟩
private def deletingDV : FileKey := ⟨"a.parquet", some "drops-row"⟩

private def fileRows (file : FileKey) : List Nat :=
  if file == lostDuplicate || file == deletingDV then [1, 2]
  else if file == changedValue then [1, 1, 3]
  else if file == appended then [9]
  else [1, 1, 2]

private def meaning : ProtocolSemantics Nat := {
  metadata := fun _ => {}
  rows := fun file _ => fileRows file
  dataChange := fun payload => payload == "true"
  insertedRows := fun commit => commit.actions.flatMap fun action => match action with
    | .add file "true" => fileRows file
    | _ => []
}

private def creation : Commit := {
  version := 0
  actions := [.protocol protocol, .metadata "unchecked", .add original "true"]
}

private def before : TableState := {
  nextVersion := 1
  entries := reconcile ∅ creation.actions
}

private def rearrange (file : FileKey) : Commit := {
  version := 1
  actions := [.remove original "false", .add file "false"]
}

private def candidate (commit : Commit) : TableState := {
  nextVersion := 2
  entries := reconcile before.entries commit.actions
}

private def failures (commit : Commit) : List WriterObligation :=
  match applyLegalCommit meaning writer .user before commit with
  | .error (.requirements _ failed) => failed
  | _ => []

private theorem metadata_refresh_is_legal :
    let commit : Commit := { version := 1, actions := [.add original "refreshed-stats"] }
    applyLegalCommit meaning writer .user before commit = .ok (candidate commit) := by rfl

private theorem compaction_preserves_rows_with_multiplicity :
    applyLegalCommit meaning writer .user before (rearrange compacted) =
      .ok (candidate (rearrange compacted)) := by rfl

private theorem compaction_cannot_drop_duplicate_rows :
    failures (rearrange lostDuplicate) = [.dataUnchanged] := by decide

private theorem compaction_cannot_change_values_at_the_same_row_count :
    failures (rearrange changedValue) = [.dataUnchanged] := by decide

private theorem dv_replacement_can_preserve_logical_rows :
    applyLegalCommit meaning writer .user before (rearrange sameDV) =
      .ok (candidate (rearrange sameDV)) := by rfl

private theorem dv_replacement_cannot_silently_delete_rows :
    failures (rearrange deletingDV) = [.dataUnchanged] := by decide

private theorem mixed_flags_allow_an_independent_append :
    let commit : Commit := { version := 1, actions :=
      [.add original "refreshed-stats", .add appended "true"] }
    applyLegalCommit meaning writer .user before commit = .ok (candidate commit) := by rfl

private theorem true_marked_add_does_not_excuse_false_marked_data_loss :
    failures { version := 1, actions :=
      [.remove original "false", .add compacted "true"] } = [.dataUnchanged] := by decide

private theorem redundant_false_remove_does_not_change_rows :
    let commit : Commit := { version := 1, actions := [.remove appended "false"] }
    applyLegalCommit meaning writer .user before commit = .ok (candidate commit) := by rfl

private def newlyConstrained : ProtocolSemantics Nat := {
  meaning with metadata := fun _ => { invariants := [fun _ => some false] }
}

private theorem refresh_does_not_insert_rows_under_a_new_invariant :
    let commit : Commit := { version := 1, actions := [.add original "refreshed-stats"] }
    applyLegalCommit newlyConstrained writer .user before commit =
      .ok (candidate commit) := by rfl

private theorem a_new_logical_add_must_satisfy_the_invariant :
    applyLegalCommit newlyConstrained writer .user before
      { version := 1, actions := [.add appended "true"] } =
      .error (.requirements 1 [.insertedRows]) := by rfl

private theorem rearrangement_does_not_insert_rows_under_a_new_invariant :
    applyLegalCommit newlyConstrained writer .user before (rearrange compacted) =
      .ok (candidate (rearrange compacted)) := by rfl

/-- The semantic preservation law follows from checked acceptance, rather than a test assertion. -/
private theorem checked_compaction_has_the_same_rows :
    (meaning.logicalRows (candidate (rearrange compacted)).entries).Perm
      (meaning.logicalRows before.entries) := by
  have legal := applyLegalCommit_sound compaction_preserves_rows_with_multiplicity
  exact legal.preserves_rows (by decide)

/-- The same bridge certifies a nonempty checked history for the reusable inductive laws. -/
private theorem checked_history_is_legal :
    ProtocolLegalHistory meaning .empty [creation, rearrange compacted]
      (candidate (rearrange compacted)) := by
  apply replayLegalFrom_sound (client := writer) (authority := .user)
  rfl

end DeltaProtocol.Tests.Rearrangement

import DeltaProtocol.Legality

/-! Non-vacuity and rejection examples for the connected, modeled writer obligations. -/

namespace DeltaProtocol.Tests.Legality

private def protocol : Protocol := { minReaderVersion := 1, minWriterVersion := 3 }

private def writer : ClientCapabilities := { readerVersion := 1, writerVersion := 3 }

private def file : FileKey := ⟨"a.parquet", none⟩

private def positive : Nat → Option Bool := fun row => some (row > 0)

private def meaning : ProtocolSemantics Nat := {
  metadata := fun name => {
    appendOnly := name == "append-only"
    checks := if name == "checked" then [positive] else [] }
  rows := fun _ payload => if payload == "good" then [1] else [0]
  dataChange := fun _ => true
  insertedRows := fun commit => if commit.version == 0 then [1] else []
}

private def creation : Commit := {
  version := 0
  actions := [.protocol protocol, .metadata "checked", .add file "good"]
}

private def created : TableState := {
  nextVersion := 1
  entries := reconcile ∅ creation.actions
}

private theorem creation_is_legal :
    ProtocolLegalCommit meaning writer .user .empty creation created := by
  refine {
    applied := rfl
    readsBefore := by decide
    writesAfter := by decide
    transition := ?_
    metadataSupported := ?_
    appendOnly := ?_
    domainFeature := by decide
    domainAuthority := by simp [domainWrites, creation]
    existingChecks := ?_
    dataUnchanged := by decide
    insertedRows := by change RowsSatisfy [] [1]; simp [RowsSatisfy]
    addedRows := ?_ }
  · intro old new absent
    simp [TableState.protocol, TableState.empty] at absent
  · intro current present
    have same : protocol = current := Option.some.inj present
    subst current
    decide
  · intro current present active
    decide
  · intro key payload live
    simp [TableState.activeFile, TableState.empty] at live
  · intro key payload added
    have same : key = file ∧ payload = "good" := by simpa [creation] using added
    rcases same with ⟨rfl, rfl⟩
    change RowsSatisfy [positive] [1]
    simp [RowsSatisfy, positive]

private def emptyCommit : Commit := { version := 1, actions := [] }

private def afterEmpty : TableState := { created with nextVersion := 2 }

private theorem empty_commit_preserves_legal_constraints :
    ProtocolLegalCommit meaning writer .user created emptyCommit afterEmpty := by
  refine {
    applied := rfl
    readsBefore := by decide
    writesAfter := by decide
    transition := ?_
    metadataSupported := ?_
    appendOnly := ?_
    domainFeature := by decide
    domainAuthority := by simp [domainWrites, emptyCommit]
    existingChecks := ?_
    dataUnchanged := by decide
    insertedRows := by simp [meaning, emptyCommit, RowsSatisfy]
    addedRows := by simp [emptyCommit] }
  · intro old new oldPresent newPresent
    have oldSame : protocol = old := Option.some.inj oldPresent
    have newSame : protocol = new := Option.some.inj newPresent
    subst old
    subst new
    decide
  · intro current present
    have same : protocol = current := Option.some.inj present
    subst current
    decide
  · intro current present active
    decide
  · exact TableState.existing_checks_of_metadata_eq rfl creation_is_legal.checks_hold

/-- The relation admits a nonempty constrained history, including an unchanged-metadata suffix. -/
private theorem nonempty_legal_history_preserves_checks :
    ProtocolLegalHistory meaning .empty [creation, emptyCommit] afterEmpty ∧
    afterEmpty.ChecksHold meaning := by
  have legal : ProtocolLegalHistory meaning .empty [creation, emptyCommit] afterEmpty :=
    .cons writer .user creation_is_legal
      (.cons writer .user empty_commit_preserves_legal_constraints (.nil _))
  exact ⟨legal, legal.preserves_checks (by
    intro key payload live
    simp [TableState.activeFile, TableState.empty] at live)⟩

/-- Structural reconciliation alone accepts the Remove that the append-only rule excludes. -/
private theorem structurally_replayable_remove_is_not_legal
    (client : ClientCapabilities) (authority : DomainWriteAuthority) :
    let before : TableState := { created with
      entries := reconcile ∅ [.protocol protocol, .metadata "append-only", .add file "good"] }
    let commit : Commit := { version := 1, actions := [.remove file "good"] }
    let after : TableState := {
      nextVersion := 2, entries := reconcile before.entries commit.actions }
    applyCommit before commit = .ok after ∧
      ¬ProtocolLegalCommit meaning client authority before commit after := by
  dsimp only
  refine ⟨rfl, ?_⟩
  intro legal
  have forbidden := legal.append_only_forbids_remove (protocol := protocol)
    (by decide) (by decide) file "good" rfl
  exact forbidden (by simp)

/-- Constraint creation must validate existing rows even if the commit writes no new rows. -/
private theorem adding_check_rejects_existing_invalid_rows
    (client : ClientCapabilities) (authority : DomainWriteAuthority) :
    let before : TableState := {
      nextVersion := 1
      entries := reconcile ∅ [.protocol protocol, .metadata "unchecked", .add file "bad"] }
    let commit : Commit := { version := 1, actions := [.metadata "checked"] }
    let after : TableState := {
      nextVersion := 2, entries := reconcile before.entries commit.actions }
    applyCommit before commit = .ok after ∧
      ¬ProtocolLegalCommit meaning client authority before commit after := by
  dsimp only
  refine ⟨rfl, ?_⟩
  intro legal
  have invalid := legal.existingChecks file "bad" (by decide)
  have member : positive ∈ [positive] := by simp
  have contradiction := invalid 0 (by simp [meaning]) positive member
  contradiction

/-- CHECK constraints and invariants both reject FALSE/NULL in newly added rows. -/
private theorem added_rows_reject_false_and_null (checkConstraint : Bool) (result : Option Bool)
    (invalid : result ≠ some true) (client : ClientCapabilities) :
    let semantics : ProtocolSemantics Nat := {
      meaning with metadata := fun _ =>
        if checkConstraint then { checks := [fun _ => result] }
        else { invariants := [fun _ => result] } }
    ¬ProtocolLegalCommit semantics client .user .empty creation created := by
  dsimp only
  intro legal
  have required : RowsSatisfy [fun _ : Nat => result] [1] := by
    cases checkConstraint with
    | false => exact legal.insertedRows
    | true => exact legal.addedRows file "good" (by simp [creation])
  have member : (fun _ : Nat => result) ∈ [fun _ : Nat => result] := by simp
  exact invalid (required 1 (by simp) (fun _ => result) member)

/-- Even user domains need the table's domainMetadata feature; reconciliation is insufficient. -/
private theorem domain_write_requires_protocol_support (client : ClientCapabilities) :
    let commit : Commit := { version := 1, actions := [.domain "example" "{}"] }
    let after : TableState := {
      nextVersion := 2, entries := reconcile created.entries commit.actions }
    ¬ProtocolLegalCommit meaning client .user created commit after := by
  dsimp only
  intro legal
  have unsupported := legal.domainFeature (by decide)
  contradiction

private theorem system_domain_write_requires_authority
    {before after : TableState} {commit : Commit} {client : ClientCapabilities}
    (writesSystem : Action.domain "delta.clustering" "{}" ∈ commit.actions) :
    ¬ProtocolLegalCommit meaning client .user before commit after := by
  intro legal
  have present : "delta.clustering" ∈ domainWrites commit.actions :=
    List.mem_filterMap.mpr ⟨_, writesSystem, rfl⟩
  have denied := legal.domainAuthority "delta.clustering" present
  contradiction

private theorem feature_removal_requires_its_explicit_exception :
    let before : Protocol := {
      minReaderVersion := 3, minWriterVersion := 7
      readerFeatures := some ["typeWidening"]
      writerFeatures := some ["typeWidening", "appendOnly"] }
    let removedType := { before with
      readerFeatures := some [], writerFeatures := some ["appendOnly"] }
    let removedOther := { before with writerFeatures := some ["typeWidening"] }
    (protocolTransitionAllowed before removedType ({} : MetadataRequirements Nat),
     protocolTransitionAllowed before removedType
       ({ typeWideningPropertyPresent := true } : MetadataRequirements Nat),
     protocolTransitionAllowed before removedType
       ({ typeChangesPresent := true } : MetadataRequirements Nat),
     protocolTransitionAllowed before removedOther ({} : MetadataRequirements Nat),
     protocolTransitionAllowed protocol { protocol with minWriterVersion := 2 }
       ({} : MetadataRequirements Nat)) = (true, false, false, false, false) := by decide

end DeltaProtocol.Tests.Legality

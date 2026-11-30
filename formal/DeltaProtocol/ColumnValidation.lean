import DeltaProtocol.ColumnWrites
import DeltaProtocol.Validation

/-! Executable checks for the explicit column-write meanings, with a bridge to legal commits. -/

namespace DeltaProtocol

/-- These are semantic obligations, not a prescription for public error names or precedence. -/
inductive ColumnObligation where
  | supported | generated | defaults | newColumns | variantDefaults | identities | identityFreshness
  deriving DecidableEq, Repr

/-- Checks the column obligations before publishing the already validated candidate state. -/
def Commit.columnChecks {Row Value : Type} [DecidableEq Value] (commit : Commit)
    (base : ProtocolSemantics Row) (columns : ColumnWriteSemantics Row Value)
    (before after : TableState) :
    List (ColumnObligation × Bool) :=
  let requirements := after.columnRequirements columns
  [(.supported, after.protocol.all requirements.supported),
   (.generated, (columns.writtenRows commit).all fun row =>
     requirements.generated.all fun rule => rule.accepts row),
   (.defaults, (columns.defaultAssignments commit).all DefaultAssignment.valid),
   (.newColumns, (columns.addedColumns commit).all fun name =>
     decide (name ∉ requirements.defaults)),
   (.variantDefaults, requirements.variantDefaultsNull),
   (.identities, requirements.identities.all fun (name, metadata) =>
     identityWriteAllowed
       (((before.columnRequirements columns).identities.find? (fun entry => entry.1 == name)).map
         Prod.snd) metadata (columns.identityWrites commit name)),
   (.identityFreshness, requirements.identities.all fun (name, metadata) =>
     metadata.config.allowExplicitInsert ||
       (columns.identityWrites commit name).generated.all fun candidate =>
         decide (candidate.value ∉
           (base.logicalRows before.entries).filterMap (columns.identityValue name)))]

private theorem option_all_iff {α : Type} (value : Option α) (test : α → Bool) :
    value.all test = true ↔ ∀ item, value = some item → test item = true := by
  cases value <;> simp

private theorem explicit_or_fresh_iff (explicit fresh : Bool) :
    (explicit || fresh) = true ↔ (explicit = false → fresh = true) := by
  cases explicit <;> simp

/-- Passing all additional checks is equivalent to the column relation, given base legality. -/
theorem Commit.columnChecks_iff_legal {Row Value : Type} [DecidableEq Value]
    {base : ProtocolSemantics Row} {columns : ColumnWriteSemantics Row Value}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (protocol : ProtocolLegalCommit base client authority before commit after) :
    (commit.columnChecks base columns before after).all Prod.snd = true ↔
      ColumnLegalCommit base columns client authority before commit after := by
  simp only [Commit.columnChecks, List.all_cons, List.all_nil, Bool.and_eq_true, and_true]
  simp only [option_all_iff, List.all_eq_true, explicit_or_fresh_iff, decide_eq_true_eq]
  constructor
  · rintro ⟨supported, generated, defaults, newColumns, variantDefaults, identities, fresh⟩
    exact ⟨protocol, supported, generated, defaults, newColumns, variantDefaults,
      (fun name metadata present => identities (name, metadata) present),
      fun name metadata present => fresh (name, metadata) present⟩
  · intro legal
    exact ⟨legal.supported, legal.generated, legal.defaults, legal.newColumns,
      legal.variantDefaults,
      (fun (name, metadata) present => legal.identities name metadata present),
      fun (name, metadata) present => legal.identityFreshness name metadata present⟩

end DeltaProtocol

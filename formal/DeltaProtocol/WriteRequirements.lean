import DeltaProtocol.Transactions

/-!
Writer obligations from PROTOCOL.md Add File and Remove File, Append-only Tables, Column
Invariants, CHECK Constraints, Domain Metadata, and the legacy Writer Version Requirements.
Rows and SQL evaluations are abstract inputs: these laws do not claim to implement a SQL engine,
Parquet decoding, schema evolution, generated expressions, or every table feature.
-/

namespace DeltaProtocol

/-- Legacy writers support a feature from its introduction; version 7 declares it by name. -/
def Protocol.supportsWriterFeature (protocol : Protocol) (name : String)
    (introducedAt : Nat) : Bool :=
  if protocol.minWriterVersion == 7 then (protocol.writerFeatures.getD []).contains name
  else introducedAt ≤ protocol.minWriterVersion && protocol.minWriterVersion ≤ 6

/-- Append-only is active only when both protocol support and the metadata property are present. -/
def Protocol.appendOnlyActive (protocol : Protocol) (propertyEnabled : Bool) : Bool :=
  protocol.supportsWriterFeature "appendOnly" 2 && propertyEnabled

/-- File-action flags used by the append-only writer contract, separate from opaque payloads. -/
inductive FileChange where
  | add (file : FileKey) (dataChange : Bool)
  | remove (file : FileKey) (dataChange : Bool)
  deriving DecidableEq, Repr

/-- Whether a file action reports a change to table data. -/
def FileChange.changesData : FileChange → Bool
  | .add _ changed | .remove _ changed => changed

/-- Append-only forbids data-changing Removes; rearrangements still require row preservation. -/
def appendOnlyAllows (changes : List FileChange) : Bool :=
  !changes.any (fun change => match change with
    | .remove _ true => true
    | _ => false)

/-- SQL constraints/invariants accept TRUE, rejecting both FALSE and NULL/unknown. -/
def RowsSatisfy {Row : Type} (constraints : List (Row → Option Bool)) (rows : List Row) : Prop :=
  ∀ row ∈ rows, ∀ constraint ∈ constraints, constraint row = some true

/-- Constraint validity combines across arbitrary row batches, without changing NULL semantics. -/
theorem rowsSatisfy_append {Row : Type} (constraints : List (Row → Option Bool))
    (firstBatch secondBatch : List Row) :
    RowsSatisfy constraints (firstBatch ++ secondBatch) ↔
      RowsSatisfy constraints firstBatch ∧ RowsSatisfy constraints secondBatch := by
  constructor
  · intro valid
    constructor
    · intro row present
      exact valid row (List.mem_append_left _ present)
    · intro row present
      exact valid row (List.mem_append_right _ present)
  · rintro ⟨firstValid, secondValid⟩ row present
    rcases List.mem_append.mp present with first | second
    · exact firstValid row first
    · exact secondValid row second

/-- Removing old rows and inserting validated new rows preserves every existing row constraint.

For a newly added CHECK constraint, `oldRowsValid` is the required validation of existing data;
validating only the inserted rows would not establish this result.
-/
theorem write_preserves_constraints {Row : Type} (constraints : List (Row → Option Bool))
    (retainedRows removedRows addedRows : List Row)
    (oldRowsValid : RowsSatisfy constraints (retainedRows ++ removedRows))
    (newRowsValid : RowsSatisfy constraints addedRows) :
    RowsSatisfy constraints (retainedRows ++ addedRows) := by
  obtain ⟨retainedValid, _⟩ :=
    (rowsSatisfy_append constraints retainedRows removedRows).mp oldRowsValid
  exact (rowsSatisfy_append constraints retainedRows addedRows).mpr ⟨retainedValid, newRowsValid⟩

/-- A data-only rearrangement preserves the full row multiset, including duplicate rows.

`sameRows` is the writer's semantic obligation for dataChange=false; equality of file counts or
sets of distinct rows would be insufficient. It must be established from actual logical file/DV
contents by a lower-level refinement.
-/
theorem compaction_preserves_rows {Row : Type} (retainedRows removedRows addedRows : List Row)
    (sameRows : addedRows.Perm removedRows) :
    (retainedRows ++ addedRows).Perm (retainedRows ++ removedRows) := by
  exact (List.Perm.refl retainedRows).append sameRows

/-- Row constraints are insensitive to data-layout changes that preserve the row multiset. -/
theorem rearrangement_preserves_constraints {Row : Type} (constraints : List (Row → Option Bool))
    {before after : List Row} (sameRows : before.Perm after)
    (validBefore : RowsSatisfy constraints before) : RowsSatisfy constraints after := by
  intro row present
  exact validBefore row (sameRows.mem_iff.mpr present)

/-- Distinguishes user writes from a client implementing specific system-controlled domains. -/
inductive DomainWriteAuthority where
  | user
  | feature (understoodDomains : List String)
  deriving DecidableEq, Repr

/-- Only an implementing feature may modify a system-controlled `delta.` domain. -/
def domainWriteAllowed (authority : DomainWriteAuthority) (domain : String) : Bool :=
  if "delta.".toList.isPrefixOf domain.toList then
    match authority with
    | .user => false
    | .feature understood => understood.contains domain
  else true

/-- Extracts domain writes, including removals; even two removals of the same domain overlap. -/
def domainWrites (actions : List Action) : List String :=
  actions.filterMap fun action => match action with
    | .domain name _ _ => some name
    | _ => none

/-- Overlapping transactions conflict when both write the same domain, as specified explicitly. -/
def domainWriteConflict (first second : List Action) : Bool :=
  (domainWrites first).any (domainWrites second).contains

end DeltaProtocol

import DeltaProtocol.WriteRequirements

/-!
Connected writer obligations from PROTOCOL.md Table Features, Protocol Evolution, Append-only
Tables, Domain Metadata, Column Invariants, CHECK Constraints, and Type Widening.

This is legality for the modeled obligations, not every Delta feature. Payload interpretation and
SQL evaluation are explicit semantic inputs, independent of any client. Structural reconciliation
is unchanged. Full schemas, legacy feature-use analysis, and feature-specific rules not named here
remain separate obligations; in particular this relation is not a complete Delta certification.
-/

namespace DeltaProtocol

/-- The metadata facts needed by the modeled writer rules; SQL NULL is represented by `none`. -/
structure MetadataRequirements (Row : Type) where
  appendOnly : Bool := false
  invariants : List (Row → Option Bool) := []
  checks : List (Row → Option Bool) := []
  /-- Presence of `delta.enableTypeWidening`, including an explicitly false value. -/
  typeWideningPropertyPresent : Bool := false
  typeChangesPresent : Bool := false

/-- Meanings of opaque payloads and logical file/DV contents, supplied by a semantic refinement.

`rows` means logical rows after DV application. These functions are not a JSON/Parquet decoder
or SQL evaluator, and a concrete client must establish that its interpretations are faithful.
-/
structure ProtocolSemantics (Row : Type) where
  metadata : String → MetadataRequirements Row
  rows : FileKey → String → List Row
  dataChange : String → Bool
  /-- Rows introduced by a transaction, excluding retained/rearranged rows and DV-only deletion.
  Add actions alone cannot supply this meaning: a live Add can merely refresh metadata. -/
  insertedRows : Commit → List Row

/-- Reads writer obligations from the current metadata; the pre-creation state has none. -/
def TableState.requirements {Row : Type} (state : TableState)
    (meaning : ProtocolSemantics Row) : MetadataRequirements Row :=
  (state.metadata.map meaning.metadata).getD {}

/-- Extracts flags from the same file actions that participate in atomic reconciliation. -/
def Action.fileChange {Row : Type} (meaning : ProtocolSemantics Row) : Action → Option FileChange
  | .add file payload => some (.add file (meaning.dataChange payload))
  | .remove file payload => some (.remove file (meaning.dataChange payload))
  | _ => none

/-- Non-file actions do not report data changes. -/
def Action.changesData {Row : Type} (meaning : ProtocolSemantics Row) (action : Action) : Bool :=
  (action.fileChange meaning).any FileChange.changesData

/-- Logical rows of reconciled live Adds, retaining multiplicity and ignoring tombstones. -/
def ProtocolSemantics.logicalRows {Row : Type} (meaning : ProtocolSemantics Row)
    (entries : ActionMap) : List Row :=
  entries.toList.flatMap fun (_, action) => match action with
    | .add file payload => meaning.rows file payload
    | _ => []

/-- Actions marked dataChange=false preserve data when combined within this atomic version.

Reconcile their net effect against the prior state before comparing row multisets. An Add that
refreshes an existing logical file replaces its metadata rather than contributing a second file.
Non-file actions are included in this projection and contribute no rows. Mixed-flag commits must
still satisfy the obligation for the false-marked group; true-marked writes are not constrained
to preserve rows. The interpretation supplies logical rows after DV application.
-/
def Commit.DataUnchanged {Row : Type} (commit : Commit) (meaning : ProtocolSemantics Row)
    (before : TableState) : Prop :=
  (meaning.logicalRows (reconcile before.entries
    (commit.actions.filter fun action => !action.changesData meaning))).Perm
      (meaning.logicalRows before.entries)

instance {Row : Type} [DecidableEq Row] (commit : Commit) (meaning : ProtocolSemantics Row)
    (before : TableState) : Decidable (commit.DataUnchanged meaning before) :=
  inferInstanceAs (Decidable (List.Perm _ _))

/-- CHECK/invariant metadata requires its declared feature or the applicable legacy writer level. -/
def MetadataRequirements.supported {Row : Type} (requirements : MetadataRequirements Row)
    (protocol : Protocol) : Bool :=
  (requirements.invariants.isEmpty || protocol.supportsWriterFeature "invariants" 2) &&
  (requirements.checks.isEmpty || protocol.supportsWriterFeature "checkConstraints" 3)

/-- Explicit features persist, except the pinned Type Widening removal rule with cleared metadata.

Protocol Evolution only increases version numbers. Supported Features forbids removing declared
features; Type Widening supplies the explicit exception modeled here. Legacy-to-feature upgrades
also require historical feature-use analysis, which this relation does not yet establish.
-/
def protocolTransitionAllowed {Row : Type} (before after : Protocol)
    (metadata : MetadataRequirements Row) : Bool :=
  let retained := fun (features : List String) (name : String) => features.contains name ||
    (name == "typeWidening" && !metadata.typeWideningPropertyPresent &&
      !metadata.typeChangesPresent)
  before.minReaderVersion ≤ after.minReaderVersion &&
  before.minWriterVersion ≤ after.minWriterVersion &&
  (before.readerFeatures.getD []).all (retained (after.readerFeatures.getD [])) &&
  (before.writerFeatures.getD []).all (retained (after.writerFeatures.getD []))

/-- All currently live logical rows satisfy the current CHECK constraints. -/
def TableState.ChecksHold {Row : Type} (state : TableState)
    (meaning : ProtocolSemantics Row) : Prop :=
  ∀ file payload, state.activeFile file = some payload →
    RowsSatisfy (state.requirements meaning).checks (meaning.rows file payload)

/-- Unchanged metadata lets the previous CHECK invariant discharge existing-row obligations. -/
theorem TableState.existing_checks_of_metadata_eq {Row : Type} {meaning : ProtocolSemantics Row}
    {before after : TableState} (sameMetadata : after.metadata = before.metadata)
    (initial : before.ChecksHold meaning) :
    ∀ file payload, before.activeFile file = some payload →
      RowsSatisfy (after.requirements meaning).checks (meaning.rows file payload) := by
  simpa [TableState.ChecksHold, TableState.requirements, sameMetadata] using initial

/-- One structural commit satisfying the connected, explicitly modeled writer requirements.

Existing rows are checked against the resulting CHECK metadata, covering constraint creation.
For unchanged constraints this premise follows from the previous state's invariant; it does not
mandate rescanning files. CHECK constraints apply to every live Add. Invariants apply to
semantically inserted rows. Metadata refreshes and DV-only deletions insert no rows.
Append-only uses the resulting metadata, allowing its documented removal by clearing the property.
The false-marked action group must preserve the full logical row multiset, including duplicates.
-/
structure ProtocolLegalCommit {Row : Type} (meaning : ProtocolSemantics Row)
    (client : ClientCapabilities) (authority : DomainWriteAuthority)
    (before : TableState) (commit : Commit) (after : TableState) : Prop where
  applied : applyCommit before commit = .ok after
  readsBefore : before.protocol.all client.canWrite = true
  writesAfter : after.protocol.any client.canWrite = true
  transition : ∀ oldProtocol newProtocol,
    before.protocol = some oldProtocol → after.protocol = some newProtocol →
    protocolTransitionAllowed oldProtocol newProtocol (after.requirements meaning) = true
  metadataSupported : ∀ protocol, after.protocol = some protocol →
    (after.requirements meaning).supported protocol = true
  appendOnly : ∀ protocol, after.protocol = some protocol →
    protocol.appendOnlyActive (after.requirements meaning).appendOnly = true →
    appendOnlyAllows (commit.actions.filterMap (Action.fileChange meaning)) = true
  domainFeature : (domainWrites commit.actions).isEmpty = false →
    after.protocol.any (fun protocol => protocol.minWriterVersion == 7 &&
      (protocol.writerFeatures.getD []).contains "domainMetadata") = true
  domainAuthority : ∀ domain ∈ domainWrites commit.actions,
    domainWriteAllowed authority domain = true
  existingChecks : ∀ file payload, before.activeFile file = some payload →
    RowsSatisfy (after.requirements meaning).checks (meaning.rows file payload)
  addedRows : ∀ file payload, Action.add file payload ∈ commit.actions →
    RowsSatisfy (after.requirements meaning).checks (meaning.rows file payload)
  insertedRows : RowsSatisfy (after.requirements meaning).invariants (meaning.insertedRows commit)
  dataUnchanged : commit.DataUnchanged meaning before

/-- A legal commit reporting no data-changing actions preserves every logical row multiplicity. -/
theorem ProtocolLegalCommit.preserves_rows {Row : Type} {meaning : ProtocolSemantics Row}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ProtocolLegalCommit meaning client authority before commit after)
    (unchanged : ∀ action ∈ commit.actions, action.changesData meaning = false) :
    (meaning.logicalRows after.entries).Perm (meaning.logicalRows before.entries) := by
  have allRetained : commit.actions.filter (fun action => !action.changesData meaning) =
      commit.actions := List.filter_eq_self.mpr (by simpa using unchanged)
  simpa [Commit.DataUnchanged, allRetained, ← applyCommit_entries legal.applied]
    using legal.dataUnchanged

/-- An active append-only table cannot contain a data-changing Remove in a legal commit. -/
theorem ProtocolLegalCommit.append_only_forbids_remove {Row : Type}
    {meaning : ProtocolSemantics Row} {client : ClientCapabilities}
    {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ProtocolLegalCommit meaning client authority before commit after)
    {protocol : Protocol} (current : after.protocol = some protocol)
    (active : protocol.appendOnlyActive (after.requirements meaning).appendOnly = true)
    (file : FileKey) (payload : String) (changed : meaning.dataChange payload = true) :
    Action.remove file payload ∉ commit.actions := by
  intro removed
  have allowed := legal.appendOnly protocol current active
  simp [appendOnlyAllows] at allowed
  have rejected := allowed (.remove file payload) removed
  simp [Action.fileChange, changed] at rejected

/-- A live Add after a legal commit satisfies CHECK constraints, whether retained or newly added.

The proof uses latest-reference origin: a surviving Add comes from this commit or the old state.
It does not assume the desired post-state constraint invariant as a validation premise.
-/
theorem ProtocolLegalCommit.checks_hold {Row : Type} {meaning : ProtocolSemantics Row}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ProtocolLegalCommit meaning client authority before commit after) :
    after.ChecksHold meaning := by
  apply applyCommit_preserves_file_property legal.applied _ legal.existingChecks
  exact legal.addedRows

/-- Legal histories may use different capable writers and domain authorities at each version. -/
inductive ProtocolLegalHistory {Row : Type} (meaning : ProtocolSemantics Row) :
    TableState → List Commit → TableState → Prop where
  | nil (state : TableState) : ProtocolLegalHistory meaning state [] state
  | cons {before middle after : TableState} {commit : Commit} {rest : List Commit}
      (client : ClientCapabilities) (authority : DomainWriteAuthority)
      (step : ProtocolLegalCommit meaning client authority before commit middle)
      (tail : ProtocolLegalHistory meaning middle rest after) :
      ProtocolLegalHistory meaning before (commit :: rest) after

/-- Every legal history has exactly the structural replay outcome used by reconstruction proofs. -/
theorem ProtocolLegalHistory.replays {Row : Type} {meaning : ProtocolSemantics Row}
    {before after : TableState} {history : List Commit}
    (legal : ProtocolLegalHistory meaning before history after) :
    replayFrom before history = .ok after := by
  induction legal with
  | nil => rfl
  | cons client authority step tail replayTail =>
    simp [replayFrom, step.applied, replayTail]

/-- CHECK consistency is preserved through every legal history, including an empty suffix. -/
theorem ProtocolLegalHistory.preserves_checks {Row : Type} {meaning : ProtocolSemantics Row}
    {before after : TableState} {history : List Commit}
    (legal : ProtocolLegalHistory meaning before history after)
    (initial : before.ChecksHold meaning) :
    after.ChecksHold meaning := by
  induction legal with
  | nil => exact initial
  | cons client authority step tail preserveTail => exact preserveTail step.checks_hold

/-- Induction over a legal data-only rearrangement history preserves the complete row multiset. -/
theorem ProtocolLegalHistory.preserves_rows {Row : Type} {meaning : ProtocolSemantics Row}
    {before after : TableState} {history : List Commit}
    (legal : ProtocolLegalHistory meaning before history after)
    (unchanged : ∀ commit ∈ history, ∀ action ∈ commit.actions,
      action.changesData meaning = false) :
    (meaning.logicalRows after.entries).Perm (meaning.logicalRows before.entries) := by
  induction legal with
  | nil => exact .refl _
  | cons client authority step tail preserveTail =>
    have stepRows := step.preserves_rows (unchanged _ (by simp))
    have tailRows := preserveTail (fun commit present => unchanged commit (by simp [present]))
    exact tailRows.trans stepRows

/-- Legal prefixes and suffixes compose without losing per-version writer obligations. -/
theorem ProtocolLegalHistory.append {Row : Type} {meaning : ProtocolSemantics Row}
    {before middle after : TableState} {earlier suffix : List Commit}
    (first : ProtocolLegalHistory meaning before earlier middle)
    (second : ProtocolLegalHistory meaning middle suffix after) :
    ProtocolLegalHistory meaning before (earlier ++ suffix) after := by
  induction first with
  | nil => exact second
  | cons client authority step tail appendTail =>
    exact .cons client authority step (appendTail second)

end DeltaProtocol

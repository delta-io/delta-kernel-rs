import DeltaProtocol.Legality

/-!
Executable checks for the obligations modeled by ProtocolLegalCommit. Row equality and the
interpretation of metadata, file contents, and SQL results are explicit inputs. This supplies a
decision procedure for that relation, not a complete Delta writer or SQL implementation.
-/

namespace DeltaProtocol

/-- Checks the TRUE-only acceptance rule for every supplied row and constraint. -/
def checkRows {Row : Type} (constraints : List (Row → Option Bool)) (rows : List Row) : Bool :=
  rows.all fun row => constraints.all fun constraint => constraint row == some true

/-- The finite row checker is equivalent to the semantic CHECK/invariant obligation. -/
theorem checkRows_iff {Row : Type} (constraints : List (Row → Option Bool)) (rows : List Row) :
    checkRows constraints rows = true ↔ RowsSatisfy constraints rows := by
  simp [checkRows, RowsSatisfy, List.all_eq_true]

/-- Checks a predicate at the finite set of currently active file observations. -/
def TableState.checkActiveFiles (state : TableState) (test : FileKey → String → Bool) : Bool :=
  state.entries.toList.all fun (key, _) => match key with
    | .file file => (state.activeFile file).all (test file)
    | _ => true

/-- Enumerating stored file keys checks every active file, even without assuming map coherence. -/
theorem TableState.checkActiveFiles_iff (state : TableState) (test : FileKey → String → Bool) :
    state.checkActiveFiles test = true ↔
      ∀ file payload, state.activeFile file = some payload → test file payload = true := by
  constructor
  · intro checked file payload live
    cases found : state.entries[ActionKey.file file]? with
    | none => simp [TableState.activeFile, found] at live
    | some action =>
      have present := Std.ExtTreeMap.mem_toList_iff_getElem?_eq_some.mpr found
      have checkedFile := List.all_eq_true.mp checked (.file file, action) present
      change (state.activeFile file).all (test file) = true at checkedFile
      simpa [live] using checkedFile
  · intro checked
    apply List.all_eq_true.mpr
    rintro ⟨key, action⟩ present
    cases key with
    | file file =>
      change (state.activeFile file).all (test file) = true
      cases live : state.activeFile file with
      | none => rfl
      | some payload => simpa [live] using checked file payload live
    | _ => rfl

private def checkAddedRows {Row : Type} (meaning : ProtocolSemantics Row)
    (constraints : List (Row → Option Bool)) (actions : List Action) : Bool :=
  actions.all fun action => match action with
    | .add file payload =>
      checkRows constraints (meaning.rows file payload)
    | _ => true

private theorem checkAddedRows_iff {Row : Type} (meaning : ProtocolSemantics Row)
    (constraints : List (Row → Option Bool)) (actions : List Action) :
    checkAddedRows meaning constraints actions = true ↔
      ∀ file payload, Action.add file payload ∈ actions →
        RowsSatisfy constraints (meaning.rows file payload) := by
  constructor
  · intro checked file payload added
    exact (checkRows_iff _ _).mp (List.all_eq_true.mp checked _ added)
  · intro checked
    apply List.all_eq_true.mpr
    intro action present
    cases action with
    | add file payload => exact (checkRows_iff _ _).mpr (checked file payload present)
    | _ => rfl

/-- Semantic rejection categories; their order and names do not prescribe public Delta errors. -/
inductive WriterObligation where
  | readsBefore | writesAfter | transition | metadataSupported | appendOnly
  | domainFeature | domainAuthority | existingChecks | addedRows | insertedRows | dataUnchanged
  deriving DecidableEq, Repr

/-- Checks each modeled obligation against the atomic candidate state. -/
def Commit.checks {Row : Type} [DecidableEq Row] (commit : Commit)
    (meaning : ProtocolSemantics Row) (client : ClientCapabilities)
    (authority : DomainWriteAuthority)
    (before after : TableState) : List (WriterObligation × Bool) := [
  (.readsBefore, before.protocol.all client.canWrite),
  (.writesAfter, after.protocol.any client.canWrite),
  (.transition, before.protocol.all fun old => after.protocol.all fun new =>
    protocolTransitionAllowed old new (after.requirements meaning)),
  (.metadataSupported, after.protocol.all (after.requirements meaning).supported),
  (.appendOnly, after.protocol.all fun protocol =>
    !protocol.appendOnlyActive (after.requirements meaning).appendOnly ||
      appendOnlyAllows (commit.actions.filterMap (Action.fileChange meaning))),
  (.domainFeature, (domainWrites commit.actions).isEmpty || after.protocol.any fun protocol =>
    protocol.minWriterVersion == 7 &&
      (protocol.writerFeatures.getD []).contains "domainMetadata"),
  (.domainAuthority, (domainWrites commit.actions).all (domainWriteAllowed authority)),
  (.existingChecks, before.checkActiveFiles fun file payload =>
    checkRows (after.requirements meaning).checks (meaning.rows file payload)),
  (.addedRows, checkAddedRows meaning (after.requirements meaning).checks commit.actions),
  (.insertedRows, checkRows (after.requirements meaning).invariants (meaning.insertedRows commit)),
  (.dataUnchanged, decide (commit.DataUnchanged meaning before))]

private theorem option_all_iff {α : Type} (value : Option α) (test : α → Bool) :
    value.all test = true ↔ ∀ item, value = some item → test item = true := by
  cases value <;> simp

private theorem option_pair_iff {α β : Type} (first : Option α) (second : Option β)
    (test : α → β → Bool) :
    (first.all fun left => second.all (test left)) = true ↔
      ∀ left right, first = some left → second = some right → test left right = true := by
  cases first <;> cases second <;> simp

private theorem guarded_option_iff {α : Type} (value : Option α) (active : α → Bool)
    (allowed : Bool) :
    (value.all fun item => !active item || allowed) = true ↔
      ∀ item, value = some item → active item = true → allowed = true := by
  cases value with
  | none => simp
  | some item => cases enabled : active item <;> simp [enabled]

private theorem required_iff (empty required : Bool) :
    (empty || required) = true ↔ (empty = false → required = true) := by
  cases empty <;> simp

/-- All finite checks pass exactly when the structurally applied commit satisfies the relation. -/
theorem Commit.checks_iff_legal {Row : Type} [DecidableEq Row] {commit : Commit}
    {meaning : ProtocolSemantics Row} {client : ClientCapabilities}
    {authority : DomainWriteAuthority}
    {before after : TableState} (applied : applyCommit before commit = .ok after) :
    (commit.checks meaning client authority before after).all Prod.snd = true ↔
      ProtocolLegalCommit meaning client authority before commit after := by
  simp only [Commit.checks, List.all_cons, List.all_nil, Bool.and_eq_true, and_true]
  rw [option_pair_iff, guarded_option_iff, required_iff]
  simp only [option_all_iff, List.all_eq_true, TableState.checkActiveFiles_iff,
    checkRows_iff, checkAddedRows_iff, decide_eq_true_eq]
  constructor
  · rintro ⟨reads, writes, transition, metadata, appendOnly, domain, authority,
      existing, added, inserted, unchanged⟩
    exact ⟨applied, (option_all_iff _ _).mpr reads, writes,
      transition, metadata, appendOnly, domain, authority,
      existing, added, inserted, unchanged⟩
  · intro legal
    exact ⟨(option_all_iff _ _).mp legal.readsBefore,
      legal.writesAfter, legal.transition, legal.metadataSupported,
      legal.appendOnly, legal.domainFeature, legal.domainAuthority, legal.existingChecks,
      legal.addedRows, legal.insertedRows, legal.dataUnchanged⟩

/-- Structural replay failures and modeled writer obligations are separate rejection reasons. -/
inductive LegalReplayError where
  | structural (version : Nat) (reason : ModelError)
  | requirements (version : Nat) (failed : List WriterObligation)
  deriving DecidableEq, Repr

/-- Applies a complete commit only when every modeled writer obligation passes. -/
def applyLegalCommit {Row : Type} [DecidableEq Row] (meaning : ProtocolSemantics Row)
    (client : ClientCapabilities) (authority : DomainWriteAuthority)
    (before : TableState) (commit : Commit) : Except LegalReplayError TableState :=
  match applyCommit before commit with
  | .error reason => .error (.structural commit.version reason)
  | .ok after =>
    let checks := commit.checks meaning client authority before after
    if checks.all Prod.snd then .ok after
    else .error (.requirements commit.version
      ((checks.filter fun check => !check.2).map Prod.fst))

/-- Executable acceptance establishes the full modeled legal-commit relation. -/
theorem applyLegalCommit_sound {Row : Type} [DecidableEq Row] {meaning : ProtocolSemantics Row}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (accepted : applyLegalCommit meaning client authority before commit = .ok after) :
    ProtocolLegalCommit meaning client authority before commit after := by
  cases applied : applyCommit before commit with
  | error reason => simp [applyLegalCommit, applied] at accepted
  | ok candidate =>
    by_cases checked : (commit.checks meaning client authority before candidate).all Prod.snd = true
    · have same : candidate = after := by
        simpa [applyLegalCommit, applied, checked] using accepted
      subst after
      exact (commit.checks_iff_legal applied).mp checked
    · simp [applyLegalCommit, applied, checked] at accepted

/-- Every commit satisfying the modeled relation is accepted by its executable checker. -/
theorem applyLegalCommit_complete {Row : Type} [DecidableEq Row] {meaning : ProtocolSemantics Row}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ProtocolLegalCommit meaning client authority before commit after) :
    applyLegalCommit meaning client authority before commit = .ok after := by
  have checked := (commit.checks_iff_legal legal.applied).mpr legal
  simp [applyLegalCommit, legal.applied, checked]

/-- Replays whole commits, stopping at the first structural or modeled writer violation. -/
def replayLegalFrom {Row : Type} [DecidableEq Row] (meaning : ProtocolSemantics Row)
    (client : ClientCapabilities) (authority : DomainWriteAuthority) (before : TableState) :
    List Commit → Except LegalReplayError TableState
  | [] => .ok before
  | commit :: rest => match applyLegalCommit meaning client authority before commit with
    | .error reason => .error reason
    | .ok middle => replayLegalFrom meaning client authority middle rest

/-- Induction connects every successful checked replay to the legal-history relation. -/
theorem replayLegalFrom_sound {Row : Type} [DecidableEq Row] {meaning : ProtocolSemantics Row}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    (history : List Commit) {before after : TableState}
    (accepted : replayLegalFrom meaning client authority before history = .ok after) :
    ProtocolLegalHistory meaning before history after := by
  induction history generalizing before with
  | nil => cases accepted; exact .nil _
  | cons commit rest legalRest =>
    cases applied : applyLegalCommit meaning client authority before commit with
    | error reason => simp [replayLegalFrom, applied] at accepted
    | ok middle =>
      have tailAccepted : replayLegalFrom meaning client authority middle rest = .ok after := by
        simpa [replayLegalFrom, applied] using accepted
      exact .cons client authority (applyLegalCommit_sound applied) (legalRest tailAccepted)

end DeltaProtocol

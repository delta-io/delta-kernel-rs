import DeltaProtocol.Identity
import DeltaProtocol.Legality

/-!
Column writer obligations from PROTOCOL.md Generated Columns, Default Columns and Identity
Columns. SQL evaluation, column identity and write intent are semantic inputs. In particular,
written rows include rewritten data, while metadata-only refreshes do not write rows. These
meanings are independent of a client's APIs, encodings, or transaction implementation.
-/

namespace DeltaProtocol

/-- A missing/defaulted value is distinct from an explicit SQL NULL. -/
inductive DefaultRequest (Value : Type) where
  | omitted
  | useDefault
  | explicit (value : Option Value)
  deriving DecidableEq, Repr

/-- Resolves a default expression only for an omitted value or an explicit DEFAULT request. -/
def resolveDefault {Value : Type} (evaluated : Option Value) : DefaultRequest Value → Option Value
  | .omitted | .useDefault => evaluated
  | .explicit value => value

/-- Explicit NULL is preserved even when a non-NULL default exists. -/
theorem resolveDefault_explicit_null {Value : Type} (evaluated : Option Value) :
    resolveDefault evaluated (.explicit none) = none := rfl

/-- Default assignment preserves every explicitly supplied value, including NULL. -/
theorem resolveDefault_preserves_explicit {Value : Type} (evaluated value : Option Value) :
    resolveDefault evaluated (.explicit value) = value := rfl

/-- A cell written for a column having a default, with the evaluated expression supplied. -/
structure DefaultAssignment (Value : Type) where
  request : DefaultRequest Value
  evaluated : Option Value
  written : Option Value
  deriving DecidableEq, Repr

/-- Checks the assignment result without interpreting SQL expressions. -/
def DefaultAssignment.valid {Value : Type} [DecidableEq Value]
    (assignment : DefaultAssignment Value) : Bool :=
  decide (assignment.written = resolveDefault assignment.evaluated assignment.request)

/-- Stored and evaluated values of a generated column must be NULL-safe equal. -/
structure GenerationRule (Row Value : Type) where
  stored : Row → Option Value
  evaluate : Row → Option Value

/-- The protocol's `(<value> <=> <expression>) IS TRUE`, including NULL equal to NULL. -/
def GenerationRule.accepts {Row Value : Type} [DecidableEq Value]
    (rule : GenerationRule Row Value) (row : Row) : Bool :=
  decide (rule.stored row = rule.evaluate row)

/-- Generated NULL satisfies exactly an evaluated NULL; ordinary SQL unknown is not used here. -/
theorem generated_null_safe {Row Value : Type} [DecidableEq Value]
    (rule : GenerationRule Row Value) (row : Row) (storedNull : rule.stored row = none) :
    rule.accepts row = true ↔ rule.evaluate row = none := by
  simp [GenerationRule.accepts, storedNull, eq_comm]

/-- Column metadata facts needed by this additional writer slice. -/
structure ColumnRequirements (Row Value : Type) where
  generated : List (GenerationRule Row Value) := []
  defaults : List String := []
  variantDefaultsNull : Bool := true
  identities : List (String × IdentityMetadata) := []

/-- Generation and assignment intentions for one identity column. -/
structure IdentityWrite where
  generated : List IdentityCandidate := []
  explicitValues : List Int := []

/-- Interpretations needed to connect column contracts to a complete atomic commit.

Every affected cell/identity column must be represented faithfully. `addedColumns` means a
column-addition command, rather than guessing an operation from a client's action encoding.
The identity batch checker covers generation with explicit insertion disabled; when explicit
insertion is allowed, this slice checks attribute stability and long bounds only.
-/
structure ColumnWriteSemantics (Row Value : Type) where
  metadata : String → ColumnRequirements Row Value
  writtenRows : Commit → List Row
  defaultAssignments : Commit → List (DefaultAssignment Value)
  addedColumns : Commit → List String
  identityWrites : Commit → String → IdentityWrite
  identityValue : String → Row → Option Int

/-- Extracts current column requirements without decoding the metadata payload. -/
def TableState.columnRequirements {Row Value : Type} (state : TableState)
    (meaning : ColumnWriteSemantics Row Value) : ColumnRequirements Row Value :=
  (state.metadata.map meaning.metadata).getD {}

/-- Writer versions declare support for the metadata actually used by these column rules. -/
def ColumnRequirements.supported {Row Value : Type} (requirements : ColumnRequirements Row Value)
    (protocol : Protocol) : Bool :=
  (requirements.generated.isEmpty || protocol.supportsWriterFeature "generatedColumns" 4) &&
  (requirements.defaults.isEmpty ||
    (protocol.minWriterVersion == 7 &&
      (protocol.writerFeatures.getD []).contains "allowColumnDefaults")) &&
  (requirements.identities.isEmpty || protocol.supportsWriterFeature "identityColumns" 6)

/-- Existing identity attributes remain unchanged; generated thresholds are updated atomically. -/
def identityWriteAllowed (before : Option IdentityMetadata) (after : IdentityMetadata)
    (write : IdentityWrite) : Bool :=
  after.config.step != 0 && fitsLong after.config.start && fitsLong after.config.step &&
  before.all (fun old => old.config == after.config) && write.explicitValues.all fitsLong &&
  write.generated.all (fun candidate => fitsLong candidate.value) &&
  before.all (fun old => old.highWaterMark.all fitsLong) && after.highWaterMark.all fitsLong &&
  if after.config.allowExplicitInsert then true
  else write.explicitValues.isEmpty &&
    match generateIdentityBatch after.config (before.bind IdentityMetadata.highWaterMark)
        write.generated with
    | .ok threshold => threshold == after.highWaterMark
    | .error _ => false

/-- Disabled-explicit acceptance connects atomic metadata to the checked generation result. -/
theorem identityWriteAllowed_generation {before : Option IdentityMetadata}
    {after : IdentityMetadata} {write : IdentityWrite}
    (allowed : identityWriteAllowed before after write = true)
    (disabled : after.config.allowExplicitInsert = false) :
    generateIdentityBatch after.config (before.bind IdentityMetadata.highWaterMark)
      write.generated = .ok after.highWaterMark := by
  have checked := allowed
  simp only [identityWriteAllowed, disabled, Bool.false_eq_true, ite_false,
    Bool.and_eq_true] at checked
  have generation := checked.2.2
  cases result : generateIdentityBatch after.config
      (before.bind IdentityMetadata.highWaterMark) write.generated with
  | error reason => simp [result] at generation
  | ok threshold =>
    have same : threshold = after.highWaterMark := by simpa [result] using generation
    simp [same]

/-- Selected column rules augment, rather than replace, the existing legal-commit obligations. -/
structure ColumnLegalCommit {Row Value : Type} [DecidableEq Value]
    (base : ProtocolSemantics Row) (columns : ColumnWriteSemantics Row Value)
    (client : ClientCapabilities) (authority : DomainWriteAuthority)
    (before : TableState) (commit : Commit) (after : TableState) : Prop where
  protocol : ProtocolLegalCommit base client authority before commit after
  supported : ∀ current, after.protocol = some current →
    (after.columnRequirements columns).supported current = true
  generated : ∀ row ∈ columns.writtenRows commit,
    ∀ rule ∈ (after.columnRequirements columns).generated, rule.accepts row = true
  defaults : ∀ assignment ∈ columns.defaultAssignments commit, assignment.valid = true
  newColumns : ∀ name ∈ columns.addedColumns commit,
    name ∉ (after.columnRequirements columns).defaults
  variantDefaults : (after.columnRequirements columns).variantDefaultsNull = true
  identities : ∀ name metadata, (name, metadata) ∈ (after.columnRequirements columns).identities →
    identityWriteAllowed
      (((before.columnRequirements columns).identities.find? (fun entry => entry.1 == name)).map
        Prod.snd) metadata (columns.identityWrites commit name) = true
  identityFreshness : ∀ name metadata,
    (name, metadata) ∈ (after.columnRequirements columns).identities →
    metadata.config.allowExplicitInsert = false →
    ∀ candidate ∈ (columns.identityWrites commit name).generated,
      candidate.value ∉ (base.logicalRows before.entries).filterMap (columns.identityValue name)

/-- Adding the column slice preserves the base model's inductive CHECK consistency guarantee. -/
theorem ColumnLegalCommit.checks_hold {Row Value : Type} [DecidableEq Value]
    {base : ProtocolSemantics Row} {columns : ColumnWriteSemantics Row Value}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ColumnLegalCommit base columns client authority before commit after) :
    after.ChecksHold base := legal.protocol.checks_hold

/-- Every represented generated cell matches its expression, including SQL NULL values. -/
theorem ColumnLegalCommit.generated_matches {Row Value : Type} [DecidableEq Value]
    {base : ProtocolSemantics Row} {columns : ColumnWriteSemantics Row Value}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ColumnLegalCommit base columns client authority before commit after)
    (row : Row) (written : row ∈ columns.writtenRows commit)
    (rule : GenerationRule Row Value)
    (required : rule ∈ (after.columnRequirements columns).generated) :
    rule.stored row = rule.evaluate row := by
  simpa [GenerationRule.accepts] using legal.generated row written rule required

/-- The connected commit relation inherits the generation proof, for any finite batch size. -/
theorem ColumnLegalCommit.identity_values_unique {Row Value : Type} [DecidableEq Value]
    {base : ProtocolSemantics Row} {columns : ColumnWriteSemantics Row Value}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ColumnLegalCommit base columns client authority before commit after)
    (name : String) (metadata : IdentityMetadata)
    (required : (name, metadata) ∈ (after.columnRequirements columns).identities)
    (disabled : metadata.config.allowExplicitInsert = false) :
    ((columns.identityWrites commit name).generated.map IdentityCandidate.value).Nodup := by
  have allowed := legal.identities name metadata required
  have accepted := identityWriteAllowed_generation allowed disabled
  exact generated_values_unique _ accepted

/-- Generated identities are absent from the live column even without an assumed watermark bound. -/
theorem ColumnLegalCommit.identity_values_fresh {Row Value : Type} [DecidableEq Value]
    {base : ProtocolSemantics Row} {columns : ColumnWriteSemantics Row Value}
    {client : ClientCapabilities} {authority : DomainWriteAuthority}
    {before after : TableState} {commit : Commit}
    (legal : ColumnLegalCommit base columns client authority before commit after)
    (name : String) (metadata : IdentityMetadata)
    (required : (name, metadata) ∈ (after.columnRequirements columns).identities)
    (disabled : metadata.config.allowExplicitInsert = false)
    (candidate : IdentityCandidate)
    (generated : candidate ∈ (columns.identityWrites commit name).generated) :
    candidate.value ∉ (base.logicalRows before.entries).filterMap (columns.identityValue name) :=
  legal.identityFreshness name metadata required disabled candidate generated

end DeltaProtocol

import Std

/-!
An executable model of the pinned Delta protocol's Action Reconciliation rules.

The model starts before table creation and consumes contiguous, atomic commits. Payload strings
are uninterpreted values, not parsed JSON. See ../README.md for the abstraction boundary and the
mapping from definitions to protocol clauses.
-/

namespace DeltaProtocol

attribute [local instance] lexOrd

/-- A data path and an already-derived deletion-vector unique ID identify a logical file. -/
structure FileKey where
  path : String
  dvId : Option String := none
  deriving DecidableEq, Repr

/-- Protocol versions and feature names are retained without checking feature compatibility. -/
structure Protocol where
  minReaderVersion : Nat
  minWriterVersion : Nat
  readerFeatures : Option (List String) := none
  writerFeatures : Option (List String) := none
  deriving DecidableEq, Repr

/-- Reconciliation keys keep unrelated action namespaces separate. -/
inductive ActionKey where
  | protocol
  | metadata
  | file (file : FileKey)
  | transaction (appId : String)
  | domain (name : String)
  deriving DecidableEq, Repr

private def ActionKey.orderKey : ActionKey → Nat × String × Option String
  | .protocol => (0, "", none)
  | .metadata => (1, "", none)
  | .file fileKey => (2, fileKey.path, fileKey.dvId)
  | .transaction appId => (3, appId, none)
  | .domain name => (4, name, none)

instance : Ord ActionKey := ⟨compareOn ActionKey.orderKey⟩

instance : Std.TransOrd ActionKey :=
  inferInstanceAs (Std.TransCmp (compareOn ActionKey.orderKey))

instance : Std.LawfulEqOrd ActionKey where
  compare_self := Std.ReflOrd.compare_self (α := Nat × String × Option String)
  eq_of_compare {a b} h := by
    have heq : a.orderKey = b.orderKey :=
      Std.LawfulEqOrd.eq_of_compare (α := Nat × String × Option String) h
    cases a <;> cases b <;> simp_all [ActionKey.orderKey]
    case file.file first second =>
      cases first
      cases second
      simp_all

/-- Snapshot-relevant actions; file, metadata, and domain payloads remain opaque. -/
inductive Action where
  | protocol (value : Protocol)
  | metadata (payload : String)
  | add (file : FileKey) (payload : String)
  | remove (file : FileKey) (payload : String)
  | transaction (appId : String) (version : Int) (lastUpdated : Option Int := none)
  | domain (name : String) (configuration : String) (removed : Bool := false)
  deriving DecidableEq, Repr

/-- Returns the key whose earlier value this action supersedes. -/
def Action.key : Action → ActionKey
  | .protocol _ => .protocol
  | .metadata _ => .metadata
  | .add file _ | .remove file _ => .file file
  | .transaction appId _ _ => .transaction appId
  | .domain name _ _ => .domain name

/-- Returns a path only for Add actions, for the per-commit and live-file uniqueness rules. -/
def Action.addPath : Action → Option String
  | .add file _ => some file.path
  | _ => none

/-- Returns a path only for Remove actions, for the per-commit uniqueness rule. -/
def Action.removePath : Action → Option String
  | .remove file _ => some file.path
  | _ => none

/-- An atomic log entry; commit information belongs only to this version. -/
structure Commit where
  version : Nat
  actions : List Action
  commitInfo : Option String := none
  deriving DecidableEq, Repr

/-- Enforces reconciliation-key uniqueness and at most one Add and one Remove per path. -/
def Commit.Unique (commit : Commit) : Prop :=
  (commit.actions.map Action.key).Nodup ∧
  (commit.actions.filterMap Action.addPath).Nodup ∧
  (commit.actions.filterMap Action.removePath).Nodup

instance (commit : Commit) : Decidable commit.Unique :=
  inferInstanceAs (Decidable (_ ∧ _ ∧ _))

/-- A finite map retains the latest action per key, including file and domain tombstones. -/
abbrev ActionMap := Std.ExtTreeMap ActionKey Action

/-- An immutable replay state; `nextVersion = 0` denotes the state before table creation. -/
structure TableState where
  nextVersion : Nat := 0
  entries : ActionMap := ∅
  commitInfo : Option String := none

/-- The initial state has no table or committed version. -/
def TableState.empty : TableState := {}

/-- Returns the committed table version, or none before creation. -/
def TableState.version (state : TableState) : Option Nat :=
  if state.nextVersion = 0 then none else some (state.nextVersion - 1)

/-- Returns the most recent protocol action. -/
def TableState.protocol (state : TableState) : Option Protocol :=
  match state.entries[ActionKey.protocol]? with
  | some (.protocol value) => some value
  | _ => none

/-- Returns the most recent metadata payload. -/
def TableState.metadata (state : TableState) : Option String :=
  match state.entries[ActionKey.metadata]? with
  | some (.metadata payload) => some payload
  | _ => none

/-- Returns a logical file's live Add payload, excluding remove tombstones. -/
def TableState.activeFile (state : TableState) (file : FileKey) : Option String :=
  match state.entries[ActionKey.file file]? with
  | some (.add _ payload) => some payload
  | _ => none

/-- Returns a logical file's remove tombstone, with no retention-based expiration. -/
def TableState.tombstone (state : TableState) (file : FileKey) : Option String :=
  match state.entries[ActionKey.file file]? with
  | some (.remove _ payload) => some payload
  | _ => none

/-- Returns the latest recorded transaction version, which need not be the greatest value. -/
def TableState.transactionVersion (state : TableState) (appId : String) : Option Int :=
  match state.entries[ActionKey.transaction appId]? with
  | some (.transaction _ version _) => some version
  | _ => none

/-- Returns active domain configuration, hiding a removed domain's suppressing tombstone. -/
def TableState.domain (state : TableState) (name : String) : Option String :=
  match state.entries[ActionKey.domain name]? with
  | some (.domain _ configuration false) => some configuration
  | _ => none

/-- Enumerates reconciled actions in key order; removed domains are excluded. -/
def TableState.snapshotActions (state : TableState) : List Action :=
  state.entries.toList.filterMap fun (_, action) =>
    match action with
    | .domain _ _ true => none
    | _ => some action

/-- Requires creation metadata, coherent map entries, and at most one active file per path. -/
def TableState.WellFormed (state : TableState) : Prop :=
  state.nextVersion > 0 ∧
  state.protocol.isSome = true ∧
  state.metadata.isSome = true ∧
  (state.entries.toList.map Prod.snd |>.filterMap Action.addPath).Nodup ∧
  state.entries.toList.all (fun (key, action) => decide (key = action.key)) = true

instance (state : TableState) : Decidable state.WellFormed :=
  inferInstanceAs (Decidable (_ ∧ _ ∧ _ ∧ _ ∧ _))

/-- Failures describe this model's structural checks, not every Delta writer requirement. -/
inductive ModelError where
  | wrongVersion (expected actual : Nat)
  | conflictingActions
  | invalidState
  deriving DecidableEq, Repr

/-- Replaces the previous action at its reconciliation key. -/
def putAction (entries : ActionMap) (action : Action) : ActionMap :=
  entries.insert action.key action

/-- Reconciles actions in their supplied order; callers validate atomic commits separately. -/
def reconcile (entries : ActionMap) (actions : List Action) : ActionMap :=
  actions.foldl putAction entries

/-- Applies one contiguous, structurally valid commit, or rejects it atomically. -/
def applyCommit (state : TableState) (commit : Commit) : Except ModelError TableState :=
  if commit.version ≠ state.nextVersion then
    .error (.wrongVersion state.nextVersion commit.version)
  else if ¬commit.Unique then
    .error .conflictingActions
  else
    let next : TableState := {
      nextVersion := state.nextVersion + 1
      entries := reconcile state.entries commit.actions
      commitInfo := commit.commitInfo
    }
    if next.WellFormed then .ok next else .error .invalidState

/-- Replays a suffix from a prior state, stopping at the first rejected commit. -/
def replayFrom (state : TableState) : List Commit → Except ModelError TableState
  | [] => .ok state
  | commit :: rest =>
    match applyCommit state commit with
    | .error error => .error error
    | .ok next => replayFrom next rest

/-- Replays a history beginning with table creation at version zero. -/
def replay (history : List Commit) : Except ModelError TableState :=
  replayFrom .empty history

end DeltaProtocol

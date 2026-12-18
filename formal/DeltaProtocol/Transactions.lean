import DeltaProtocol.Reconstruction

/-!
Protocol-level transactions and crash semantics, from PROTOCOL.md Overview, Delta Table
Specification, Creation of New Log Entries, Transaction Identifiers, and Table Features.

Storage assumptions are explicit: publication installs one complete log entry; acknowledgment
persists the visible log; crashes preserve persisted entries and may retain a whole-entry prefix
of unacknowledged publications. These are requirements on a storage refinement, not theorems
about an actual filesystem. Staged data becomes readable only through committed Add actions.
This module specifies no client's builder API or particular optimistic conflict-resolution policy.
-/

namespace DeltaProtocol

/-- Reads the requested historical prefix; the result cannot depend on later log entries. -/
def readAt (history : List Commit) (version : Nat) : Except ModelError TableState :=
  replay (history.take (version + 1))

/-- Once a version exists, appending any future history cannot change its logical snapshot. -/
theorem historical_read_isolation (history future : List Commit) (version : Nat)
    (existsAlready : version < history.length) :
    readAt (history ++ future) version = readAt history version := by
  unfold readAt
  rw [List.take_append_of_le_length (Nat.succ_le_of_lt existsAlready)]

/-- Actions are outside a transaction's read footprint, including predicate/range footprints. -/
def Noninterfering (reads : ActionKey → Prop) (actions : List Action) : Prop :=
  ∀ action ∈ actions, ¬reads action.key

/-- Unrelated writes preserve every observation in a read footprint, from any prior state. -/
theorem reconcile_preserves_reads (entries : ActionMap) (actions : List Action)
    (reads : ActionKey → Prop) (independent : Noninterfering reads actions)
    (key : ActionKey) (readKey : reads key) :
    (reconcile entries actions)[key]? = entries[key]? := by
  have untouched : latestAction key actions = none := by
    apply (latestAction_eq_none_iff key actions).mpr
    intro mentioned
    obtain ⟨action, present, sameKey⟩ := List.mem_map.mp mentioned
    exact independent action present (sameKey.symm ▸ readKey)
  simp [reconcile_lookup_latest, untouched]

/-- The read-footprint frame rule also holds across arbitrary successful atomic transactions. -/
theorem transactions_preserve_reads (history : List Commit) {state next : TableState}
    (accepted : replayFrom state history = .ok next) (reads : ActionKey → Prop)
    (independent : Noninterfering reads (history.flatMap Commit.actions))
    (key : ActionKey) (readKey : reads key) : next.entries[key]? = state.entries[key]? := by
  rw [replayFrom_entries history accepted]
  exact reconcile_preserves_reads state.entries _ reads independent key readKey

/-- Minimum supported versions imply implementation of the inherited legacy version contracts. -/
structure ClientCapabilities where
  readerVersion : Nat
  writerVersion : Nat
  readerFeatures : List String := []
  writerFeatures : List String := []
  deriving DecidableEq, Repr

/-- Structural feature-list requirements from Delta Table Specification and Table Features. -/
def Protocol.validFeatureDeclarations (protocol : Protocol) : Bool :=
  (protocol.readerFeatures.isSome == (protocol.minReaderVersion == 3)) &&
  (protocol.writerFeatures.isSome == (protocol.minWriterVersion == 7)) &&
  (protocol.minReaderVersion != 3 || protocol.minWriterVersion == 7) &&
  (protocol.readerFeatures.getD []).all (protocol.writerFeatures.getD []).contains

/-- A reader must implement its minimum version and every required reader feature. -/
def ClientCapabilities.canRead (client : ClientCapabilities) (protocol : Protocol) : Bool :=
  protocol.validFeatureDeclarations && protocol.minReaderVersion > 0 &&
    protocol.minReaderVersion ≤ client.readerVersion &&
    (protocol.readerFeatures.getD []).all client.readerFeatures.contains

/-- A writer must also satisfy the reader contract, not just the writer feature list. -/
def ClientCapabilities.canWrite (client : ClientCapabilities) (protocol : Protocol) : Bool :=
  client.canRead protocol && protocol.minWriterVersion > 0 &&
    protocol.minWriterVersion ≤ client.writerVersion &&
    (protocol.writerFeatures.getD []).all client.writerFeatures.contains

/-- Commit conditions are separate from model replay errors and Delta catalog conditions. -/
inductive PublicationError where
  | versionConflict (expected proposed : Nat)
  | dataNotDurable
  | invalidHistory (reason : ModelError)
  deriving DecidableEq, Repr

/-- A staged/persisted storage abstraction, with visibility controlled entirely by the log.

`durableFiles` denotes complete data and DV content for each logical file. File bytes, schemas,
expression evaluation, catalog authorization, and retention-driven physical deletion require
separate refinements. Unacknowledged log entries may already be visible to readers.
-/
structure TransactionStorage where
  durableLog : List Commit := []
  pendingLog : List Commit := []
  durableFiles : List FileKey := []
  stagedFiles : List FileKey := []

/-- Readers see atomically published entries; staging data files does not publish Adds. -/
def TransactionStorage.visibleLog (storage : TransactionStorage) : List Commit :=
  storage.durableLog ++ storage.pendingLog

/-- Adds require their complete logical file content to be persisted before log publication. -/
def Action.dataReady (durableFiles : List FileKey) : Action → Bool
  | .add file _ => durableFiles.contains file
  | _ => true

/-- Publishes a complete next-version entry, without yet acknowledging its durability.

The caller must additionally satisfy feature-specific writer, row, schema, and authorization
requirements. Structural acceptance alone does not establish those obligations. Retrying a stale
write requires revalidation; application transaction versions are not assumed monotonic.
-/
def publish (storage : TransactionStorage) (commit : Commit) :
    Except PublicationError TransactionStorage :=
  if commit.version ≠ storage.visibleLog.length then
    .error (.versionConflict storage.visibleLog.length commit.version)
  else if !commit.actions.all (Action.dataReady storage.durableFiles) then
    .error .dataNotDurable
  else
    match replay (storage.visibleLog ++ [commit]) with
    | .error reason => .error (.invalidHistory reason)
    | .ok _ => .ok { storage with pendingLog := storage.pendingLog ++ [commit] }

/-- Persists prepared files; orphan files remain invisible until an Add is published. -/
def flushFiles (storage : TransactionStorage) : TransactionStorage :=
  { storage with durableFiles := storage.durableFiles ++ storage.stagedFiles, stagedFiles := [] }

/-- Acknowledges log durability only after the complete visible prefix has persisted. -/
def acknowledge (storage : TransactionStorage) : TransactionStorage :=
  { storage with durableLog := storage.visibleLog, pendingLog := [] }

/-- Crash recovery may retain any complete prefix of unacknowledged entries.

Persisted files survive; staged files may be lost. The uncertainty of an unacknowledged commit is
intentional: loss of an acknowledgment does not imply that the commit failed.
-/
def recover (storage : TransactionStorage) (survivingPending : Nat) : TransactionStorage := {
  durableLog := storage.durableLog ++ storage.pendingLog.take survivingPending
  durableFiles := storage.durableFiles
}

/-- Recovery may discard uncertain suffixes, but cannot fabricate or partially retain a commit. -/
theorem recovery_retains_complete_prefix (storage : TransactionStorage) (survivingPending : Nat) :
    (recover storage survivingPending).visibleLog <+: storage.visibleLog := by
  refine ⟨storage.pendingLog.drop survivingPending, ?_⟩
  simp [TransactionStorage.visibleLog, recover, List.append_assoc, List.take_append_drop]

private structure PublicationFacts (storage : TransactionStorage) (commit : Commit)
    (next : TransactionStorage) : Prop where
  version : commit.version = storage.visibleLog.length
  state : next = { storage with pendingLog := storage.pendingLog ++ [commit] }
  files : commit.actions.all (Action.dataReady storage.durableFiles) = true
  history : ∃ snapshot, replay (storage.visibleLog ++ [commit]) = .ok snapshot

private theorem published_facts {storage next : TransactionStorage} {commit : Commit}
    (accepted : publish storage commit = .ok next) : PublicationFacts storage commit next := by
  unfold publish at accepted
  split at accepted
  · contradiction
  · rename_i versionMatches
    split at accepted
    · contradiction
    · rename_i filesReady
      split at accepted
      · contradiction
      · rename_i snapshot replayed
        exact ⟨Decidable.of_not_not versionMatches, (Except.ok.inj accepted).symm,
          by simpa using filesReady, snapshot, replayed⟩

/-- Atomicity: successful publication exposes the entire action batch as exactly one new version. -/
theorem publication_is_atomic {storage next : TransactionStorage} {commit : Commit}
    (accepted : publish storage commit = .ok next) :
    next.visibleLog = storage.visibleLog ++ [commit] := by
  have shape := (published_facts accepted).state
  subst next
  simp [TransactionStorage.visibleLog, List.append_assoc]

/-- No published Add may reference file content that still exists only in volatile staging. -/
theorem publication_requires_persisted_data {storage next : TransactionStorage} {commit : Commit}
    (accepted : publish storage commit = .ok next) :
    commit.actions.all (Action.dataReady storage.durableFiles) = true := by
  exact (published_facts accepted).files

/-- Concurrent attempts at the same version cannot both publish without revalidation/rebasing. -/
theorem concurrent_version_has_one_winner {storage next : TransactionStorage}
    {first second : Commit}
    (accepted : publish storage first = .ok next) (sameVersion : second.version = first.version) :
    publish next second =
      .error (.versionConflict next.visibleLog.length second.version) := by
  have firstVersion := (published_facts accepted).version
  have lengthAdvanced : next.visibleLog.length = storage.visibleLog.length + 1 := by
    rw [publication_is_atomic accepted, List.length_append]
    rfl
  have conflict : second.version ≠ next.visibleLog.length := by
    rw [sameVersion, firstVersion, lengthAdvanced]
    omega
  simp [publish, conflict]

/-- Consistency: publication exposes a structurally valid history, never a partial batch. -/
theorem publication_preserves_consistency {storage next : TransactionStorage} {commit : Commit}
    (accepted : publish storage commit = .ok next) :
    ∃ snapshot, replay next.visibleLog = .ok snapshot ∧ snapshot.WellFormed := by
  have visible := publication_is_atomic accepted
  obtain ⟨snapshot, result⟩ := (published_facts accepted).history
  refine ⟨snapshot, ?_, ?_⟩
  · simpa [visible] using result
  · cases historyShape : storage.visibleLog <;>
      exact replay_creates_wellFormed (by simpa [historyShape] using result)

/-- Client/storage events; whole-entry publication and persistence are primitive contracts. -/
inductive StorageStep : TransactionStorage → TransactionStorage → Prop where
  | stage (storage : TransactionStorage) (files : List FileKey) :
      StorageStep storage { storage with stagedFiles := storage.stagedFiles ++ files }
  | flush (storage : TransactionStorage) : StorageStep storage (flushFiles storage)
  | publication {storage next : TransactionStorage} {commit : Commit}
      (accepted : publish storage commit = .ok next) : StorageStep storage next
  | acknowledgment (storage : TransactionStorage) : StorageStep storage (acknowledge storage)
  | crash (storage : TransactionStorage) (survivingPending : Nat) :
      StorageStep storage (recover storage survivingPending)

/-- Finite executions include staging, publication, acknowledgment, and repeated crashes. -/
inductive StorageExecution : TransactionStorage → TransactionStorage → Prop where
  | start (storage : TransactionStorage) : StorageExecution storage storage
  | step {initial before after : TransactionStorage}
      (earlier : StorageExecution initial before) (event : StorageStep before after) :
      StorageExecution initial after

/-- A storage invariant preserved by one event holds after every finite event/crash trace. -/
theorem StorageExecution.preserves (invariant : TransactionStorage → Prop)
    (step : ∀ {before after}, StorageStep before after → invariant before → invariant after)
    {before after : TransactionStorage} (execution : StorageExecution before after)
    (initial : invariant before) : invariant after := by
  induction execution with
  | start => exact initial
  | step earlier event preserved => exact step event preserved

private theorem storageStep_durable_prefix {before after : TransactionStorage}
    (event : StorageStep before after) : before.durableLog <+: after.durableLog := by
  cases event with
  | stage files => exact List.prefix_refl _
  | flush => exact List.prefix_refl _
  | publication accepted =>
    have shape := (published_facts accepted).state
    subst after
    exact List.prefix_refl _
  | acknowledgment => exact ⟨before.pendingLog, rfl⟩
  | crash survivingPending => exact ⟨before.pendingLog.take survivingPending, rfl⟩

/-- Durability: every acknowledged log prefix survives every permitted future event/crash trace. -/
theorem acknowledged_prefix_survives {before after : TransactionStorage}
    (execution : StorageExecution before after) : before.durableLog <+: after.durableLog := by
  exact execution.preserves (fun state => before.durableLog <+: state.durableLog)
    (fun event earlier => earlier.trans (storageStep_durable_prefix event)) (List.prefix_refl _)

/-- Acknowledged historical versions recover the same snapshot after any event trace. -/
theorem acknowledged_snapshot_survives {before after : TransactionStorage}
    (execution : StorageExecution before after) (version : Nat)
    (acknowledgedVersion : version < before.durableLog.length) :
    readAt after.durableLog version = readAt before.durableLog version := by
  obtain ⟨laterEntries, historyExtends⟩ := acknowledged_prefix_survives execution
  rw [← historyExtends]
  exact historical_read_isolation before.durableLog laterEntries version acknowledgedVersion

/-- An acknowledged publication recovers its exact snapshot after arbitrary later events.

This connects whole-entry publication to durability of all observations at the committed version,
including file actions and application transaction markers recorded in the same entry. Future
commits may change the latest snapshot, but cannot change this acknowledged historical version.
-/
theorem acknowledged_publication_survives {storage published recovered : TransactionStorage}
    {commit : Commit} (accepted : publish storage commit = .ok published)
    (execution : StorageExecution (acknowledge published) recovered) :
    ∃ snapshot, replay published.visibleLog = .ok snapshot ∧
      readAt recovered.visibleLog commit.version = .ok snapshot := by
  obtain ⟨snapshot, replayPublished, _⟩ := publication_preserves_consistency accepted
  have publishedLength : published.visibleLog.length = commit.version + 1 := by
    have versionMatches := (published_facts accepted).version
    rw [publication_is_atomic accepted, List.length_append, versionMatches]
    rfl
  have versionWasAcknowledged : commit.version < published.visibleLog.length := by
    rw [publishedLength]
    exact Nat.lt_succ_self _
  obtain ⟨durableTail, durableExtends⟩ := acknowledged_prefix_survives execution
  have visibleExtends : recovered.visibleLog =
      published.visibleLog ++ (durableTail ++ recovered.pendingLog) := by
    change recovered.durableLog ++ recovered.pendingLog = _
    rw [← durableExtends]
    simp only [acknowledge, List.append_assoc]
  refine ⟨snapshot, replayPublished, ?_⟩
  rw [visibleExtends, historical_read_isolation _ _ _ versionWasAcknowledged]
  simpa [readAt, ← publishedLength] using replayPublished

/-- Every Add in the visible history references persisted logical-file content. -/
def TransactionStorage.PersistedReferences (storage : TransactionStorage) : Prop :=
  ∀ commit ∈ storage.visibleLog, commit.actions.all (Action.dataReady storage.durableFiles) = true

private theorem dataReady_monotone (oldFiles newFiles : List FileKey) (actions : List Action)
    (persisted : ∀ file ∈ oldFiles, file ∈ newFiles)
    (ready : actions.all (Action.dataReady oldFiles) = true) :
    actions.all (Action.dataReady newFiles) = true := by
  apply List.all_eq_true.mpr
  intro action inActions
  have actionReady := List.all_eq_true.mp ready action inActions
  cases action with
  | add file payload =>
    have oldFilePresent : file ∈ oldFiles := by
      simpa [Action.dataReady, List.contains_iff_mem] using actionReady
    simpa [Action.dataReady, List.contains_iff_mem] using persisted file oldFilePresent
  | _ => rfl

/-- Removing history entries or persisting more files cannot invalidate persisted references. -/
theorem TransactionStorage.PersistedReferences.mono {before after : TransactionStorage}
    (ready : before.PersistedReferences) (history : after.visibleLog ⊆ before.visibleLog)
    (files : before.durableFiles ⊆ after.durableFiles) : after.PersistedReferences := by
  intro commit present
  exact dataReady_monotone _ _ commit.actions (fun _ member => files member)
    (ready commit (history present))

private theorem storageStep_preserves_references {before after : TransactionStorage}
    (event : StorageStep before after) (ready : before.PersistedReferences) :
    after.PersistedReferences := by
  cases event with
  | stage files => exact ready
  | flush => exact ready.mono (fun _ present => present) (List.subset_append_left _ _)
  | publication accepted =>
    rename_i proposed
    have newEntryReady := publication_requires_persisted_data accepted
    have shape := (published_facts accepted).state
    subst after
    intro commit inHistory
    have membership : commit ∈ before.visibleLog ∨ commit = proposed := by
      simpa [TransactionStorage.visibleLog, List.append_assoc, or_assoc] using inHistory
    rcases membership with oldEntry | rfl
    · exact ready commit oldEntry
    · exact newEntryReady
  | acknowledgment =>
    simpa [TransactionStorage.PersistedReferences, TransactionStorage.visibleLog, acknowledge]
      using ready
  | crash survivingPending =>
    exact ready.mono (recovery_retains_complete_prefix before survivingPending).subset
      (fun _ present => present)

/-- Across arbitrary event traces, crash recovery never exposes a reference to unpersisted data. -/
theorem committed_data_survives {before after : TransactionStorage}
    (execution : StorageExecution before after) (initial : before.PersistedReferences) :
    after.PersistedReferences := by
  exact execution.preserves TransactionStorage.PersistedReferences
    storageStep_preserves_references initial

/-- Every prefix of a successfully replayed history is replayable, including before creation. -/
theorem successful_history_prefix (earlier later : List Commit) {snapshot : TableState}
    (accepted : replay (earlier ++ later) = .ok snapshot) :
    ∃ earlierSnapshot, replay earlier = .ok earlierSnapshot := by
  have splitReplay := replayFrom_append TableState.empty earlier later
  unfold replay at accepted ⊢
  rw [splitReplay] at accepted
  cases result : replayFrom TableState.empty earlier with
  | error reason =>
    rw [result] at accepted
    change Except.error reason = Except.ok snapshot at accepted
    contradiction
  | ok earlierSnapshot => exact ⟨earlierSnapshot, rfl⟩

/-- Structural consistency permits an empty log and requires all visible entries to replay. -/
def TransactionStorage.Consistent (storage : TransactionStorage) : Prop :=
  ∃ snapshot, replay storage.visibleLog = .ok snapshot

private theorem storageStep_preserves_consistency {before after : TransactionStorage}
    (event : StorageStep before after) (consistent : before.Consistent) : after.Consistent := by
  cases event with
  | stage files => exact consistent
  | flush => exact consistent
  | publication accepted =>
    obtain ⟨snapshot, result, _⟩ := publication_preserves_consistency accepted
    exact ⟨snapshot, result⟩
  | acknowledgment =>
    simpa [TransactionStorage.Consistent, TransactionStorage.visibleLog, acknowledge]
      using consistent
  | crash survivingPending =>
    obtain ⟨snapshot, accepted⟩ := consistent
    obtain ⟨lostSuffix, retainedPrefix⟩ := recovery_retains_complete_prefix before survivingPending
    rw [← retainedPrefix] at accepted
    exact successful_history_prefix _ _ accepted

/-- Consistency survives publication, persistence, and every allowed crash/recovery trace. -/
theorem recovery_preserves_consistency {before after : TransactionStorage}
    (execution : StorageExecution before after) (initial : before.Consistent) :
    after.Consistent := by
  exact execution.preserves TransactionStorage.Consistent storageStep_preserves_consistency initial

end DeltaProtocol

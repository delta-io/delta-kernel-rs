import DeltaProtocol.Loading
import DeltaProtocol.Legality
import DeltaProtocol.Histograms

/-!
Decoded artifact witnesses from PROTOCOL.md Action Reconciliation, Checkpoints, Log Compaction
Files, and Version Checksum File Schema / State Validation. They certify represented history,
not a client's discovery, cache, replay budget, or physical codec.

Untimed checkpoint witnesses retain all file tombstones and transactions. Retention.lean
checks time-dependent checkpoint contents and extends the same replay law to expiry. CRC witnesses cover only fields actually present. Their referenced
history must be authoritative independently: a CRC does not ratify commits or fill a log gap.
-/

namespace DeltaProtocol

/-- Checks an unordered, duplicate-free representation of one reconciled snapshot projection. -/
def representsProjection (original records : List Action) (keep : Action → Bool) : Bool :=
  decide (records.map Action.key).Nodup && records.all keep &&
  (reconcile ∅ records).toList == (reconcile ∅ ((compactActions original).filter keep)).toList

/-- A checked representation agrees with the independent latest-reference semantics at every key. -/
theorem representsProjection_sound {original records : List Action} {keep : Action → Bool}
    (checked : representsProjection original records keep = true) (key : ActionKey) :
    latestAction key records = (latestAction key original).filter keep := by
  have listsEqual : (reconcile ∅ records).toList =
      (reconcile ∅ ((compactActions original).filter keep)).toList := by
    simpa using (Bool.and_eq_true_iff.mp checked).2
  have sameLatest := latestAction_eq_of_reconcile_eq (Std.ExtTreeMap.toList_inj.mp listsEqual) key
  simpa [compactActions_filter_latest] using sameLatest

/-- A replay tail preserves any observation covered by the prefix representation.

The reader may require fewer records than the prefix represents. The latest tail action still
wins even when the reader's projection hides it.
-/
theorem represented_prefix_then_tail_of_subset {original records : List Action}
    {stored observed : Action → Bool}
    (represented : ∀ key, latestAction key records = (latestAction key original).filter stored)
    (covered : ∀ action, observed action = true → stored action = true)
    (tail : List Action) (key : ActionKey) :
    (latestAction key (records ++ tail)).filter observed =
      (latestAction key (original ++ tail)).filter observed := by
  rw [latestAction_append, latestAction_append, represented]
  cases latestAction key tail with
  | some action => rfl
  | none =>
    cases latestAction key original with
    | none => rfl
    | some action =>
      by_cases visible : observed action = true
      · simp [Option.filter, visible, covered action visible]
      · cases kept : stored action <;> simp [Option.filter, visible, kept]

/-- Appending any tail preserves the projected observations certified by a prefix witness. -/
theorem represented_prefix_then_tail {original records : List Action} {keep : Action → Bool}
    (represented : ∀ key, latestAction key records = (latestAction key original).filter keep)
    (tail : List Action) (key : ActionKey) :
    (latestAction key (records ++ tail)).filter keep =
      (latestAction key (original ++ tail)).filter keep :=
  represented_prefix_then_tail_of_subset represented (fun _ visible => visible) tail key

/-- A complete decoded checkpoint represents the reconciled earlier ending at its stated version.

The projection omits removed domains, as Checkpoints requires. This non-expiring slice retains
file tombstones and transactions. Naming, multipart hashing, and parsed column encodings require
separate physical artifact evidence.
-/
def StoredCheckpoint.validForHistory (checkpoint : StoredCheckpoint)
    (history : List Commit) : Bool :=
  checkpoint.version + 1 == history.length && checkpoint.usable &&
  representsProjection (history.flatMap Commit.actions) checkpoint.decoded.actions snapshotRecord

/-- A partial-range compaction retains suppressing actions, unlike a checkpoint projection. -/
structure CompactedRange where
  startVersion : Nat
  endVersion : Nat
  actions : List Action
  deriving DecidableEq, Repr

/-- A compaction covers exactly the stated contiguous range, with at least two versions. -/
def CompactedRange.validForHistory (range : CompactedRange) (history : List Commit) : Bool :=
  range.startVersion < range.endVersion &&
  history.map Commit.version ==
    List.range' range.startVersion (range.endVersion + 1 - range.startVersion) &&
  representsProjection (history.flatMap Commit.actions) range.actions (fun _ => true)

/-- A validated range can replace its commits after any earlier, including one it suppresses. -/
theorem CompactedRange.preserves_reconcile {range : CompactedRange} {history : List Commit}
    (valid : range.validForHistory history = true) (entries : ActionMap) :
    reconcile entries range.actions = reconcile entries (history.flatMap Commit.actions) := by
  have represented := (Bool.and_eq_true_iff.mp valid).2
  apply reconcile_eq_of_latest_eq entries
  intro key
  have latest := representsProjection_sound represented key
  -- A compacted range retains every action kind, including suppressing tombstones.
  cases originalLatest : latestAction key (history.flatMap Commit.actions) <;>
    simpa [originalLatest, Option.filter] using latest

/-- CRC fields describe separate projections; optional absence never means an empty collection. -/
inductive ChecksumField where
  | protocol | metadata | files | transactions | domains
  deriving DecidableEq, Repr

/-- All modeled record-bearing fields from Version Checksum File Schema. -/
def ChecksumField.all : List ChecksumField :=
  [.protocol, .metadata, .files, .transactions, .domains]

/-- The action kinds represented by a CRC field; removals and domain tombstones are excluded. -/
def ChecksumField.keep : ChecksumField → Action → Bool
  | .protocol, .protocol _ | .metadata, .metadata _ | .files, .add .. |
    .transactions, .transaction .. | .domains, .domain _ _ false => true
  | _, _ => false

/-- The required CRC metrics and modeled optional collections, after physical decoding.

Sizes and deletion counts are supplied by interpretations of Add/DV payloads; the timestamp is
interpreted separately from commit provenance and feature activation.
-/
structure VersionChecksum where
  version : Nat
  numFiles : Nat
  tableSizeBytes : Nat
  numProtocol : Nat
  numMetadata : Nat
  protocol : Protocol
  metadata : String
  inCommitTimestamp : Option Int := none
  allFiles : Option (List Action) := none
  setTransactions : Option (List Action) := none
  domainMetadata : Option (List Action) := none
  fileSizeHistogram : Option FileSizeHistogram := none
  numDeletedRecords : Option Nat := none
  numDeletionVectors : Option Nat := none
  deletedRecordHistogram : Option (List Nat) := none
  deriving DecidableEq, Repr

/-- Returns a field's supplied records, preserving the distinction between omitted and empty. -/
def VersionChecksum.records (checksum : VersionChecksum) : ChecksumField → Option (List Action)
  | .protocol => some [.protocol checksum.protocol]
  | .metadata => some [.metadata checksum.metadata]
  | .files => checksum.allFiles
  | .transactions => checksum.setTransactions
  | .domains => checksum.domainMetadata

/-- CRC metrics and every supplied collection must agree with reconciled authoritative history.

`timestamp` is the required ICT value, or none when ICT is inactive. Omitted optional collections
are allowed. This validates contents; write-after-commit ordering and no-overwrite remain storage
publication obligations. No operation-name shortcut is part of this definition.
-/
def VersionChecksum.validForHistory (checksum : VersionChecksum) (history : List Commit)
    (fileSize : FileKey → String → Nat) (timestamp : Option Int)
    (deletions : FileKey → String → Nat := fun _ _ => 0) : Bool :=
  let original := history.flatMap Commit.actions
  let live := (compactActions original).filterMap fun action => match action with
    | .add file payload => some (file, payload)
    | _ => none
  let sizes := live.map fun (file, payload) => fileSize file payload
  let deleted := live.map fun (file, payload) =>
    if file.dvId.isSome then deletions file payload else 0
  let totals := fileSizeTotals sizes
  checksum.version + 1 == history.length &&
  checksum.numProtocol == 1 && checksum.numMetadata == 1 &&
  checksum.numFiles == totals.1 && checksum.tableSizeBytes == totals.2 &&
  checksum.inCommitTimestamp == timestamp &&
  checksum.fileSizeHistogram.all (fun histogram => histogram.validForSizes sizes) &&
  checksum.numDeletedRecords.all (· == deleted.sum) &&
  checksum.numDeletionVectors.all (· == (live.filter fun entry => entry.1.dvId.isSome).length) &&
  checksum.deletedRecordHistogram.all (· == deletedRecordCounts deleted) &&
  ChecksumField.all.all (fun field =>
    (checksum.records field).all (fun records => representsProjection original records field.keep))

/-- Every supplied CRC field remains correct after arbitrary subsequent actions.

An omitted collection cannot satisfy `supplied`, so a partial CRC cannot certify observations for
that namespace. The proof derives reconstruction from field contents rather than trusting a count.
-/
theorem VersionChecksum.field_sound {checksum : VersionChecksum} {history : List Commit}
    {fileSize : FileKey → String → Nat} {timestamp : Option Int}
    {deletions : FileKey → String → Nat}
    (valid : checksum.validForHistory history fileSize timestamp deletions = true)
    (field : ChecksumField) {records : List Action}
    (supplied : checksum.records field = some records)
    (tail : List Action) (key : ActionKey) :
    (latestAction key (records ++ tail)).filter field.keep =
      (latestAction key (history.flatMap Commit.actions ++ tail)).filter field.keep := by
  have fieldsValid := (Bool.and_eq_true_iff.mp valid).2
  have fieldPresent : field ∈ ChecksumField.all := by cases field <;> simp [ChecksumField.all]
  have thisField := List.all_eq_true.mp fieldsValid field fieldPresent
  have represented :
      representsProjection (history.flatMap Commit.actions) records field.keep = true := by
    simpa [supplied] using thisField
  exact represented_prefix_then_tail (representsProjection_sound represented) tail key

/-- A tail witness covers every source commit once, using individual entries or whole ranges. -/
inductive ReplayWitness : List Commit → List (List Action) → Prop where
  | nil : ReplayWitness [] []
  | commit (entry : Commit) {history : List Commit} {batches : List (List Action)}
      (tail : ReplayWitness history batches) :
      ReplayWitness (entry :: history) (entry.actions :: batches)
  | compacted (range : CompactedRange) (covered : List Commit)
      {history : List Commit} {batches : List (List Action)}
      (valid : range.validForHistory covered = true) (tail : ReplayWitness history batches) :
      ReplayWitness (covered ++ history) (range.actions :: batches)

/-- Induction on range/commit boundaries proves replay equivalence from any earlier action map. -/
theorem ReplayWitness.preserves_reconcile {history : List Commit} {batches : List (List Action)}
    (witness : ReplayWitness history batches) (entries : ActionMap) :
    reconcile entries batches.flatten = reconcile entries (history.flatMap Commit.actions) := by
  induction witness generalizing entries with
  | nil => rfl
  | commit entry tail preserveTail =>
    simpa [List.flatten_cons, List.flatMap_cons, reconcile_append] using preserveTail
      (reconcile entries entry.actions)
  | compacted range covered valid tail preserveTail =>
    simp only [List.flatten_cons, List.flatMap_append, reconcile_append]
    rw [preserveTail, range.preserves_reconcile valid]

/-- A represented tail also preserves latest-reference observations after an arbitrary earlier. -/
theorem ReplayWitness.latest {history : List Commit} {batches : List (List Action)}
    (witness : ReplayWitness history batches) (earlier : List Action) (key : ActionKey) :
    latestAction key (earlier ++ batches.flatten) =
      latestAction key (earlier ++ history.flatMap Commit.actions) := by
  have sameMaps : reconcile ∅ (earlier ++ batches.flatten) =
      reconcile ∅ (earlier ++ history.flatMap Commit.actions) := by
    simpa [reconcile_append] using witness.preserves_reconcile (reconcile ∅ earlier)
  exact latestAction_eq_of_reconcile_eq sameMaps key

/-- A decoded starting representation is tied to its original history and its covered projection. -/
inductive RootWitness : List Commit → List Action → (Action → Bool) → Prop where
  | creation (keep : Action → Bool) : RootWitness [] [] keep
  | checkpoint (stored : StoredCheckpoint) (history : List Commit)
      (valid : stored.validForHistory history = true) :
      RootWitness history stored.decoded.actions snapshotRecord
  | checksum (checksum : VersionChecksum) (history : List Commit)
      (fileSize : FileKey → String → Nat) (timestamp : Option Int) (field : ChecksumField)
      (records : List Action) (valid : checksum.validForHistory history fileSize timestamp = true)
      (supplied : checksum.records field = some records) : RootWitness history records field.keep

/-- Prefix witnesses preserve their projected observations under any common tail. -/
theorem RootWitness.with_tail {history : List Commit} {records : List Action} {keep : Action → Bool}
    (witness : RootWitness history records keep) (tail : List Action) (key : ActionKey) :
    (latestAction key (records ++ tail)).filter keep =
      (latestAction key (history.flatMap Commit.actions ++ tail)).filter keep := by
  cases witness with
  | creation => rfl
  | checkpoint stored history valid =>
    exact represented_prefix_then_tail
      (representsProjection_sound (Bool.and_eq_true_iff.mp valid).2) tail key
  | checksum checksum history fileSize timestamp field records valid supplied =>
    exact checksum.field_sound valid field supplied tail key

/-- An artifact-based reconstruction records earlier coverage and every tail replacement.

This certifies reconciled action observations. Target-version provenance still comes from its
authoritative commit; neither checkpoint nor compaction/CRC records manufacture commitInfo.
-/
structure ReconstructionWitness (earlier tail : List Commit) (keep : Action → Bool) where
  rootRecords : List Action
  tailBatches : List (List Action)
  root : RootWitness earlier rootRecords keep
  replay : ReplayWitness tail tailBatches

/-- Composing a certified root and arbitrary range/commit tail matches the original history. -/
theorem ReconstructionWitness.matches_history {earlier tail : List Commit} {keep : Action → Bool}
    (witness : ReconstructionWitness earlier tail keep) (key : ActionKey) :
    (latestAction key (witness.rootRecords ++ witness.tailBatches.flatten)).filter keep =
      (latestAction key ((earlier ++ tail).flatMap Commit.actions)).filter keep := by
  rw [witness.replay.latest]
  simpa [List.flatMap_append] using witness.root.with_tail (tail.flatMap Commit.actions) key

/-- Artifact reconstruction and legal atomic replay give the same covered snapshot observations. -/
theorem ReconstructionWitness.matches_legal_history {Row : Type} {meaning : ProtocolSemantics Row}
    {earlier tail : List Commit} {keep : Action → Bool} {state : TableState}
    (witness : ReconstructionWitness earlier tail keep)
    (legal : ProtocolLegalHistory meaning .empty (earlier ++ tail) state) (key : ActionKey) :
    (latestAction key (witness.rootRecords ++ witness.tailBatches.flatten)).filter keep =
      state.entries[key]?.filter keep := by
  rw [witness.matches_history]
  rw [replayFrom_entries (earlier ++ tail) legal.replays]
  simp [reconcile_lookup_latest, TableState.empty]

end DeltaProtocol

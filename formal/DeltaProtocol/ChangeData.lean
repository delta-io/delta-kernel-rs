import DeltaProtocol.Model

/-!
Change Data Files, Reader Requirements for AddCDCFile, and In-Commit Timestamps in PROTOCOL.md.
CDC records belong to an atomic version alongside the snapshot actions modeled by Commit.
-/

namespace DeltaProtocol

/-- The four change types carried by a change data file. -/
inductive ChangeKind where
  | insert | delete | updatePreimage | updatePostimage
  deriving DecidableEq, Repr

/-- A reference to a change data file with its uninterpreted action payload. -/
structure CdcFile where
  path : String
  payload : String
  deriving DecidableEq, Repr

/-- The sources selected for a version's changes. Add and Remove identify logical files,
including their deletion vectors. -/
inductive ChangeSource where
  | added (file : FileKey) (payload : String)
  | removed (file : FileKey) (payload : String)
  | explicit (file : CdcFile)
  deriving DecidableEq, Repr

/-- The two protocol timestamp sources after interpreting effective feature enablement. -/
inductive CommitTimestamp where
  | modificationTime (millis : Int)
  | inCommit (millis : Option Int)
  deriving DecidableEq, Repr

/-- ICT applies from the enablement version when both the writer feature and property are set.
For a table created with ICT, the enablement version is zero. -/
def CommitTimestamp.usesInCommit (protocol : Protocol) (propertyEnabled : Bool)
    (enabledFrom version : Nat) : Bool :=
  protocol.minWriterVersion == 7 &&
    (protocol.writerFeatures.getD []).contains "inCommitTimestamp" &&
    propertyEnabled && enabledFrom ≤ version

/-- A commit requiring ICT must supply it. -/
def CommitTimestamp.value : CommitTimestamp → Option Int
  | .modificationTime millis => some millis
  | .inCommit millis => millis

/-- Change data references and timestamp evidence accompanying one authoritative commit. -/
structure VersionChanges where
  commit : Commit
  cdcFiles : List CdcFile := []
  timestamp : CommitTimestamp
  deriving DecidableEq, Repr

private def inferredSource (dataChange : String → Bool) : Action → Option ChangeSource
  | .add file payload => if dataChange payload then some (.added file payload) else none
  | .remove file payload => if dataChange payload then some (.removed file payload) else none
  | _ => none

/-- Explicit CDC files determine the sources for their entire version. Otherwise infer inserts
and deletes from that version's data-changing Add and Remove records. -/
def VersionChanges.sources (entry : VersionChanges) (dataChange : String → Bool) :
    List ChangeSource :=
  if entry.cdcFiles.isEmpty then entry.commit.actions.filterMap (inferredSource dataChange)
  else entry.cdcFiles.map ChangeSource.explicit

/-- Explicit CDC sources are unaffected by the accompanying ordinary file actions. -/
theorem VersionChanges.explicit_sources (entry : VersionChanges) (dataChange : String → Bool)
    (explicit : entry.cdcFiles ≠ []) :
    entry.sources dataChange = entry.cdcFiles.map ChangeSource.explicit := by
  simp [VersionChanges.sources, explicit]

/-- Decoded logical rows for data files and decoded, typed change rows for CDC files.
Absence denotes unavailable contents. The ordinary file interpretation supplies rows after
applying the record's DV. Row order and physical file reading are outside the contract. -/
structure ChangeContents (Row : Type) where
  dataChange : String → Bool
  dataRows : FileKey → String → Option (List Row)
  cdcRows : CdcFile → Option (List (ChangeKind × Row))

/-- The change data read columns alongside the interpreted row value. -/
structure ChangeEvent (Row : Type) where
  kind : ChangeKind
  row : Row
  version : Nat
  timestamp : Int
  deriving DecidableEq, Repr

private def ChangeSource.rows {Row : Type} (meaning : ChangeContents Row) :
    ChangeSource → Option (List (ChangeKind × Row))
  | .added file payload => (meaning.dataRows file payload).map (List.map (ChangeKind.insert, ·))
  | .removed file payload => (meaning.dataRows file payload).map (List.map (ChangeKind.delete, ·))
  | .explicit file => meaning.cdcRows file

/-- The change rows for one version, with source-derived tags and commit metadata. Every
selected source must be available. Duplicate rows are kept as separate occurrences. -/
def VersionChanges.events {Row : Type} (entry : VersionChanges) (meaning : ChangeContents Row) :
    Option (List (ChangeEvent Row)) := do
  let timestamp ← entry.timestamp.value
  let batches ← (entry.sources meaning.dataChange).mapM (ChangeSource.rows meaning)
  return batches.flatten.map fun (kind, row) => ⟨kind, row, entry.commit.version, timestamp⟩

/-- An explicit feed observes exactly its decoded CDC rows, even if the ordinary data files
are unavailable to the change reader. -/
theorem VersionChanges.explicit_events {Row : Type} (entry : VersionChanges)
    (meaning : ChangeContents Row) (explicit : entry.cdcFiles ≠ []) :
    entry.events meaning = (do
      let timestamp ← entry.timestamp.value
      let batches ← entry.cdcFiles.mapM meaning.cdcRows
      return batches.flatten.map fun (kind, row) => ⟨kind, row, entry.commit.version, timestamp⟩) := by
  simp [VersionChanges.events, entry.explicit_sources _ explicit, ChangeSource.rows,
    List.mapM_map, Function.comp_def]

/-- Enumerates the change events from already-selected atomic versions, preserving their tags. -/
def changeEvents {Row : Type} (meaning : ChangeContents Row) (versions : List VersionChanges) :
    Option (List (ChangeEvent Row)) :=
  (versions.mapM (fun (entry : VersionChanges) => entry.events meaning)).map List.flatten

/-- A correct change read contains exactly the specified events with their multiplicities.
A reader can return any order. The authoritative version selection is supplied separately. -/
def CorrectChangeRead {Row : Type} (meaning : ChangeContents Row)
    (versions : List VersionChanges) (output : List (ChangeEvent Row)) : Prop :=
  ∃ expected, changeEvents meaning versions = some expected ∧ output.Perm expected

/-- Reading two adjacent atomic histories composes when both parts have available contents.
Per-version CDC selection and timestamp attribution are preserved across the split. -/
theorem changeEvents_append {Row : Type} (meaning : ChangeContents Row)
    (earlier later : List VersionChanges) {first second : List (ChangeEvent Row)}
    (left : changeEvents meaning earlier = some first)
    (right : changeEvents meaning later = some second) :
    changeEvents meaning (earlier ++ later) = some (first ++ second) := by
  unfold changeEvents at *
  rw [List.mapM_append]
  cases loadEarlier : earlier.mapM (fun (entry : VersionChanges) => entry.events meaning) with
  | none => simp [loadEarlier] at left
  | some earlierRows =>
    cases loadLater : later.mapM (fun (entry : VersionChanges) => entry.events meaning) with
    | none => simp [loadLater] at right
    | some laterRows =>
      simp [loadEarlier] at left
      simp [loadLater] at right
      simp [← left, ← right]

/-- Independently valid outputs for adjacent atomic histories give a valid combined output. -/
theorem CorrectChangeRead.append {Row : Type} {meaning : ChangeContents Row}
    {earlier later : List VersionChanges} {first second : List (ChangeEvent Row)}
    (left : CorrectChangeRead meaning earlier first)
    (right : CorrectChangeRead meaning later second) :
    CorrectChangeRead meaning (earlier ++ later) (first ++ second) := by
  obtain ⟨leftExpected, leftEvents, leftRows⟩ := left
  obtain ⟨rightExpected, rightEvents, rightRows⟩ := right
  exact ⟨leftExpected ++ rightExpected, changeEvents_append meaning earlier later leftEvents
    rightEvents, leftRows.append rightRows⟩

/-- Correct reads of the same authoritative versions agree on all event multiplicities. -/
theorem CorrectChangeRead.unique {Row : Type} {meaning : ChangeContents Row}
    {versions : List VersionChanges} {first second : List (ChangeEvent Row)}
    (left : CorrectChangeRead meaning versions first)
    (right : CorrectChangeRead meaning versions second) : first.Perm second := by
  obtain ⟨leftExpected, leftEvents, leftRows⟩ := left
  obtain ⟨rightExpected, rightEvents, rightRows⟩ := right
  have same := Option.some.inj (leftEvents.symm.trans rightEvents)
  exact leftRows.trans (same ▸ rightRows.symm)

end DeltaProtocol

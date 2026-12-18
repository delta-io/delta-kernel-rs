import DeltaProtocol.Artifacts

/-! Independent candidate records exercise artifact validity and composed reconstruction. -/

namespace DeltaProtocol.Tests.Artifacts

private def protocol : Protocol := {
  minReaderVersion := 1
  minWriterVersion := 7
  writerFeatures := some ["domainMetadata"]
}

private def file : FileKey := ⟨"a.parquet", none⟩

private def creation : Commit := {
  version := 0
  actions := [.protocol protocol, .metadata "m", .add file "stats-v1", .domain "example" "old"]
}

private def refresh : Commit := { version := 1, actions := [.add file "stats-v2"] }

private def removeDomain : Commit := {
  version := 2
  actions := [.domain "example" "old" true]
}

private def history : List Commit := [creation, refresh, removeDomain]

private def checkpoint : StoredCheckpoint := {
  version := 0
  spec := .v1
  -- Deliberately differs from the original commit order.
  parts := [some [.domain "example" "old", .add file "stats-v1", .metadata "m", .protocol protocol]]
}

private theorem reordered_checkpoint_represents_the_same_prefix :
    checkpoint.validForHistory [creation] = true := by decide

private theorem checkpoint_rejects_duplicates_and_wrong_contents :
    let duplicate := { checkpoint with parts := [some (creation.actions ++ [Action.metadata "m"])] }
    let incorrect := { checkpoint with parts := [some
      [.protocol protocol, .metadata "m", .add file "stats-v2", .domain "example" "old"]] }
    (duplicate.validForHistory [creation], incorrect.validForHistory [creation]) =
      (false, false) := by decide

private def tailRange : CompactedRange := {
  startVersion := 1
  endVersion := 2
  actions := [.domain "example" "old" true, .add file "stats-v2"]
}

private theorem range_requires_suppressing_domain_tombstone :
    (tailRange.validForHistory [refresh, removeDomain],
     { tailRange with actions := [.add file "stats-v2"] }.validForHistory [refresh, removeDomain]) =
      (true, false) := by decide

private theorem range_requires_suppressing_file_tombstone :
    let removed : Commit := { version := 1, actions := [.remove file "deleted"] }
    let empty : Commit := { version := 2, actions := [] }
    let complete : CompactedRange := ⟨1, 2, [.remove file "deleted"]⟩
    (complete.validForHistory [removed, empty],
     { complete with actions := [] }.validForHistory [removed, empty]) = (true, false) := by decide

private theorem range_rejects_duplicates_wrong_bounds_and_gaps :
    let duplicate := { tailRange with actions := tailRange.actions ++ [Action.add file "stats-v2"] }
    (duplicate.validForHistory [refresh, removeDomain],
     { tailRange with startVersion := 0 }.validForHistory [refresh, removeDomain],
     { tailRange with endVersion := 1 }.validForHistory [refresh],
     { tailRange with endVersion := 3 }.validForHistory
       [refresh, { removeDomain with version := 3 }]) =
      (false, false, false, false) := by decide

private def fileSize (_ : FileKey) (_ : String) : Nat := 100

private def checksum : VersionChecksum := {
  version := 1
  numFiles := 1
  tableSizeBytes := 100
  numProtocol := 1
  numMetadata := 1
  protocol
  metadata := "m"
  allFiles := some [.add file "stats-v2"]
  setTransactions := some []
  domainMetadata := some [.domain "example" "old"]
}

/-- Refreshing the same logical file updates metadata without adding another live file. -/
private theorem checksum_counts_reconciled_files_not_raw_adds :
    (checksum.validForHistory [creation, refresh] fileSize none,
     { checksum with numFiles := 2, tableSizeBytes := 200 }.validForHistory
       [creation, refresh] fileSize none,
     { checksum with allFiles := some [.add file "stats-v1"] }.validForHistory
       [creation, refresh] fileSize none) = (true, false, false) := by decide

private theorem checksum_distinguishes_absence_from_empty_and_rejects_wrong_timestamp :
    let omitted := { checksum with
      allFiles := none, setTransactions := none, domainMetadata := none }
    (omitted.validForHistory [creation, refresh] fileSize none,
     omitted.records .files, checksum.records .transactions,
     { checksum with allFiles := some [] }.validForHistory [creation, refresh] fileSize none,
     checksum.validForHistory [creation, refresh] fileSize (some 10)) =
      (true, none, some [], false, false) := by decide

private def checkpointReconstruction : ReconstructionWitness [creation] [refresh, removeDomain]
    snapshotRecord := {
  rootRecords := checkpoint.decoded.actions
  tailBatches := [tailRange.actions]
  root := .checkpoint checkpoint [creation] reordered_checkpoint_represents_the_same_prefix
  replay := .compacted tailRange [refresh, removeDomain] (by decide) .nil
}

/-- A reordered checkpoint plus a checked partial compaction reconstructs every snapshot key. -/
private theorem checkpoint_and_compaction_match_legal_replay {Row : Type}
    {meaning : ProtocolSemantics Row} {state : TableState}
    (legal : ProtocolLegalHistory meaning .empty history state) (key : ActionKey) :
    (latestAction key (checkpoint.decoded.actions ++ tailRange.actions)).filter snapshotRecord =
      state.entries[key]?.filter snapshotRecord := by
  exact checkpointReconstruction.matches_legal_history legal key

private def checksumReconstruction : ReconstructionWitness [creation, refresh] [removeDomain]
    ChecksumField.files.keep := {
  rootRecords := [.add file "stats-v2"]
  tailBatches := [removeDomain.actions]
  root := .checksum checksum [creation, refresh] fileSize none .files _ (by decide) rfl
  replay := .commit removeDomain .nil
}

/-- A supplied CRC file collection certifies file observations after replaying a tail. -/
private theorem checksum_field_matches_legal_replay {Row : Type}
    {meaning : ProtocolSemantics Row} {state : TableState}
    (legal : ProtocolLegalHistory meaning .empty history state) (key : ActionKey) :
    (latestAction key ([.add file "stats-v2"] ++ removeDomain.actions)).filter
        ChecksumField.files.keep =
      state.entries[key]?.filter ChecksumField.files.keep := by
  exact checksumReconstruction.matches_legal_history legal key

end DeltaProtocol.Tests.Artifacts

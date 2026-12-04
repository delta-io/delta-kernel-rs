import DeltaProtocol
import Lean
import Conformance.Legality
import Conformance.Physical
import Conformance.History
import Conformance.ChangeData
import Conformance.SnapshotCertificate

/-!
JSON adapters for differential testing of commit histories and protocol storage inventories.
This module belongs to the conformance harness, outside the protocol state machine. It decodes
Delta actions and exposes selected observations; the codec itself is not covered by the core's
reconciliation proofs. Query correlation fields do not define protocol behavior.
-/

namespace DeltaProtocol

open Lean

/-- Encodes a Delta failure without depending on rendered message text. -/
def DeltaFailure.toJson (failure : DeltaFailure) : Json := Json.mkObj [
  ("kind", Lean.toJson "delta"), ("code", Lean.toJson failure.code),
  ("sqlState", Lean.toJson failure.sqlState),
  ("parameters", Json.mkObj (failure.parameters.map fun (name, value) =>
    (name, Lean.toJson value)))]

private def protocolFailureJson (failure : ProtocolFailure) : Json :=
  let parameters := match failure with
    | .nonContiguousVersions version => Json.mkObj [("missingVersion", toJson version)]
    | _ => Json.mkObj []
  Json.mkObj [("kind", toJson "protocol"), ("code", toJson failure.code),
    ("sqlState", Json.null), ("parameters", parameters)]

private def modelErrorJson (state : TableState) (commit : Commit) (error : ModelError) : Json :=
  let next : TableState := {
    nextVersion := state.nextVersion + 1
    entries := reconcile state.entries commit.actions
  }
  match error with
  | .wrongVersion expected actual =>
    if expected > 0 && actual > expected then protocolFailureJson (.nonContiguousVersions expected)
    else Json.mkObj [("kind", toJson "model"), ("message", toJson (reprStr error))]
  | .invalidState =>
    match next.metadata, next.protocol with
    | none, none => protocolFailureJson .missingMetadataAndProtocol
    | none, some _ => protocolFailureJson .missingMetadata
    | some _, none => protocolFailureJson .missingProtocol
    | some _, some _ =>
      Json.mkObj [("kind", toJson "model"), ("message", toJson (reprStr error))]
  | .conflictingActions =>
    Json.mkObj [("kind", toJson "model"), ("message", toJson (reprStr error))]

private def optionalValue {α : Type} (decode : Json → Except String α)
    (value : Json) : Except String (Option α) :=
  if value.isNull then .ok none else some <$> decode value

private def stringField (value : Json) (name : String) : Except String String :=
  value.getObjVal? name >>= Json.getStr?

private def parseProtocol (value : Json) : Except String Protocol := do
  return {
    minReaderVersion := ← value.getObjVal? "minReaderVersion" >>= Json.getNat?
    minWriterVersion := ← value.getObjVal? "minWriterVersion" >>= Json.getNat?
    readerFeatures := (← optionalValue fromJson? (value.getObjValD "readerFeatures")).map
      (fun (features : List String) => features.mergeSort (fun first second => first ≤ second))
    writerFeatures := (← optionalValue fromJson? (value.getObjValD "writerFeatures")).map
      (fun (features : List String) => features.mergeSort (fun first second => first ≤ second))
  }

private def parseFileKey (value : Json) : Except String FileKey := do
  let path ← stringField value "path"
  let descriptor := value.getObjValD "deletionVector"
  if descriptor.isNull then return ⟨path, none⟩
  let storageType ← stringField descriptor "storageType"
  unless ["u", "i", "p"].contains storageType do
    throw s!"unsupported deletion-vector storage type: {storageType}"
  let encodedPath ← stringField descriptor "pathOrInlineDv"
  let offset ← optionalValue Json.getNat? (descriptor.getObjValD "offset")
  let suffix := match offset with
    | none => ""
    | some position => s!"@{position}"
  return ⟨path, some (storageType ++ encodedPath ++ suffix)⟩

-- Optional action fields may be omitted or explicitly NULL in JSON. Keep this codec
-- normalization outside the opaque protocol payloads; it follows the pinned action schemas.
private def explicitNulls (value : Json) (fields : List String) : Except String Json := do
  let entries := (← value.getObj?).toList
  return Json.mkObj (entries ++ fields.filterMap fun name =>
    if entries.any (fun entry => entry.1 == name) then none else some (name, Json.null))

-- schemaString and stats encode JSON values; their whitespace and object-key order do not
-- change those values. Canonicalize these fields without interpreting arbitrary opaque strings.
private def canonicalJsonField (value : Json) (field : String) : Except String Json := do
  let encoded := value.getObjValD field
  if encoded.isNull then return value
  let decoded ← encoded.getStr? >>= Json.parse
  return Json.mkObj ((← value.getObj?).toList.map fun (name, previous) =>
    (name, if name == field then toJson decoded.compress else previous))

private def metadataPayload (value : Json) : Except String Json := do
  canonicalJsonField (← explicitNulls value ["name", "description", "createdTime"]) "schemaString"

private def filePayload (name : String) (value : Json) : Except String Json := do
  let fields ← explicitNulls value <| ["stats", "tags", "deletionVector", "baseRowId",
    "defaultRowCommitVersion"] ++
    (if name == "add" then ["clusteringProvider"]
     else ["deletionTimestamp", "extendedFileMetadata", "partitionValues", "size"])
  canonicalJsonField fields "stats"

private def parseAction (name : String) (value : Json) : Except String Action := do
  match name with
  | "protocol" => return .protocol (← parseProtocol value)
  | "metaData" => return .metadata (← metadataPayload value).compress
  | "add" => return .add (← parseFileKey value) (← filePayload "add" value).compress
  | "remove" => return .remove (← parseFileKey value) (← filePayload "remove" value).compress
  | "txn" =>
    return .transaction (← stringField value "appId")
      (← value.getObjVal? "version" >>= Json.getInt?)
      (← optionalValue Json.getInt? (value.getObjValD "lastUpdated"))
  | "domainMetadata" =>
    return .domain (← stringField value "domain") (← stringField value "configuration")
      (← value.getObjVal? "removed" >>= Json.getBool?)
  | _ => throw s!"action outside the harness subset: {name}"

private def parseCommit (version : Nat) (rows : Json) : Except String Commit := do
  let mut actions := []
  let mut commitInfo := none
  for row in ← rows.getArr? do
    match (← row.getObj?).toList with
    | [("commitInfo", value)] =>
      if commitInfo.isSome then throw "duplicate commitInfo action"
      commitInfo := some value.compress
    | [(name, value)] => actions := (← parseAction name value) :: actions
    | _ => throw "each log row must contain exactly one action"
  return { version, actions := actions.reverse, commitInfo }

private def protocolJson (protocol : Protocol) : Json := Json.mkObj [
  ("minReaderVersion", toJson protocol.minReaderVersion),
  ("minWriterVersion", toJson protocol.minWriterVersion),
  ("readerFeatures", toJson protocol.readerFeatures),
  ("writerFeatures", toJson protocol.writerFeatures)]

private def metadataJson (value : Json) : Except String Json := do
  let schema ← Json.parse (← stringField value "schemaString")
  let fields := ["id", "name", "description", "format", "partitionColumns",
    "configuration", "createdTime"]
  return Json.mkObj ((fields.map fun name => (name, value.getObjValD name)) ++ [("schema", schema)])

private def activeFileJson (file : FileKey) (payload : String) : Except String Json := do
  let value ← Json.parse payload
  let stats ← match value.getObjValD "stats" with
    | .null => pure Json.null
    | encoded => Json.parse (← encoded.getStr?)
  return Json.mkObj [
    ("path", toJson file.path), ("dvId", toJson file.dvId),
    ("size", value.getObjValD "size"),
    ("modificationTime", value.getObjValD "modificationTime"),
    ("partitionValues", value.getObjValD "partitionValues"), ("stats", stats)]

private def tombstoneJson (file : FileKey) (payload : String) : Except String Json := do
  let value ← Json.parse payload
  return Json.mkObj [
    ("path", toJson file.path), ("dvId", toJson file.dvId),
    ("deletionTimestamp", value.getObjValD "deletionTimestamp")]

-- The view describes selected decoded protocol fields, without sharing client API types.
-- Malformed authoritative payloads are rejected by the normal input decoding/observation path.
private def projectedPayload (observe : Json → Except String Json) (payload : String) : String :=
  match Json.parse payload >>= observe with
  | .ok value => value.compress
  | .error _ => payload

private def snapshotProjection : ActionProjection where
  project
    | .metadata payload => .metadata (projectedPayload metadataJson payload)
    | .add file payload => .add file ((activeFileJson file payload).toOption.map
        Json.compress |>.getD payload)
    | .remove file payload => .remove file ((tombstoneJson file payload).toOption.map
        Json.compress |>.getD payload)
    | .transaction appId version _ => .transaction appId version none
    | action => action
  preserves_key action := by cases action <;> rfl

-- dataChange describes the combined effects within one atomic version (Add File and Remove
-- File). It is not a table-state field across an aggregated interval. This certificate retains
-- every other decoded payload field, unlike the narrower snapshot observation projection.
private def compactionProjection : ActionProjection where
  project
    | .add file payload => .add file (projectedPayload eraseFlag payload)
    | .remove file payload => .remove file (projectedPayload eraseFlag payload)
    | action => action
  preserves_key action := by cases action <;> rfl
where
  eraseFlag (value : Json) : Except String Json := do
    let _ ← value.getObjVal? "dataChange" >>= Json.getBool?
    return Json.mkObj ((← value.getObj?).toList.filter (fun entry => entry.1 != "dataChange"))

private def snapshotKeep (readerOnly : Bool) : Action → Bool
  | .domain _ _ true => false
  | .remove .. => !readerOnly
  | _ => true

private theorem snapshot_view_preserves_files (readerOnly : Bool) (action : Action) :
    ((some (snapshotProjection.project action)).filter (snapshotKeep readerOnly)).any
      Action.isLiveAdd = action.isLiveAdd := by
  cases readerOnly <;> cases action <;> simp [snapshotProjection, snapshotKeep,
    Action.isLiveAdd, Option.filter] <;> split <;> rfl

private def observedFileSize (_ : FileKey) (payload : String) : Nat :=
  (Json.parse payload >>= fun value => value.getObjVal? "size" >>= Json.getNat?).toOption.getD 0

private def observationFileKey (value : Json) : Except String FileKey := do
  return {
    path := ← value.getObjVal? "path" >>= Json.getStr?
    dvId := ← optionalValue Json.getStr? (value.getObjValD "dvId") }

-- Missing/NULL values mean absent observations, never an empty live collection.
private def observedSnapshot (value : Json) (readerOnly : Bool)
    (applications domains : List String) : Except String SnapshotOutput := do
  let protocol ← value.getObjVal? "protocol" >>= parseProtocol
  let metadata ← value.getObjVal? "metadata"
  let mut records := [.protocol protocol, .metadata metadata.compress]
  for file in ← value.getObjVal? "activeFiles" >>= Json.getArr? do
    records := records ++ [.add (← observationFileKey file) file.compress]
  if !readerOnly then
    for file in ← value.getObjVal? "tombstones" >>= Json.getArr? do
      records := records ++ [.remove (← observationFileKey file) file.compress]
  let transactions ← value.getObjVal? "transactions" >>= Json.getObj?
  let domainValues ← value.getObjVal? "domains" >>= Json.getObj?
  let sorted := fun names : List String => names.mergeSort (· ≤ ·)
  unless sorted (transactions.toList.map Prod.fst) == sorted applications &&
      sorted (domainValues.toList.map Prod.fst) == sorted domains do
    throw "snapshot must include every requested transaction/domain observation"
  for (appId, version) in transactions.toList do
    unless version.isNull do
      records := records ++ [.transaction appId (← version.getInt?) none]
  for (name, configuration) in domainValues.toList do
    unless configuration.isNull do
      records := records ++ [.domain name (← configuration.getStr?) false]
  let metrics ← value.getObjVal? "fileMetrics"
  return {
    version := some (← value.getObjVal? "version" >>= Json.getNat?)
    records
    numFiles := ← metrics.getObjVal? "numFiles" >>= Json.getNat?
    tableSizeBytes := ← metrics.getObjVal? "tableSizeBytes" >>= Json.getNat? }

private def snapshotCertificates (request : Json) (commits : List Commit)
    (applications domains : List String) : Except String Json := do
  let readerOnly := (request.getObjValD "readerOnly").getBool?.toOption.getD false
  let checks ← (← request.getObjVal? "snapshotCertificates" >>= Json.getArr?).mapM fun entry => do
    let target ← entry.getObjVal? "targetVersion" >>= Json.getNat?
    unless target < commits.length do throw "snapshot target outside authoritative history"
    let observed ← entry.getObjVal? "snapshot"
    return toJson (match observedSnapshot observed readerOnly applications domains with
      | .error _ => false
      | .ok output => Conformance.checkSnapshot (commits.take (target + 1)) snapshotProjection
          (snapshotKeep readerOnly) observedFileSize output)
  return Json.mkObj [("snapshotChecks", .arr checks)]

-- A row certificate must carry the actual observed snapshot. Only a snapshot accepted by the
-- proved checker can supply the file domain for subsequent row checking.
private def certifiedReadStates (request : Json) (commits : List Commit)
    (applications domains : List String) : Except String (Array (Option TableState)) := do
  if (request.getObjValD "readCertificates").isNull then return #[]
  let readerOnly := (request.getObjValD "readerOnly").getBool?.toOption.getD false
  (← request.getObjVal? "readCertificates" >>= Json.getArr?).mapM fun entry => do
    let target ← entry.getObjVal? "version" >>= Json.getNat?
    unless target < commits.length do throw "read target outside authoritative history"
    match observedSnapshot (entry.getObjValD "snapshot") readerOnly applications domains with
    | .error _ => return none
    | .ok output =>
      if Conformance.checkSnapshot (commits.take (target + 1)) snapshotProjection
          (snapshotKeep readerOnly) observedFileSize output then
        return some { nextVersion := target + 1, entries := reconcile ∅ output.records }
      else return none

private def observeState (state : TableState) (applications domains : List String) :
    Except String Json := do
  let some protocol := state.protocol | throw "snapshot has no protocol"
  let some metadata := state.metadata | throw "snapshot has no metadata"
  let mut files := #[]
  let mut tombstones := #[]
  for action in state.snapshotActions do
    match action with
    | .add file payload => files := files.push (← activeFileJson file payload)
    | .remove file payload => tombstones := tombstones.push (← tombstoneJson file payload)
    | _ => pure ()
  let sizes ← files.toList.mapM fun file => file.getObjVal? "size" >>= Json.getNat?
  let (numFiles, tableSizeBytes) := fileSizeTotals sizes
  return Json.mkObj [
    ("version", toJson state.version), ("protocol", protocolJson protocol),
    ("metadata", ← metadataJson (← Json.parse metadata)),
    ("activeFiles", .arr files), ("tombstones", .arr tombstones),
    ("fileMetrics", Json.mkObj [("numFiles", toJson numFiles),
      ("tableSizeBytes", toJson tableSizeBytes)]),
    ("transactions", Json.mkObj (applications.map fun name =>
      (name, toJson (state.transactionVersion name)))),
    ("domains", Json.mkObj (domains.map fun name => (name, toJson (state.domain name))))]

private def checkpointPiece (value : Json) : Except String (Option (List Action)) := do
  if value.isNull then return none
  let decoded ← parseCommit 0 value
  unless decoded.commitInfo.isNone do throw "checkpoints cannot preserve commitInfo"
  for action in decoded.actions do
    if let .remove _ payload := action then
      let fields ← Json.parse payload
      unless (fields.getObjValD "stats").isNull && (fields.getObjValD "tags").isNull do
        throw "checkpoint Remove records must omit stats and tags"
  return some decoded.actions

-- Remove statistics and tags are deliberately absent from checkpoint schemas. Their values in
-- JSON commits are irrelevant to tombstone observations; all other payload fields stay checked.
private def eraseTombstoneDetails (payload : String) : String :=
  match Json.parse payload >>= Json.getObj? with
  | .error _ => payload
  | .ok entries => Json.mkObj (entries.toList.map fun (name, value) =>
      (name, if name == "stats" || name == "tags" then Json.null else value)) |>.compress

private def storedCheckpoint (value : Json) : Except String StoredCheckpoint := do
  let version ← value.getObjVal? "version" >>= Json.getNat?
  let spec ← match ← stringField value "spec" with
    | "v1" => pure CheckpointSpec.v1
    | "v2" => pure CheckpointSpec.v2
    | _ => throw "unknown checkpoint spec"
  let parts ← (← value.getObjVal? "parts" >>= Json.getArr?).toList.mapM checkpointPiece
  unless !parts.isEmpty do throw "a checkpoint must declare at least one part"
  let sidecars ← match value.getObjValD "sidecars" with
    | .null => pure []
    | values => (← values.getArr?).toList.mapM checkpointPiece
  let metadataVersions ← match value.getObjValD "metadataVersions" with
    | .null => pure []
    | values => fromJson? values
  return { version, spec, parts, sidecars, metadataVersions }

private def decodedDeletionTime (payload : String) : Except String (Option Int) := do
  let action ← Json.parse payload
  optionalValue Json.getInt? (action.getObjValD "deletionTimestamp")

private def retentionChecks (entries : Json) (commits : List Commit)
    (applications domains : List String) : Except String Json := do
  unless (replay commits).isOk do throw "invalid authoritative retention history"
  for action in commits.flatMap Commit.actions do
    if let .remove _ payload := action then
      let _ ← decodedDeletionTime payload
  let checks ← (← entries.getArr?).mapM fun entry => do
    let checkpoint ← entry.getObjVal? "checkpoint" >>= storedCheckpoint
    unless checkpoint.version < commits.length do throw "checkpoint outside canonical history"
    let readAt ← entry.getObjVal? "readAt" >>= Json.getInt?
    let policy : CheckpointRetention := {
      now := ← entry.getObjVal? "writtenAt" >>= Json.getInt?
      interval := ← entry.getObjVal? "retentionMillis" >>= Json.getNat?
      deletionTime := fun payload => (decodedDeletionTime payload).toOption.bind id }
    unless policy.now ≤ readAt do throw "read clock precedes checkpoint clock"
    let earlier := commits.take (checkpoint.version + 1)
    let valid := checkpoint.validRetainedForHistory earlier
      (.tombstonePayload eraseTombstoneDetails) policy
    let target ← entry.getObjVal? "targetVersion" >>= Json.getNat?
    let availableVersions : List Nat ← entry.getObjVal? "commitVersions" >>= fromJson?
    unless availableVersions.Nodup do throw "duplicate stored commit version"
    let available ← availableVersions.mapM fun version => do
      let some commit := commits[version]? | throw "stored commit outside canonical history"
      return commit
    let inventory : LoadInventory := { commits := available, checkpoints := [checkpoint] }
    let path := (loadPaths inventory target).find? (fun path =>
      path.source == .checkpoint 0 checkpoint.version)
    let atRead := { policy with now := readAt }
    let snapshot ← match valid, path with
      | true, some accepted =>
        let records := accepted.state.entries.toList.map Prod.snd |>.filter atRead.required
        observeState { accepted.state with entries := reconcile ∅ records } applications domains
      | _, _ => pure Json.null
    let actual := entry.getObjValD "observedSnapshot"
    let certified := !snapshot.isNull && match observedSnapshot actual false applications domains with
      | .error _ => false
      | .ok output => Conformance.checkSnapshot (commits.take (target + 1)) snapshotProjection
          atRead.required observedFileSize output
    return Json.mkObj [("checkpointValid", toJson valid), ("snapshot", snapshot),
      ("snapshotCheck", toJson certified)]
  return Json.mkObj [("retentionChecks", .arr checks)]

private def replaySourceJson : ReplaySource → Json
  | .creation => Json.mkObj [("kind", toJson "creation")]
  | .checkpoint index version => Json.mkObj [
      ("kind", toJson "checkpoint"), ("index", toJson index), ("version", toJson version)]
  | .snapshot version => Json.mkObj [("kind", toJson "snapshot"), ("version", toJson version)]

private def checkChecksumActions (contents : Json) (field actionName : String)
    (expected : List Action) : Except String Unit := do
  let values := contents.getObjValD field
  if values.isNull then return
  let actions ← (← values.getArr?).toList.mapM (parseAction actionName)
  let decoded : Commit := { version := 0, actions }
  unless decoded.Unique && (reconcile ∅ actions).toList == (reconcile ∅ expected).toList do
    throw s!"checksum {field} does not match reconciled state"

private def checkChecksum (checksum : Json) (commits : List Commit) (states : Array TableState)
    (snapshots : Array Json) : Except String Nat := do
  let version ← checksum.getObjVal? "version" >>= Json.getNat?
  let some state := states[version]? | throw "checksum outside canonical history"
  let some snapshot := snapshots[version]? | throw "missing checksum reference snapshot"
  let contents ← checksum.getObjVal? "contents"
  let metrics := snapshot.getObjValD "fileMetrics"
  for field in ["numFiles", "tableSizeBytes"] do
    unless (← contents.getObjVal? field) == (← metrics.getObjVal? field) do
      throw s!"checksum {field} does not match reconciled state"
  for field in ["numProtocol", "numMetadata"] do
    unless (← contents.getObjVal? field >>= Json.getNat?) == 1 do
      throw s!"checksum {field} must equal one"
  let checksumProtocol ← (contents.getObjVal? "protocol" >>= parseProtocol).mapError fun error =>
    s!"checksum protocol: {error}"
  unless some checksumProtocol == state.protocol do
    throw "checksum protocol does not match reconciled state"
  let some metadata := state.metadata | throw "checksum reference has no metadata"
  let metadataJson ← Json.parse metadata
  unless (← contents.getObjVal? "metadata" >>= metadataPayload) == metadataJson do
    throw "checksum metadata does not match reconciled state"
  -- Version Checksum File Schema requires this field exactly when ICT is active.
  let enabledProperty := (metadataJson.getObjValD "configuration").getObjValD
    "delta.enableInCommitTimestamps" == toJson "true"
  let ictEnabled := enabledProperty && state.protocol.any (fun value =>
    (value.writerFeatures.getD []).contains "inCommitTimestamp")
  let provenance ← match state.commitInfo with
    | none => pure Json.null
    | some value => Json.parse value
  let timestamp := if ictEnabled then provenance.getObjValD "inCommitTimestamp" else Json.null
  if ictEnabled && timestamp.isNull then throw "enabled in-commit timestamp missing from commit"
  unless contents.getObjValD "inCommitTimestampOpt" == timestamp do
    throw "checksum inCommitTimestampOpt does not match its commit"
  let live := state.snapshotActions
  checkChecksumActions contents "allFiles" "add" (live.filter fun action => match action with
    | .add .. => true
    | _ => false)
  checkChecksumActions contents "setTransactions" "txn" (live.filter fun action => match action with
    | .transaction .. => true
    | _ => false)
  checkChecksumActions contents "domainMetadata" "domainMetadata"
    (live.filter fun action => match action with
      | .domain .. => true
      | _ => false)
  -- Decode into the protocol's typed artifact validator. The field-specific checks above retain
  -- useful codec diagnostics; witness validity and reconstruction semantics live in the core.
  let collection := fun field actionName => optionalValue (fun values => do
    (← values.getArr?).toList.mapM (parseAction actionName)) (contents.getObjValD field)
  let histogram ← optionalValue (fun value => do
    return (FileSizeHistogram.mk
      (← value.getObjVal? "sortedBinBoundaries" >>= fromJson?)
      (← value.getObjVal? "fileCounts" >>= fromJson?)
      (← value.getObjVal? "totalBytes" >>= fromJson?)))
    (contents.getObjValD "fileSizeHistogram")
  let deletedHistogram ← optionalValue (fun value =>
    value.getObjVal? "deletedRecordCounts" >>= fromJson?)
    (contents.getObjValD "deletedRecordCountsHistogramOpt")
  let decoded : VersionChecksum := {
    version
    numFiles := ← contents.getObjVal? "numFiles" >>= Json.getNat?
    tableSizeBytes := ← contents.getObjVal? "tableSizeBytes" >>= Json.getNat?
    numProtocol := ← contents.getObjVal? "numProtocol" >>= Json.getNat?
    numMetadata := ← contents.getObjVal? "numMetadata" >>= Json.getNat?
    protocol := ← contents.getObjVal? "protocol" >>= parseProtocol
    metadata := metadataJson.compress
    inCommitTimestamp := ← optionalValue Json.getInt? (contents.getObjValD "inCommitTimestampOpt")
    allFiles := ← collection "allFiles" "add"
    setTransactions := ← collection "setTransactions" "txn"
    domainMetadata := ← collection "domainMetadata" "domainMetadata"
    fileSizeHistogram := histogram
    numDeletedRecords := ← optionalValue Json.getNat? (contents.getObjValD "numDeletedRecordsOpt")
    numDeletionVectors := ← optionalValue Json.getNat? (contents.getObjValD "numDeletionVectorsOpt")
    deletedRecordHistogram := deletedHistogram
  }
  let earlier := commits.take (version + 1)
  let sizes ← ((compactActions (earlier.flatMap Commit.actions)).filterMap fun action =>
    match action with
    | .add file payload => some (file, payload)
    | _ => none).mapM fun (file, payload) => do
      let value ← Json.parse payload
      let size ← value.getObjVal? "size" >>= Json.getNat?
      let descriptor := value.getObjValD "deletionVector"
      let deleted ← if descriptor.isNull then pure 0
        else descriptor.getObjVal? "cardinality" >>= Json.getNat?
      return ((file, payload), (size, deleted))
  -- Every live Add was decoded above. The lookup interprets opaque payloads; it supplies no
  -- client operation names, replay policy, or cache behavior to the protocol validator.
  let fileSize := fun file payload =>
    ((sizes.find? fun entry => entry.1 == (file, payload)).map (fun entry => entry.2.1)).getD 0
  let deletions := fun file payload =>
    ((sizes.find? fun entry => entry.1 == (file, payload)).map (fun entry => entry.2.2)).getD 0
  let expectedTimestamp ← optionalValue Json.getInt? timestamp
  unless decoded.validForHistory earlier fileSize expectedTimestamp deletions do
    throw "checksum does not represent canonical history"
  return version

private def inventoryResponse (request : Json) (commits : List Commit)
    (ranges : List CompactedRange) (snapshots : Array Json) (typedStates : Array TableState)
    (applications domains : List String) : Except String Json := do
  let storage ← request.getObjVal? "storage"
  let commitVersions : List Nat ← storage.getObjVal? "commitVersions" >>= fromJson?
  unless commitVersions.Nodup do throw "duplicate stored commit version"
  let available ← commitVersions.mapM fun version => do
    let some commit := commits[version]? | throw "stored commit outside canonical history"
    return commit
  let catalog ← optionalValue (fun value => do
    let latestVersion ← value.getObjVal? "latestVersion" >>= Json.getNat?
    unless latestVersion < commits.length do throw "catalog bound outside canonical history"
    let versions : List Nat ← value.getObjVal? "ratifiedVersions" >>= fromJson?
    unless versions.Nodup do throw "duplicate catalog ratified version"
    let ratified ← versions.mapM fun version => do
      unless version ≤ latestVersion do throw "catalog reference beyond its version bound"
      let some commit := commits[version]? | throw "ratified entry outside canonical history"
      return commit
    return (CatalogView.mk latestVersion ratified available)) (storage.getObjValD "catalog")
  let authoritative := catalog.map CatalogView.commits |>.getD available
  let checkpoints ← (← storage.getObjVal? "checkpoints" >>= Json.getArr?).toList.mapM
    storedCheckpoint
  for checkpoint in checkpoints do
    unless checkpoint.version < typedStates.size do throw "checkpoint outside canonical history"
    -- The inventory oracle checks independent fixtures before using them as alternate roots.
    -- Incomplete candidates remain present so availability and fallback can be tested.
    if checkpoint.complete then
      unless checkpoint.usable do throw "complete checkpoint has invalid layout or contents"
      let actions := checkpoint.decoded.actions
      -- Action Reconciliation permits several tombstones for one path with different DV IDs.
      -- A checkpoint contains reconciled logical keys, not one commit's path-restricted batch.
      unless (actions.map Action.key).Nodup && actions.all snapshotRecord do
        throw "checkpoint contains duplicate keys or removed domains"
      unless checkpoint.validProjectedForHistory (commits.take (checkpoint.version + 1))
          (.tombstonePayload eraseTombstoneDetails) do
        throw "checkpoint does not represent canonical history"
  let checksums ← match storage.getObjValD "checksums" with
    | .null => pure #[]
    | values => values.getArr?
  let checksumVersions ← checksums.toList.mapM fun checksum => do
    let version ← checkChecksum checksum commits typedStates snapshots
    unless authoritative.any (fun entry => entry.version == version) do
      throw "a checksum fixture must retain its corresponding authoritative commit"
    return version
  unless checksumVersions.Nodup do throw "duplicate stored checksum version"
  let loads ← request.getObjVal? "loads" >>= Json.getArr?
  unless !loads.isEmpty do throw "inventory requests require explicit load queries"
  let results ← loads.mapM fun query => do
    let target ← query.getObjVal? "targetVersion" >>= Json.getNat?
    let baseVersion ← optionalValue Json.getNat? (query.getObjValD "baseVersion")
    -- Query metadata is echoed for correlation. Availability depends only on the protocol
    -- inventory and target; a caller's existing handle supplies no logical state to this request.
    let eligibleCheckpoints := checkpoints.filter fun checkpoint =>
      catalog.all (fun view => checkpoint.version ≤ view.latestVersion)
    let inventory : LoadInventory := {
      commits := authoritative, checkpoints := eligibleCheckpoints }
    let fullPaths := loadPaths inventory target
    let paths := loadPaths inventory target false
    let planned := if ranges.isEmpty then [] else loadPlanPaths inventory ranges target false
    for path in planned do
      let cursor := match path.source with
        | .creation => 0
        | .checkpoint _ version | .snapshot version => version + 1
      let tail := (commits.drop cursor).take (target + 1 - cursor)
      unless checkPlan tail path.segments do
        throw "planned replay does not represent its complete authoritative interval"
    let observations ← paths.mapM fun path => observeState path.state applications domains
    let plannedObservations ← planned.mapM fun path => observeState path.state applications domains
    let observed := observations ++ plannedObservations
    for observation in observed do
      unless snapshots[target]? == some observation do
        throw "inventory replay disagrees with canonical snapshot"
    return Json.mkObj [
      ("targetVersion", toJson target), ("baseVersion", toJson baseVersion),
      ("crcReplay", query.getObjValD "crcReplay"),
      ("available", toJson (!fullPaths.isEmpty)),
      ("mayLoad", toJson (!paths.isEmpty || !planned.isEmpty)),
      ("snapshot", (observed.head?).getD Json.null),
      ("sources", .arr (((paths.map LoadedPath.source) ++
        (planned.map PlannedPath.source)).eraseDups.map replaySourceJson).toArray),
      ("plans", .arr (planned.map fun path => Json.mkObj [
        ("source", replaySourceJson path.source),
        ("segments", toJson (path.segments.map fun segment => Json.mkObj [
          ("kind", toJson (match segment with | .commit _ => "commit" | .compacted _ => "compacted")),
          ("startVersion", toJson segment.first), ("endVersion", toJson (segment.next - 1))]))
      ]).toArray)]
  return Json.mkObj [("snapshots", .arr snapshots), ("loads", .arr results)]

/-- Replays one JSON request and observes every committed version of the modeled table. -/
def runRequest (request : Json) : Except String Json := do
  let history ← request.getObjVal? "commits" >>= Json.getArr?
  unless !history.isEmpty do throw "the harness requires a creation commit"
  let versions ← match request.getObjValD "versions" with
    | .null => pure (List.range history.size)
    | value => fromJson? value
  unless versions.length == history.size && versions.head? == some 0 &&
      (versions.zip versions.tail).all (fun (first, second) => first < second) do
    throw "versions must start at zero and strictly increase, one per commit"
  if !(request.getObjValD "changeData").isNull then
    return ← Conformance.runChangeData (request.getObjValD "changeData") (history.toList.zip versions)
      parseCommit
  let commits ← (history.toList.zip versions).mapM fun (rows, version) => parseCommit version rows
  if !(request.getObjValD "legality").isNull then
    return ← Conformance.runLegality (request.getObjValD "legality") commits parseFileKey
  if !(request.getObjValD "historyCertificates").isNull then
    let checks ← (← request.getObjVal? "historyCertificates" >>= Json.getArr?).mapM fun entry => do
      let first ← entry.getObjVal? "firstVersion" >>= Json.getNat?
      let last ← entry.getObjVal? "lastVersion" >>= Json.getNat?
      let kinds ← entry.getObjVal? "actionKinds" >>= Json.getArr?
      let keep := fun action => kinds.contains (toJson (match action with
        | .protocol _ => "protocol" | .metadata _ => "metaData" | .add .. => "add"
        | .remove .. => "remove" | .transaction .. => "txn" | .domain .. => "domainMetadata"))
      let source := (commits.filter (fun commit => first ≤ commit.version && commit.version ≤ last))
        |>.map fun commit =>
          { commit with
            actions := commit.actions.filter keep
            commitInfo := if kinds.contains (toJson "commitInfo") then commit.commitInfo else none }
      let observed ← (← entry.getObjVal? "commits" >>= Json.getArr?).toList.mapM fun commit => do
        parseCommit (← commit.getObjVal? "version" >>= Json.getNat?)
          (← commit.getObjVal? "actions")
      return toJson (Conformance.checkHistory source observed)
    return Json.mkObj [("historyChecks", .arr checks)]
  if !(request.getObjValD "compactionCertificates").isNull then
    let ranges ← request.getObjVal? "compactionCertificates" >>= Json.getArr?
    let checks ← ranges.mapM fun range => do
      let first ← range.getObjVal? "startVersion" >>= Json.getNat?
      let last ← range.getObjVal? "endVersion" >>= Json.getNat?
      let decoded ← parseCommit last (← range.getObjVal? "actions")
      let artifact : CompactedRange := ⟨first, last, decoded.actions⟩
      return toJson (last < commits.length && decoded.commitInfo.isNone &&
        artifact.validProjectedForHistory (commits.drop first |>.take (last - first + 1))
          compactionProjection)
    return Json.mkObj [("compactionChecks", .arr checks)]
  -- Log Compaction Files allows readers to replace a range with its reconciled actions.
  -- Validate supplied alternate representations without obtaining them from another client.
  let compacted ← match request.getObjValD "compactedCommits" with
    | .null => pure #[]
    | value => value.getArr?
  let ranges ← compacted.toList.mapM fun range => do
    let first ← range.getObjVal? "startVersion" >>= Json.getNat?
    let last ← range.getObjVal? "endVersion" >>= Json.getNat?
    unless first < last && last < commits.length do throw "invalid compacted commit range"
    let decoded ← parseCommit last (← range.getObjVal? "actions")
    unless decoded.commitInfo.isNone do throw "compacted commits cannot preserve commitInfo"
    let original := commits.drop first |>.take (last - first + 1)
    let artifact : CompactedRange := ⟨first, last, decoded.actions⟩
    unless artifact.validForHistory original do
      throw "compacted actions do not represent their original commit range"
    return artifact
  let applications := (commits.flatMap fun commit => commit.actions.filterMap fun action =>
    match action with
    | .transaction name _ _ => some name
    | _ => none).eraseDups
  let domains := (commits.flatMap fun commit => commit.actions.filterMap fun action =>
    match action with
    | .domain name _ _ => some name
    | _ => none).eraseDups
  if !(request.getObjValD "retentionCertificates").isNull then
    return ← retentionChecks (request.getObjValD "retentionCertificates") commits applications domains
  let mut state := TableState.empty
  let mut snapshots := #[]
  let mut typedStates := #[]
  for commit in commits do
    match applyCommit state commit with
    | .error error => return Json.mkObj [("error", modelErrorJson state commit error)]
    | .ok next => state := next
    snapshots := snapshots.push (← observeState state applications domains)
    typedStates := typedStates.push state
  if !(request.getObjValD "snapshotCertificates").isNull then
    return ← snapshotCertificates request commits applications domains
  if !(request.getObjValD "storage").isNull then
    let response ← inventoryResponse request commits ranges snapshots typedStates applications domains
    if !(request.getObjValD "physicalRead").isNull then
      let readStates ← certifiedReadStates request commits applications domains
      let physical ← Conformance.physicalRowObservations request typedStates readStates
      return Json.mkObj [("loads", ← response.getObjVal? "loads"),
        ("physicalRows", ← physical.getObjVal? "physicalRows"),
        ("readChecks", ← physical.getObjVal? "readChecks")]
    return response
  return Json.mkObj [("snapshots", .arr snapshots)]

end DeltaProtocol

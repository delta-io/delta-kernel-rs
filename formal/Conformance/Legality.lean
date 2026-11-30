import DeltaProtocol
import Conformance.Columns
import Lean

/-!
Finite semantic fixtures for the legal-history checker. Nullable integer rows and named
constraint evaluations are supplied independently of log replay. These fixtures do not decode
Parquet/DV bytes or implement SQL. Raw Delta action decoding stays in Wire.lean.
-/

namespace DeltaProtocol.Conformance

open Lean

private abbrev Row := Option Int

private def optional {α : Type} (decode : Json → Except String α) (value : Json) :
    Except String (Option α) :=
  if value.isNull then .ok none else some <$> decode value

private def boolProperty (value : Json) (name : String) : Except String Bool :=
  if (value.getObjValD name).isNull then .ok false else value.getObjVal? name >>= Json.getBool?

private def constraints (value : Json) : Except String (List (Row → Option Bool)) := do
  if value.isNull then return []
  (← value.getArr?).toList.mapM fun name => do
    match ← name.getStr? with
    | "true" => return fun _ => some true
    | "false" => return fun _ => some false
    | "null" => return fun _ => none
    | "positive" => return fun row => row.map fun number => number > 0
    | "nonnegative" => return fun row => row.map fun number => number ≥ 0
    | name => throw s!"constraint outside finite vocabulary: {name}"

private def requirements (value : Json) : Except String (MetadataRequirements Row) := do
  return {
    appendOnly := ← boolProperty value "appendOnly"
    checks := ← constraints (value.getObjValD "checks")
    invariants := ← constraints (value.getObjValD "invariants")
    typeWideningPropertyPresent := ← boolProperty value "typeWideningPropertyPresent"
    typeChangesPresent := ← boolProperty value "typeChangesPresent"
  }

private def meanings (spec : Json) (commits : List Commit)
    (decodeFile : Json → Except String FileKey) : Except String (ProtocolSemantics Row) := do
  let metadata ← (← spec.getObjVal? "metadata" >>= Json.getArr?).toList.mapM fun value => do
    let version ← value.getObjVal? "version" >>= Json.getNat?
    let some commit := commits.find? (fun commit => commit.version == version)
      | throw "metadata interpretation outside history"
    let some payload := commit.actions.findSome? (fun action => match action with
      | .metadata payload => some payload | _ => none)
      | throw "metadata interpretation requires a metadata action"
    return (payload, ← requirements value)
  unless (metadata.map Prod.fst).Nodup do throw "duplicate metadata interpretation"
  let files ← (← spec.getObjVal? "files" >>= Json.getArr?).toList.mapM fun value => do
    let key ← decodeFile value
    let rows ← (← value.getObjVal? "rows" >>= Json.getArr?).toList.mapM
      (optional Json.getInt?)
    return (key, rows)
  unless (files.map Prod.fst).Nodup do throw "duplicate logical-file interpretation"
  let mut flags := []
  for action in commits.flatMap Commit.actions do
    match action with
    | .metadata payload =>
      unless metadata.any (fun entry => entry.1 == payload) do
        throw "missing metadata interpretation"
    | .add key payload | .remove key payload =>
      unless files.any (fun entry => entry.1 == key) do throw "missing logical-file interpretation"
      let value ← Json.parse payload
      let flag ← value.getObjVal? "dataChange" >>= Json.getBool?
      flags := (payload, flag) :: flags
    | _ => pure ()
  let insertions ← (← spec.getObjVal? "insertions" >>= Json.getArr?).toList.mapM fun value => do
    let version ← value.getObjVal? "version" >>= Json.getNat?
    unless commits.any (fun commit => commit.version == version) do
      throw "inserted-row interpretation outside history"
    let rows ← (← value.getObjVal? "rows" >>= Json.getArr?).toList.mapM (optional Json.getInt?)
    return (version, rows)
  unless (insertions.map Prod.fst).Nodup do throw "duplicate inserted-row interpretation"
  for commit in commits do
    unless insertions.any (fun entry => entry.1 == commit.version) do
      throw "missing inserted-row interpretation"
  return {
    metadata := fun payload =>
      ((metadata.find? fun entry => entry.1 == payload).map Prod.snd).getD {}
    rows := fun key _ => ((files.find? fun entry => entry.1 == key).map Prod.snd).getD []
    dataChange := fun payload =>
      ((flags.find? fun entry => entry.1 == payload).map Prod.snd).getD false
    insertedRows := fun commit =>
      ((insertions.find? fun entry => entry.1 == commit.version).map Prod.snd).getD []
  }

private def client (value : Json) : Except String ClientCapabilities := do
  return {
    readerVersion := ← value.getObjVal? "readerVersion" >>= Json.getNat?
    writerVersion := ← value.getObjVal? "writerVersion" >>= Json.getNat?
    readerFeatures := ← fromJson? (value.getObjValD "readerFeatures")
    writerFeatures := ← fromJson? (value.getObjValD "writerFeatures")
  }

private def authority (value : Json) : Except String DomainWriteAuthority := do
  if value.isNull then return .user
  return .feature (← fromJson? value)

private def obligationName : WriterObligation → String
  | .readsBefore => "readsBefore" | .writesAfter => "writesAfter"
  | .transition => "transition" | .metadataSupported => "metadataSupported"
  | .appendOnly => "appendOnly" | .domainFeature => "domainFeature"
  | .domainAuthority => "domainAuthority" | .existingChecks => "existingChecks"
  | .addedRows => "addedRows" | .insertedRows => "insertedRows"
  | .dataUnchanged => "dataUnchanged"

private def rejection : LegalReplayError → Json
  | .structural version reason => Json.mkObj [
      ("kind", toJson "structural"), ("version", toJson version),
      ("reason", toJson (reprStr reason))]
  | .requirements version failed => Json.mkObj [
      ("kind", toJson "writer"), ("version", toJson version),
      ("obligations", toJson (failed.map obligationName))]

/-- Checks typed commits with explicit finite meanings, reporting the unchanged state on failure. -/
def runLegality (spec : Json) (commits : List Commit)
    (decodeFile : Json → Except String FileKey) : Except String Json := do
  let meaning ← meanings spec commits decodeFile
  let columns ← decodeColumns (spec.getObjValD "columnWrites") commits
  let writer ← spec.getObjVal? "client" >>= client
  let authority ← authority (spec.getObjValD "authority")
  let mut state := TableState.empty
  let mut versions : Array Json := #[]
  for commit in commits do
    match applyLegalCommit meaning writer authority state commit with
    | .error error => return Json.mkObj [
        ("legal", toJson false), ("rejection", rejection error),
        ("acceptedVersions", .arr versions), ("version", toJson state.version),
        ("rows", toJson (meaning.logicalRows state.entries))]
    | .ok next =>
      if let some columns := columns then
        let failed := (commit.columnChecks meaning columns state next).filter fun check => !check.2
        unless failed.isEmpty do return Json.mkObj [
          ("legal", toJson false), ("rejection", Json.mkObj [
            ("kind", toJson "columns"), ("version", toJson commit.version),
            ("obligations", toJson (failed.map fun check => columnObligationName check.1))]),
          ("acceptedVersions", .arr versions), ("version", toJson state.version),
          ("rows", toJson (meaning.logicalRows state.entries))]
      state := next
      versions := versions.push (Json.mkObj [
        ("version", toJson state.version), ("rows", toJson (meaning.logicalRows state.entries))])
  return Json.mkObj [("legal", toJson true), ("acceptedVersions", .arr versions),
    ("version", toJson state.version), ("rows", toJson (meaning.logicalRows state.entries))]

end DeltaProtocol.Conformance

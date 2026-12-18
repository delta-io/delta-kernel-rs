import DeltaProtocol.ChangeData
import Lean

/-! Decoded change-data certificates and the fixture JSON interface. -/

namespace DeltaProtocol.Conformance

open Lean

/-- Checks observed change rows, including duplicate counts, versions, kinds and timestamps. -/
def checkChangeRead {Row : Type} [DecidableEq Row] (meaning : ChangeContents Row)
    (versions : List VersionChanges) (observed : List (ChangeEvent Row)) : Bool :=
  (changeEvents meaning versions).any (fun expected => observed.isPerm expected)

/-- The finite check accepts exactly the per-version change-data relation. -/
theorem checkChangeRead_iff {Row : Type} [DecidableEq Row] (meaning : ChangeContents Row)
    (versions : List VersionChanges) (observed : List (ChangeEvent Row)) :
    checkChangeRead meaning versions observed = true ↔
      CorrectChangeRead meaning versions observed := by
  cases events : changeEvents meaning versions <;>
    simp [checkChangeRead, CorrectChangeRead, events, List.isPerm_iff]

private def changeKind (value : Json) : Except String ChangeKind := do
  match ← value.getStr? with
  | "insert" => pure .insert
  | "delete" => pure .delete
  | "update_preimage" => pure .updatePreimage
  | "update_postimage" => pure .updatePostimage
  | _ => throw "invalid _change_type"

private def cell (value : Json) : Except String (Option Int) :=
  if value.isNull then pure none else some <$> value.getInt?

private def fixtureContents (request : Json) : Except String (ChangeContents (Option Int)) := do
  let data ← (← request.getObjVal? "dataFiles" >>= Json.getArr?).toList.mapM fun file => do
    let path ← file.getObjVal? "path" >>= Json.getStr?
    let dvId ← match file.getObjValD "dvId" with
      | .null => pure none
      | value => some <$> value.getStr?
    let rows ← (← file.getObjVal? "rows" >>= Json.getArr?).toList.mapM cell
    return ((⟨path, dvId⟩ : FileKey), rows)
  let cdc ← (← request.getObjVal? "cdcFiles" >>= Json.getArr?).toList.mapM fun file => do
    let path ← file.getObjVal? "path" >>= Json.getStr?
    let rows ← (← file.getObjVal? "rows" >>= Json.getArr?).toList.mapM fun row => do
      return (← row.getObjVal? "_change_type" >>= changeKind, ← cell (row.getObjValD "id"))
    return (path, rows)
  unless (data.map Prod.fst).Nodup && (cdc.map Prod.fst).Nodup do
    throw "duplicate change data fixture file"
  return {
    dataChange := fun payload => ((Json.parse payload >>= fun action =>
      action.getObjVal? "dataChange" >>= Json.getBool?).toOption).getD false
    dataRows := fun key _ => (data.find? (fun file => file.1 == key)).map Prod.snd
    cdcRows := fun key => (cdc.find? (fun file => file.1 == key.path)).map Prod.snd }

private def readTimestamp (state : TableState) (version : Nat) (commit : Commit)
    (modified : Int) : Except String CommitTimestamp := do
  let some protocol := state.protocol | throw "missing protocol at change version"
  let some metadata := state.metadata | throw "missing metadata at change version"
  let config := (← Json.parse metadata).getObjValD "configuration"
  let enabled := config.getObjValD "delta.enableInCommitTimestamps" == toJson "true"
  let starts ← match config.getObjValD "delta.inCommitTimestampEnablementVersion" with
    | .null => pure 0
    | value =>
      let some first := (← value.getStr?).toNat? | throw "invalid ICT enablement version"
      pure first
  if CommitTimestamp.usesInCommit protocol enabled starts version then
    let millis ← match commit.commitInfo with
      | none => pure none
      | some payload =>
        match (← Json.parse payload).getObjValD "inCommitTimestamp" with
        | .null => pure none
        | value => some <$> value.getInt?
    return .inCommit millis
  return .modificationTime modified

private def observedEvent (row : Json) : Except String (ChangeEvent (Option Int)) := do
  return {
    kind := ← row.getObjVal? "_change_type" >>= changeKind
    row := ← cell (row.getObjValD "id")
    version := ← row.getObjVal? "_commit_version" >>= Json.getNat?
    timestamp := ← row.getObjVal? "_commit_timestamp" >>= Json.getInt? }

/-- Interprets independent decoded file fixtures and checks actual decoded outputs for requested
inclusive intervals. Only original atomic history supplies CDC references and timestamps. -/
def runChangeData (request : Json) (history : List (Json × Nat))
    (parseCommit : Nat → Json → Except String Commit) : Except String Json := do
  let meaning ← fixtureContents request
  let times : Array Int ← request.getObjVal? "modificationTimes" >>= fromJson?
  unless times.size == history.length do throw "change data needs one timestamp per commit"
  let mut state := TableState.empty
  let mut versions := #[]
  for ((rows, version), modified) in history.zip times.toList do
    let (cdcRows, ordinary) := (← rows.getArr?).toList.partition fun row =>
      !(row.getObjValD "cdc").isNull
    let cdcFiles ← cdcRows.mapM fun row => do
      unless (← row.getObj?).toList.length == 1 do throw "mixed CDC action"
      let file ← row.getObjVal? "cdc"
      return (⟨← file.getObjVal? "path" >>= Json.getStr?, file.compress⟩ : CdcFile)
    let commit ← parseCommit version (.arr ordinary.toArray)
    for action in commit.actions do
      match action with
      | .add _ payload | .remove _ payload =>
        let _ ← Json.parse payload >>= fun data => data.getObjVal? "dataChange" >>= Json.getBool?
      | _ => pure ()
    match applyCommit state commit with
    | .error _ => throw "invalid atomic change history"
    | .ok next => state := next
    let timestamp ← readTimestamp state version commit modified
    versions := versions.push (⟨commit, cdcFiles, timestamp⟩ : VersionChanges)
  let checks ← (← request.getObjVal? "observations" >>= Json.getArr?).mapM fun query => do
    let first ← query.getObjVal? "startVersion" >>= Json.getNat?
    let last ← query.getObjVal? "endVersion" >>= Json.getNat?
    unless first ≤ last && last < versions.size do throw "invalid change data interval"
    let selected := versions.toList.drop first |>.take (last + 1 - first)
    let output ← (← query.getObjVal? "rows" >>= Json.getArr?).toList.mapM observedEvent
    return toJson (checkChangeRead meaning selected output)
  return Json.mkObj [("changeReadChecks", .arr checks)]

end DeltaProtocol.Conformance
